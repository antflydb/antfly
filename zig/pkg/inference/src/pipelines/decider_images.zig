// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Decider still images use the publisher's 64–1024 visual-token budget.
const std = @import("std");
const built_architectures = @import("../architectures/built.zig");
const decoder = @import("../architectures/decider_decoder.zig");
const projector = @import("../architectures/qwen3vl_projector.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
const sessions = @import("../backends/session.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const ImageControl = @import("antfly_image").work_control.Control;
const Config = @import("../models/gpt.zig").Config;

pub const Media = struct {
    rows: [][]const Tensor = &.{},
    tensors: []Tensor = &.{},
    permits: []sessions.RunPermit = &.{},
    count: usize = 0,

    fn init(a: std.mem.Allocator, rows: usize, images: usize) !Media {
        return .{ .rows = try a.alloc([]const Tensor, rows), .tensors = try a.alloc(Tensor, images), .permits = try a.alloc(sessions.RunPermit, images) };
    }

    pub fn deinit(self: *Media) void {
        for (self.tensors[0..self.count], self.permits[0..self.count]) |*tensor, *permit| {
            tensor.deinit();
            permit.deinit();
        }
    }
};

/// The request arena owns metadata, while the per-image leases and tensors
/// own the spatial patch arrays retained across all questions for a state.
pub fn prepare(a: std.mem.Allocator, scratch: std.mem.Allocator, session: sessions.Session, config: ?Config, items: anytype, max_decoded_pixels: ?u64, control: ?Control) !Media {
    var count: usize = 0;
    for (items) |item| count += item.images.len;
    if (count == 0) return .{};
    const cfg = config orelse return error.UnsupportedDeciderImages;
    if (session.backend() != .cuda or !cfg.hasQwen35VisionArchitectureContract()) return error.UnsupportedDeciderImages;
    var media = try Media.init(a, items.len, count);
    errdefer media.deinit();
    var pixels: u64 = 0;
    const image_control = if (control) |*active| active.imageWorkControl() else @import("antfly_image").work_control.Control{};
    for (items, media.rows) |item, *row| {
        const first = media.count;
        if (item.images.len > decoder.image_names.len) return error.ImageLimitExceeded;
        for (item.images, 0..) |image, i| {
            const encoded = image.encoded;
            try image_control.check();
            const size = try std.base64.standard.Decoder.calcSizeForSlice(encoded);
            var encoded_permit = try session.admitHostPreprocess(size);
            defer encoded_permit.deinit();
            const bytes = try scratch.alloc(u8, size);
            defer scratch.free(bytes);
            std.base64.standard.Decoder.decode(bytes, encoded) catch return error.ImageDecodeFailed;
            try appendImage(&media, scratch, session, cfg, i, bytes, image.mime, &pixels, max_decoded_pixels, image_control);
        }
        row.* = media.tensors[first..media.count];
    }
    return media;
}

/// Training paths resolve against the JSONL split and feed the same patch
/// pipeline as inline requests. Decode one source at a time for large rows.
pub fn prepareFiles(a: std.mem.Allocator, scratch: std.mem.Allocator, io: std.Io, session: sessions.Session, config: ?Config, file: []const u8, paths: []const []const u8) !Media {
    if (paths.len == 0) return .{};
    if (paths.len > decoder.image_names.len) return error.ImageLimitExceeded;
    const cfg = config orelse return error.UnsupportedDeciderImages;
    if (session.backend() != .cuda or !cfg.hasQwen35VisionArchitectureContract()) return error.UnsupportedDeciderImages;
    var media = try Media.init(a, 1, paths.len);
    errdefer media.deinit();
    var pixels: u64 = 0;
    const root = std.fs.path.dirname(file) orelse ".";
    for (paths, 0..) |path, i| {
        if (path.len == 0) return error.InvalidDeciderTrainingExample;
        const resolved = if (std.fs.path.isAbsolute(path)) path else try std.fs.path.join(a, &.{ root, path });
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, resolved, scratch, .limited(decoder.imageLimits(cfg).max_encoded_image_bytes));
        defer scratch.free(bytes);
        try appendImage(&media, scratch, session, cfg, i, bytes, null, &pixels, null, .{});
    }
    media.rows[0] = media.tensors;
    return media;
}

fn appendImage(media: *Media, scratch: std.mem.Allocator, session: sessions.Session, cfg: Config, index: usize, bytes: []const u8, mime: ?[]const u8, pixels: *u64, max_decoded_pixels: ?u64, image_control: ImageControl) !void {
    const limits = decoder.imageLimits(cfg);
    const inspected = try projector.PromptImages.inspect(&.{bytes}, limits);
    if (mime) |declared| try @import("image.zig").validateEncodedMimeEssence(declared, bytes);
    pixels.* = try std.math.add(u64, pixels.*, try inspected.dimensions[0].pixels());
    if (max_decoded_pixels) |limit| if (pixels.* > limit) return error.InferenceDecodedPixelsExceeded;
    const estimate = try inspected.estimate(cfg, .cuda);
    const factor: usize = @as(usize, cfg.vision_patch_size) * cfg.vision_spatial_merge_size;
    const patch_bytes = estimate.visual_tokens * factor * factor * 3 * @sizeOf(f32);
    var work_permit = try session.admitHostPreprocess(estimate.host_scratch_bytes - patch_bytes);
    defer work_permit.deinit();
    var patch_permit = try session.admitHostPreprocess(patch_bytes);
    errdefer patch_permit.deinit();
    var prepared = try projector.prepareProjectedImageResident(scratch, cfg, bytes, limits, image_control);
    defer prepared.deinit();
    if (prepared.geometry.tokenCount() != estimate.visual_tokens or prepared.patch_rows.len != patch_bytes / @sizeOf(f32)) return error.InvalidPreparedImage;
    for (prepared.patch_rows) |*pixel| pixel.* = @import("antfly_tile").fexpr.roundBf16Value(pixel.*);
    const shape = [_]i64{ @intCast(prepared.geometry.grid_y), @intCast(prepared.geometry.grid_x), @as(i64, cfg.vision_patch_size) * cfg.vision_patch_size * 3 };
    media.tensors[media.count] = try Tensor.initFloat32Owned(scratch, decoder.image_names[index], &shape, prepared.patch_rows);
    prepared.patch_rows = &.{};
    media.permits[media.count] = patch_permit;
    media.count += 1;
}

test "Decider CUDA training files and inline requests produce identical BF16 patch tensors" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const io = std.testing.io;
    const cfg = try @import("../models/gpt.zig").parseConfig(a, @embedFile("../models/testdata/lightonocr3/config-4b.json"));
    // A 64 x 48 RGB PNG meets the minimum patch geometry.
    const encoded = "iVBORw0KGgoAAAANSUhEUgAAAEAAAAAwCAIAAAAuKetIAAAAZElEQVR4nO3PUQkAIBTAwJfDfvbHBobw4xAGC3Cbtc/XDRc0oAUNaEEDWtCAFjSgBQ1oQQNa0IAWNKAFDWhBA1rQgBY0oAUNaEEDWtCAFjSgBQ1oQQNa0IAWNKAFDWhBA1rw2AVaakEAVY6rUQAAAABJRU5ErkJggg==";
    var bytes: [try std.base64.standard.Decoder.calcSizeForSlice(encoded)]u8 = undefined;
    try std.base64.standard.Decoder.decode(&bytes, encoded);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "test.png", .data = &bytes });
    const absolute = try tmp.dir.realPathFileAlloc(io, "test.png", a);
    defer a.free(absolute);
    const split = try std.fs.path.join(a, &.{ std.fs.path.dirname(absolute).?, "split.jsonl" });
    defer a.free(split);
    const Probe = struct {
        fn backend(_: *anyopaque) @import("../backends/backends.zig").BackendType {
            return .cuda;
        }
    };
    var dummy: u8 = 0;
    // Image preparation only queries backend identity and acquires host permits.
    const session = sessions.Session{ .ptr = &dummy, .vtable = &.{ .run = undefined, .inputInfo = undefined, .outputInfo = undefined, .backend = Probe.backend, .close = undefined } };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var local = try prepareFiles(arena.allocator(), a, io, session, cfg, split, &.{ "test.png", absolute });
    defer local.deinit();
    const inline_image = .{ .encoded = @as([]const u8, encoded), .mime = @as([]const u8, "image/png") };
    const inline_images = [_]@TypeOf(inline_image){ inline_image, inline_image };
    const item = .{ .images = &inline_images };
    const items = [_]@TypeOf(item){item};
    var remote = try prepare(arena.allocator(), a, session, cfg, &items, null, null);
    defer remote.deinit();
    try std.testing.expectError(error.InferenceDecodedPixelsExceeded, prepare(arena.allocator(), a, session, cfg, &items, 64 * 48, null));
    try std.testing.expectEqual(@as(usize, 2), local.count);
    for (local.tensors, remote.tensors) |l, r| {
        try std.testing.expectEqualStrings(l.name, r.name);
        try std.testing.expectEqualSlices(i64, l.shape, r.shape);
        try std.testing.expectEqualSlices(f32, l.asFloat32(), r.asFloat32());
    }
}
