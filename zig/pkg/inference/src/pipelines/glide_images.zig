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

//! GLiDE still images use the publisher's 64–1024 visual-token budget.
const std = @import("std");
const decoder = @import("../architectures/glide_decoder.zig");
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
pub fn prepare(a: std.mem.Allocator, scratch: std.mem.Allocator, session: sessions.Session, config: ?Config, items: anytype, states: [][]const u8, max_decoded_pixels: ?u64, control: ?Control) !Media {
    var count: usize = 0;
    for (items) |item| count += item.images.len;
    if (count == 0) return .{};
    const cfg = config orelse return error.UnsupportedGlideImages;
    if (session.backend() != .cuda or !cfg.hasQwen35VisionArchitectureContract()) return error.UnsupportedGlideImages;
    var media = try Media.init(a, items.len, count);
    errdefer media.deinit();
    var pixels: u64 = 0;
    const image_control = if (control) |*active| active.imageWorkControl() else @import("antfly_image").work_control.Control{};
    for (items, states, media.rows) |item, *state, *row| {
        const first = media.count;
        if (item.images.len > decoder.image_names.len) return error.ImageLimitExceeded;
        var prefix: std.ArrayList(u8) = .empty;
        defer prefix.deinit(scratch);
        for (item.images, 0..) |image, i| {
            const encoded = image.encoded;
            try image_control.check();
            const size = try std.base64.standard.Decoder.calcSizeForSlice(encoded);
            var encoded_permit = try session.admitHostPreprocess(size);
            defer encoded_permit.deinit();
            const bytes = try scratch.alloc(u8, size);
            defer scratch.free(bytes);
            std.base64.standard.Decoder.decode(bytes, encoded) catch return error.ImageDecodeFailed;
            try appendImage(&media, scratch, session, cfg, i, bytes, image.mime, &prefix, &pixels, max_decoded_pixels, image_control);
        }
        row.* = media.tensors[first..media.count];
        if (row.*.len > 0 and !std.mem.eql(u8, cfg.weight_prefix, "language_model"))
            state.* = try std.fmt.allocPrint(a, "{s}\n{s}", .{ prefix.items, item.input });
    }
    return media;
}

/// Training paths resolve against the JSONL split and feed the same patch
/// pipeline as inline requests. Decode one source at a time for large rows.
pub fn prepareFiles(a: std.mem.Allocator, scratch: std.mem.Allocator, io: std.Io, session: sessions.Session, config: ?Config, file: []const u8, paths: []const []const u8, state: ?*[]const u8) !Media {
    if (paths.len == 0) return .{};
    if (paths.len > decoder.image_names.len) return error.ImageLimitExceeded;
    const cfg = config orelse return error.UnsupportedGlideImages;
    if (session.backend() != .cuda or !cfg.hasQwen35VisionArchitectureContract()) return error.UnsupportedGlideImages;
    var media = try Media.init(a, 1, paths.len);
    errdefer media.deinit();
    var prefix: std.ArrayList(u8) = .empty;
    defer prefix.deinit(scratch);
    var pixels: u64 = 0;
    const root = std.fs.path.dirname(file) orelse ".";
    for (paths, 0..) |path, i| {
        if (path.len == 0) return error.InvalidGlideTrainingExample;
        const resolved = if (std.fs.path.isAbsolute(path)) path else try std.fs.path.join(a, &.{ root, path });
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, resolved, scratch, .limited(decoder.image_limits.max_encoded_image_bytes));
        defer scratch.free(bytes);
        try appendImage(&media, scratch, session, cfg, i, bytes, null, if (state != null) &prefix else null, &pixels, null, .{});
    }
    media.rows[0] = media.tensors;
    if (state) |text| text.* = try std.fmt.allocPrint(a, "{s}\n{s}", .{ prefix.items, text.* });
    return media;
}

fn appendImage(media: *Media, scratch: std.mem.Allocator, session: sessions.Session, cfg: Config, index: usize, bytes: []const u8, mime: ?[]const u8, prefix: ?*std.ArrayList(u8), pixels: *u64, max_decoded_pixels: ?u64, image_control: ImageControl) !void {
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
    if (std.mem.eql(u8, cfg.weight_prefix, "language_model")) {
        for (prepared.patch_rows) |*pixel| pixel.* = @import("antfly_tile").fexpr.roundBf16Value(pixel.*);
    } else {
        publishPixels(prepared.patch_rows);
    }
    if (prefix) |out| {
        try out.appendSlice(scratch, "<|vision_start|>");
        for (0..estimate.visual_tokens) |_| try out.appendSlice(scratch, "<|image_pad|>");
        try out.appendSlice(scratch, "<|vision_end|>");
    }
    const shape = [_]i64{ @intCast(prepared.geometry.grid_y), @intCast(prepared.geometry.grid_x), @as(i64, cfg.vision_patch_size) * cfg.vision_patch_size * 3 };
    media.tensors[media.count] = try Tensor.initFloat32Owned(scratch, decoder.image_names[index], &shape, prepared.patch_rows);
    prepared.patch_rows = &.{};
    media.permits[media.count] = patch_permit;
    media.count += 1;
}

/// The publisher casts normalized pixels to F16 before the convolution.
fn publishPixels(patches: []f32) void {
    for (patches) |*pixel| pixel.* = @as(f16, @floatCast(pixel.*));
}

test "GLiDE CUDA vision preprocessing reproduces publisher spatial patches on a non-square image" {
    const a = std.testing.allocator;
    const cfg = try @import("../models/gpt.zig").parseConfig(a, @embedFile("../models/testdata/lightonocr3/config-4b.json"));
    const encoded = "iVBORw0KGgoAAAANSUhEUgAAAAMAAAACCAIAAAASFvFNAAAAHUlEQVR4nGPgFv95Uu145DEVhokG/sqb7v6tZwYAUIsIVmAmyrIAAAAASUVORK5CYII=";
    var bytes: [try std.base64.standard.Decoder.calcSizeForSlice(encoded)]u8 = undefined;
    try std.base64.standard.Decoder.decode(&bytes, encoded);
    try @import("image.zig").validateEncodedMimeEssence("image/png", &bytes);
    try std.testing.expectError(error.InvalidInferenceMedia, @import("image.zig").validateEncodedMimeEssence("image/jpeg", &bytes));
    var prepared = try projector.prepareProjectedImageResident(a, cfg, &bytes, decoder.image_limits, .{});
    defer prepared.deinit();
    try std.testing.expectEqual(20, prepared.geometry.grid_x);
    try std.testing.expectEqual(14, prepared.geometry.grid_y);
    publishPixels(prepared.patch_rows);
    // fastino/GLiDE-27B@061c7d4, glide.images.image_inputs(img).
    // SHA-256 of contiguous little-endian F16 rows [:, :, 0, :, :] after
    // reshaping to [patches, channels, temporal, patch_height, patch_width].
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    for (prepared.patch_rows) |pixel| {
        var bits: [2]u8 = undefined;
        std.mem.writeInt(u16, &bits, @bitCast(@as(f16, @floatCast(pixel))), .little);
        hash.update(&bits);
    }
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    try std.testing.expectEqualStrings("97d4ee69f7fc3cc811a5f9eb25afd3b752e0b6c521165231c669489080ce56c3", &std.fmt.bytesToHex(digest, .lower));
}

test "GLiDE CUDA training files and inline requests produce identical prompt and patch tensors" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const cfg = try @import("../models/gpt.zig").parseConfig(a, @embedFile("../models/testdata/lightonocr3/config-4b.json"));
    const encoded = "iVBORw0KGgoAAAANSUhEUgAAAAMAAAACCAIAAAASFvFNAAAAHUlEQVR4nGPgFv95Uu145DEVhokG/sqb7v6tZwYAUIsIVmAmyrIAAAAASUVORK5CYII=";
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
    var state: []const u8 = "Compare.";
    var local = try prepareFiles(arena.allocator(), a, io, session, cfg, split, &.{ "test.png", absolute }, &state);
    defer local.deinit();
    var inputs = [_][]const u8{"Compare."};
    const inline_image = .{ .encoded = @as([]const u8, encoded), .mime = @as([]const u8, "image/png") };
    const inline_images = [_]@TypeOf(inline_image){ inline_image, inline_image };
    const item = .{ .input = inputs[0], .images = &inline_images };
    const items = [_]@TypeOf(item){item};
    var remote = try prepare(arena.allocator(), a, session, cfg, &items, &inputs, null, null);
    defer remote.deinit();
    try std.testing.expectEqualStrings(inputs[0], state);
    try std.testing.expectEqual(@as(usize, 2), local.count);
    for (local.tensors, remote.tensors) |l, r| {
        try std.testing.expectEqualStrings(l.name, r.name);
        try std.testing.expectEqualSlices(i64, l.shape, r.shape);
        try std.testing.expectEqualSlices(f32, l.asFloat32(), r.asFloat32());
    }
}
