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
const Config = @import("../models/gpt.zig").Config;

pub const Media = struct {
    rows: []const []const Tensor = &.{},
    tensors: []Tensor = &.{},
    permits: []sessions.RunPermit = &.{},
    count: usize = 0,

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
    const rows = try a.alloc([]const Tensor, items.len);
    var media = Media{ .rows = rows, .tensors = try a.alloc(Tensor, count), .permits = try a.alloc(sessions.RunPermit, count) };
    errdefer media.deinit();
    var pixels: u64 = 0;
    const image_control = if (control) |*active| active.imageWorkControl() else @import("antfly_image").work_control.Control{};
    for (items, states, rows) |item, *state, *row| {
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
            const inspected = try projector.PromptImages.inspect(&.{bytes}, decoder.image_limits);
            try @import("image.zig").validateEncodedMimeEssence(image.mime, bytes);
            pixels = try std.math.add(u64, pixels, try inspected.dimensions[0].pixels());
            if (max_decoded_pixels) |limit| if (pixels > limit) return error.InferenceDecodedPixelsExceeded;
            const estimate = try inspected.estimate(cfg, .cuda);
            const factor: usize = @as(usize, cfg.vision_patch_size) * cfg.vision_spatial_merge_size;
            const patch_bytes = estimate.visual_tokens * factor * factor * 3 * @sizeOf(f32);
            var work_permit = try session.admitHostPreprocess(estimate.host_scratch_bytes - patch_bytes);
            defer work_permit.deinit();
            var patch_permit = try session.admitHostPreprocess(patch_bytes);
            errdefer patch_permit.deinit();
            var prepared = try projector.prepareProjectedImageResident(scratch, cfg, bytes, decoder.image_limits, image_control);
            defer prepared.deinit();
            if (prepared.geometry.tokenCount() != estimate.visual_tokens or prepared.patch_rows.len != patch_bytes / @sizeOf(f32)) return error.InvalidPreparedImage;
            publishPixels(prepared.patch_rows);
            try prefix.appendSlice(scratch, "<|vision_start|>");
            for (0..estimate.visual_tokens) |_| try prefix.appendSlice(scratch, "<|image_pad|>");
            try prefix.appendSlice(scratch, "<|vision_end|>");
            const shape = [_]i64{ @intCast(prepared.geometry.grid_y), @intCast(prepared.geometry.grid_x), @as(i64, cfg.vision_patch_size) * cfg.vision_patch_size * 3 };
            media.tensors[media.count] = try Tensor.initFloat32Owned(scratch, decoder.image_names[i], &shape, prepared.patch_rows);
            prepared.patch_rows = &.{};
            media.permits[media.count] = patch_permit;
            media.count += 1;
        }
        row.* = media.tensors[first..media.count];
        if (row.*.len > 0) state.* = try std.fmt.allocPrint(a, "{s}\n{s}", .{ prefix.items, item.input });
    }
    return media;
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
