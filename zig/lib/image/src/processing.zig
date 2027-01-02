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

const std = @import("std");
pub const work_control = @import("image_work_control");
pub const ruled_grid = @import("ruled_grid.zig");

pub const Resample = @import("image_values").Resample;
pub const PixelFormat = @import("image_values").PixelFormat;
pub const ImageU8 = @import("image_values").ImageU8;

/// Execution semantics are independent of checkpoint bytes. Every model
/// accepting image/video input includes this recipe in its resolution revision.
pub const execution_recipe = "antfly-image-processing-sampling-boundaries-v1";

pub fn executionRevision(artifacts: [32]u8) [32]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(execution_recipe);
    hash.update(&.{0});
    hash.update(&artifacts);
    return hash.finalResult();
}

/// Convert a decoded RGB/RGBA image into normalized CHW f32 layout.
pub fn preprocessDecoded(
    allocator: std.mem.Allocator,
    img: ImageU8,
    target_size: u32,
    mean: [3]f32,
    std_dev: [3]f32,
) ![]f32 {
    return preprocessDecodedRectWithResample(allocator, img, target_size, target_size, mean, std_dev, .bilinear);
}

/// Convert a decoded RGB/RGBA image into normalized CHW f32 layout using the requested sampler.
pub fn preprocessDecodedWithResample(
    allocator: std.mem.Allocator,
    img: ImageU8,
    target_size: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    resample: Resample,
) ![]f32 {
    return preprocessDecodedRectWithResample(allocator, img, target_size, target_size, mean, std_dev, resample);
}

/// Write normalized CHW pixels directly into caller-owned batch storage.
pub fn preprocessDecodedWithResampleInto(
    allocator: std.mem.Allocator,
    img: ImageU8,
    output: []f32,
    target_size: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    resample: Resample,
) !void {
    return preprocessDecodedRectScaledWithResampleInto(
        allocator,
        img,
        output,
        target_size,
        target_size,
        mean,
        std_dev,
        1.0 / 255.0,
        resample,
    );
}

/// Convert a decoded RGB/RGBA image into normalized CHW f32 layout with explicit width and height.
pub fn preprocessDecodedRect(
    allocator: std.mem.Allocator,
    img: ImageU8,
    target_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
) ![]f32 {
    return preprocessDecodedRectWithResample(allocator, img, target_width, target_height, mean, std_dev, .bilinear);
}

/// Convert a decoded RGB/RGBA image into normalized CHW f32 layout with explicit width and height using the requested sampler.
pub fn preprocessDecodedRectWithResample(
    allocator: std.mem.Allocator,
    img: ImageU8,
    target_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    resample: Resample,
) ![]f32 {
    return preprocessDecodedRectScaledWithResample(
        allocator,
        img,
        target_width,
        target_height,
        mean,
        std_dev,
        1.0 / 255.0,
        resample,
    );
}

/// Convert a decoded RGB/RGBA image into normalized CHW f32 layout with an explicit pixel rescale factor.
pub fn preprocessDecodedRectScaledWithResample(
    allocator: std.mem.Allocator,
    img: ImageU8,
    target_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    resample: Resample,
) ![]f32 {
    var cache = PillowResizeCache{};
    defer cache.deinit();
    return preprocessWithResizeCache(allocator, img, target_width, target_height, mean, std_dev, rescale_factor, resample, &cache);
}

/// Reuse the two filter axes and horizontal scanlines across a sequence of images.
pub fn preprocessWithResizeCache(
    allocator: std.mem.Allocator,
    img: ImageU8,
    target_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    resample: Resample,
    cache: *PillowResizeCache,
) ![]f32 {
    try img.validate();

    const tw: usize = target_width;
    const th: usize = target_height;
    if (tw == 0 or th == 0) return error.InvalidImageDimensions;
    const target_pixels = std.math.mul(usize, tw, th) catch return error.InvalidImageDimensions;
    const result_len = std.math.mul(usize, 3, target_pixels) catch return error.InvalidImageDimensions;
    const result = try allocator.alloc(f32, result_len);
    errdefer allocator.free(result);

    try preprocessRectInto(allocator, img, result, target_width, target_height, mean, std_dev, rescale_factor, resample, cache);
    return result;
}

pub fn preprocessDecodedRectScaledWithResampleInto(
    allocator: std.mem.Allocator,
    img: ImageU8,
    result: []f32,
    target_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    resample: Resample,
) !void {
    var cache = PillowResizeCache{};
    defer cache.deinit();
    return preprocessRectInto(allocator, img, result, target_width, target_height, mean, std_dev, rescale_factor, resample, &cache);
}

fn preprocessRectInto(
    allocator: std.mem.Allocator,
    img: ImageU8,
    result: []f32,
    target_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    resample: Resample,
    cache: *PillowResizeCache,
) !void {
    try img.validate();
    var resolved_img = img;
    resolved_img.row_stride_bytes = try img.rowStride();

    const tw: usize = target_width;
    const th: usize = target_height;
    const output_len = std.math.mul(usize, 3, std.math.mul(usize, tw, th) catch return error.InvalidImageBuffer) catch
        return error.InvalidImageBuffer;
    if (result.len != output_len) return error.InvalidImageBuffer;

    if (try solidRgb(resolved_img)) |rgb| {
        fillSolidChw(result, tw, th, rgb, mean, std_dev, rescale_factor);
        return;
    }

    const src_w: f32 = @floatFromInt(resolved_img.width);
    const src_h: f32 = @floatFromInt(resolved_img.height);
    const scale_x = src_w / @as(f32, @floatFromInt(tw));
    const scale_y = src_h / @as(f32, @floatFromInt(th));

    if (resample == .bilinear) {
        try preprocessDecodedRectBilinearInterleaved(resolved_img, result, tw, th, mean, std_dev, rescale_factor, scale_x, scale_y);
        return;
    }

    if (resample == .pillow_bicubic or resample == .torchvision_bicubic or resample == .pillow_bilinear) {
        try preprocessDecodedRectPillowBicubic(
            allocator,
            resolved_img,
            result,
            tw,
            th,
            mean,
            std_dev,
            rescale_factor,
            resample,
            cache,
        );
        return;
    }

    for (0..th) |y| {
        try @import("image_work_control").check();
        for (0..tw) |x| {
            for (0..3) |ch| {
                const val = sampleResized(resolved_img, x, y, ch, scale_x, scale_y, resample, tw, th);
                result[ch * th * tw + y * tw + x] = normalizeSample(val, mean[ch], std_dev[ch], rescale_factor);
            }
        }
    }
}

pub fn computeAspectFitWidth(src_width: u32, src_height: u32, target_height: u32, max_width: u32) u32 {
    if (src_width == 0 or src_height == 0 or target_height == 0 or max_width == 0) return 1;

    const scaled = @max(
        @as(u32, @intCast(@divFloor(
            @as(u64, src_width) * @as(u64, target_height) + @as(u64, src_height) - 1,
            @as(u64, src_height),
        ))),
        1,
    );
    return @min(scaled, max_width);
}

/// Convert a decoded RGB/RGBA image into normalized CHW f32 layout while preserving aspect ratio.
/// The resized content is left-aligned and the remaining columns are padded with the provided RGB value.
pub fn preprocessDecodedRectKeepAspectPadRightWithResample(
    allocator: std.mem.Allocator,
    img: ImageU8,
    max_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    resample: Resample,
    pad_rgb: [3]f32,
) ![]f32 {
    return preprocessDecodedRectKeepAspectPadRightScaledWithResample(
        allocator,
        img,
        max_width,
        target_height,
        mean,
        std_dev,
        1.0 / 255.0,
        resample,
        pad_rgb,
    );
}

/// Convert a decoded RGB/RGBA image into normalized CHW f32 layout while preserving aspect ratio and using an explicit pixel rescale factor.
pub fn preprocessDecodedRectKeepAspectPadRightScaledWithResample(
    allocator: std.mem.Allocator,
    img: ImageU8,
    max_width: u32,
    target_height: u32,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    resample: Resample,
    pad_rgb: [3]f32,
) ![]f32 {
    try img.validate();
    var resolved_img = img;
    resolved_img.row_stride_bytes = try img.rowStride();

    const tw: usize = max_width;
    const th: usize = target_height;
    const result = try allocator.alloc(f32, 3 * tw * th);
    errdefer allocator.free(result);

    const content_width = computeAspectFitWidth(resolved_img.width, resolved_img.height, target_height, max_width);
    const cw: usize = content_width;

    for (0..3) |ch| {
        const pad_val = normalizeSample(pad_rgb[ch], mean[ch], std_dev[ch], rescale_factor);
        @memset(result[ch * th * tw .. (ch + 1) * th * tw], pad_val);
    }

    const src_w: f32 = @floatFromInt(resolved_img.width);
    const src_h: f32 = @floatFromInt(resolved_img.height);
    const scale_x = src_w / @as(f32, @floatFromInt(cw));
    const scale_y = src_h / @as(f32, @floatFromInt(th));

    if (resample == .bilinear) {
        try preprocessDecodedRectKeepAspectPadRightBilinearSimd(resolved_img, result, cw, tw, th, mean, std_dev, rescale_factor, scale_x, scale_y);
        return result;
    }

    for (0..th) |y| {
        try @import("image_work_control").check();
        for (0..cw) |x| {
            for (0..3) |ch| {
                // Sampling covers the resized content; tw is only the padded
                // destination stride and must not change source coordinates.
                const val = sampleResized(resolved_img, x, y, ch, scale_x, scale_y, resample, cw, th);
                result[ch * th * tw + y * tw + x] = normalizeSample(val, mean[ch], std_dev[ch], rescale_factor);
            }
        }
    }

    return result;
}

fn preprocessDecodedRectKeepAspectPadRightBilinearSimd(
    img: ImageU8,
    result: []f32,
    content_width: usize,
    tw: usize,
    th: usize,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    scale_x: f32,
    scale_y: f32,
) !void {
    const lanes = 4;
    const VecF = @Vector(lanes, f32);
    const rescale_v: VecF = @splat(rescale_factor);

    for (0..3) |ch| {
        const mean_v: VecF = @splat(mean[ch]);
        const std_v: VecF = @splat(std_dev[ch]);
        const plane = result[ch * th * tw .. (ch + 1) * th * tw];

        for (0..th) |y| {
            try @import("image_work_control").check();
            const row_offset = y * tw;
            var x: usize = 0;
            while (x + lanes <= content_width) : (x += lanes) {
                const samples = sampleBilinear4(img, x, y, ch, scale_x, scale_y);
                const normalized = (samples * rescale_v - mean_v) / std_v;
                const out: [lanes]f32 = @bitCast(normalized);
                @memcpy(plane[row_offset + x .. row_offset + x + lanes], out[0..]);
            }
            while (x < content_width) : (x += 1) {
                const val = sampleBilinear(img, x, y, ch, scale_x, scale_y);
                plane[row_offset + x] = normalizeSample(val, mean[ch], std_dev[ch], rescale_factor);
            }
        }
    }
}

fn preprocessDecodedRectBilinearSimd(
    img: ImageU8,
    result: []f32,
    tw: usize,
    th: usize,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    scale_x: f32,
    scale_y: f32,
) void {
    const lanes = 4;
    const VecF = @Vector(lanes, f32);
    const one: VecF = @splat(1.0);
    const rescale_v: VecF = @splat(rescale_factor);

    for (0..3) |ch| {
        const mean_v: VecF = @splat(mean[ch]);
        const std_v: VecF = @splat(std_dev[ch]);
        const plane = result[ch * th * tw .. (ch + 1) * th * tw];

        for (0..th) |y| {
            try @import("image_work_control").check();
            const row_offset = y * tw;
            var x: usize = 0;
            while (x + lanes <= tw) : (x += lanes) {
                const samples = sampleBilinear4(img, x, y, ch, scale_x, scale_y);
                const normalized = (samples * rescale_v - mean_v) / std_v;
                const out: [lanes]f32 = @bitCast(normalized);
                @memcpy(plane[row_offset + x .. row_offset + x + lanes], out[0..]);
            }
            while (x < tw) : (x += 1) {
                const val = sampleBilinear(img, x, y, ch, scale_x, scale_y);
                plane[row_offset + x] = normalizeSample(val, mean[ch], std_dev[ch], rescale_factor);
            }
        }
    }

    _ = one;
}

fn preprocessDecodedRectBilinearInterleaved(
    img: ImageU8,
    result: []f32,
    tw: usize,
    th: usize,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    scale_x: f32,
    scale_y: f32,
) !void {
    const channels = img.channels();
    const plane_size = tw * th;
    const norm_scale = [3]f32{
        rescale_factor / std_dev[0],
        rescale_factor / std_dev[1],
        rescale_factor / std_dev[2],
    };
    const norm_bias = [3]f32{
        -mean[0] / std_dev[0],
        -mean[1] / std_dev[1],
        -mean[2] / std_dev[2],
    };

    for (0..th) |y| {
        try @import("image_work_control").check();
        const src_y = std.math.clamp((@as(f32, @floatFromInt(y)) + 0.5) * scale_y - 0.5, 0, @as(f32, @floatFromInt(img.height - 1)));
        const y0 = clampIndex(@intFromFloat(@floor(src_y)), img.height);
        const y1 = clampIndex(@as(i32, @intCast(y0)) + 1, img.height);
        const fy = src_y - @as(f32, @floatFromInt(y0));
        const wy0 = 1.0 - fy;
        std.debug.assert(img.row_stride_bytes > 0);
        const row0 = @as(usize, y0) * img.row_stride_bytes;
        const row1 = @as(usize, y1) * img.row_stride_bytes;
        const dst_row = y * tw;

        for (0..tw) |x| {
            const src_x = std.math.clamp((@as(f32, @floatFromInt(x)) + 0.5) * scale_x - 0.5, 0, @as(f32, @floatFromInt(img.width - 1)));
            const x0 = clampIndex(@intFromFloat(@floor(src_x)), img.width);
            const x1 = clampIndex(@as(i32, @intCast(x0)) + 1, img.width);
            const fx = src_x - @as(f32, @floatFromInt(x0));
            const wx0 = 1.0 - fx;

            const idx00 = row0 + @as(usize, x0) * channels;
            const idx10 = row0 + @as(usize, x1) * channels;
            const idx01 = row1 + @as(usize, x0) * channels;
            const idx11 = row1 + @as(usize, x1) * channels;
            const dst_idx = dst_row + x;

            inline for (0..3) |ch| {
                const p00: f32 = @floatFromInt(img.data[idx00 + ch]);
                const p10: f32 = @floatFromInt(img.data[idx10 + ch]);
                const p01: f32 = @floatFromInt(img.data[idx01 + ch]);
                const p11: f32 = @floatFromInt(img.data[idx11 + ch]);
                const top = p00 * wx0 + p10 * fx;
                const bot = p01 * wx0 + p11 * fx;
                result[ch * plane_size + dst_idx] = (top * wy0 + bot * fy) * norm_scale[ch] + norm_bias[ch];
            }
        }
    }
}

fn solidRgb(img: ImageU8) !?[3]u8 {
    const channels = img.channels();
    img.validate() catch return null;
    const stride = img.row_stride_bytes;
    if (stride == 0) return null;

    const rgb = [3]u8{ img.data[0], img.data[1], img.data[2] };
    for (0..@as(usize, img.height)) |y| {
        try @import("image_work_control").check();
        for (0..@as(usize, img.width)) |x| {
            if (x == 0 and y == 0) continue;
            const idx = y * stride + x * channels;
            if (img.data[idx] != rgb[0] or img.data[idx + 1] != rgb[1] or img.data[idx + 2] != rgb[2]) return null;
        }
    }
    return rgb;
}

fn fillSolidChw(
    result: []f32,
    tw: usize,
    th: usize,
    rgb: [3]u8,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
) void {
    const plane_size = tw * th;
    for (0..3) |ch| {
        const value = normalizeSample(@floatFromInt(rgb[ch]), mean[ch], std_dev[ch], rescale_factor);
        @memset(result[ch * plane_size .. (ch + 1) * plane_size], value);
    }
}

fn sampleBilinear4(
    img: ImageU8,
    dst_x: usize,
    dst_y: usize,
    ch: usize,
    scale_x: f32,
    scale_y: f32,
) @Vector(4, f32) {
    const lanes = 4;
    const VecF = @Vector(lanes, f32);
    const VecI = @Vector(lanes, i32);

    const base_x: f32 = @floatFromInt(dst_x);
    const dst_xs = VecF{ base_x, base_x + 1.0, base_x + 2.0, base_x + 3.0 };
    const half: VecF = @splat(0.5);
    const src_x = @min(@max((dst_xs + half) * @as(VecF, @splat(scale_x)) - half, @as(VecF, @splat(0))), @as(VecF, @splat(@floatFromInt(img.width - 1))));

    const src_y = std.math.clamp((@as(f32, @floatFromInt(dst_y)) + 0.5) * scale_y - 0.5, 0, @as(f32, @floatFromInt(img.height - 1)));
    const y0 = clampIndex(@intFromFloat(@floor(src_y)), img.height);
    const y1 = clampIndex(@as(i32, @intCast(y0)) + 1, img.height);
    const fy: VecF = @splat(src_y - @as(f32, @floatFromInt(y0)));

    const x0_unclamped: VecI = @intFromFloat(@floor(src_x));
    const x0 = clampIndexVec(x0_unclamped, img.width);
    const x1 = clampIndexVec(x0 + @as(VecI, @splat(1)), img.width);
    const fx = src_x - @as(VecF, @floatFromInt(x0));

    var p00_arr: [lanes]f32 = undefined;
    var p10_arr: [lanes]f32 = undefined;
    var p01_arr: [lanes]f32 = undefined;
    var p11_arr: [lanes]f32 = undefined;
    const x0_arr: [lanes]i32 = @bitCast(x0);
    const x1_arr: [lanes]i32 = @bitCast(x1);

    inline for (0..lanes) |lane| {
        p00_arr[lane] = pixelAt(img, @intCast(x0_arr[lane]), y0, ch);
        p10_arr[lane] = pixelAt(img, @intCast(x1_arr[lane]), y0, ch);
        p01_arr[lane] = pixelAt(img, @intCast(x0_arr[lane]), y1, ch);
        p11_arr[lane] = pixelAt(img, @intCast(x1_arr[lane]), y1, ch);
    }

    const p00: VecF = @bitCast(p00_arr);
    const p10: VecF = @bitCast(p10_arr);
    const p01: VecF = @bitCast(p01_arr);
    const p11: VecF = @bitCast(p11_arr);
    const one: VecF = @splat(1.0);

    const top = p00 * (one - fx) + p10 * fx;
    const bot = p01 * (one - fx) + p11 * fx;
    return top * (one - fy) + bot * fy;
}

fn clampIndexVec(idx: @Vector(4, i32), dim: u32) @Vector(4, i32) {
    const zero: @Vector(4, i32) = @splat(0);
    const max_idx: @Vector(4, i32) = @splat(@as(i32, @intCast(dim - 1)));
    return @min(@max(idx, zero), max_idx);
}

fn pixelAt(img: ImageU8, x: u32, y: u32, ch: usize) f32 {
    std.debug.assert(img.row_stride_bytes > 0);
    const idx = @as(usize, y) * img.row_stride_bytes +
        @as(usize, x) * img.channels() + ch;
    return @floatFromInt(img.data[idx]);
}

fn nearestIndex(target: usize, source_size: u32, target_size: usize) u32 {
    // Pixel-center mapping, computed exactly rather than via f32 scale.
    // The product plus half a source pixel fits u64 for u32 dimensions.
    return @intCast(@min((@as(u64, target) * source_size + source_size / 2) / target_size, source_size - 1));
}

fn sampleResized(
    img: ImageU8,
    dst_x: usize,
    dst_y: usize,
    ch: usize,
    scale_x: f32,
    scale_y: f32,
    resample: Resample,
    target_width: usize,
    target_height: usize,
) f32 {
    return switch (resample) {
        .nearest => pixelAt(img, nearestIndex(dst_x, img.width, target_width), nearestIndex(dst_y, img.height, target_height), ch),
        .bicubic => sampleBicubic(img, dst_x, dst_y, ch, scale_x, scale_y),
        else => sampleBilinear(img, dst_x, dst_y, ch, scale_x, scale_y),
    };
}

fn sampleBilinear(
    img: ImageU8,
    dst_x: usize,
    dst_y: usize,
    ch: usize,
    scale_x: f32,
    scale_y: f32,
) f32 {
    const src_x = std.math.clamp((@as(f32, @floatFromInt(dst_x)) + 0.5) * scale_x - 0.5, 0, @as(f32, @floatFromInt(img.width - 1)));
    const src_y = std.math.clamp((@as(f32, @floatFromInt(dst_y)) + 0.5) * scale_y - 0.5, 0, @as(f32, @floatFromInt(img.height - 1)));
    const x0 = clampIndex(@intFromFloat(@floor(src_x)), img.width);
    const y0 = clampIndex(@intFromFloat(@floor(src_y)), img.height);
    const x1 = clampIndex(@as(i32, @intCast(x0)) + 1, img.width);
    const y1 = clampIndex(@as(i32, @intCast(y0)) + 1, img.height);
    const fx = src_x - @as(f32, @floatFromInt(x0));
    const fy = src_y - @as(f32, @floatFromInt(y0));

    const p00 = pixelAt(img, x0, y0, ch);
    const p10 = pixelAt(img, x1, y0, ch);
    const p01 = pixelAt(img, x0, y1, ch);
    const p11 = pixelAt(img, x1, y1, ch);

    const top = p00 * (1.0 - fx) + p10 * fx;
    const bot = p01 * (1.0 - fx) + p11 * fx;
    return top * (1.0 - fy) + bot * fy;
}

fn sampleBicubic(
    img: ImageU8,
    dst_x: usize,
    dst_y: usize,
    ch: usize,
    scale_x: f32,
    scale_y: f32,
) f32 {
    const src_x = (@as(f32, @floatFromInt(dst_x)) + 0.5) * scale_x - 0.5;
    const src_y = (@as(f32, @floatFromInt(dst_y)) + 0.5) * scale_y - 0.5;
    const base_x: i32 = @intFromFloat(@floor(src_x));
    const base_y: i32 = @intFromFloat(@floor(src_y));
    var accum: f32 = 0.0;
    for (0..4) |ky| {
        const sy = clampIndex(base_y + @as(i32, @intCast(ky)) - 1, img.height);
        const wy = cubicWeight(src_y - @as(f32, @floatFromInt(base_y + @as(i32, @intCast(ky)) - 1)));
        for (0..4) |kx| {
            const sx = clampIndex(base_x + @as(i32, @intCast(kx)) - 1, img.width);
            const wx = cubicWeight(src_x - @as(f32, @floatFromInt(base_x + @as(i32, @intCast(kx)) - 1)));
            accum += pixelAt(img, sx, sy, ch) * wx * wy;
        }
    }
    return std.math.clamp(accum, 0.0, 255.0);
}

pub const BicubicAxis = struct {
    allocator: std.mem.Allocator,
    starts: []usize,
    offsets: []usize,
    weights: []i32,
    precision_bits: u6,

    pub fn deinit(self: *@This()) void {
        self.allocator.free(self.starts);
        self.allocator.free(self.offsets);
        self.allocator.free(self.weights);
    }
};

/// Retained coefficient planes and construction-only f64 storage for the
/// shared Pillow/Torchvision coefficient builder.
pub const PillowBicubicAxisPlan = struct {
    source_size: usize,
    target_size: usize,
    taps: usize,
    retained_bytes: usize,
    temporary_bytes: usize,
};

/// Compatibility planning bound covering both publication precisions. Callers
/// with a resolved precision use planPillowBicubicAxisForPrecision instead.
pub fn planPillowBicubicAxis(source_size: usize, target_size: usize) !PillowBicubicAxisPlan {
    return planPillowBicubicAxisForPrecision(source_size, target_size, true);
}

/// Exact cold allocation payload for the same geometry and temporary layout
/// selected by buildPillowBicubicAxis. Pillow reuses one coefficient row;
/// Torchvision needs the whole axis before choosing a publication precision.
pub fn planPillowBicubicAxisForPrecision(source_size: usize, target_size: usize, torchvision: bool) !PillowBicubicAxisPlan {
    const geometry = try PillowAxisGeometry.init(source_size, target_size, if (torchvision) .torchvision_bicubic else .pillow_bicubic);
    const layout = try geometry.layout();
    const indices = try std.math.add(usize, target_size, try std.math.add(usize, target_size, 1));
    return .{
        .source_size = source_size,
        .target_size = target_size,
        .taps = layout.count,
        .retained_bytes = try std.math.add(usize, try std.math.mul(usize, indices, @sizeOf(usize)), try std.math.mul(usize, layout.count, @sizeOf(i32))),
        .temporary_bytes = try std.math.mul(usize, if (torchvision) layout.count else layout.max_taps, @sizeOf(f64)),
    };
}

/// Build Pillow-compatible antialiased bicubic coefficients. Downsampling
/// widens the cubic support by the reduction factor and renormalizes the
/// surviving in-bounds taps instead of clamping out-of-bounds samples.
pub fn buildPillowBicubicAxis(allocator: std.mem.Allocator, source_size: usize, target_size: usize, torchvision: bool) !BicubicAxis {
    return buildPillowAxis(allocator, source_size, target_size, if (torchvision) .torchvision_bicubic else .pillow_bicubic);
}

const PillowAxisGeometry = struct {
    source_size: usize,
    target_size: usize,
    scale: f64,
    filter_scale: f64,
    support: f64,

    fn init(source_size: usize, target_size: usize, resample: Resample) !@This() {
        if (source_size == 0 or target_size == 0 or source_size > std.math.maxInt(u32) or target_size > std.math.maxInt(u32)) return error.InvalidImageDimensions;
        const scale = @as(f64, @floatFromInt(source_size)) / @as(f64, @floatFromInt(target_size));
        const filter_scale = @max(scale, 1.0);
        return .{ .source_size = source_size, .target_size = target_size, .scale = scale, .filter_scale = filter_scale, .support = (if (resample == .pillow_bilinear) @as(f64, 1) else 2) * filter_scale };
    }

    fn range(self: @This(), target: usize) struct { first: usize, last: usize } {
        const center = (@as(f64, @floatFromInt(target)) + 0.5) * self.scale;
        const first = @max(@as(i64, 0), @as(i64, @intFromFloat(center - self.support + 0.5)));
        const last = @min(@as(i64, @intCast(self.source_size)), @as(i64, @intFromFloat(center + self.support + 0.5)));
        return .{ .first = @intCast(first), .last = @intCast(last) };
    }

    fn layout(self: @This()) !struct { count: usize, max_taps: usize } {
        var count: usize = 0;
        var max_taps: usize = 0;
        for (0..self.target_size) |target| {
            if (target & 255 == 0) try work_control.check();
            const r = self.range(target);
            if (r.last <= r.first) return error.InvalidImageDimensions;
            const taps = r.last - r.first;
            count = try std.math.add(usize, count, taps);
            max_taps = @max(max_taps, taps);
        }
        return .{ .count = count, .max_taps = max_taps };
    }
};

fn buildPillowAxis(allocator: std.mem.Allocator, source_size: usize, target_size: usize, resample: Resample) !BicubicAxis {
    const geometry = try PillowAxisGeometry.init(source_size, target_size, resample);
    const layout = try geometry.layout();
    const torchvision = resample == .torchvision_bicubic;
    const starts = try allocator.alloc(usize, target_size);
    errdefer allocator.free(starts);
    const offsets = try allocator.alloc(usize, target_size + 1);
    errdefer allocator.free(offsets);
    const weights = try allocator.alloc(i32, layout.count);
    errdefer allocator.free(weights);
    // Pillow has fixed precision, so only a single row's f64 coefficients
    // is needed. Torchvision selects one precision for the complete axis.
    const floats = try allocator.alloc(f64, if (torchvision) layout.count else layout.max_taps);
    defer allocator.free(floats);
    var cursor: usize = 0;
    for (0..target_size) |target| {
        if (target & 63 == 0) try work_control.check();
        const r = geometry.range(target);
        const center = (@as(f64, @floatFromInt(target)) + 0.5) * geometry.scale;
        const row = floats[if (torchvision) cursor else 0..][0 .. r.last - r.first];
        starts[target] = r.first;
        offsets[target] = cursor;
        var total: f64 = 0;
        for (row, r.first..) |*weight, source| {
            const distance = (@as(f64, @floatFromInt(source)) - center + 0.5) / geometry.filter_scale;
            weight.* = if (resample == .pillow_bilinear) @max(0, 1 - @abs(distance)) else cubicWeightF64(distance);
            total += weight.*;
        }
        if (total == 0 or !std.math.isFinite(total)) return error.InvalidImageDimensions;
        for (row) |*weight| weight.* /= total;
        if (!torchvision) for (row, weights[cursor..][0..row.len]) |weight, *encoded| {
            encoded.* = quantizePillowWeight(weight, pillow_precision_bits);
        };
        cursor += row.len;
    }
    offsets[target_size] = cursor;
    var precision: u6 = pillow_precision_bits;
    if (torchvision) {
        var maximum: f64 = 0;
        for (floats) |weight| maximum = @max(maximum, weight);
        precision = 0;
        while (precision < 22) : (precision += 1) {
            const next: i64 = @intFromFloat(0.5 + maximum * @as(f64, @floatFromInt(@as(u64, 1) << (precision + 1))));
            if (next >= 1 << 15) break;
        }
        for (floats, weights) |weight, *encoded| encoded.* = quantizePillowWeight(weight, precision);
    }
    return .{ .allocator = allocator, .starts = starts, .offsets = offsets, .weights = weights, .precision_bits = precision };
}

/// Conservative peak owned by preprocessing, excluding source decoding. Uses
/// the same geometry as execution, including quantized axes and row-window
/// storage. Callers add decoder and retained-batch storage before admission.
pub fn preprocessingWorkingBytes(source_width: u32, source_height: u32, target_width: u32, target_height: u32, resample: Resample) !usize {
    if (source_width == 0 or source_height == 0 or target_width == 0 or target_height == 0) return error.InvalidImageDimensions;
    const output = try std.math.mul(usize, try std.math.mul(usize, target_width, target_height), 3 * @sizeOf(f32));
    if (resample != .pillow_bicubic and resample != .torchvision_bicubic and resample != .pillow_bilinear) return output;
    const x = try (try PillowAxisGeometry.init(source_width, target_width, resample)).layout();
    const y = try (try PillowAxisGeometry.init(source_height, target_height, resample)).layout();
    const indices = try std.math.mul(usize, try std.math.add(usize, try std.math.add(usize, target_width, target_height), 1), 2 * @sizeOf(usize));
    const weights = try std.math.mul(usize, try std.math.add(usize, x.count, y.count), @sizeOf(i32));
    const floats = try std.math.mul(usize, if (resample == .torchvision_bicubic) @max(x.count, y.count) else @max(x.max_taps, y.max_taps), @sizeOf(f64));
    const rows = try std.math.ceilPowerOfTwo(usize, y.max_taps);
    const window = try std.math.mul(usize, try std.math.mul(usize, rows, target_width), 3);
    return try std.math.add(usize, try std.math.add(usize, output, 8 * @alignOf(usize)), try std.math.add(usize, indices, try std.math.add(usize, weights, try std.math.add(usize, floats, window))));
}

const pillow_precision_bits = 22;

fn quantizePillowWeight(weight: f64, precision: u6) i32 {
    const scaled = weight * @as(f64, @floatFromInt(@as(u64, 1) << precision));
    return @intFromFloat(if (scaled < 0.0) scaled - 0.5 else scaled + 0.5);
}

fn clipPillowAccumulator(value: i64, precision_bits: u6) u8 {
    return @intCast(std.math.clamp(value >> precision_bits, 0, 255));
}

// Bound all partial sums, including negative lobes, before narrowing to SIMD.
fn pillowWeightsFitI32(weights: []const i32, precision_bits: u6) bool {
    if (precision_bits == 0 or precision_bits >= 32) return false;
    var magnitude: u64 = @as(u64, 1) << (precision_bits - 1);
    for (weights) |weight| {
        const term = @as(u64, @intCast(@abs(@as(i64, weight)))) * 255;
        magnitude = std.math.add(u64, magnitude, term) catch return false;
        if (magnitude > std.math.maxInt(i32)) return false;
    }
    return true;
}

fn pillowHorizontal(img: ImageU8, axis: BicubicAxis, horizontal: []u8, target_width: usize, comptime allow_simd: bool) !void {
    const vector_safe = pillowHorizontalVectorSafe(axis, target_width, allow_simd);
    for (0..img.height) |source_y| {
        try pillowHorizontalRow(img, axis, horizontal[source_y * target_width * 3 ..][0 .. target_width * 3], target_width, source_y, vector_safe);
    }
}

fn pillowHorizontalVectorSafe(axis: BicubicAxis, target_width: usize, allow_simd: bool) bool {
    if (!allow_simd) return false;
    for (0..target_width) |x| {
        if (!pillowWeightsFitI32(axis.weights[axis.offsets[x]..axis.offsets[x + 1]], axis.precision_bits)) return false;
    }
    return true;
}

fn pillowHorizontalRow(img: ImageU8, axis: BicubicAxis, horizontal: []u8, target_width: usize, source_y: usize, vector_safe: bool) !void {
    try @import("image_work_control").check();
    for (0..target_width) |target_x| {
        const start = axis.starts[target_x];
        const begin = axis.offsets[target_x];
        const end = axis.offsets[target_x + 1];
        if (vector_safe) {
            const row = img.data[source_y * img.row_stride_bytes ..][0 .. @as(usize, img.width) * img.channels()];
            var accum: @Vector(4, i32) = @splat(@as(i32, 1) << @intCast(axis.precision_bits - 1));
            for (axis.weights[begin..end], 0..) |weight, offset| {
                const source = (start + offset) * img.channels();
                // Packed RGB has only three bytes at the last pixel.
                // Never read row padding to fill the discarded fourth lane.
                const bytes: @Vector(4, u8) = if (row.len - source >= 4)
                    row[source..][0..4].*
                else
                    .{ row[source], row[source + 1], row[source + 2], 0 };
                accum += @as(@Vector(4, i32), @intCast(bytes)) * @as(@Vector(4, i32), @splat(weight));
            }
            const clipped = @min(
                @max(accum >> @as(@Vector(4, u5), @splat(@intCast(axis.precision_bits))), @as(@Vector(4, i32), @splat(0))),
                @as(@Vector(4, i32), @splat(255)),
            );
            inline for (0..3) |channel| horizontal[target_x * 3 + channel] = @intCast(clipped[channel]);
            continue;
        }
        for (0..3) |channel| {
            var value: i64 = @as(i64, 1) << (axis.precision_bits - 1);
            for (axis.weights[begin..end], 0..) |weight, offset| {
                value += @as(i64, @intFromFloat(pixelAt(img, @intCast(start + offset), @intCast(source_y), channel))) * weight;
            }
            horizontal[target_x * 3 + channel] = clipPillowAccumulator(value, axis.precision_bits);
        }
    }
}

/// Owned by one sequential producer. Each frame rewrites the scratch rows.
/// One geometry is retained, including the intermediate 8-bit rounding boundary.
pub const PillowResizeCache = struct {
    plan: ?Plan = null,

    const Key = struct { width: usize, height: usize, target_width: usize, target_height: usize, resample: Resample };
    const Plan = struct {
        key: Key,
        x: BicubicAxis,
        y: BicubicAxis,
        horizontal: []u8,
        row_mask: usize,
        vector_safe: bool,
    };

    pub fn deinit(self: *PillowResizeCache) void {
        if (self.plan) |*p| {
            p.x.allocator.free(p.horizontal);
            p.x.deinit();
            p.y.deinit();
            self.plan = null;
        }
    }

    fn get(self: *PillowResizeCache, allocator: std.mem.Allocator, key: Key) !*const Plan {
        if (self.plan) |*p| if (std.meta.eql(p.key, key)) return p;
        self.deinit();
        var x = try buildPillowAxis(allocator, key.width, key.target_width, key.resample);
        errdefer x.deinit();
        var y = try buildPillowAxis(allocator, key.height, key.target_height, key.resample);
        errdefer y.deinit();
        var max_rows: usize = 1;
        for (0..key.target_height) |i| max_rows = @max(max_rows, y.offsets[i + 1] - y.offsets[i]);
        const rows = try std.math.ceilPowerOfTwo(usize, max_rows);
        const row_bytes = try std.math.mul(usize, key.target_width, 3);
        const horizontal = try allocator.alloc(u8, try std.math.mul(usize, rows, row_bytes));
        self.plan = .{ .key = key, .x = x, .y = y, .horizontal = horizontal, .row_mask = rows - 1, .vector_safe = pillowHorizontalVectorSafe(x, key.target_width, true) };
        return &self.plan.?;
    }
};

/// Return the quantized RGB samples of the Pillow bicubic filter for clients
/// that normalize directly into another tensor layout.
pub fn resizePillowRgb8(allocator: std.mem.Allocator, img: ImageU8, width: usize, height: usize) ![]u8 {
    try img.validate();
    if (width == 0 or height == 0) return error.InvalidImageDimensions;
    const pixels = try std.math.mul(usize, width, height);
    const result = try allocator.alloc(u8, try std.math.mul(usize, pixels, 3));
    errdefer allocator.free(result);
    const RgbRows = struct {
        output: []u8,
        width: usize,

        pub fn writeRow(self: @This(), y: usize, row: []const u8, channels: usize) void {
            const target = self.output[y * self.width * 3 ..][0 .. self.width * 3];
            if (channels == 3) return @memcpy(target, row);
            for (0..self.width) |x| target[x * 3 ..][0..3].* = row[x * 4 ..][0..3].*;
        }
    };
    try resizePillowRgb8Rows(allocator, img, width, height, RgbRows{ .output = result, .width = width });
    return result;
}

/// Deliver the quantized Pillow samples one row at a time. An identity resize
/// borrows the original RGB/RGBA row (alpha is ignored by RGB consumers).
pub fn resizePillowRgb8Rows(allocator: std.mem.Allocator, img: ImageU8, width: usize, height: usize, sink: anytype) !void {
    try img.validate();
    if (width == 0 or height == 0) return error.InvalidImageDimensions;
    var view = img;
    view.row_stride_bytes = try img.rowStride();
    if (width == img.width and height == img.height) {
        const n = width * img.channels();
        for (0..height) |y| {
            try @import("image_work_control").check();
            sink.writeRow(y, img.data[y * view.row_stride_bytes ..][0..n], img.channels());
        }
        return;
    }
    const row = try allocator.alloc(u8, try std.math.mul(usize, width, 3));
    defer allocator.free(row);
    if (try solidRgb(view)) |rgb| {
        for (0..width) |x| row[x * 3 ..][0..3].* = rgb;
        for (0..height) |y| {
            try @import("image_work_control").check();
            sink.writeRow(y, row, 3);
        }
    } else {
        var cache = PillowResizeCache{};
        defer cache.deinit();
        try preprocessDecodedRectPillowBicubic(allocator, view, .{ .row = row, .sink = sink }, width, height, undefined, undefined, undefined, .pillow_bicubic, &cache);
    }
}

/// `resizePillowRgb8Rows` with the target rows split into contiguous bands,
/// each resized on its own thread. The samples are those of the serial
/// resize. `sink.writeRow` is called from several threads at once, each row
/// exactly once, in no particular order across bands. Only the calling
/// thread's band polls the installed work control. A band whose thread cannot
/// start runs on the caller.
pub fn resizePillowRgb8RowsBanded(allocator: std.mem.Allocator, img: ImageU8, width: usize, height: usize, sink: anytype, max_bands: usize) !void {
    try img.validate();
    if (width == 0 or height == 0) return error.InvalidImageDimensions;
    const max_band_count = 16;
    const bands = @min(@min(max_bands, max_band_count), height / 64);
    var view = img;
    view.row_stride_bytes = try img.rowStride();
    const identity = width == img.width and height == img.height;
    if (@import("builtin").single_threaded or bands < 2 or (!identity and try solidRgb(view) != null))
        return resizePillowRgb8Rows(allocator, img, width, height, sink);

    const Band = struct {
        view: ImageU8,
        width: usize,
        height: usize,
        first_row: usize,
        end_row: usize,
        row: []u8 = &.{},
        cache: PillowResizeCache = .{},
        identity: bool,
        sink: @TypeOf(sink),
        failure: ?anyerror = null,
        thread: ?std.Thread = null,

        fn run(band: *@This()) void {
            band.rows() catch |err| {
                band.failure = err;
            };
        }

        fn rows(band: *@This()) !void {
            if (band.identity) {
                const n = band.width * band.view.channels();
                for (band.first_row..band.end_row) |y| {
                    try @import("image_work_control").check();
                    band.sink.writeRow(y, band.view.data[y * band.view.row_stride_bytes ..][0..n], band.view.channels());
                }
                return;
            }
            try pillowBicubicRows(band.view, .{ .row = band.row, .sink = band.sink }, band.width, band.height, undefined, undefined, undefined, &band.cache.plan.?, band.first_row, band.end_row);
        }
    };
    var storage: [max_band_count]Band = undefined;
    var prepared: usize = 0;
    defer for (storage[0..prepared]) |*band| {
        band.cache.deinit();
        allocator.free(band.row);
    };
    // Every allocation happens here: the allocator need not be thread-safe.
    for (0..bands) |index| {
        storage[index] = .{ .view = view, .width = width, .height = height, .first_row = height * index / bands, .end_row = height * (index + 1) / bands, .identity = identity, .sink = sink };
        prepared = index + 1;
        if (identity) continue;
        storage[index].row = try allocator.alloc(u8, try std.math.mul(usize, width, 3));
        _ = try storage[index].cache.get(allocator, .{ .width = img.width, .height = img.height, .target_width = width, .target_height = height, .resample = .pillow_bicubic });
    }
    for (storage[1..bands]) |*band| band.thread = std.Thread.spawn(.{}, Band.run, .{band}) catch null;
    storage[0].run();
    for (storage[1..bands]) |*band| {
        if (band.thread) |thread| thread.join() else band.run();
    }
    for (storage[0..bands]) |*band| if (band.failure) |err| return err;
}

pub fn normalizationTable(mean: [3]f32, std_dev: [3]f32, rescale_factor: f32) [3][256]f32 {
    var table: [3][256]f32 = undefined;
    for (&table, 0..) |*channel, c| {
        for (channel, 0..) |*value, byte| value.* = normalizeSample(@floatFromInt(byte), mean[c], std_dev[c], rescale_factor);
    }
    return table;
}

fn preprocessDecodedRectPillowBicubic(
    allocator: std.mem.Allocator,
    img: ImageU8,
    result: anytype,
    target_width: usize,
    target_height: usize,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    resample: Resample,
    cache: *PillowResizeCache,
) !void {
    const plan = try cache.get(allocator, .{ .width = img.width, .height = img.height, .target_width = target_width, .target_height = target_height, .resample = resample });
    return pillowBicubicRows(img, result, target_width, target_height, mean, std_dev, rescale_factor, plan, 0, target_height);
}

/// Target rows `first_row..end_row` of one resize. A row's samples depend
/// only on the plan's integer coefficients and the source, so any split of
/// the rows into ranges stores the same bytes. Each range needs its own plan:
/// the plan owns the ring of horizontally filtered source rows.
fn pillowBicubicRows(
    img: ImageU8,
    result: anytype,
    target_width: usize,
    target_height: usize,
    mean: [3]f32,
    std_dev: [3]f32,
    rescale_factor: f32,
    plan: *const PillowResizeCache.Plan,
    first_row: usize,
    end_row: usize,
) !void {
    const horizontal_axis = plan.x;
    const vertical_axis = plan.y;
    const horizontal = plan.horizontal;
    const row_mask = plan.row_mask;
    const row_bytes = target_width * 3;
    const horizontal_vector_safe = plan.vector_safe;
    var computed_through: usize = 0;

    const Vec = @Vector(8, i32);
    for (first_row..end_row) |target_y| {
        try @import("image_work_control").check();
        const start = vertical_axis.starts[target_y];
        const begin = vertical_axis.offsets[target_y];
        const end = vertical_axis.offsets[target_y + 1];
        const weights = vertical_axis.weights[begin..end];
        computed_through = @max(computed_through, start);
        while (computed_through < start + weights.len) : (computed_through += 1) {
            const row_offset = (computed_through & row_mask) * row_bytes;
            try pillowHorizontalRow(img, horizontal_axis, horizontal[row_offset..][0..row_bytes], target_width, computed_through, horizontal_vector_safe);
        }
        // Bound every partial accumulator before narrowing to SIMD i32.
        // The wider scalar path preserves the existing behavior when a
        // coefficient set cannot safely use the faster representation.
        var magnitude: u64 = @as(u64, 1) << (vertical_axis.precision_bits - 1);
        var vector_safe = vertical_axis.precision_bits < 32;
        for (weights) |weight| {
            const term = @as(u64, @intCast(@abs(@as(i64, weight)))) * 255;
            magnitude = std.math.add(u64, magnitude, term) catch {
                vector_safe = false;
                break;
            };
        }
        var byte_x: usize = 0;
        if (vector_safe and magnitude <= std.math.maxInt(i32)) {
            while (byte_x + 8 <= row_bytes) : (byte_x += 8) {
                var accum: Vec = @splat(@as(i32, 1) << @intCast(vertical_axis.precision_bits - 1));
                for (weights, 0..) |weight, offset| {
                    const source = ((start + offset) & row_mask) * row_bytes + byte_x;
                    const bytes: @Vector(8, u8) = horizontal[source..][0..8].*;
                    const values: Vec = @intCast(bytes);
                    accum += values * @as(Vec, @splat(weight));
                }
                const clipped = @min(
                    @max(accum >> @as(@Vector(8, u5), @splat(@intCast(vertical_axis.precision_bits))), @as(Vec, @splat(0))),
                    @as(Vec, @splat(255)),
                );
                if (@TypeOf(result) != []f32) {
                    const bytes: @Vector(8, u8) = @intCast(clipped);
                    result.row[byte_x..][0..8].* = bytes;
                } else {
                    inline for (0..8) |lane| {
                        const channel = (byte_x + lane) % 3;
                        const x = (byte_x + lane) / 3;
                        const sample: f32 = @floatFromInt(clipped[lane]);
                        result[channel * target_height * target_width + target_y * target_width + x] =
                            normalizeSample(sample, mean[channel], std_dev[channel], rescale_factor);
                    }
                }
            }
        }
        while (byte_x < row_bytes) : (byte_x += 1) {
            var value: i64 = @as(i64, 1) << (vertical_axis.precision_bits - 1);
            for (weights, 0..) |weight, offset| value += @as(i64, horizontal[((start + offset) & row_mask) * row_bytes + byte_x]) * weight;
            const byte = clipPillowAccumulator(value, vertical_axis.precision_bits);
            if (@TypeOf(result) != []f32) {
                result.row[byte_x] = byte;
            } else {
                const channel = byte_x % 3;
                const x = byte_x / 3;
                result[channel * target_height * target_width + target_y * target_width + x] =
                    normalizeSample(@floatFromInt(byte), mean[channel], std_dev[channel], rescale_factor);
            }
        }
        if (@TypeOf(result) != []f32) result.sink.writeRow(target_y, result.row, 3);
    }
}

fn cubicWeight(x: f32) f32 {
    return @floatCast(cubicWeightF64(x));
}

fn cubicWeightF64(x: f64) f64 {
    const a: f64 = -0.5;
    const t = @abs(x);
    if (t <= 1.0) {
        return ((a + 2.0) * t - (a + 3.0)) * t * t + 1.0;
    }
    if (t < 2.0) {
        return (((a * t) - (5.0 * a)) * t + (8.0 * a)) * t - (4.0 * a);
    }
    return 0.0;
}

fn clampIndex(idx: i32, dim: u32) u32 {
    if (idx <= 0) return 0;
    const max: i32 = @intCast(dim - 1);
    if (idx >= max) return @intCast(max);
    return @intCast(idx);
}

fn normalizeSample(value: f32, mean: f32, std_dev: f32, rescale_factor: f32) f32 {
    return (value * rescale_factor - mean) / std_dev;
}

test "preprocess decoded rgb image returns chw output" {
    const alloc = std.testing.allocator;
    const rgb = [_]u8{
        255, 0,   0,
        0,   255, 0,
        0,   0,   255,
        255, 255, 255,
    };
    const out = try preprocessDecoded(alloc, .{
        .data = &rgb,
        .width = 2,
        .height = 2,
        .format = .rgb8,
    }, 2, .{ 0.0, 0.0, 0.0 }, .{ 1.0, 1.0, 1.0 });
    defer alloc.free(out);

    try std.testing.expectEqual(@as(usize, 12), out.len);
    try std.testing.expectEqual(@as(f32, 1.0), out[0]);
    try std.testing.expectEqual(@as(f32, 0.0), out[1]);
}

test "preprocess decoded rgba ignores alpha" {
    const alloc = std.testing.allocator;
    const rgba = [_]u8{ 10, 20, 30, 40 };
    const out = try preprocessDecoded(alloc, .{
        .data = &rgba,
        .width = 1,
        .height = 1,
        .format = .rgba8,
    }, 1, .{ 0.0, 0.0, 0.0 }, .{ 1.0, 1.0, 1.0 });
    defer alloc.free(out);

    try std.testing.expectEqual(@as(usize, 3), out.len);
    try std.testing.expectApproxEqAbs(@as(f32, 10.0 / 255.0), out[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 20.0 / 255.0), out[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 30.0 / 255.0), out[2], 1e-6);
}

test "packed and padded-stride RGBA preprocessing are equivalent" {
    const alloc = std.testing.allocator;
    const packed_rgba = [_]u8{
        255, 0, 0,   255, 0, 255, 0, 255,
        0,   0, 255, 255, 7, 8,   9, 255,
    };
    const padded_rgba = [_]u8{
        255, 0, 0,   255, 0, 255, 0, 255, 91, 92, 93, 94,
        0,   0, 255, 255, 7, 8,   9, 255, 81, 82, 83, 84,
    };
    const packed_result = try preprocessDecodedWithResample(
        alloc,
        .{ .data = &packed_rgba, .width = 2, .height = 2, .format = .rgba8 },
        5,
        .{ 0.1, 0.2, 0.3 },
        .{ 0.7, 0.8, 0.9 },
        .bilinear,
    );
    defer alloc.free(packed_result);
    const strided_result = try preprocessDecodedWithResample(
        alloc,
        .{
            .data = &padded_rgba,
            .width = 2,
            .height = 2,
            .format = .rgba8,
            .row_stride_bytes = 12,
        },
        5,
        .{ 0.1, 0.2, 0.3 },
        .{ 0.7, 0.8, 0.9 },
        .bilinear,
    );
    defer alloc.free(strided_result);
    try std.testing.expectEqualSlices(f32, packed_result, strided_result);
}

test "preprocess decoded into caller batch storage matches allocating path" {
    const alloc = std.testing.allocator;
    const rgba = [_]u8{
        255, 0,   0,   255,
        0,   255, 0,   128,
        0,   0,   255, 64,
        255, 255, 255, 0,
    };
    const image = ImageU8{ .data = &rgba, .width = 2, .height = 2, .format = .rgba8 };
    const expected = try preprocessDecodedWithResample(
        alloc,
        image,
        3,
        .{ 0.5, 0.5, 0.5 },
        .{ 0.5, 0.5, 0.5 },
        .bilinear,
    );
    defer alloc.free(expected);
    var actual: [27]f32 = undefined;
    try preprocessDecodedWithResampleInto(
        alloc,
        image,
        &actual,
        3,
        .{ 0.5, 0.5, 0.5 },
        .{ 0.5, 0.5, 0.5 },
        .bilinear,
    );
    try std.testing.expectEqualSlices(f32, expected, &actual);
    try std.testing.expectError(
        error.InvalidImageBuffer,
        preprocessDecodedWithResampleInto(
            alloc,
            image,
            actual[0..26],
            3,
            .{ 0.5, 0.5, 0.5 },
            .{ 0.5, 0.5, 0.5 },
            .bilinear,
        ),
    );
}

test "preprocess decoded rect returns non-square chw output" {
    const alloc = std.testing.allocator;
    const rgb = [_]u8{
        255, 0,   0,
        0,   255, 0,
    };
    const out = try preprocessDecodedRect(alloc, .{
        .data = &rgb,
        .width = 2,
        .height = 1,
        .format = .rgb8,
    }, 4, 2, .{ 0.0, 0.0, 0.0 }, .{ 1.0, 1.0, 1.0 });
    defer alloc.free(out);

    try std.testing.expectEqual(@as(usize, 3 * 4 * 2), out.len);
}

test "computeAspectFitWidth preserves ratio and caps width" {
    try std.testing.expectEqual(@as(u32, 100), computeAspectFitWidth(200, 96, 48, 320));
    try std.testing.expectEqual(@as(u32, 320), computeAspectFitWidth(2000, 48, 48, 320));
    try std.testing.expectEqual(@as(u32, 1), computeAspectFitWidth(0, 48, 48, 320));
}

test "preprocess decoded keep aspect pads remaining width" {
    const alloc = std.testing.allocator;
    const rgb = [_]u8{
        255, 0,   0,
        0,   255, 0,
    };
    const out = try preprocessDecodedRectKeepAspectPadRightWithResample(
        alloc,
        .{
            .data = &rgb,
            .width = 2,
            .height = 1,
            .format = .rgb8,
        },
        6,
        2,
        .{ 0.0, 0.0, 0.0 },
        .{ 1.0, 1.0, 1.0 },
        .nearest,
        .{ 255, 255, 255 },
    );
    defer alloc.free(out);

    try std.testing.expectEqual(@as(usize, 3 * 6 * 2), out.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), out[5], 1e-6);
}

test "nearest aspect-fit sampling preserves the full crop independently of padding" {
    const a = std.testing.allocator;
    const means = [3]f32{ 0.1, 0.2, 0.3 };
    const stds = [3]f32{ 0.5, 0.25, 0.75 };
    const pad = [3]f32{ 250, 240, 230 };
    const cases = [_]struct { width: u32, height: u32, source_x: []const usize, source_y: []const usize }{
        .{ .width = 6, .height = 2, .source_x = &.{ 0, 1, 2, 3 }, .source_y = &.{ 0, 1 } },
        .{ .width = 10, .height = 4, .source_x = &.{ 0, 0, 1, 1, 2, 2, 3, 3 }, .source_y = &.{ 0, 0, 1, 1 } },
        .{ .width = 5, .height = 1, .source_x = &.{ 1, 3 }, .source_y = &.{1} },
        .{ .width = 3, .height = 2, .source_x = &.{ 0, 2, 3 }, .source_y = &.{ 0, 1 } },
    };
    for ([_]PixelFormat{ .rgb8, .rgba8 }) |format| {
        const channels: usize = @backingInt(format);
        const stride = 4 * channels + 5;
        var pixels: [42]u8 = @splat(255);
        for (0..2) |y| for (0..4) |x| for (0..3) |ch| {
            pixels[y * stride + x * channels + ch] = @intCast(10 + y * 80 + x * 15 + ch * 3);
        };
        const img = ImageU8{ .data = pixels[0 .. stride + 4 * channels], .width = 4, .height = 2, .format = format, .row_stride_bytes = stride };
        for (cases) |case| {
            const out = try preprocessDecodedRectKeepAspectPadRightScaledWithResample(a, img, case.width, case.height, means, stds, 0.01, .nearest, pad);
            defer a.free(out);
            for (0..3) |ch| for (case.source_y, 0..) |source_y, y| for (0..case.width) |x| {
                const sample: f32 = if (x < case.source_x.len) @floatFromInt(pixels[source_y * stride + case.source_x[x] * channels + ch]) else pad[ch];
                const expected = (sample * 0.01 - means[ch]) / stds[ch];
                try std.testing.expectApproxEqAbs(expected, out[ch * case.width * case.height + y * case.width + x], 1e-6);
            };
        }
    }
}

test "preprocess decoded rect scaled applies explicit rescale factor" {
    const alloc = std.testing.allocator;
    const rgb = [_]u8{ 128, 64, 32 };
    const out = try preprocessDecodedRectScaledWithResample(
        alloc,
        .{
            .data = &rgb,
            .width = 1,
            .height = 1,
            .format = .rgb8,
        },
        1,
        1,
        .{ 0.0, 0.0, 0.0 },
        .{ 1.0, 1.0, 1.0 },
        1.0,
        .nearest,
    );
    defer alloc.free(out);

    try std.testing.expectApproxEqAbs(@as(f32, 128.0), out[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 64.0), out[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 32.0), out[2], 1e-6);
}

test "bicubic downsampling matches Pillow RGB pixels" {
    const alloc = std.testing.allocator;
    var rgb: [8 * 6 * 3]u8 = undefined;
    for (0..6) |y| {
        for (0..8) |x| {
            const offset = (y * 8 + x) * 3;
            rgb[offset] = @intCast((y * 8 + x) * 5);
            rgb[offset + 1] = @intCast(x * 30);
            rgb[offset + 2] = @intCast(y * 40);
        }
    }

    const out = try preprocessDecodedRectScaledWithResample(
        alloc,
        .{
            .data = &rgb,
            .width = 8,
            .height = 6,
            .format = .rgb8,
        },
        3,
        2,
        .{ 0.0, 0.0, 0.0 },
        .{ 1.0, 1.0, 1.0 },
        1.0,
        .pillow_bicubic,
    );
    defer alloc.free(out);

    // Pillow 12.1.0: Image.fromarray(rgb).resize((3, 2), Image.Resampling.BICUBIC).
    const expected = [_]f32{
        49, 62,  76,  159, 172, 186,
        27, 105, 183, 27,  105, 183,
        45, 45,  45,  155, 155, 155,
    };
    try std.testing.expectEqualSlices(f32, &expected, out);

    const legacy = try preprocessDecodedRectScaledWithResample(
        alloc,
        .{
            .data = &rgb,
            .width = 8,
            .height = 6,
            .format = .rgb8,
        },
        3,
        2,
        .{ 0.0, 0.0, 0.0 },
        .{ 1.0, 1.0, 1.0 },
        1.0,
        .bicubic,
    );
    defer alloc.free(legacy);
    try std.testing.expect(!std.mem.eql(f32, legacy, out));
}

test "embeddinggemma2 torchvision bicubic matches pinned uint8 pixels" {
    const a = std.testing.allocator;
    var pixels: [7 * 13 * 3]u8 = undefined;
    for (0..7) |y| for (0..13) |x| for (0..3) |c| {
        pixels[(y * 13 + x) * 3 + c] = @intCast((x * 37 + y * 83 + c * 59) % 256);
    };
    const actual = try preprocessDecodedRectScaledWithResample(a, .{ .data = &pixels, .width = 13, .height = 7, .format = .rgb8 }, 5, 3, .{ 0, 0, 0 }, .{ 1, 1, 1 }, 1, .torchvision_bicubic);
    defer a.free(actual);
    // PyTorch 2.10.0: F.interpolate(CHW uint8[None], size=(3, 5),
    // mode="bicubic", align_corners=False, antialias=True). Do not cast the
    // input to float: rounding only the final float output omits the uint8
    // horizontal intermediate and changes five pixels in this fixture.
    const expected = [_]f32{ 103, 140, 106, 122, 137, 141, 120, 135, 138, 120, 140, 106, 138, 132, 107, 128, 153, 120, 120, 123, 120, 140, 122, 121, 142, 145, 132, 124, 103, 144, 143, 109, 137, 140, 107, 126, 110, 133, 128, 110, 109, 151, 133, 122, 156 };
    try std.testing.expectEqualSlices(f32, &expected, actual);
}

test "quantized Pillow and torchvision resizing releases every allocation on failure" {
    const Case = struct {
        fn run(a: std.mem.Allocator, resample: Resample) !void {
            var pixels: [2 * 16]u8 = @splat(255);
            for (0..2) |y| for (0..3) |x| for (0..3) |c| {
                pixels[y * 16 + x * 4 + c] = @intCast((x * 37 + y * 83 + c * 59) % 256);
            };
            const actual = try preprocessDecodedRectScaledWithResample(a, .{
                .data = &pixels,
                .width = 3,
                .height = 2,
                .format = .rgba8,
                .row_stride_bytes = 16,
            }, 5, 4, .{ 0, 0, 0 }, .{ 1, 1, 1 }, 1, resample);
            defer a.free(actual);
            // PyTorch 2.10.0 F.interpolate on the RGB uint8 channels, size=(4, 5),
            // bicubic, align_corners=False, antialias=True. Includes clipped
            // negative lobes, vector lanes crossing channels, and scalar tails.
            const expected = [_]f32{
                0,   4,   30,  56,  70,  17,  28,  54,  80,  94,  63,  77,  103, 129, 143,
                87,  101, 127, 153, 167, 49,  63,  89,  115, 129, 73,  87,  113, 139, 153,
                122, 136, 162, 188, 202, 146, 160, 186, 212, 226, 108, 121, 148, 188, 212,
                132, 149, 172, 164, 155, 181, 204, 221, 114, 42,  205, 232, 245, 90,  0,
            };
            if (resample == .torchvision_bicubic) try std.testing.expectEqualSlices(f32, &expected, actual);
        }
    };
    for ([_]Resample{ .torchvision_bicubic, .pillow_bicubic, .pillow_bilinear }) |resample| try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{resample});
}

test "Pillow horizontal SIMD matches wide scalar for packed and padded RGB RGBA" {
    const a = std.testing.allocator;
    for ([_]PixelFormat{ .rgb8, .rgba8 }) |format| {
        for ([_]usize{ 1, 2, 3, 5, 8, 13, 17 }) |width| {
            for ([_]usize{ 1, 2, 4, 7, 23 }) |target| {
                for ([_]bool{ false, true }) |torchvision| {
                    const channels: usize = @backingInt(format);
                    const stride = width * channels + 5;
                    // No padding follows the final row.
                    const pixels = try a.alloc(u8, stride * 2 + width * channels);
                    defer a.free(pixels);
                    for (pixels, 0..) |*value, i| value.* = @intCast((i * 53 + i / 7 * 91) % 256);
                    const image = ImageU8{ .data = pixels, .width = @intCast(width), .height = 3, .format = format, .row_stride_bytes = stride };
                    try image.validate();
                    var axis = try buildPillowBicubicAxis(a, width, target, torchvision);
                    defer axis.deinit();
                    const scalar = try a.alloc(u8, target * 3 * 3);
                    defer a.free(scalar);
                    const vector = try a.alloc(u8, scalar.len);
                    defer a.free(vector);
                    try pillowHorizontal(image, axis, scalar, target, false);
                    try pillowHorizontal(image, axis, vector, target, true);
                    try std.testing.expectEqualSlices(u8, scalar, vector);
                }
            }
        }
    }
}

test "banded Pillow resize stores the serial bytes for resized and identity geometry" {
    const a = std.testing.allocator;
    const Rows = struct {
        output: []u8,
        width: usize,
        written: []std.atomic.Value(u32),

        pub fn writeRow(self: @This(), y: usize, row: []const u8, channels: usize) void {
            const target = self.output[y * self.width * 3 ..][0 .. self.width * 3];
            for (0..self.width) |x| target[x * 3 ..][0..3].* = row[x * channels ..][0..3].*;
            _ = self.written[y].fetchAdd(1, .monotonic);
        }
    };
    for ([_]PixelFormat{ .rgb8, .rgba8 }) |format| {
        const channels: usize = @backingInt(format);
        const width: usize = 211;
        const height: usize = 389;
        const pixels = try a.alloc(u8, width * height * channels);
        defer a.free(pixels);
        for (pixels, 0..) |*value, i| value.* = @intCast((i * 53 + i / 7 * 91 + i / 1009) % 256);
        const image = ImageU8{ .data = pixels, .width = @intCast(width), .height = @intCast(height), .format = format, .row_stride_bytes = width * channels };
        for ([_][2]usize{ .{ 157, 263 }, .{ 301, 517 }, .{ width, height }, .{ 97, 70 } }) |target| {
            const serial = try resizePillowRgb8(a, image, target[0], target[1]);
            defer a.free(serial);
            for ([_]usize{ 1, 2, 3, 4, 7, 16, 64 }) |bands| {
                const banded = try a.alloc(u8, serial.len);
                defer a.free(banded);
                @memset(banded, 0);
                const written = try a.alloc(std.atomic.Value(u32), target[1]);
                defer a.free(written);
                for (written) |*count| count.* = .init(0);
                try resizePillowRgb8RowsBanded(a, image, target[0], target[1], Rows{ .output = banded, .width = target[0], .written = written }, bands);
                for (written) |*count| try std.testing.expectEqual(@as(u32, 1), count.load(.monotonic));
                try std.testing.expectEqualSlices(u8, serial, banded);
            }
        }
    }
}

test "Pillow horizontal unsafe coefficients retain wide scalar accumulation" {
    var weights = [_]i32{ std.math.maxInt(i32), -std.math.maxInt(i32) };
    try std.testing.expect(!pillowWeightsFitI32(&weights, 22));
    try std.testing.expect(!pillowWeightsFitI32(&.{1}, 0));
    try std.testing.expect(!pillowWeightsFitI32(&.{1}, 32));
    const boundary = (std.math.maxInt(i32) - (@as(i32, 1) << 21)) / 255;
    try std.testing.expect(pillowWeightsFitI32(&.{boundary}, 22));
    try std.testing.expect(!pillowWeightsFitI32(&.{boundary + 1}, 22));
    var starts = [_]usize{0};
    var offsets = [_]usize{ 0, 2 };
    const axis = BicubicAxis{ .allocator = std.testing.allocator, .starts = &starts, .offsets = &offsets, .weights = &weights, .precision_bits = 22 };
    const image = ImageU8{ .data = &.{ 0, 255, 1, 255, 0, 2 }, .width = 2, .height = 1, .format = .rgb8, .row_stride_bytes = 6 };
    var scalar: [3]u8 = undefined;
    var vector: [3]u8 = undefined;
    try pillowHorizontal(image, axis, &scalar, 1, false);
    try pillowHorizontal(image, axis, &vector, 1, true);
    try std.testing.expectEqualSlices(u8, &.{ 0, 255, 0 }, &scalar);
    try std.testing.expectEqualSlices(u8, &scalar, &vector);
}

test "Pillow bicubic cold geometry accounts exact retained and temporary coefficient payloads" {
    inline for (.{ .{ 7, 13 }, .{ 100, 48 }, .{ 4096, 96 }, .{ 48, 48 } }) |shape| {
        const conservative = try planPillowBicubicAxis(shape[0], shape[1]);
        inline for (.{ false, true }) |torchvision| {
            const plan = try planPillowBicubicAxisForPrecision(shape[0], shape[1], torchvision);
            var axis = try buildPillowBicubicAxis(std.testing.allocator, shape[0], shape[1], torchvision);
            defer axis.deinit();
            try std.testing.expectEqual(plan.taps, axis.weights.len);
            try std.testing.expectEqual(plan.retained_bytes, axis.starts.len * @sizeOf(usize) + axis.offsets.len * @sizeOf(usize) + axis.weights.len * @sizeOf(i32));
            try std.testing.expectEqual(conservative.taps, plan.taps);
            try std.testing.expect(plan.temporary_bytes <= conservative.temporary_bytes);
            // The exact plan must fund the real builder, including alignment
            // gaps; the builder's temporary is released before returning.
            const storage = try std.testing.allocator.alloc(u8, plan.retained_bytes + plan.temporary_bytes + 4 * @alignOf(f64));
            defer std.testing.allocator.free(storage);
            var bounded = std.heap.FixedBufferAllocator.init(storage);
            var admitted = try buildPillowBicubicAxis(bounded.allocator(), shape[0], shape[1], torchvision);
            defer admitted.deinit();
            try std.testing.expectEqualSlices(i32, axis.weights, admitted.weights);
        }
    }
    try std.testing.expectError(error.InvalidImageDimensions, planPillowBicubicAxis(0, 1));
    try std.testing.expectError(error.InvalidImageDimensions, planPillowBicubicAxis(1, 0));
}

test "model resampling matches pinned Pillow pixels including boundaries and reduction" {
    const a = std.testing.allocator;
    for (@import("resampling_reference_cases.zig").cases) |fixture| {
        const rgb = try a.alloc(u8, fixture.width * fixture.height * 3);
        defer a.free(rgb);
        for (0..fixture.height) |y| for (0..fixture.width) |x| {
            const offset = (y * fixture.width + x) * 3;
            rgb[offset..][0..3].* = .{ @intCast((x * 71 + y * 29) % 256), @intCast((x * 13 + y * 83) % 256), @intCast((x * 109 + y * 17) % 256) };
        };
        const sampler: Resample = switch (fixture.resample) {
            0 => .nearest,
            2 => .pillow_bilinear,
            3 => .pillow_bicubic,
            else => unreachable,
        };
        // Non-default normalization catches rescale and channel/layout mistakes.
        const means = [3]f32{ 0.1, 0.2, 0.3 };
        const stds = [3]f32{ 0.5, 0.25, 0.75 };
        const out = try preprocessDecodedRectScaledWithResample(a, .{ .data = rgb, .width = fixture.width, .height = fixture.height, .format = .rgb8 }, fixture.target_width, fixture.target_height, means, stds, 0.01, sampler);
        defer a.free(out);
        const plane = fixture.target_width * fixture.target_height;
        for (0..plane) |pixel| for (0..3) |channel| {
            const expected = normalizeSample(@floatFromInt(fixture.rgb[pixel * 3 + channel]), means[channel], stds[channel], 0.01);
            try std.testing.expectApproxEqAbs(expected, out[channel * plane + pixel], 1e-6);
        };
    }
}

test "bilinear magnification clamps boundaries before calculating weights" {
    const a = std.testing.allocator;
    const out = try preprocessDecodedRectScaledWithResample(a, .{ .data = &.{ 0, 0, 0, 255, 255, 255 }, .width = 2, .height = 1, .format = .rgb8 }, 4, 1, .{ 0, 0, 0 }, .{ 1, 1, 1 }, 1, .bilinear);
    defer a.free(out);
    try std.testing.expectEqualSlices(f32, &.{ 0, 63.75, 191.25, 255 }, out[0..4]);
}

test "Pillow row window fits geometry-derived admission for tall narrow images" {
    const a = std.testing.allocator;
    const pixels = try a.alloc(u8, 3_000_000);
    defer a.free(pixels);
    @memset(pixels, 255);
    pixels[0] = 0; // Avoid the solid-image shortcut.
    const planned = try preprocessingWorkingBytes(1, 1_000_000, 28, 35840, .pillow_bicubic);
    try std.testing.expect(planned < 32 * 1024 * 1024);
    const storage = try a.alloc(u8, planned);
    defer a.free(storage);
    var bounded = std.heap.FixedBufferAllocator.init(storage);
    const out = try preprocessDecodedRectScaledWithResample(bounded.allocator(), .{ .data = pixels, .width = 1, .height = 1_000_000, .format = .rgb8 }, 28, 35840, .{ 0, 0, 0 }, .{ 1, 1, 1 }, 1, .pillow_bicubic);
    try std.testing.expectEqual(@as(usize, 28 * 35840 * 3), out.len);
    try std.testing.expect(out[out.len - 1] == 255);
}
