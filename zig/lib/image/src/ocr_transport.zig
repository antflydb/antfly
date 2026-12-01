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

//! Select a reversible encoding of one OCR raster within an exact byte cap.
//! The hint only orders attempts; both encoders independently enforce the cap.
const std = @import("std");
const png = @import("png.zig");
const webp = @import("webp_encode.zig");

pub const Policy = enum { png, adaptive, webp };
pub const Page = struct { bytes: []u8, webp: bool };

fn hintTag(width: u32, height: u32, rgba: []const u8, limit: usize, cancel: png.CancellationProbe) !u32 {
    var hash = std.hash.Wyhash.init(limit);
    hash.update(std.mem.asBytes(&width));
    hash.update(std.mem.asBytes(&height));
    var pos: usize = 0;
    while (pos < rgba.len) {
        try cancel.check();
        const next = pos + @min(rgba.len - pos, 65536);
        hash.update(rgba[pos..next]);
        pos = next;
    }
    return (@as(u32, @truncate(hash.final())) | 2) & ~@as(u32, 1);
}

// Compress a grid of short contiguous strips spread across both axes. A
// conservative margin avoids over-interpreting the artificial tile boundaries.
fn likelyPngOverflow(scratch: std.mem.Allocator, width: u32, height: u32, rgba: []const u8, limit: usize, cancel: png.CancellationProbe) !bool {
    const tile_width: u32 = @min(width, 32);
    const tile_height: u32 = @min(height, 4);
    const columns: u32 = @min(width / tile_width, 8);
    const rows: u32 = @min(height / tile_height, 8);
    const w: u32 = tile_width * columns;
    const h: u32 = tile_height * rows;
    const sample = try scratch.alloc(u8, w * h * 4);
    defer scratch.free(sample);
    for (0..rows) |ty| {
        try cancel.check();
        for (0..columns) |tx| {
            const x = (2 * tx + 1) * (width - tile_width) / (2 * columns);
            const y = (2 * ty + 1) * (height - tile_height) / (2 * rows);
            for (0..tile_height) |dy| {
                const src = ((y + dy) * width + x) * 4;
                const dst = ((ty * tile_height + dy) * w + tx * tile_width) * 4;
                @memcpy(sample[dst..][0 .. tile_width * 4], rgba[src..][0 .. tile_width * 4]);
            }
        }
    }
    const pixels = @as(u64, width) * height;
    const sample_pixels = w * h;
    const cap: usize = @intCast(limit *| @as(u64, sample_pixels) / pixels);
    // Allow header, dictionary warm-up and 25% estimate error.
    const sample_png = png.encodeRgbaWithOptions(scratch, scratch, w, h, sample[0 .. sample_pixels * 4], .{ .max_output_bytes = cap +| cap / 4 +| 256, .cancellation = cancel }) catch |err| switch (err) {
        error.ImageTooLarge => return true,
        else => return err,
    };
    scratch.free(sample_png);
    return false;
}

fn attempt(use_webp: bool, scratch: std.mem.Allocator, output: std.mem.Allocator, width: u32, height: u32, rgba: []const u8, limit: usize, cancel: png.CancellationProbe) !Page {
    const data = if (use_webp) try webp.encodeRgba(output, width, height, rgba, limit, cancel) else try png.encodeRgbaWithOptions(scratch, output, width, height, rgba, .{ .max_output_bytes = limit, .cancellation = cancel });
    return .{ .bytes = data, .webp = use_webp };
}

pub fn encode(policy: Policy, hint: ?*u32, scratch: std.mem.Allocator, output: std.mem.Allocator, width: u32, height: u32, rgba: []const u8, limit: usize, cancel: png.CancellationProbe) !Page {
    try cancel.check();
    if (width == 0 or height == 0 or @as(u64, width) * height != rgba.len / 4 or rgba.len % 4 != 0) return error.InvalidRgbaSize;
    const supported = width <= 16384 and height <= 16384;
    if (policy == .webp and !supported) return error.ImageTooLarge;
    if (policy != .adaptive or !supported) return attempt(policy == .webp, scratch, output, width, height, rgba, limit, cancel);
    var first_webp = false;
    var tag: u32 = 0;
    if (rgba.len > limit) {
        if (hint != null) tag = try hintTag(width, height, rgba, limit, cancel);
        const slot = if (hint) |ptr| @atomicLoad(u32, ptr, .monotonic) else 0;
        first_webp = if (slot != 0 and (slot & ~@as(u32, 1)) == tag) slot & 1 != 0 else likelyPngOverflow(scratch, width, height, rgba, limit, cancel) catch |err| switch (err) {
            error.OutOfMemory => false, // Sampling is optional under scratch pressure.
            else => return err,
        };
    }
    const page = attempt(first_webp, scratch, output, width, height, rgba, limit, cancel) catch |err| switch (err) {
        error.ImageTooLarge => try attempt(!first_webp, scratch, output, width, height, rgba, limit, cancel),
        else => return err,
    };
    if (tag != 0) if (hint) |ptr| @atomicStore(u32, ptr, tag | @intFromBool(page.webp), .monotonic);
    return page;
}
