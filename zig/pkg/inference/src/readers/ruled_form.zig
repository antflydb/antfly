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

//! Lossless raster preparation for ungrounded OCR. Restrict the optional pass
//! to compressible, bounded, single-frame forms. All other media use the
//! original reader unchanged, including formats with orientation metadata.
const std = @import("std");
const image = @import("antfly_image");
const rules = image.ruled_grid;
const A = std.mem.Allocator;

pub fn candidate(bytes: []const u8) bool {
    if (!image.png.hasSignature(bytes) and !image.webp.hasSignature(bytes)) return false;
    const info = image.inspectEncoded(bytes) catch return false;
    const pixels = @as(u64, info.width) * info.height;
    if (info.width > 4096 or info.height > 4096 or pixels > rules.max_pixels or pixels < 4096 or bytes.len > pixels / 4) return false;
    if (image.png.hasSignature(bytes)) {
        if (bytes.len < 33 or bytes[24] != 8 or (bytes[25] != 0 and bytes[25] != 2 and bytes[25] != 6)) return false;
        var offset: usize = 8;
        while (bytes.len - offset >= 12) {
            const size = std.mem.readInt(u32, bytes[offset..][0..4], .big);
            if (size > bytes.len - offset - 12) return false;
            const tag = bytes[offset + 4 ..][0..4];
            offset += 12 + size;
            if (std.mem.eql(u8, tag, "IEND")) return size == 0 and offset == bytes.len;
            if (!std.mem.eql(u8, tag, "IHDR") and !std.mem.eql(u8, tag, "IDAT") and !std.mem.eql(u8, tag, "pHYs") and !std.mem.eql(u8, tag, "sRGB")) return false;
        }
    }
    // A simple VP8L container has one lossless image and no EXIF or animation.
    if (bytes.len < 25 or !std.mem.eql(u8, bytes[0..4], "RIFF") or !std.mem.eql(u8, bytes[8..16], "WEBPVP8L")) return false;
    const chunk: usize = std.mem.readInt(u32, bytes[16..20], .little);
    return std.mem.readInt(u32, bytes[4..8], .little) == bytes.len - 8 and chunk + (chunk % 2) == bytes.len - 20;
}

pub const Prepared = struct {
    layout: rules.Plan,
    crops: [rules.max_cells + 1][]u8 = undefined,
    count: usize = 0,
    pub fn deinit(self: *Prepared, a: A) void {
        for (self.crops[0..self.count]) |crop| a.free(crop);
    }
};

pub fn prepare(a: A, bytes: []const u8, max_crop_bytes: usize, control: image.work_control.Control) !?Prepared {
    try control.check();
    const scope = image.work_control.Scope.enter(control);
    defer scope.deinit();
    const decoded = image.decodeStillRgbaLimited(a, bytes, .{ .max_pixels = rules.max_pixels, .max_rgba_bytes = 4 * rules.max_pixels }) catch |err| switch (err) {
        error.PngDecodeFailed, error.UnsupportedPngFormat, error.WebpDecodeFailed, error.UnsupportedWebpFormat, error.AnimatedWebpUnsupported => return error.ImageDecodeFailed,
        else => return err,
    };
    defer a.free(decoded.rgba);
    const layout = try rules.planRgba(a, decoded.rgba, decoded.width, decoded.height, control) orelse return null;
    var result = Prepared{ .layout = layout };
    errdefer result.deinit(a);
    for (layout.regions[0..layout.len]) |region| {
        try control.check();
        const box = region.box;
        const w = box.right - box.left;
        const h = box.bottom - box.top;
        // White padding is synthesized so neighbouring rules never enter the
        // crop. Every pixel within the original ink bounds is copied verbatim.
        const pad_x: usize = @min(12, (decoded.width - w) / 2);
        const pad_y: usize = @min(12, (decoded.height - h) / 2);
        const stride = (w + pad_x * 2) * 4;
        const data = try a.alloc(u8, stride * (h + pad_y * 2));
        defer a.free(data);
        @memset(data, 255);
        for (0..h) |y| {
            if (y % 16 == 0) try control.check();
            const start = ((y + box.top) * decoded.width + box.left) * 4;
            @memcpy(data[(y + pad_y) * stride + pad_x * 4 ..][0 .. 4 * w], decoded.rgba[start..][0 .. 4 * w]);
        }
        result.crops[result.count] = try image.png.encodeRgbaWithOptions(a, a, @intCast(w + 2 * pad_x), @intCast(h + 2 * pad_y), data, .{ .max_output_bytes = max_crop_bytes });
        result.count += 1;
    }
    try control.check();
    return result;
}

pub const TextSpan = struct { cell: rules.Cell, start: usize, end: usize };
pub const Result = struct {
    rows: usize,
    columns: usize,
    cells: [rules.max_cells]TextSpan = undefined,
    count: usize = 0,
};

test "dense ruled form preserves grid topology, isolated ink, and footer" {
    const a = std.testing.allocator;
    const img = @import("antfly_image");
    for ([_][]const u8{ @embedFile("../models/testdata/lightonocr3/dense-empty.png"), @embedFile("../models/testdata/lightonocr3/dense-marked.png") }, 0..) |fixture, i| {
        try std.testing.expect(candidate(fixture));
        var form = (try prepare(a, fixture, 1 << 20, img.work_control.Control{})).?;
        defer form.deinit(a);
        try std.testing.expectEqual(@as(usize, 47), form.layout.rows);
        try std.testing.expectEqual(@as(usize, 6), form.layout.columns);
        try std.testing.expectEqual(1 + i, form.count);
        try std.testing.expect(form.layout.regions[i].cell == null);
        if (i != 0) try std.testing.expectEqual(rules.Cell{ .row = 7, .column = 0 }, form.layout.regions[0].cell.?);
        const original = try img.png.decodeRgba(a, fixture);
        defer a.free(original.rgba);
        for (form.crops[0..form.count], form.layout.regions[0..form.count]) |bytes, region| {
            const crop = try img.png.decodeRgba(a, bytes);
            defer a.free(crop.rgba);
            const box = region.box;
            const w = box.right - box.left;
            for (0..box.bottom - box.top) |y| {
                const source = ((box.top + y) * original.width + box.left) * 4;
                const dest = ((12 + y) * crop.width + 12) * 4;
                try std.testing.expectEqualSlices(u8, original.rgba[source..][0 .. 4 * w], crop.rgba[dest..][0 .. 4 * w]);
            }
        }
    }
}

test "dense ruled form sends ambiguous rules and transparent pixels to the whole-page reader" {
    const a = std.testing.allocator;
    const fixture = @embedFile("../models/testdata/lightonocr3/dense-empty.png");
    const original = try image.png.decodeRgba(a, fixture);
    defer a.free(original.rgba);
    // Single antialiased mark adjoining the first vertical rule, dark ink at a
    // crossing, and a transparent pixel each invalidate the structural proof.
    for ([_]struct { x: usize, y: usize, value: [4]u8 }{
        .{ .x = 106, .y = 125, .value = .{ 254, 254, 254, 255 } },
        .{ .x = 105, .y = 114, .value = .{ 0, 0, 0, 255 } },
        .{ .x = 105, .y = 114, .value = .{ 200, 200, 200, 255 } },
        .{ .x = 0, .y = 0, .value = .{ 255, 255, 255, 0 } },
    }) |edit| {
        const pixel = original.rgba[(edit.y * original.width + edit.x) * 4 ..][0..4];
        const saved = pixel.*;
        pixel.* = edit.value;
        defer pixel.* = saved;
        try std.testing.expect((try rules.planRgba(a, original.rgba, original.width, original.height, image.work_control.Control{})) == null);
    }
    // A one-level isolated mark inside the cell is retained, even though
    // threshold-based binarization would classify it as paper.
    original.rgba[(125 * original.width + 120) * 4] = 254;
    const faint = (try rules.planRgba(a, original.rgba, original.width, original.height, image.work_control.Control{})).?;
    try std.testing.expectEqual(rules.Cell{ .row = 0, .column = 0 }, faint.regions[0].cell.?);
}

test "dense ruled form reads simple lossless WebP with the same occupied cell" {
    const fixture = @embedFile("../models/testdata/lightonocr3/dense-marked.webp");
    try std.testing.expect(candidate(fixture));
    var prepared = (try prepare(std.testing.allocator, fixture, 1 << 20, .{})).?;
    defer prepared.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 47), prepared.layout.rows);
    try std.testing.expectEqual(@as(usize, 6), prepared.layout.columns);
    try std.testing.expectEqual(@as(usize, 2), prepared.count);
    try std.testing.expectEqual(rules.Cell{ .row = 7, .column = 0 }, prepared.layout.regions[0].cell.?);
    try std.testing.expect(prepared.layout.regions[1].cell == null);
}

test "dense ruled form reports corrupt candidate as an image decode failure" {
    var bytes = @embedFile("../models/testdata/lightonocr3/dense-empty.png").*;
    bytes[29] ^= 1; // IHDR CRC, outside the geometry used to identify candidates.
    try std.testing.expect(candidate(&bytes));
    try std.testing.expectError(error.ImageDecodeFailed, prepare(std.testing.allocator, &bytes, bytes.len, .{}));
}

test "dense ruled form bounds crop encoding to the reader media limit" {
    const fixture = @embedFile("../models/testdata/lightonocr3/dense-marked.png");
    try std.testing.expectError(error.ImageTooLarge, prepare(std.testing.allocator, fixture, 64, .{}));
}

test "dense ruled form keeps a single spanning note and footer and rejects unaccounted ink" {
    const a = std.testing.allocator;
    const w = 81;
    const h = 411;
    const rgba = try a.alloc(u8, w * h * 4);
    defer a.free(rgba);
    @memset(rgba, 255);
    const ink = struct {
        fn set(buf: []u8, x: usize, y: usize, shade: u8) void {
            @memset(buf[(y * w + x) * 4 ..][0..3], shade);
        }
    }.set;
    // 20 rows, four columns. The note in row seven crosses every divider.
    for (0..401) |y| for (0..w) |x| {
        if (y % 20 == 0 or (x % 20 == 0 and (x == 0 or x == 80 or y <= 140 or y >= 160))) ink(rgba, x, y, 160);
    };
    ink(rgba, 35, 405, 0);
    const control = image.work_control.Control{};
    const blank = (try rules.planRgba(a, rgba, w, h, control)).?;
    try std.testing.expectEqual(1, blank.len);
    try std.testing.expect(blank.regions[0].cell == null);
    for (12..69) |x| ink(rgba, x, 150, 0);
    const plan = (try rules.planRgba(a, rgba, w, h, control)).?;
    try std.testing.expectEqual(2, plan.len);
    try std.testing.expectEqual(rules.Cell{ .row = 7, .column = 0, .column_span = 4 }, plan.regions[0].cell.?);
    try std.testing.expectEqual(rules.Box{ .left = 0, .right = w, .top = 141, .bottom = 160 }, plan.regions[0].box);
    try std.testing.expect(plan.regions[1].cell == null);

    // A faint mark elsewhere, a dark crossing and a second missing
    // divider cannot silently disappear under the spanning-row path.
    for ([_][4]usize{ .{ 11, 230, 254, 255 }, .{ 40, 240, 0, 160 }, .{ 20, 250, 255, 160 } }) |edit| {
        ink(rgba, edit[0], edit[1], @intCast(edit[2]));
        try std.testing.expect((try rules.planRgba(a, rgba, w, h, control)) == null);
        ink(rgba, edit[0], edit[1], @intCast(edit[3]));
    }
    // One intact internal rule rules out a full-width span.
    for (141..160) |y| ink(rgba, 40, y, 160);
    try std.testing.expect((try rules.planRgba(a, rgba, w, h, control)) == null);
}
