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

//! Full-resolution ink envelope. Empty means every pixel was opaque
//! white. A standard crop removes only white margins. Never classify a
//! photograph as empty from density, color, size or a missing OCR hit.
const std = @import("std");
pub const Route = enum { blank, covered, region, uncertain };
pub const Box = [4]u32;
pub const Decision = union(enum) { blank, region: Box, uncertain };
pub fn detect(bytes: []const u8, w: u32, h: u32, stride: usize, owner: anytype) !Decision {
    try owner.check();
    if (w < 64 or h < 64 or @as(u64, w) * h > 4 * 1024 * 1024 or stride < w * 4 or bytes.len / stride < h) return .uncertain;
    var x0 = w;
    var y0 = h;
    var x1: u32 = 0;
    var y1: u32 = 0;
    var dark: usize = 0;
    for (0..h) |y| {
        if (y % 32 == 0) try owner.check();
        const row = bytes[y * stride ..][0 .. w * 4];
        // Even a single mark near both extremes rules out a useful crop.
        // All remaining pixels can only enlarge the envelope.
        if (x1 > 0 and (x1 - x0) * (y1 - y0) > w * h / 2) return .uncertain;
        for (0..w) |x| {
            const px = row[x * 4 ..][0..4];
            if (px[3] != 255) return .uncertain;
            if (std.mem.readInt(u32, px, .little) == 0xffffffff) continue;
            if (@min(px[0], px[1], px[2]) < 192) dark += 1;
            x0 = @min(x0, @as(u32, @intCast(x)));
            y0 = @min(y0, @as(u32, @intCast(y)));
            x1 = @max(x1, @as(u32, @intCast(x + 1)));
            y1 = @intCast(y + 1);
        }
    }
    if (x1 == 0) return .blank;
    if (dark < 32 or x1 - x0 < 8 or y1 - y0 < 8 or x0 == 0 or y0 == 0 or x1 == w or y1 == h) return .uncertain;
    const pad = @max(32, @max(w, h) / 32);
    const b = Box{ x0 -| pad, y0 -| pad, @min(w, x1 + pad), @min(h, y1 + pad) };
    const cw = b[2] - b[0];
    const ch = b[3] - b[1];
    if (cw < 128 or ch < 128 or @max(cw, ch) > 4 * @min(cw, ch) or cw * ch > w * h / 2) return .uncertain;
    return .{ .region = b };
}
pub fn readerPixels(route: Route, box: ?Box, w: u32, h: u32) u64 {
    return switch (route) {
        .blank, .covered => 0,
        .region => @as(u64, box.?[2] - box.?[0]) * (box.?[3] - box.?[1]),
        .uncertain => @as(u64, w) * h,
    };
}
pub fn translate(box: Box, raw: ?[4]f64) ?[4]f64 {
    const b = raw orelse return null;
    for (b) |v| if (!std.math.isFinite(v)) return null;
    const x: f64 = @floatFromInt(box[0]);
    const y: f64 = @floatFromInt(box[1]);
    if (b[0] < 0 or b[1] < 0 or b[0] >= b[2] or b[1] >= b[3] or b[2] > @as(f64, @floatFromInt(box[2] - box[0])) or b[3] > @as(f64, @floatFromInt(box[3] - box[1]))) return null;
    return .{ x + b[0], y + b[1], x + b[2], y + b[3] };
}
const TestOwner = struct {
    pub fn check(_: @This()) !void {}
};
test "content aware OCR preserves every nonwhite pixel and rejects ambiguous frames" {
    const a = std.testing.allocator;
    const stride = 512 * 4 + 16;
    const bytes = try a.alloc(u8, stride * 512);
    defer a.free(bytes);
    @memset(bytes, 255);
    const owner = TestOwner{};
    try std.testing.expect(try detect(bytes, 512, 512, stride, owner) == .blank);
    bytes[3] = 254;
    try std.testing.expect(try detect(bytes, 512, 512, stride, owner) == .uncertain);
    bytes[3] = 255;
    bytes[64 * stride + 64 * 4] = 254;
    try std.testing.expect(try detect(bytes, 512, 512, stride, owner) == .uncertain);
    for (130..256) |y| for (132..242) |x| {
        bytes[y * stride + x * 4] = 0;
    };
    const b = (try detect(bytes, 512, 512, stride, owner)).region;
    try std.testing.expectEqual(Box{ 32, 32, 274, 288 }, b);
    try std.testing.expectEqual([4]f64{ 33, 34, 36, 37 }, translate(b, .{ 1, 2, 4, 5 }).?);
    try std.testing.expect(translate(b, .{ 0, 0, 250, 1 }) == null);
    bytes[511 * stride] = 1;
    try std.testing.expect(try detect(bytes, 512, 512, stride, owner) == .uncertain);
    try std.testing.expect(try detect(bytes[0..2], 512, 512, stride, owner) == .uncertain);
    const Cancel = struct {
        pub fn check(_: @This()) !void {
            return error.Canceled;
        }
    };
    try std.testing.expectError(error.Canceled, detect(bytes, 512, 512, stride, Cancel{}));
}

pub const ink_prefix = "too_short,ink_region:";
pub const panel_prefix = "too_short,panel_footer:";
pub fn cropBox(reason: ?[]const u8) ?Box {
    const raw = reason orelse return null;
    const prefix: []const u8 = if (std.mem.startsWith(u8, raw, panel_prefix)) panel_prefix else ink_prefix;
    if (!std.mem.startsWith(u8, raw, prefix)) return null;
    var fields = std.mem.splitScalar(u8, raw[prefix.len..], ':');
    var box: Box = undefined;
    for (&box) |*v| v.* = std.fmt.parseInt(u32, fields.next() orelse return null, 10) catch return null;
    if (fields.next() != null or box[0] >= box[2] or box[1] >= box[3]) return null;
    return box;
}

test "content aware OCR Grepstein layouts preserve labels, rotated signs, forms and scans" {
    const w = 512;
    const stride = w * 4;
    const a = std.testing.allocator;
    const rgba = try a.alloc(u8, stride * w);
    defer a.free(rgba);
    const Fixture = struct {
        fn rect(bytes: []u8, x: usize, y: usize, width: usize, height: usize) void {
            for (y..y + height) |row| for (x..x + width) |col| {
                const start = row * stride + col * 4;
                @memset(bytes[start..][0..3], 0);
            };
        }
    };
    const owner = TestOwner{};
    // A photographic page with a small footer cannot be dismissed as a blank.
    @memset(rgba, 255);
    Fixture.rect(rgba, 10, 12, 492, 455);
    Fixture.rect(rgba, 400, 499, 100, 6);
    try std.testing.expect(try detect(rgba, w, w, stride, owner) == .uncertain);
    // A rotated sign isolated in white space retains both lines.
    @memset(rgba, 255);
    for (0..10) |line| {
        Fixture.rect(rgba, 150, 120 + line * 14, 14, 9);
        Fixture.rect(rgba, 230, 120 + line * 14, 14, 9);
    }
    const crop = (try detect(rgba, w, w, stride, owner)).region;
    try std.testing.expect(crop[0] < 150 and crop[1] < 120 and crop[2] > 244 and crop[3] > 255);
    // A faint corner label prevents cutting the original down to the sign.
    rgba[0] = 254;
    try std.testing.expect(try detect(rgba, w, w, stride, owner) == .uncertain);
    // Ruled forms and full-page scans retain the page.
    @memset(rgba, 255);
    for (0..20) |row| Fixture.rect(rgba, 10, 12 + row * 24, 492, 1);
    try std.testing.expect(try detect(rgba, w, w, stride, owner) == .uncertain);
    @memset(rgba, 255);
    for (0..w) |row| rgba[row * stride + 1] = 250;
    try std.testing.expect(try detect(rgba, w, w, stride, owner) == .uncertain);
}

// A solid monochrome panel can drown out a small stamp. Only remove
// complete rows, retaining the full width and at least a quarter-width
// of context. A single different pixel in the black interior vetoes the
// crop. At the sides allow only the monotone antialiasing of an edge.
pub fn panelFooter(bytes: []const u8, w: u32, h: u32, stride: usize, expected: [4]f64, owner: anytype) !?Box {
    try owner.check();
    if (w < 512 or h < 512 or @as(u64, w) * h > 4 * 1024 * 1024 or stride < w * 4 or bytes.len / stride < h) return null;
    const height = (w + 3) / 4;
    if (height > h / 2) return null;
    const top = h - height;
    for (expected) |v| if (!std.math.isFinite(v)) return null;
    if (expected[0] < 0 or expected[2] > @as(f64, @floatFromInt(w)) or expected[1] < @as(f64, @floatFromInt(h - h / 16)) or
        expected[3] > @as(f64, @floatFromInt(h)) or expected[0] >= expected[2] or expected[1] >= expected[3]) return null;
    const black = std.mem.asBytes(&@as([16][4]u8, @splat(.{ 0, 0, 0, 255 })));
    if (!std.mem.eql(u8, bytes[(top / 2) * stride + w / 2 * 4 ..][0..4], black[0..4])) return null;
    // Find an isolated footer, inspecting every pixel below the seam.
    var x0 = w;
    var x1: u32 = 0;
    var y0 = h;
    var y1: u32 = 0;
    var y = h;
    while (y > h - h / 16) {
        y -= 1;
        if ((h - y) % 16 == 0) try owner.check();
        const row = bytes[y * stride ..][0 .. w * 4];
        var x: u32 = 0;
        while (x < w) : (x += 1) {
            const px = row[x * 4 ..][0..4];
            if (px[3] != 255) return null;
            if (std.mem.readInt(u32, px, .little) == 0xffffffff) continue;
            x0 = @min(x, x0);
            x1 = @max(x + 1, x1);
            y0 = y;
            y1 = @max(y1, y + 1);
        }
        if (y1 != 0 and y0 - y >= 2) break;
    }
    if (y1 == 0 or y0 - y < 2 or y1 - y0 < 6 or x1 - x0 < 16 or x1 - x0 > w / 3) return null;
    if (@as(f64, @floatFromInt(x0)) + 2 < expected[0] or @as(f64, @floatFromInt(y0)) + 2 < expected[1] or
        @as(f64, @floatFromInt(x1)) > expected[2] + 2 or @as(f64, @floatFromInt(y1)) > expected[3] + 2) return null;
    // Reject non-uniform interiors, colored pixels and transparency. An
    // optional white top margin must end within four rows. All omitted
    // rows after that must have a solid core, including the top of the crop.
    // The same PDF edge covers more pixels at higher render DPI.
    // Inspect at most half a percent per side, capped at six pixels.
    const edge: usize = @min(6, w / 200);
    var started = false;
    for (0..top + 1) |r| {
        if (r % 32 == 0) try owner.check();
        const row = bytes[r * stride ..][0 .. w * 4];
        if (!started and r < 4 and std.mem.allEqual(u8, row, 255)) continue;
        started = true;
        var left: u8 = 255;
        var right: u8 = 255;
        for (0..edge) |i| {
            const l = row[i * 4 ..][0..4];
            const rr = row[(w - 1 - i) * 4 ..][0..4];
            if (l[3] != 255 or l[0] != l[1] or l[1] != l[2] or l[0] > left or
                rr[3] != 255 or rr[0] != rr[1] or rr[1] != rr[2] or rr[0] > right) return null;
            left = l[0];
            right = rr[0];
        }
        var core = row[4 * edge .. row.len - 4 * edge];
        while (core.len >= black.len) : (core = core[black.len..]) if (!std.mem.eql(u8, core[0..black.len], black)) return null;
        if (!std.mem.eql(u8, core, black[0..core.len])) return null;
    }
    return .{ 0, top, w, h };
}

test "content aware OCR keeps the full footer and declines ambiguous panels" {
    const stride = 512 * 4 + 4;
    const pixels = try std.testing.allocator.alloc(u8, 512 * stride);
    defer std.testing.allocator.free(pixels);
    @memset(pixels, 255);
    for (1..497) |y| for (1..511) |x| {
        @memset(pixels[y * stride + x * 4 ..][0..3], 0);
    };
    for (500..508) |y| for (400..495) |x| {
        @memset(pixels[y * stride + x * 4 ..][0..3], 20);
    };
    const stamp = [4]f64{ 398, 498, 496, 510 };
    try std.testing.expectEqual(Box{ 0, 384, 512, 512 }, (try panelFooter(pixels, 512, 512, stride, stamp, TestOwner{})).?);
    for ([_]usize{ 67 * stride + 151 * 4, 150 * stride + 33 * 4 + 3, 280 * stride + 4, 510 * stride + 82 * 4 }) |pos| {
        pixels[pos] ^= 1;
        try std.testing.expect(try panelFooter(pixels, 512, 512, stride, stamp, TestOwner{}) == null);
        pixels[pos] ^= 1;
    }
    try std.testing.expect(try panelFooter(pixels, 512, 512, stride, .{ 10, 498, 110, 510 }, TestOwner{}) == null);
    try std.testing.expect(try panelFooter(pixels[0..8], 512, 512, stride, stamp, TestOwner{}) == null);
    const Cancel = struct {
        pub fn check(_: @This()) !void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, panelFooter(pixels, 512, 512, stride, stamp, Cancel{}));
}

test "content aware OCR scales the antialiased panel border and rejects stray edge marks" {
    const w = 1198;
    const h = 1024;
    const stride = w * 4;
    const pixels = try std.testing.allocator.alloc(u8, h * stride);
    defer std.testing.allocator.free(pixels);
    @memset(pixels, 255);
    for (0..990) |y| {
        const row = pixels[y * stride ..][0..stride];
        for (0..w - 5) |x| @memset(row[x * 4 ..][0..3], 0);
        @memset(row[(w - 5) * 4 ..][0..3], 24);
        @memset(row[(w - 4) * 4 ..][0..3], 198);
    }
    for (999..1018) |y| for (1020..1180) |x| {
        @memset(pixels[y * stride + x * 4 ..][0..3], 16);
    };
    const stamp = [4]f64{ 1018, 998, 1181, 1020 };
    try std.testing.expectEqual(Box{ 0, h - 300, w, h }, (try panelFooter(pixels, w, h, stride, stamp, TestOwner{})).?);
    const row = pixels[111 * stride ..][0..stride];
    @memset(row[(w - 6) * 4 ..][0..3], 1);
    try std.testing.expect(try panelFooter(pixels, w, h, stride, stamp, TestOwner{}) == null);
    @memset(row[(w - 6) * 4 ..][0..3], 0);
    @memset(row[(w - 4) * 4 ..][0..3], 12);
    try std.testing.expect(try panelFooter(pixels, w, h, stride, stamp, TestOwner{}) == null);
}
