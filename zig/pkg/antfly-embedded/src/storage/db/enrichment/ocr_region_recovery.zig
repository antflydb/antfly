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

//! Conservative layout recovery for sparse PDF pages. Every visible pixel
//! belongs to one crop and cropped regions retain top-to-bottom order.
const std = @import("std");

pub const max_regions = 8;
pub const Box = struct {
    left: u32,
    top: u32,
    right: u32,
    bottom: u32,

    pub fn rasterBbox(self: Box) [4]f64 {
        return .{ @floatFromInt(self.left), @floatFromInt(self.top), @floatFromInt(self.right), @floatFromInt(self.bottom) };
    }
};

pub const Plan = struct {
    boxes: [max_regions]Box = undefined,
    count: usize = 0,
    require_text_per_band: bool = false,

    /// A detector needs context around small marks beside table rules. Bound
    /// each observation by the gap to its neighbors so no glyph is read twice
    /// and the total sampled area cannot exceed one page.
    pub fn readerContext(self: *const Plan, i: usize, width: u32, height: u32) Box {
        const ink = self.boxes[i];
        const row_top = if (i == 0) 0 else self.boxes[i - 1].bottom + (ink.top -| self.boxes[i - 1].bottom) / 2;
        const row_bottom = if (i + 1 == self.count) height else ink.bottom + (self.boxes[i + 1].top -| ink.bottom) / 2;
        const w = @min(width, @max(ink.right - ink.left, width / 3));
        const h = @min(row_bottom - row_top, @max(ink.bottom - ink.top, height / 12));
        const x = @min(width - w, ink.left -| ((w - (ink.right - ink.left)) / 2));
        const y = @max(row_top, @min(row_bottom - h, ink.top -| ((h - (ink.bottom - ink.top)) / 2)));
        return .{ .left = x, .right = x + w, .top = y, .bottom = y + h };
    }

    pub fn hasReferenceForBands(self: Plan, reference: []const u8) bool {
        if (!self.require_text_per_band) return true;
        var tokens = std.mem.tokenizeAny(u8, reference, &std.ascii.whitespace);
        for (0..self.count) |_| _ = tokens.next() orelse return false;
        return true;
    }
};

/// Keep the outline of each band without retaining any page-sized scratch.
fn addRow(bands: *Plan, left: u32, right: u32, y: u32, gap: u32, limit: u8) bool {
    if (bands.count == 0 or y - bands.boxes[bands.count - 1].bottom >= gap) {
        if (bands.count == limit) return false;
        bands.boxes[bands.count] = .{ .left = left, .right = right, .top = y, .bottom = y + 1 };
        bands.count += 1;
    } else {
        const box = &bands.boxes[bands.count - 1];
        box.left = @min(box.left, left);
        box.right = @max(box.right, right);
        box.bottom = y + 1;
    }
    return true;
}

fn padBox(box: *Box, width: u32, height: u32, pad: u32) void {
    box.left -|= pad;
    box.top -|= pad;
    box.right = @min(width, box.right +| pad);
    box.bottom = @min(height, box.bottom +| pad);
}

/// Scan a validated RGBA raster a row at a time. Exact white and fully
/// transparent pixels are the only pixels eligible for omission. Noise,
/// illustrations and dense pages may rule out recovery.
pub fn plan(rgba: []const u8, width: u32, height: u32, stride: usize, limit: u8, owner: anytype) !?Plan {
    if (width == 0 or height == 0 or limit == 0 or limit > max_regions) return null;
    const row_bytes = std.math.mul(usize, width, 4) catch return null;
    if (stride < row_bytes or (rgba.len -| row_bytes) / stride < height - 1 or rgba.len < row_bytes) return null;
    var result = Plan{};
    var marks: u64 = 0;
    const gap = @max(8, height / 32);
    const dense_gap = @max(8, height / 64);
    var separated = Plan{ .require_text_per_band = true };
    var fits = true;
    for (0..height) |y| {
        if (y % 32 == 0) try owner.check();
        const row = rgba[y * stride ..][0..row_bytes];
        var left: u32 = width;
        var right: u32 = 0;
        for (0..width) |x| {
            const p = row[x * 4 ..][0..4];
            if (p[3] == 0 or (p[0] == 255 and p[1] == 255 and p[2] == 255)) continue;
            marks += 1;
            left = @min(left, @as(u32, @intCast(x)));
            right = @intCast(x + 1);
        }
        if (right == 0) continue;
        if (!addRow(&result, left, right, @intCast(y), gap, limit)) return null;
        if (fits) fits = addRow(&separated, left, right, @intCast(y), dense_gap, limit);
    }
    if (result.count == 0) return null;
    const page_area = @as(u64, width) * height;
    if (marks > page_area / 3) {
        // A photograph and a footer can be independent reader inputs. Only
        // separate at fully blank rows. Keep the whole photograph, including
        // writing inside it. Disjoint padded bands bound total input to one page.
        if (!fits or separated.count < 2) return null;
        for (separated.boxes[0..separated.count]) |*box| padBox(box, width, height, @min(16, dense_gap / 2));
        return separated;
    }
    // A ruled form can connect many text lines into one tall band. Partition
    // it at low-ink seams. Overlap protects glyphs at each seam. The final
    // transcript still has to match in order, including across overlaps.
    var strips = Plan{};
    for (result.boxes[0..result.count]) |band| {
        var top = band.top;
        const target = @max(64, height / 4);
        while (band.bottom - top > target + target / 2) {
            if (strips.count + 1 >= limit) return null;
            const center = top + target;
            var cut = center;
            var lowest: u32 = std.math.maxInt(u32);
            const radius = @max(1, target / 8);
            for (center - radius..center + radius + 1) |y| {
                if (y % 32 == 0) try owner.check();
                const row = rgba[y * stride ..][0..row_bytes];
                var ink: u32 = 0;
                for (band.left..band.right) |x| {
                    const px = row[x * 4 ..][0..4];
                    if (px[3] != 0 and @min(px[0], px[1], px[2]) < 224) ink += 1;
                }
                if (ink < lowest) {
                    cut = @intCast(y);
                    lowest = ink;
                }
            }
            if (lowest > @max(2, (band.right - band.left) / 16)) return null;
            strips.boxes[strips.count] = .{ .left = band.left, .right = band.right, .top = top, .bottom = cut };
            strips.count += 1;
            top = cut;
        }
        if (strips.count == limit) return null;
        strips.boxes[strips.count] = .{ .left = band.left, .right = band.right, .top = top, .bottom = band.bottom };
        strips.count += 1;
    }
    const pad = @min(16, gap / 2);
    var pixels: u64 = 0;
    for (strips.boxes[0..strips.count]) |*box| {
        padBox(box, width, height, pad);
        const area = @as(u64, box.right - box.left) * (box.bottom - box.top);
        if (area > page_area / 2) return null;
        pixels += area;
    }
    return if (pixels <= page_area) strips else null;
}

/// Preserve digits, punctuation, case and token boundaries; allow layout to
/// change whitespace only. Uncorroborated output remains a failed OCR page.
pub const Corroboration = struct {
    expected: std.mem.TokenIterator(u8, .any),
    matched: bool = false,

    pub fn init(text: []const u8) Corroboration {
        return .{ .expected = std.mem.tokenizeAny(u8, text, &std.ascii.whitespace) };
    }

    /// Each crop is a complete band. A mismatch cannot be repaired by
    /// appending another band, so stop before scheduling its reader call.
    pub fn accept(self: *Corroboration, text: []const u8) bool {
        var words = std.mem.tokenizeAny(u8, text, &std.ascii.whitespace);
        while (words.next()) |word| {
            if (!std.mem.eql(u8, self.expected.next() orelse return false, word)) return false;
            self.matched = true;
        }
        return true;
    }

    pub fn complete(self: Corroboration) bool {
        var remaining = self.expected;
        return self.matched and remaining.next() == null;
    }
};

/// A candidate can locate a retained phrase only when its complete words
/// occur exactly once. UTF-8 offsets always index the original page text.
pub fn uniqueSourceSpan(alloc: std.mem.Allocator, source: []const u8, candidate: []const u8) !?[2]u32 {
    if (candidate.len == 0 or candidate.len > source.len or candidate.len > std.math.maxInt(u32)) return null;
    // Reuse matched prefixes when a repeated phrase overlaps itself. Even
    // matches inside long unbroken words must cost only one page scan.
    var short: [128]u32 = undefined;
    const prefix = if (candidate.len <= short.len) short[0..candidate.len] else try alloc.alloc(u32, candidate.len);
    defer if (candidate.len > short.len) alloc.free(prefix);
    prefix[0] = 0;
    var matched: u32 = 0;
    for (candidate[1..], 1..) |byte, i| {
        while (matched > 0 and byte != candidate[matched]) matched = prefix[matched - 1];
        if (byte == candidate[matched]) matched += 1;
        prefix[i] = matched;
    }
    matched = 0;
    var found: ?[2]u32 = null;
    for (source, 0..) |byte, i| {
        while (matched > 0 and byte != candidate[matched]) matched = prefix[matched - 1];
        if (byte == candidate[matched]) matched += 1;
        if (matched < candidate.len) continue;
        matched = prefix[matched - 1];
        const end = i + 1;
        const start = end - candidate.len;
        if (start != 0 and !std.ascii.isWhitespace(source[start - 1])) continue;
        if (end != source.len and !std.ascii.isWhitespace(source[end])) continue;
        if (found != null) return null;
        const to = std.math.cast(u32, end) orelse return null;
        found = .{ @intCast(start), to };
    }
    return found;
}

/// The same source bytes cannot belong to two disjoint locations.
pub fn conflictsWithRegion(candidate: anytype, observed: @TypeOf(candidate)) bool {
    if (candidate.span[1] <= observed.span[0] or observed.span[1] <= candidate.span[0]) return false;
    const c = candidate.bbox;
    const o = observed.bbox;
    return c[2] <= o[0] or o[2] <= c[0] or c[3] <= o[1] or o[3] <= c[1];
}

test "partial generation grounds only unique complete words in retained text" {
    const region: struct { span: [2]u32, bbox: [4]f64 } = .{ .span = .{ 2, 7 }, .bbox = .{ 0, 10, 20, 20 } };
    try std.testing.expect(conflictsWithRegion(region, .{ .span = .{ 0, 8 }, .bbox = .{ 0, 50, 20, 60 } }));
    try std.testing.expect(!conflictsWithRegion(region, .{ .span = .{ 7, 8 }, .bbox = .{ 0, 50, 20, 60 } }));
    try std.testing.expect(!conflictsWithRegion(region, .{ .span = .{ 0, 8 }, .bbox = .{ 0, 9, 30, 21 } }));
    try std.testing.expectEqual([2]u32{ 3, 8 }, (try uniqueSourceSpan(std.testing.allocator, "é label later", "label")).?);
    for ([_][]const u8{ "echo", "pref", "guess", "" }) |candidate|
        try std.testing.expect((try uniqueSourceSpan(std.testing.allocator, "echo echo prefix", candidate)) == null);
    try std.testing.expect((try uniqueSourceSpan(std.testing.allocator, "a a a", "a a")) == null);
    const repeated: [256]u8 = @splat('a');
    const source = repeated ++ repeated ++ " " ++ repeated;
    try std.testing.expectEqual([2]u32{ 513, 769 }, (try uniqueSourceSpan(std.testing.allocator, source, &repeated)).?);
}

fn corroborated(expected: []const u8, actual: []const u8) bool {
    var check = Corroboration.init(expected);
    return check.accept(actual) and check.complete();
}

test "region recovery covers every mark, preserves raster geometry and rejects partial plans" {
    const Owner = struct {
        pub fn check(_: @This()) !void {}
    };
    var px: [64 * 64 * 4]u8 = @splat(255);
    px[(2 * 64 + 3) * 4] = 254;
    px[(60 * 64 + 21) * 4] = 0;
    const p = (try plan(&px, 64, 64, 256, 2, Owner{})).?;
    try std.testing.expectEqual(@as(usize, 2), p.count);
    try std.testing.expectEqual([4]f64{ 0, 0, 8, 7 }, p.boxes[0].rasterBbox());
    try std.testing.expect((try plan(&px, 64, 64, 256, 1, Owner{})) == null);
    @memset(&px, 16);
    try std.testing.expect((try plan(&px, 64, 64, 256, 8, Owner{})) == null);
    try std.testing.expect(corroborated("A 123\n-4", "A\t123 -4"));
    try std.testing.expect(!corroborated("A 123 -4", "A 123 4"));
    try std.testing.expect(!corroborated("A B", "A"));
    try std.testing.expect(!corroborated("A B", "A B extra"));
}

test "region planning honors cancellation and rejects truncated raster rows" {
    const Canceled = struct {
        pub fn check(_: @This()) !void {
            return error.Canceled;
        }
    };
    const pixels: [64]u8 = @splat(255);
    try std.testing.expectError(error.Canceled, plan(&pixels, 4, 4, 16, 1, Canceled{}));
    try std.testing.expect(try plan(pixels[0..63], 4, 4, 16, 1, Canceled{}) == null);
}

test "sparse ruled forms use bounded overlapping crops and require every reference token" {
    const Owner = struct {
        pub fn check(_: @This()) !void {}
    };
    var image: [64 * 384 * 4]u8 = @splat(255);
    for (8..375) |y| {
        image[(y * 64 + 15) * 4] = 0;
        image[(y * 64 + 45) * 4] = 0;
    }
    const result = (try plan(&image, 64, 384, 256, 8, Owner{})).?;
    try std.testing.expect(result.count > 1);
    try std.testing.expect(try plan(&image, 64, 384, 256, 1, Owner{}) == null);
    for (8..375) |y| for ([_]u32{ 15, 45 }) |x| {
        const included = for (result.boxes[0..result.count]) |box| {
            if (x >= box.left and x < box.right and y >= box.top and y < box.bottom) break true;
        } else false;
        try std.testing.expect(included);
    };
    var reference = Corroboration.init("AB 12");
    try std.testing.expect(reference.accept("") and reference.accept("AB"));
    try std.testing.expect(!reference.complete());
    try std.testing.expect(reference.accept("12") and reference.complete());
    try std.testing.expect(!reference.accept("extra"));
}

test "dense photograph and footer require separate complete bands within the reader budget" {
    const Owner = struct {
        pub fn check(_: @This()) !void {}
    };
    const width = 192;
    const height = 512;
    var rgba: [width * height * 4]u8 = @splat(255);
    for (4..480) |y| for (0..width) |x| {
        rgba[(y * width + x) * 4 + 1] = 32;
    };
    rgba[(489 * width + 178) * 4] = 0;
    const p = (try plan(&rgba, width, height, width * 4, 2, Owner{})).?;
    try std.testing.expectEqual(@as(usize, 2), p.count);
    try std.testing.expect(!p.hasReferenceForBands("FOOTER"));
    try std.testing.expect(p.hasReferenceForBands("LABEL FOOTER"));
    try std.testing.expect(p.boxes[0].right == width and p.boxes[0].top <= 4 and p.boxes[0].bottom >= 480);
    try std.testing.expect(p.boxes[1].left <= 178 and p.boxes[1].right > 178 and p.boxes[1].top <= 489 and p.boxes[1].bottom > 489);
    try std.testing.expect(p.boxes[0].bottom <= p.boxes[1].top);
    try std.testing.expect((try plan(&rgba, width, height, width * 4, 1, Owner{})) == null);
    // A faint line across the gutter joins the two bands.
    for (480..489) |y| rgba[(y * width + 12) * 4] = 254;
    try std.testing.expect((try plan(&rgba, width, height, width * 4, 5, Owner{})) == null);
}

test "ruled reader context preserves each band and never includes neighboring text" {
    var p = Plan{ .count = 3 };
    p.boxes[0] = .{ .left = 9, .right = 17, .top = 0, .bottom = 6 };
    p.boxes[1] = .{ .left = 40, .right = 80, .top = 14, .bottom = 29 };
    p.boxes[2] = .{ .left = 888, .right = 900, .top = 880, .bottom = 900 };
    var last: u32 = 0;
    for (p.boxes[0..p.count], 0..) |ink, i| {
        const c = p.readerContext(i, 900, 900);
        try std.testing.expect(c.top >= last and c.top <= ink.top and c.bottom >= ink.bottom and c.bottom <= 900);
        try std.testing.expect(c.left <= ink.left and c.right >= ink.right and c.right <= 900);
        try std.testing.expectEqual(@as(u32, 300), c.right - c.left);
        last = c.bottom;
    }
}

/// Cheap stroke projections nominate a crop, never a replacement transcript.
/// Require several tiles with short strokes across multiple scanlines, off
/// the footer. A flat image or isolated grid rules cannot meet that test.
pub const Photo = struct { box: Box, sideways: bool };
pub fn photo(rgba: []const u8, w: u32, h: u32, stride: usize, owner: anytype) !?Photo {
    if (w < 192 or h < 192 or w > 8192 or h > 8192 or stride < @as(usize, w) * 4 or rgba.len / stride < h) return null;
    const tile = 48;
    var bounds = Box{ .left = w, .top = h, .right = 0, .bottom = 0 };
    var count: u32 = 0;
    var vertical: u32 = 0;
    var horizontal: u32 = 0;
    var y: u32 = 0;
    while (y + tile <= h * 9 / 10) : (y += tile) {
        try owner.check();
        var x: u32 = 0;
        while (x + tile <= w) : (x += tile) {
            var rows: [tile]u8 = @splat(0);
            var cols: [tile]u8 = @splat(0);
            for (2..tile - 2) |j| for (2..tile - 2) |i| {
                const k = (y + j) * stride + (x + i) * 4;
                const v: u16 = rgba[k + 1];
                if (v >= 215 or rgba[k + 3] != 255) continue;
                if (rgba[k - 8 + 1] >= v + 19 and rgba[k + 8 + 1] >= v + 16) rows[j] += 1;
                if (rgba[k - 2 * stride + 1] >= v + 19 and rgba[k + 2 * stride + 1] >= v + 16) cols[i] += 1;
            };
            var r: u32 = 0;
            var c: u32 = 0;
            for (rows, cols) |a, b| {
                if (a >= 3 and a <= 12) r += 1;
                if (b >= 3 and b <= 12) c += 1;
            }
            if (@max(r, c) < 5 or @max(r, c) > 37) continue;
            horizontal += r;
            vertical += c;
            count += 1;
            bounds.left = @min(bounds.left, x);
            bounds.top = @min(bounds.top, y);
            bounds.right = @max(bounds.right, x + tile);
            bounds.bottom = @max(bounds.bottom, y + tile);
        }
    }
    if (count < 5 or bounds.right - bounds.left < tile * 3 or bounds.bottom - bounds.top < tile * 2) return null;
    padBox(&bounds, w, h, tile);
    return .{ .box = bounds, .sideways = vertical > horizontal * 2 };
}

pub fn quarterTurn(a: std.mem.Allocator, bytes: []const u8, w: u32, h: u32, stride: usize, clockwise: bool, owner: anytype) ![]u8 {
    if (w == 0 or h == 0 or w > 8192 or h > 8192 or stride < @as(usize, w) * 4 or bytes.len < @as(usize, h - 1) *| stride +| @as(usize, w) * 4) return error.InvalidArgument;
    const rotated = try a.alloc(u8, @as(usize, w) * h * 4);
    errdefer a.free(rotated);
    for (0..h) |y| {
        if (y % 32 == 0) try owner.check();
        for (0..w) |x| {
            const dest = if (clockwise) x * h + h - 1 - y else (w - 1 - x) * h + y;
            @memcpy(rotated[dest * 4 ..][0..4], bytes[y * stride + x * 4 ..][0..4]);
        }
    }
    return rotated;
}

test "OCR quality photo detector excludes footer and honors padded strides and orientation" {
    const a = std.testing.allocator;
    const owner = struct {
        pub fn check(_: @This()) !void {}
    }{};
    const pixels = try a.alloc(u8, 400 * 404 * 4);
    defer a.free(pixels);
    @memset(pixels, 255);
    @memset(pixels[380 * 404 * 4 ..], 0);
    try std.testing.expect((try photo(pixels, 400, 400, 404 * 4, owner)) == null);
    for (1..5) |tx| for (1..4) |ty| {
        for (6..20) |xx| for (0..4) |i| {
            const k = ((ty * 48 + 5 + i * 7) * 404 + tx * 48 + xx) * 4;
            @memset(pixels[k..][0..3], 0);
        };
    };
    const selected = (try photo(pixels, 400, 400, 404 * 4, owner)).?;
    try std.testing.expect(selected.sideways);
    try std.testing.expect(selected.box.bottom < 380);
    const rotated = try quarterTurn(a, pixels, 400, 400, 404 * 4, true, owner);
    defer a.free(rotated);
    const restored = try quarterTurn(a, rotated, 400, 400, 400 * 4, false, owner);
    defer a.free(restored);
    for (0..400) |i| try std.testing.expectEqualSlices(u8, pixels[i * 404 * 4 ..][0..1600], restored[i * 1600 ..][0..1600]);
}
