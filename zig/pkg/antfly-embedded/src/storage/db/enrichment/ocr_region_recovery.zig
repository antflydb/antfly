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

//! Conservative layout recovery for sparse PDF pages. Transcription
//! bands partition a page. Review-only observations may overlap.
const std = @import("std");

pub const max_regions = 8;
pub const Box = struct {
    left: u32,
    top: u32,
    right: u32,
    bottom: u32,

    // Round outwards. A subpixel label must never disappear when mapping
    // between independently admitted renders of the same PDF page.
    pub fn rescale(self: Box, w: u32, h: u32, tw: u32, th: u32) ?Box {
        if (tw == 0 or th == 0 or self.left >= self.right or self.top >= self.bottom or self.right > w or self.bottom > h) return null;
        return .{ .left = @intCast(@as(u64, self.left) * tw / w), .top = @intCast(@as(u64, self.top) * th / h), .right = @intCast((@as(u64, self.right) * tw + w - 1) / w), .bottom = @intCast((@as(u64, self.bottom) * th + h - 1) / h) };
    }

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

// A sparse fallback cannot validate concatenated text. Keep the two
// observations separate. The overlap lets a reviewer compare boundary
// lines, even when the page has no detectable whitespace gutter.
pub fn reviewHalves(w: u32, h: u32, limit: u8) ?Plan {
    if (limit < 2 or @min(w, h) < 384 or @max(w, h) > 8192) return null;
    var result = Plan{ .count = 2 };
    const extent = @max(w, h);
    const margin = @min(96, extent / 16);
    const low = extent / 2 - margin;
    const high = extent / 2 + margin;
    result.boxes[0] = .{ .left = 0, .top = 0, .right = if (w > h) high else w, .bottom = if (w > h) h else high };
    result.boxes[1] = .{ .left = if (w > h) low else 0, .top = if (w > h) 0 else low, .right = w, .bottom = h };
    return result;
}

test "content aware OCR bounds overlapping review observations" {
    const check = std.testing.expect;
    try check(reviewHalves(1024, 2000, 1) == null);
    try check(reviewHalves(200, 800, 2) == null);
    const portrait = reviewHalves(1024, 2001, 4).?;
    try check(portrait.count == 2 and portrait.boxes[0].bottom == 1096 and portrait.boxes[1].top == 904 and portrait.boxes[1].bottom == 2001);
    const landscape = reviewHalves(2001, 1024, 2).?;
    try check(landscape.boxes[0].right == 1096 and landscape.boxes[1].left == 904 and landscape.boxes[1].bottom == 1024);
}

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

const detail_tile = 48;

/// Source boxes describe evidence and stable retry slots. Widening one
/// after planning can import a neighbor's text or an excluded footer.
/// Give thin strips a neutral margin at the transport boundary instead.
/// Keep one detail tile on each axis and a bounded long-to-short ratio
/// even at the maximum render size. No resampling or model-specific IDs.
pub const ReaderCanvas = struct {
    width: u32,
    height: u32,

    pub fn forCrop(w: u32, h: u32) ReaderCanvas {
        const short = @max(detail_tile, std.math.divCeil(u32, @max(w, h), 128) catch unreachable);
        return .{ .width = @max(w, short), .height = @max(h, short) };
    }

    pub fn copy(self: ReaderCanvas, dst: []u8, src: []const u8, w: u32, h: u32, pitch: usize, owner: anytype) !void {
        const stride = @as(usize, self.width) * 4;
        const row = @as(usize, w) * 4;
        const left = (self.width - w) / 2 * 4;
        const top = (self.height - h) / 2;
        for (0..self.height) |y| {
            if (y % 32 == 0) try owner.check();
            const line = dst[y * stride ..][0..stride];
            if (y < top or y >= top + h) {
                @memset(line, 255);
                continue;
            }
            @memset(line[0..left], 255);
            @memcpy(line[left..][0..row], src[(y - top) * pitch ..][0..row]);
            @memset(line[left + row ..], 255);
        }
    }
};

test "content aware OCR keeps thin recovery strips isolated in the reader canvas" {
    const Owner = struct {
        canceled: bool = false,
        pub fn check(self: @This()) !void {
            if (self.canceled) return error.Canceled;
        }
    };
    const a = std.testing.allocator;
    for ([_][2]u32{ .{ 841, 24 }, .{ 23, 139 }, .{ 3, 2 }, .{ 193, 57 }, .{ 8192, 1 } }) |size| {
        const w, const h = size;
        const canvas = ReaderCanvas.forCrop(w, h);
        try std.testing.expect(@min(canvas.width, canvas.height) >= detail_tile);
        try std.testing.expect(@max(canvas.width, canvas.height) <= 128 * @min(canvas.width, canvas.height));
        try std.testing.expectEqual(@max(w, h, @as(u32, detail_tile)), @max(canvas.width, canvas.height));
        const pitch = w * 4 + 8;
        const src = try a.alloc(u8, (h - 1) * pitch + w * 4);
        defer a.free(src);
        @memset(src, 0);
        for (0..h) |y| @memset(src[y * pitch ..][0 .. w * 4], @intCast(y + 1));
        const buf = try a.alloc(u8, canvas.width * canvas.height * 4);
        defer a.free(buf);
        try std.testing.expectError(error.Canceled, canvas.copy(buf, src, w, h, pitch, Owner{ .canceled = true }));
        try canvas.copy(buf, src, w, h, pitch, Owner{});
        const x0 = (canvas.width - w) / 2;
        const y0 = (canvas.height - h) / 2;
        for (0..canvas.height) |y| {
            const line = buf[y * canvas.width * 4 ..][0 .. canvas.width * 4];
            if (y < y0 or y >= y0 + h) {
                try std.testing.expect(std.mem.allEqual(u8, line, 255));
            } else {
                try std.testing.expect(std.mem.allEqual(u8, line[0 .. x0 * 4], 255));
                try std.testing.expect(std.mem.allEqual(u8, line[x0 * 4 ..][0 .. w * 4], @intCast(y - y0 + 1)));
                try std.testing.expect(std.mem.allEqual(u8, line[(x0 + w) * 4 ..], 255));
            }
        }
    }
}

/// Prefer a short printed heading inside a dark frame over texture elsewhere
/// in a photograph. Sample an uninterrupted light margin, dark surround and
/// several rows of separated strokes below it. Bound candidate work even on
/// adversarial stripes. Coordinates are in the admitted raster.
fn framedHeading(rgba: []const u8, w: u32, h: u32, stride: usize, owner: anytype) !?Box {
    var remaining: usize = 64;
    var y: u32 = 8;
    while (y < h * 9 / 10) : (y += 4) {
        try owner.check();
        const row = rgba[y * stride ..];
        var x: u32 = 0;
        while (x < w) {
            if (row[x * 4 + 1] < 144) {
                x += 1;
                continue;
            }
            const left = x;
            while (x < w and row[x * 4 + 1] >= 144) x += 1;
            const width = x - left;
            if (width < 96 or width > @min(768, w / 2)) continue;
            const pad = width / 14;
            const depth = width / 8;
            if (left < pad or x + pad > w or y < pad or y + depth >= h * 9 / 10) continue;
            if (row[(left - pad / 2) * 4 + 1] > 72 or row[(x + pad / 2) * 4 + 1] > 72) continue;
            const above = rgba[(y - pad) * stride ..];
            var dark: u32 = 0;
            for (0..10) |i| if (above[(left + width * i / 10) * 4 + 1] < 72) {
                dark += 1;
            };
            if (dark < 8) continue;
            if (remaining == 0) return null;
            remaining -= 1;
            var marked: usize = 0;
            for (y + 1..y + depth) |line| {
                const band = rgba[line * stride ..];
                var prev: usize = left;
                var strokes: usize = 0;
                for (left + pad..x - pad) |col| {
                    const at = col * 4 + 1;
                    const v: u16 = band[at];
                    if (col - prev < 4 or v >= 152 or band[at - 12] < v + 32 or band[at + 12] < v + 32) continue;
                    prev = col;
                    strokes += 1;
                }
                if (strokes >= 3) marked += 1;
            }
            if (marked >= 3 and marked * 2 < depth) {
                // The stroke probe only finds the top of a heading. A shallow
                // probe can clip the baseline and be shorter than one vision
                // patch group. Include at least one full detail tile of real
                // context, shifting up at the footer boundary. Use this box
                // for both the actual read and its review coordinates.
                const height = @max(detail_tile, pad + depth);
                const bottom = @min(h * 9 / 10, y - pad + height);
                return .{ .left = left - pad, .right = x + pad, .top = bottom - height, .bottom = bottom };
            }
        }
    }
    return null;
}

/// A failed full-page read with a native stamp is a poor reason to send
/// another entire photograph. Sample the background before narrowing the
/// alternate read. White scans, grids and ambiguous layouts keep their route.
/// This heuristic never certifies coverage or replaces literal text.
pub fn photoDetail(rgba: []const u8, w: u32, h: u32, stride: usize, owner: anytype) !?Photo {
    return detailForReview(rgba, w, h, stride, owner, false);
}

pub fn detailForReview(rgba: []const u8, w: u32, h: u32, stride: usize, owner: anytype, comptime both_axes: bool) !?Photo {
    if (w < 384 or h < 384 or w > 8192 or h > 8192 or stride < w * 4 or rgba.len < @as(usize, h - 1) *| stride +| @as(usize, w) * 4) return null;
    var mid: usize = 0;
    var samples: usize = 0;
    var tones: u16 = 0;
    var y: u32 = 8;
    while (y < h * 9 / 10) : (y += 16) {
        try owner.check();
        var x: u32 = 8;
        while (x < w) : (x += 16) {
            const k = y * stride + x * 4;
            const v = rgba[k + 1];
            samples += 1;
            if (rgba[k + 3] != 255 or v < 24 or v > 222) continue;
            mid += 1;
            tones |= @as(u16, 1) << @intCast(v / 16);
        }
    }
    if (mid * 2 < samples or @popCount(tones) < 7) return null;
    if (try framedHeading(rgba, w, h, stride, owner)) |box| return .{ .box = box, .sideways = false };
    // A rolling 3x3 tile score bounds scratch independently of page height.
    // Prefer clusters of short, dark strokes to long edges or one busy tile.
    const edge = detail_tile;
    // Accumulate both orientations from the same tile. A horizontal-only
    // search tends to prefer background texture over sideways labels.
    const Score = [2]u16;
    var rows: [3][8192 / edge]Score = @splat(@splat(@splat(0)));
    var best: u32 = 0;
    var result: ?Photo = null;
    for (0..h * 9 / 10 / edge) |ty| {
        try owner.check();
        for (0..w / edge) |tx| {
            var col: [edge]u8 = @splat(0);
            var score: Score = @splat(0);
            for (0..edge) |dy| {
                const start = (ty * edge + dy) * stride + tx * edge * 4;
                var n: u16 = 0;
                for (0..edge) |dx| {
                    const k = start + dx * 4 + 1;
                    const v: u16 = rgba[k];
                    if (v >= 180) continue;
                    if (dx >= 2 and dx + 2 < edge and rgba[k - 8] >= v + 26 and rgba[k + 8] >= v + 26) n += 1;
                    if (both_axes and dy >= 2 and dy + 2 < edge and rgba[k - 2 * stride] >= v + 26 and rgba[k + 2 * stride] >= v + 26) col[dx] += 1;
                }
                if (n >= 3 and n <= 14) score[0] += 1;
            }
            for (col) |n| if (n >= 3 and n <= 14) {
                score[1] += 1;
            };
            rows[ty % 3][tx] = score;
            if (tx < 2 or ty < 2) continue;
            var total: [2]u32 = @splat(0);
            var occupied: [2]u32 = @splat(0);
            for (&rows) |*row| for (row[tx - 2 .. tx + 1]) |v| {
                inline for (0..2) |axis| {
                    total[axis] += v[axis];
                    if (v[axis] >= 4) occupied[axis] += 1;
                }
            };
            // Only turn when there is a clear direction. A checksum-verified
            // barcode, when present, can resolve all four orientations.
            const sideways = total[1] > 2 * total[0];
            const axis: usize = @intFromBool(sideways);
            if (occupied[axis] < 3 or total[axis] < 24 or total[axis] <= best) continue;
            best = total[axis];
            var box = Box{ .left = @intCast((tx - 2) * edge), .top = @intCast((ty - 2) * edge), .right = @intCast((tx + 1) * edge), .bottom = @intCast((ty + 1) * edge) };
            padBox(&box, w, h, @max(edge, @min(w, h) / 8));
            result = .{ .box = box, .sideways = sideways };
        }
    }
    return result;
}

test "PDF evidence photo detail requires texture and clustered strokes" {
    const Owner = struct {
        pub fn check(_: @This()) !void {}
    };
    const pixels = try std.testing.allocator.alloc(u8, 512 * 512 * 4);
    defer std.testing.allocator.free(pixels);
    @memset(pixels, 255);
    try std.testing.expect(try photoDetail(pixels, 512, 512, 2048, Owner{}) == null);
    for (0..512) |row| for (0..512) |col| {
        pixels[(row * 512 + col) * 4 + 1] = @intCast(40 + (col / 16 % 10) * 16);
    };
    try std.testing.expect(try photoDetail(pixels, 512, 512, 2048, Owner{}) == null);
    for (110..220) |row| for (110..220) |col| {
        if (col % 8 == 0 and row % 7 < 4) pixels[(row * 512 + col) * 4 + 1] = 0;
    };
    const detail = (try photoDetail(pixels, 512, 512, 2048, Owner{})).?;
    try std.testing.expect(detail.box.left < 160 and detail.box.right > 160 and detail.box.bottom < 400);
    // A blank framed rectangle must not win over the busy tile above.
    for (260..380) |r| for (240..480) |c| {
        pixels[(r * 512 + c) * 4 + 1] = if (r >= 280 and c >= 260 and c < 460) 184 else 16;
    };
    try std.testing.expect(try framedHeading(pixels, 512, 512, 2048, Owner{}) == null);
    for (290..296) |r| for (310..410) |c| {
        if (c % 8 == 0) pixels[(r * 512 + c) * 4 + 1] = 40;
    };
    const title = (try photoDetail(pixels, 512, 512, 2048, Owner{})).?.box;
    try std.testing.expect(title.left <= 260 and title.right >= 460 and title.top < 290 and title.bottom >= 296 and title.bottom < 320);
    // A 123 px heading used to produce a 139 x 23 crop. The bottom
    // boundary must shift the context, never crop the actual strokes.
    for ([_]usize{ 32, 440 }) |start| {
        @memset(pixels, 16);
        for (start..start + 20) |r| for (180..303) |c| {
            pixels[(r * 512 + c) * 4 + 1] = if (r >= start + 3 and r < start + 7 and c % 8 == 0) 40 else 184;
        };
        const box = (try framedHeading(pixels, 512, 512, 2048, Owner{})).?;
        try std.testing.expectEqual(@as(u32, 139), box.right - box.left);
        try std.testing.expectEqual(@as(u32, detail_tile), box.bottom - box.top);
        try std.testing.expect(box.top <= start and box.bottom >= start + 15 and box.bottom <= 512 * 9 / 10);
    }
}

pub fn photo(rgba: []const u8, w: u32, h: u32, stride: usize, owner: anytype) !?Photo {
    if (w < 192 or h < 192 or w > 8192 or h > 8192 or stride < @as(usize, w) * 4 or rgba.len < @as(usize, h - 1) *| stride +| @as(usize, w) * 4) return null;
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
    // A view of the right half of a raster ends at the last pixel.
    // The stride includes the next row's prefix, except in the last row.
    const view = pixels[0 .. pixels.len - 16];
    try std.testing.expectEqual(selected, (try photo(view, 400, 400, 404 * 4, owner)).?);
    try std.testing.expect(try photo(view[0 .. view.len - 1], 400, 400, 404 * 4, owner) == null);
    try std.testing.expect(selected.box.bottom < 380);
    const rotated = try quarterTurn(a, pixels, 400, 400, 404 * 4, true, owner);
    defer a.free(rotated);
    const restored = try quarterTurn(a, rotated, 400, 400, 400 * 4, false, owner);
    defer a.free(restored);
    for (0..400) |i| try std.testing.expectEqualSlices(u8, pixels[i * 404 * 4 ..][0..1600], restored[i * 1600 ..][0..1600]);
}

// Code 128 symbol widths, alternating bars and spaces in module units.
const widths = [_][]const u8{
    "212222", "222122", "222221", "121223", "121322", "131222", "122213", "122312", "132212", "221213", "221312", "231212", "112232", "122132", "122231", "113222", "123122", "123221", "223211", "221132", "221231", "213212", "223112", "312131", "311222", "321122", "321221", "312212", "322112", "322211", "212123", "212321", "232121", "111323", "131123", "131321", "112313", "132113", "132311", "211313", "231113", "231311", "112133", "112331", "132131", "113123", "113321", "133121", "313121", "211331", "231131", "213113", "213311", "213131", "311123", "311321", "331121", "312113", "312311", "332111", "314111", "221411", "431111", "111224", "111422", "121124", "121421", "141122", "141221", "112214", "112412", "122114", "122411", "142112", "142211", "241211", "221114", "413111", "241112", "134111", "111242", "121142", "121241", "114212", "124112", "124211", "411212", "421112", "421211", "212141", "214121", "412121", "111143", "111341", "131141", "114113", "114311", "411113", "411311", "113141", "114131", "311141", "411131", "211412", "211214", "211232", "2331112",
};
pub const Barcode = struct {
    rotation_ccw: u16 = 0,
    data: [96]u8 = undefined,
    len: usize = 0,
    pub fn slice(self: *const @This()) []const u8 {
        return self.data[0..self.len];
    }
};
fn symbol(runs: []const u16) ?usize {
    if (runs.len < 6) return null;
    var sum: u32 = 0;
    for (runs[0..6]) |v| sum += v;
    var pattern: [6]u8 = undefined;
    for (runs[0..6], 0..) |v, i| {
        const scaled = @as(u32, v) * 11;
        const n = (scaled + sum / 2) / sum;
        if (n < 1 or n > 4 or @max(n * sum, scaled) - @min(n * sum, scaled) > sum * 4 / 10) return null;
        pattern[i] = '0' + @as(u8, @intCast(n));
    }
    for (widths, 0..) |code, i| if (std.mem.eql(u8, code[0..6], &pattern)) return i;
    return null;
}
fn decodeRuns(r: []const u16) ?Barcode {
    if (r.len < 25) return null;
    const start = symbol(r) orelse return null;
    if (start != 104 and start != 105) return null;
    var numeric = start == 105;
    var checksum = start;
    var out = Barcode{};
    var pos: usize = 6;
    while (pos + 13 <= r.len and pos <= 6 * 98) : (pos += 6) {
        const n = symbol(r[pos..]) orelse return null;
        if (symbol(r[pos + 6 ..]) == 106) {
            if (n != checksum % 103 or out.len == 0 or @abs(@as(i32, r[pos + 12]) - r[pos + 6]) > r[pos + 6] / 2) return null;
            return out;
        }
        checksum += n * (pos / 6);
        if (numeric and n == 100) {
            numeric = false;
            continue;
        }
        if (!numeric and n == 99) {
            numeric = true;
            continue;
        }
        if (numeric) {
            if (n >= 100 or out.len + 2 > out.data.len) return null;
            out.data[out.len] = '0' + @as(u8, @intCast(n / 10));
            out.data[out.len + 1] = '0' + @as(u8, @intCast(n % 10));
            out.len += 2;
        } else {
            if (n >= 95 or out.len == out.data.len) return null;
            out.data[out.len] = @intCast(n + 32);
            out.len += 1;
        }
    }
    return null;
}
pub fn barcode(bytes: []const u8, w: usize, h: usize, stride: usize, owner: anytype) !?Barcode {
    if (w < 2 or h < 2 or w > 8192 or h > 8192 or stride < w * 4 or bytes.len < (h - 1) *| stride +| w * 4) return null;
    for (0..2) |axis| {
        var first: ?Barcode = null;
        var last_line: ?usize = null;
        for (1..33) |sample| {
            try owner.check();
            const length = if (axis == 0) w else h;
            const fixed = (if (axis == 0) h else w) * sample / 33;
            if (fixed == last_line) continue;
            last_line = fixed;
            var runs: [8192]u16 = undefined;
            var count: usize = 0;
            var black = false;
            for (0..length) |i| {
                const p = if (axis == 0) fixed * stride + i * 4 else i * stride + fixed * 4;
                const ink = bytes[p + 1] < 128 and bytes[p + 3] == 255;
                if (count == 0 and !ink) continue;
                if (ink != black) {
                    runs[count] = 0;
                    count += 1;
                    black = ink;
                }
                runs[count - 1] += 1;
            }
            if (!black and count != 0) count -= 1;
            for (0..2) |direction| {
                if (direction != 0) std.mem.reverse(u16, runs[0..count]);
                var i: usize = 0;
                while (i + 25 <= count) : (i += 2) {
                    var hit = decodeRuns(runs[i..count]) orelse continue;
                    // A start/stop pair determines the reading direction.
                    // Require two distinct lines to agree on both facts.
                    hit.rotation_ccw = if (axis == 0) (if (direction == 0) 0 else 180) else if (direction == 0) 90 else 270;
                    if (first) |prior| {
                        if (prior.rotation_ccw == hit.rotation_ccw and std.mem.eql(u8, prior.slice(), hit.slice())) return hit;
                    }
                    first = hit;
                    break;
                }
                if (i + 25 <= count) break;
            }
        }
    }
    return null;
}

const Point = struct { x: f64, y: f64 };
pub const Quad = [4]Point;
/// Estimate corners of a light label bounded by a darker surround. Reject
/// weak edges and small or folded quads before any raster allocation.
pub fn label(bytes: []const u8, w: usize, h: usize, stride: usize, owner: anytype) !?Quad {
    if (w < 64 or h < 64 or w > 8192 or h > 8192 or stride < w * 4 or bytes.len < (h - 1) *| stride +| w * 4) return null;
    var scores: [4]i32 = @splat(-100000000);
    var q: Quad = undefined;
    var bright: usize = 0;
    for (0..h) |y| {
        if (y % 32 == 0) try owner.check();
        for (0..w) |x| {
            const k = y * stride + x * 4;
            if (bytes[k + 3] != 255 or bytes[k + 1] < 190) continue;
            bright += 1;
            const dx: i32 = @intCast(x * h);
            const dy: i32 = @intCast(y * w);
            for ([4]i32{ -dx - dy, dx - dy, dx + dy, dy - dx }, 0..) |v, i| {
                if (v > scores[i]) {
                    scores[i] = v;
                    q[i] = .{ .x = @floatFromInt(x), .y = @floatFromInt(y) };
                }
            }
        }
    }
    if (bright < w * h / 5 or bright > w * h * 9 / 10) return null;
    for (scores) |v| if (v == -100000000) return null;
    for (0..4) |i| {
        const a = q[i];
        const b = q[(i + 1) % 4];
        const c = q[(i + 2) % 4];
        if (a.x < 2 or a.y < 2 or a.x >= @as(f64, @floatFromInt(w - 2)) or a.y >= @as(f64, @floatFromInt(h - 2))) return null;
        if ((b.x - a.x) * (c.y - b.y) - (b.y - a.y) * (c.x - b.x) < @as(f64, @floatFromInt(w * h)) * 0.15) return null;
    }
    return q;
}
/// Inverse projective sampling from the unit square to the four corners.
pub fn rectify(a: std.mem.Allocator, src: []const u8, w: usize, h: usize, stride: usize, q: Quad, owner: anytype) ![]u8 {
    if (w < 2 or h < 2 or w > 8192 or h > 8192 or stride < w * 4 or src.len < (h - 1) *| stride +| w * 4) return error.InvalidArgument;
    const dx = q[1].x - q[2].x;
    const dy = q[1].y - q[2].y;
    const ex = q[3].x - q[2].x;
    const ey = q[3].y - q[2].y;
    const sx = q[0].x - q[1].x + q[2].x - q[3].x;
    const sy = q[0].y - q[1].y + q[2].y - q[3].y;
    const det = dx * ey - dy * ex;
    if (@abs(det) < 1) return error.InvalidArgument;
    const g = (sx * ey - sy * ex) / det;
    const k = (sy * dx - sx * dy) / det;
    const out = try a.alloc(u8, w * h * 4);
    errdefer a.free(out);
    for (0..h) |y| {
        if (y % 32 == 0) try owner.check();
        const v = @as(f64, @floatFromInt(y)) / @as(f64, @floatFromInt(h - 1));
        for (0..w) |x| {
            const u = @as(f64, @floatFromInt(x)) / @as(f64, @floatFromInt(w - 1));
            const z = 1 + g * u + k * v;
            if (!(z > 0.001)) return error.InvalidArgument;
            const px = ((1 - u - v) * q[0].x + u * (1 + g) * q[1].x + v * (1 + k) * q[3].x) / z;
            const py = ((1 - u - v) * q[0].y + u * (1 + g) * q[1].y + v * (1 + k) * q[3].y) / z;
            if (!(px >= 0 and py >= 0 and px < @as(f64, @floatFromInt(w)) - 0.5 and py < @as(f64, @floatFromInt(h)) - 0.5)) return error.InvalidArgument;
            const p = @as(usize, @intFromFloat(@round(py))) * stride + @as(usize, @intFromFloat(@round(px))) * 4;
            @memcpy(out[(y * w + x) * 4 ..][0..4], src[p..][0..4]);
        }
    }
    return out;
}
test "rectify a perspective label and decode Code 128 B with checksum" {
    const owner = struct {
        pub fn check(_: @This()) !void {}
    }{};
    const a = std.testing.allocator;
    const pixels = try a.alloc(u8, 256 * 128 * 4);
    defer a.free(pixels);
    @memset(pixels, 0);
    for (12..115) |y| for (15 + y / 6..240 - y / 7) |x| {
        @memset(pixels[(y * 256 + x) * 4 ..][0..4], 255);
    };
    const q = (try label(pixels, 256, 128, 1024, owner)).?;
    const corrected = try rectify(a, pixels, 256, 128, 1024, q, owner);
    defer a.free(corrected);
    try std.testing.expectEqual(255, corrected[0]);
    try std.testing.expect((try barcode(corrected, 256, 128, 1024, owner)) == null);
    for (0..2) |bad| {
        @memset(pixels, 255);
        var x: usize = 10;
        for ([_]usize{ 104, 33, 34, 102 - bad, 106 }) |n| {
            for (widths[n], 0..) |size, i| {
                for (0..(size - '0') * 3) |_| {
                    if (i % 2 == 0) for (10..100) |y| {
                        @memset(pixels[(y * 256 + x) * 4 ..][0..3], 0);
                    };
                    x += 1;
                }
            }
        }
        const id = try barcode(pixels, 256, 128, 1024, owner);
        // Repeated sampling of the same physical line must not corroborate it.
        try std.testing.expect((try barcode(pixels[9 * 1024 ..], 256, 2, 1024, owner)) == null);
        if (bad == 0) {
            try std.testing.expectEqualStrings("AB", id.?.slice());
            for ([_]bool{ true, false }) |cw| {
                const turned = try quarterTurn(a, pixels, 256, 128, 1024, cw, owner);
                defer a.free(turned);
                const found = (try barcode(turned, 128, 256, 512, owner)).?;
                try std.testing.expectEqualStrings("AB", found.slice());
                try std.testing.expectEqual(@as(u16, if (cw) 90 else 270), found.rotation_ccw);
            }
        } else try std.testing.expect(id == null);
    }
}

test "content aware OCR maps evidence to higher resolution without clipping" {
    const small = Box{ .left = 3, .top = 4, .right = 5, .bottom = 7 };
    const large = small.rescale(8, 8, 13, 17).?;
    try std.testing.expectEqual(Box{ .left = 4, .top = 8, .right = 9, .bottom = 15 }, large);
    try std.testing.expect(small.rescale(3, 8, 13, 17) == null);
    try std.testing.expect(small.rescale(8, 8, 13, 0) == null);
}

pub fn containsCode(text: []const u8, id: []const u8) bool {
    if (id.len == 0) return false;
    var start: usize = 0;
    while (std.mem.indexOfPos(u8, text, start, id)) |i| {
        const end = i + id.len;
        if ((i == 0 or !std.ascii.isAlphanumeric(text[i - 1])) and (end == text.len or !std.ascii.isAlphanumeric(text[end]))) return true;
        start = i + 1;
    }
    return false;
}

test "content aware OCR finds sideways strokes without requiring a decoded barcode" {
    const Owner = struct {
        pub fn check(_: @This()) !void {}
    };
    const a = std.testing.allocator;
    const pixels = try a.alloc(u8, 512 * 512 * 4);
    defer a.free(pixels);
    @memset(pixels, 255);
    for (0..512) |y| for (0..512) |x| {
        pixels[(y * 512 + x) * 4 + 1] = if (x >= 144 and x < 288 and y >= 144 and y < 288 and y % 8 == 4) 0 else @intCast(45 + (y / 32 % 10) * 16);
    };
    const result = (try detailForReview(pixels, 512, 512, 2048, Owner{}, true)).?;
    try std.testing.expect(result.sideways and result.box.left <= 144 and result.box.right >= 288);
}

// Find a single small light panel with print on a darker surface. This
// is a review hint, never a text-presence test. Work on a tile mask so
// that strokes do not split the panel and no full-size mask is needed.
pub fn printLabel(a: std.mem.Allocator, pixels: []const u8, w: u32, h: u32, stride: usize, owner: anytype) !?Photo {
    if (w < 384 or h < 384 or w > 8192 or h > 8192 or stride < @as(usize, w) * 4 or
        pixels.len < @as(usize, h - 1) *| stride +| @as(usize, w) * 4) return null;
    const tile: u32 = 16;
    const cols = w / tile;
    const rows = h / tile;
    const mask = try a.alloc(bool, cols * rows);
    defer a.free(mask);
    for (0..rows) |y| {
        try owner.check();
        for (0..cols) |x| {
            var light: u8 = 0;
            for (0..4) |dy| for (0..4) |dx| {
                const k = (y * tile + 2 + dy * 4) * stride + (x * tile + 2 + dx * 4) * 4;
                if (pixels[k + 3] == 255 and pixels[k + 1] >= 175) light += 1;
            };
            mask[y * cols + x] = light >= 8;
        }
    }
    // Flood each tile at most once. Ignore connected margins and the
    // footer. A second plausible label makes the location ambiguous.
    const queue = try a.alloc(u32, mask.len);
    defer a.free(queue);
    var result: ?Photo = null;
    for (mask, 0..) |lit, i| {
        if (i % cols == 0) try owner.check();
        if (!lit) continue;
        queue[0] = @intCast(i);
        mask[i] = false;
        var head: usize = 0;
        var tail: u32 = 1;
        var box = Box{ .left = w, .right = 0, .top = h, .bottom = 0 };
        while (head < tail) : (head += 1) {
            if (head % 1024 == 0) try owner.check();
            const pos = queue[head];
            const x = pos % cols;
            const y = pos / cols;
            box.left = @min(box.left, x * tile);
            box.top = @min(box.top, y * tile);
            box.right = @max(box.right, (x + 1) * tile);
            box.bottom = @max(box.bottom, (y + 1) * tile);
            for ([4]u32{ if (x > 0) pos - 1 else pos, if (x + 1 < cols) pos + 1 else pos, if (y > 0) pos - cols else pos, pos + cols }) |next| {
                if (next >= mask.len or !mask[next]) continue;
                mask[next] = false;
                queue[tail] = next;
                tail += 1;
            }
        }
        const width = box.right - box.left;
        const height = box.bottom - box.top;
        const short = @min(width, height);
        const long = @max(width, height);
        if (box.left < tile or box.top < tile or box.right + tile > w or box.bottom > h * 9 / 10 or short < 64 or long < 128 or
            long > short * 5 or width > w / 3 or height > h / 3 or tail * tile * tile * 5 < width * height * 4) continue;
        // Count thin, dark strokes across several scan lines. Demand
        // directional support before turning an observation sideways.
        var horizontal: u32 = 0;
        var vertical: u32 = 0;
        for (box.top + 2..box.bottom - 2) |y| {
            if (y % 32 == 0) try owner.check();
            for (box.left + 2..box.right - 2) |x| {
                const k = y * stride + x * 4;
                if (pixels[k + 3] != 255 or pixels[k + 1] >= 161) continue;
                const bright = pixels[k + 1] + 25;
                if (pixels[k + 1 - 8] > bright and pixels[k + 1 + 8] > bright) horizontal += 1;
                if (pixels[k + 1 - 2 * stride] > bright and pixels[k + 1 + 2 * stride] > bright) vertical += 1;
            }
        }
        if (@max(horizontal, vertical) < long or @max(horizontal, vertical) > width * height / 10) continue;
        if (result != null) return null;
        padBox(&box, w, h, @max(tile * 2, short / 5));
        result = .{ .box = box, .sideways = height > width and vertical > horizontal * 2 };
    }
    return result;
}

test "content aware OCR isolates a printed label without guessing across multiple panels" {
    const Owner = struct {
        cancel: bool = false,
        pub fn check(o: @This()) !void {
            if (o.cancel) return error.Cancelled;
        }
    };
    const a = std.testing.allocator;
    const pitch = 656 * 4;
    const data = try a.alloc(u8, 640 * pitch);
    defer a.free(data);
    @memset(data, 50);
    const owner = Owner{};
    try std.testing.expectError(error.Cancelled, printLabel(a, data, 640, 640, pitch, Owner{ .cancel = true }));
    try std.testing.expect(try printLabel(a, data[0..100], 640, 640, pitch, owner) == null);
    for ([_]usize{ 96, 352 }, 0..) |left, n| {
        for (176..368) |y| @memset(data[y * pitch + left * 4 ..][0 .. 96 * 4], 255);
        if (n == 0) try std.testing.expect(try printLabel(a, data, 640, 640, pitch, owner) == null);
        for (0..12) |j| for (left + 12..left + 82) |x| {
            data[(187 + j * 13) * pitch + x * 4 + 1] = 30;
        };
        const result = try printLabel(a, data, 640, 640, pitch, owner);
        if (n == 0) {
            try std.testing.expect(result.?.sideways and result.?.box.top < 176 and result.?.box.bottom > 368);
        } else try std.testing.expect(result == null);
    }
}
