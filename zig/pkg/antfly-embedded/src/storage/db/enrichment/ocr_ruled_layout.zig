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

//! Find text on a ruled form without asking a reader to transcribe blank cells.
//! Compare individual pixel shades between intersections. A faint mark, a
//! missing rule, or a label crossing a rule remains evidence for a crop.
const std = @import("std");
const recovery = @import("ocr_region_recovery.zig");

const Span = struct {
    lo: usize = 0,
    hi: usize = 0,

    fn len(s: Span) usize {
        return s.hi - s.lo;
    }
};

const Raster = struct {
    data: []const u8,
    w: usize,
    h: usize,
    stride: usize,

    fn shade(r: Raster, x: usize, y: usize) u8 {
        return r.data[y * r.stride + x * 4];
    }

    fn longestRun(r: Raster, y: usize) Span {
        var best = Span{};
        var start: usize = 0;
        for (0..r.w) |x| {
            if (r.shade(x, y) == 255) {
                start = x + 1;
            } else if (x + 1 - start > best.len()) {
                best = .{ .lo = start, .hi = x + 1 };
            }
        }
        return best;
    }
};

const Vote = struct {
    shade: u8 = 255,
    count: u32 = 0,

    fn observe(v: *Vote, pixel: u8) void {
        if (v.count == 0) v.shade = pixel;
        if (pixel == v.shade) v.count += 1 else v.count -= 1;
    }
};

const Column = struct { ink: bool = false, vote: Vote = .{} };

/// A vertical rule must cross this entire cell row. Merged cells may have
/// fewer rules than their neighbors. Thick runs could be content.
fn columns(r: Raster, xspan: Span, gap: Span, support: []const u8, out: []Column, owner: anytype) !usize {
    for (out, support) |*column, count| column.* = .{ .ink = count >= 2 };
    for (gap.lo..gap.hi) |y| {
        if (y % 32 == 0) try owner.check();
        for (out, xspan.lo..) |*c, x| {
            if (!c.ink) continue;
            const pixel = r.shade(x, y);
            c.ink = pixel != 255;
            c.vote.observe(pixel);
        }
    }
    var i: usize = 0;
    var count: usize = 0;
    while (i < out.len) {
        if (!out[i].ink) {
            i += 1;
            continue;
        }
        const start = i;
        while (i < out.len and out[i].ink) i += 1;
        if (i - start > 10) return 0;
        count += 1;
    }
    return if (out[0].ink and out[out.len - 1].ink) count else 0;
}

const Evidence = struct {
    result: recovery.Plan = .{},
    limit: u8,
    gap: usize,

    fn row(e: *Evidence, y: usize, xs: Span) bool {
        if (xs.len() == 0) return true;
        if (e.result.count == 0 or y - e.result.boxes[e.result.count - 1].bottom >= e.gap) {
            if (e.result.count == e.limit) return false;
            e.result.boxes[e.result.count] = .{ .left = @intCast(xs.lo), .right = @intCast(xs.hi), .top = @intCast(y), .bottom = @intCast(y + 1) };
            e.result.count += 1;
        } else {
            const b = &e.result.boxes[e.result.count - 1];
            b.left = @min(b.left, @as(u32, @intCast(xs.lo)));
            b.right = @max(b.right, @as(u32, @intCast(xs.hi)));
            b.bottom = @intCast(y + 1);
        }
        return true;
    }
};

fn add(xs: *Span, x: usize) void {
    if (xs.len() == 0) xs.lo = x;
    xs.hi = x + 1;
}

fn scan(r: Raster, ys: Span, grid: Span, left: []const Column, right: []const Column, horizontal: bool, evidence: *Evidence, owner: anytype) !bool {
    for (ys.lo..ys.hi) |y| {
        if (y % 32 == 0) try owner.check();
        var base: Vote = .{};
        if (horizontal) {
            // An isolated overprint must never select the shade of a whole rule.
            for (left, right, grid.lo..) |a, b, x| if (!a.ink and !b.ink) {
                base.observe(r.shade(x, y));
            };
        }
        var xs = Span{};
        for (0..r.w) |x| {
            const pixel = r.shade(x, y);
            if (pixel == 255) continue;
            if (x >= grid.lo and x < grid.hi) {
                const col = x - grid.lo;
                if (horizontal) {
                    if ((base.count != 0 and pixel == base.shade) or left[col].ink or right[col].ink) continue;
                } else if (left[col].ink and left[col].vote.count != 0 and pixel == left[col].vote.shade) continue;
            }
            add(&xs, x);
        }
        if (!evidence.row(y, xs)) return false;
    }
    return true;
}

pub fn plan(alloc: std.mem.Allocator, rgba: []const u8, width: u32, height: u32, stride: usize, limit: u8, owner: anytype) !?recovery.Plan {
    if (limit == 0 or limit > recovery.max_regions or width < 64 or height < 64 or width > 4096 or height > 4096) return null;
    const row_len = @as(usize, width) * 4;
    if (stride < row_len or rgba.len < row_len or (rgba.len - row_len) / stride < height - 1) return null;
    const r = Raster{ .data = rgba, .w = width, .h = height, .stride = stride };
    // Majority vote among long strokes proposes one grid extent. Every rule
    // used below is then checked against those exact endpoints.
    var grid = Span{};
    var votes: usize = 0;
    for (0..height) |y| {
        if (y % 32 == 0) try owner.check();
        const line = rgba[y * stride ..][0..row_len];
        for (0..width) |x| {
            const p = line[x * 4 ..][0..4];
            if (p[3] != 255 or p[0] != p[1] or p[1] != p[2]) return null;
        }
        const s = r.longestRun(y);
        if (s.len() < 32) continue;
        if (votes == 0) grid = s;
        if (std.meta.eql(s, grid)) votes += 1 else votes -= 1;
    }
    if (votes == 0) return null;
    var rules = std.ArrayList(Span).empty;
    defer rules.deinit(alloc);
    for (0..height) |y| {
        if (y % 32 == 0) try owner.check();
        if (!std.meta.eql(r.longestRun(y), grid)) continue;
        if (rules.getLastOrNull()) |last| {
            if (last.hi == y) {
                if (last.len() >= 10) return null;
                rules.items[rules.items.len - 1].hi += 1;
                continue;
            }
            if (y - last.hi < 6) return null;
        }
        try rules.append(alloc, .{ .lo = y, .hi = y + 1 });
    }
    if (rules.items.len < 4) return null;
    const scratch = try alloc.alloc(Column, 2 * grid.len());
    defer alloc.free(scratch);
    var prev = scratch[0..grid.len()];
    var next = scratch[grid.len()..];
    // A glyph spanning one cell can also touch both horizontal rules. Only
    // mask columns with independent support from another cell row.
    const support = try alloc.alloc(u8, grid.len());
    defer alloc.free(support);
    @memset(support, 0);
    for (rules.items[0 .. rules.items.len - 1], rules.items[1..]) |upper, lower| {
        for (support, grid.lo..) |*count, x| {
            if (x % 32 == 0) try owner.check();
            if (count.* == 2) continue;
            var y = upper.hi;
            while (y < lower.lo and r.shade(x, y) != 255) y += 1;
            if (y == lower.lo) count.* += 1;
        }
    }
    @memset(prev, .{});
    var evidence = Evidence{ .limit = limit, .gap = @max(8, height / 32) };
    if (!try scan(r, .{ .hi = rules.items[0].lo }, .{}, &.{}, &.{}, false, &evidence, owner)) return null;
    for (rules.items, 0..) |rule, i| {
        if (i + 1 < rules.items.len) {
            const gap = Span{ .lo = rule.hi, .hi = rules.items[i + 1].lo };
            const n = try columns(r, grid, gap, support, next, owner);
            if (n < 2) return null;
        } else @memset(next, .{});
        if (!try scan(r, rule, grid, prev, next, true, &evidence, owner)) return null;
        if (i + 1 < rules.items.len and !try scan(r, .{ .lo = rule.hi, .hi = rules.items[i + 1].lo }, grid, next, next, false, &evidence, owner)) return null;
        std.mem.swap([]Column, &prev, &next);
    }
    if (!try scan(r, .{ .lo = rules.getLast().hi, .hi = height }, .{}, &.{}, &.{}, false, &evidence, owner)) return null;
    if (evidence.result.count == 0) return null;
    const pad: u32 = @intCast(@min(16, evidence.gap / 2));
    var pixels: u64 = 0;
    for (evidence.result.boxes[0..evidence.result.count]) |*b| {
        b.left -|= pad;
        b.top -|= pad;
        b.right = @min(width, b.right +| pad);
        b.bottom = @min(height, b.bottom +| pad);
        const area = @as(u64, b.right - b.left) * (b.bottom - b.top);
        if (area > @as(u64, width) * height / 2) return null;
        pixels += area;
    }
    return if (pixels <= @as(u64, width) * height) evidence.result else null;
}

test "ruled recovery retains faint text, merged cells, footer and marks across a rule" {
    const Guard = struct {
        pub fn check(_: @This()) !void {}
    };
    const w = 192;
    const h = 256;
    var rgba: [w * h * 4]u8 = @splat(255);
    const paint = struct {
        fn at(img: []u8, x: usize, y: usize, shade: u8) void {
            @memset(img[(y * w + x) * 4 ..][0..3], shade);
        }
    }.at;
    for ([_]usize{ 12, 42, 72, 102, 132 }) |y| for (10..171) |x| paint(&rgba, x, y, 120);
    for (12..133) |y| for ([_]usize{ 10, 60, 120, 170 }) |x| {
        if (x == 60 and y > 42 and y < 72) continue;
        paint(&rgba, x, y, 120);
    };
    // The unreferenced faint mark in a cell and darker overlay on the upright
    // must both reach the reader, even if only the footer has embedded text.
    for (103..132) |y| paint(&rgba, 80, y, 120); // One-cell stroke matching the ruling shade.
    paint(&rgba, 28, 21, 254);
    paint(&rgba, 120, 80, 64);
    paint(&rgba, 145, 222, 0);
    const result = (try plan(std.testing.allocator, &rgba, w, h, w * 4, 5, Guard{})).?;
    try std.testing.expectEqual(@as(usize, 4), result.count);
    try std.testing.expect(result.boxes[0].left <= 28 and result.boxes[0].right > 28);
    try std.testing.expect(result.boxes[1].left <= 120 and result.boxes[1].right > 120);
    try std.testing.expect(result.boxes[2].left <= 80 and result.boxes[2].right > 80);
    try std.testing.expect(result.boxes[2].top <= 103 and result.boxes[2].bottom >= 132);
    try std.testing.expect(result.boxes[3].top <= 222 and result.boxes[3].bottom > 222);
    try std.testing.expect(try plan(std.testing.allocator, &rgba, w, h, w * 4, 2, Guard{}) == null);
    rgba[(w * 21 + 28) * 4 + 2] = 1;
    try std.testing.expect(try plan(std.testing.allocator, &rgba, w, h, w * 4, 5, Guard{}) == null);
}

test "narrow single-column ruled forms keep all non-rule marks" {
    const Guard = struct {
        pub fn check(_: @This()) !void {}
    };
    const w = 512;
    const h = 192;
    var rgba: [w * h * 4]u8 = @splat(255);
    for (16..90) |x| for (12..144) |y| {
        if (x == 16 or x == 89 or y == 12 or y == 48 or y == 96 or y == 143)
            @memset(rgba[(y * w + x) * 4 ..][0..3], 96);
    };
    @memset(rgba[(64 * w + 30) * 4 ..][0..3], 254);
    @memset(rgba[(177 * w + 470) * 4 ..][0..3], 22);
    const boxes = (try plan(std.testing.allocator, &rgba, w, h, w * 4, 2, Guard{})).?;
    try std.testing.expectEqual(@as(usize, 2), boxes.count);
    try std.testing.expect(boxes.boxes[0].left <= 30 and boxes.boxes[0].right > 30);
    try std.testing.expect(boxes.boxes[1].left <= 470 and boxes.boxes[1].right > 470);
}
