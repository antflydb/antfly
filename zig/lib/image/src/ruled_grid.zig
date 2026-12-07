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

pub const Bands = struct { intervals: usize, first_gap: usize };

// Small white gaps at intersections occur in exported spreadsheets. Marginal
// counts only propose rules. Every pixel between intersections must still
// exactly match its rule shade or the white paper.
pub fn candidateRule(count: u16, span: usize) bool {
    return span - @as(usize, count) <= @min(4, span / 8);
}

pub fn ruleIntervals(counts: []const u16, span: usize, max_rule_width: usize) ?Bands {
    if (!candidateRule(counts[0], span) or !candidateRule(counts[counts.len - 1], span)) return null;
    var at: usize = 0;
    var bands: usize = 0;
    var first_gap: usize = 0;
    while (at < counts.len) {
        const start = at;
        while (at < counts.len and candidateRule(counts[at], span)) at += 1;
        if (at - start > max_rule_width) return null;
        bands += 1;
        if (at == counts.len) break;
        const gap = at;
        if (bands == 1) first_gap = gap;
        while (at < counts.len and !candidateRule(counts[at], span)) at += 1;
        if (at - gap < 4) return null;
    }
    if (bands < 2) return null;
    return .{ .intervals = bands - 1, .first_gap = first_gap };
}

pub const Box = struct {
    left: usize,
    top: usize,
    right: usize,
    bottom: usize,

    fn pixel(x: usize, y: usize) Box {
        return .{ .left = x, .top = y, .right = x + 1, .bottom = y + 1 };
    }
    fn include(self: *Box, x: usize, y: usize) void {
        self.left = @min(self.left, x);
        self.top = @min(self.top, y);
        self.right = @max(self.right, x + 1);
        self.bottom = @max(self.bottom, y + 1);
    }
};

pub const Cell = struct { row: usize, column: usize };
pub const Region = struct { box: Box, cell: ?Cell };
pub const max_cells = 8;
pub const Plan = struct {
    rows: usize,
    columns: usize,
    regions: [max_cells + 1]Region = undefined,
    len: usize = 0,

    fn mark(self: *Plan, x: usize, y: usize, cell: Cell) bool {
        for (self.regions[0..self.len]) |*r| if (std.meta.eql(r.cell.?, cell)) {
            r.box.include(x, y);
            return true;
        };
        if (self.len == max_cells) return false;
        self.regions[self.len] = .{ .box = Box.pixel(x, y), .cell = cell };
        self.len += 1;
        return true;
    }
};

pub const max_pixels = 4 * 1024 * 1024;
const rule = std.math.maxInt(u16);

// Replace each projection count by its gap number, or a rule sentinel.
fn numberGaps(counts: []u16, span: usize) void {
    var gap: u16 = 0;
    var previous_rule = true;
    for (counts) |*count| {
        const is_rule = candidateRule(count.*, span);
        if (is_rule and !previous_rule) gap += 1;
        count.* = if (is_rule) rule else gap;
        previous_rule = is_rule;
    }
}

fn precedes(_: void, a: Region, b: Region) bool {
    return a.cell.?.row < b.cell.?.row or (a.cell.?.row == b.cell.?.row and a.cell.?.column < b.cell.?.column);
}

fn nonwhite(p: []const u8) bool {
    return p[0] != 255 or p[1] != 255 or p[2] != 255;
}

// Prove a leading grid in original pixels. All nonwhite material after the
// separating blank row is retained as a single region. Uncertain rules, color
// in a rule, transparency, or ink touching a rule keep the entire image on OCR.
pub fn planRgba(a: std.mem.Allocator, rgba: []const u8, w: usize, h: usize, control: anytype) !?Plan {
    if (w < 16 or h < 16 or w > 4096 or h > 4096 or w * h > max_pixels or rgba.len != 4 * w * h) return null;
    const counts = try a.alloc(u16, w + h);
    defer a.free(counts);
    @memset(counts, 0);
    const xs = counts[0..w];
    const ys = counts[w..];
    var grid: ?Box = null;
    var after = false;
    var outside: ?Box = null;
    for (0..h) |y| {
        if (y % 16 == 0) try control.check();
        const row = rgba[y * w * 4 ..][0 .. w * 4];
        for (0..w) |x| {
            const p = row[4 * x ..][0..4];
            if (p[3] != 255) return null;
            if (!nonwhite(p)) continue;
            if (after) {
                if (outside) |*box| box.include(x, y) else outside = Box.pixel(x, y);
            } else {
                if (grid) |*box| box.include(x, y) else grid = Box.pixel(x, y);
                xs[x] += 1;
                ys[y] += 1;
            }
        }
        if (!after and ys[y] == 0 and grid != null) after = true;
    }
    const box = grid orelse return null;
    const width = box.right - box.left;
    const height = box.bottom - box.top;
    if (width < 16 or height < 16) return null;
    const cx = xs[box.left..box.right];
    const cy = ys[box.top..box.bottom];
    const cols = ruleIntervals(cx, height, 12) orelse return null;
    const rows = ruleIntervals(cy, width, 12) orelse return null;
    // Small tables don't warrant splitting the model invocation.
    if (cols.intervals * rows.intervals < 32) return null;
    numberGaps(cx, height);
    numberGaps(cy, width);
    var result = Plan{ .rows = rows.intervals, .columns = cols.intervals };
    // Validate the rule shade along its full length. Intersections may vary
    // with rasterization, as in the PDF plate classifier.
    for (cy, 0..) |ry, j| {
        if (j % 16 == 0) try control.check();
        const y = box.top + j;
        for (cx, 0..) |rx, i| {
            const x = box.left + i;
            const p = rgba[(y * w + x) * 4 ..][0..4];
            if (rx == rule or ry == rule) {
                if (p[0] != p[1] or p[0] != p[2]) return null;
                if (rx == rule and ry == rule) {
                    // Overprinting neutral lines can darken an intersection.
                    // Reject darker marks than both rule opacities combined,
                    // allowing one level of integer raster rounding.
                    const vertical: u16 = rgba[((box.top + rows.first_gap) * w + x) * 4];
                    const horizontal: u16 = rgba[(y * w + box.left + cols.first_gap) * 4];
                    // White gaps are allowed. A nonwhite crossing brighter
                    // than either rule cannot result from overprinting them.
                    if (p[0] != 255 and (p[0] > @max(vertical, horizontal) or
                        @as(u16, p[0]) + 1 < vertical * horizontal / 255)) return null;
                    continue;
                }
                const ref = if (rx == rule) (box.top + rows.first_gap) * w + x else y * w + box.left + cols.first_gap;
                if (p[0] == 255 or p[0] != rgba[ref * 4]) return null;
            } else if (nonwhite(p)) {
                // Gap pixels always have neighbours on both sides.
                if (cx[i - 1] == rule or cx[i + 1] == rule or cy[j - 1] == rule or cy[j + 1] == rule) return null;
                if (!result.mark(x, y, .{ .row = ry, .column = rx })) return null;
            }
        }
    }
    std.mem.sort(Region, result.regions[0..result.len], {}, precedes);
    if (outside) |rest| {
        result.regions[result.len] = .{ .box = rest, .cell = null };
        result.len += 1;
    }
    return result;
}
