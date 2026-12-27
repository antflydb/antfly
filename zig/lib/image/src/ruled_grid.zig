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

pub const Cell = struct { row: usize, column: usize, column_span: usize = 1 };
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
    // A near-full divider would otherwise be counted as cell ink.
    for (cx) |count| {
        if (!candidateRule(count, height) and count >= height - height / 16) {
            if (try spanningRow(rgba, w, box, xs, ys, outside, control)) |plan| return plan;
            break;
        }
    }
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

// A spreadsheet can have a single title or note spanning all columns. Detect
// this separately from the exact grid path. Projections only nominate rules.
// Require repeated empty scanlines and one row breaking every inner divider.
fn spanningRow(rgba: []const u8, w: usize, box: Box, xs: []const u16, ys: []const u16, outside: ?Box, control: anytype) !?Plan {
    const height = box.bottom - box.top;
    if (height < 128) return null;
    var left = box.left;
    var right = box.right;
    while (left < right and xs[left] < height - height / 16) left += 1;
    while (right > left and xs[right - 1] < height - height / 16) right -= 1;
    const width = right - left;
    if (width < 32) return null;

    // Majority vote over complete scanlines, then verify the candidate below.
    var votes: usize = 0;
    var reference: []const u8 = &.{};
    var bands: [257]struct { start: usize, end: usize } = undefined;
    var n: usize = 0;
    for (box.top..box.bottom) |y| {
        if (y % 16 == 0) try control.check();
        if (ys[y] >= width - 2) {
            if (n == 0 or bands[n - 1].end != y) {
                if (n == bands.len) return null;
                bands[n] = .{ .start = y, .end = y };
                n += 1;
            }
            bands[n - 1].end += 1;
            continue;
        }
        const line = rgba[(y * w + box.left) * 4 ..][0 .. (box.right - box.left) * 4];
        if (votes == 0) reference = line;
        if (std.mem.eql(u8, reference, line)) votes += 1 else votes -= 1;
    }
    if (n < 18 or bands[0].start != box.top or bands[n - 1].end != box.bottom or votes == 0) return null;
    const pitch = height / (n - 1);
    if (pitch < 10) return null;
    for (reference[0 .. (left - box.left) * 4]) |v| if (v != 255) return null;
    for (reference[(right - box.left) * 4 ..]) |v| if (v != 255) return null;
    const ref = reference[(left - box.left) * 4 ..][0 .. width * 4];
    var dividers: [65]struct { start: usize, end: usize } = undefined;
    var m: usize = 0;
    for (0..width) |i| {
        const p = ref[i * 4 ..][0..4];
        if (!nonwhite(p)) continue;
        if (p[0] != p[1] or p[1] != p[2] or xs[left + i] < height - height / 16) return null;
        if (m == 0 or dividers[m - 1].end != i) {
            if (m == dividers.len or (m != 0 and i - dividers[m - 1].end < 10)) return null;
            dividers[m] = .{ .start = i, .end = i };
            m += 1;
        }
        dividers[m - 1].end += 1;
    }
    if (m < 3 or dividers[0].start != 0 or dividers[m - 1].end != width) return null;
    for (dividers[0..m]) |d| if (d.end - d.start > 12) return null;
    // Projections must agree with the blank template, including any
    // protruding title. A persistent mark outside the grid is never paper.
    for (0..width) |i| if (ref[4 * i] == 255 and xs[left + i] >= height - height / 16) return null;
    var merged: ?usize = null;
    var exact: usize = 0;
    for (bands[0 .. n - 1], 0..) |band, j| {
        try control.check();
        const next = bands[j + 1].start;
        if (next - band.start + 3 < pitch or next - band.start > pitch + 3) return null;
        if (next - band.end < 8 or band.end - band.start > 12) return null;
        var changed = false;
        for (band.end..next) |y| {
            const line = rgba[(y * w + box.left) * 4 ..][0..reference.len];
            if (std.mem.eql(u8, reference, line)) {
                exact += 1;
                continue;
            }
            // Resampling at a crossing can change the last shade by one
            // level. Never apply a threshold in the interior of a cell.
            if (y == band.end or y + 1 == next) {
                var fringe = true;
                for (0..reference.len / 4) |x| {
                    const p = line[4 * x ..][0..4];
                    const v = reference[4 * x];
                    if (p[0] == v and p[1] == v and p[2] == v) continue;
                    if (p[0] != p[1] or p[1] != p[2] or @max(p[0], v) - @min(p[0], v) > 1 or
                        (v == 255 and (x == 0 or reference[4 * (x - 1)] == 255) and (x + 1 == reference.len / 4 or reference[4 * (x + 1)] == 255)))
                    {
                        fringe = false;
                        break;
                    }
                }
                if (fringe) continue;
            }
            changed = true;
        }
        if (changed) {
            if (merged != null) return null;
            merged = j;
        }
    }
    const row = merged orelse return null;
    if (exact <= height / 2) return null;
    const top = bands[row].end;
    const bottom = bands[row + 1].start;
    for (dividers[1 .. m - 1]) |d| {
        var breaks: usize = 0;
        for (top..bottom) |y| {
            const start = (y * w + left + d.start) * 4;
            if (!std.mem.eql(u8, rgba[start..][0 .. (d.end - d.start) * 4], ref[d.start * 4 .. d.end * 4])) breaks += 1;
        }
        if (breaks * 2 < bottom - top) return null;
        // Changed shading alone cannot establish a merged cell. Require
        // a break in the line or horizontal content crossing the divider.
        var interrupted = false;
        for (top..bottom) |y| {
            const base = (y * w + left) * 4;
            var white = true;
            for (d.start..d.end) |x| if (nonwhite(rgba[base + 4 * x ..][0..4])) {
                white = false;
                break;
            };
            if (white or (nonwhite(rgba[base + 4 * (d.start - 2) ..][0..4]) and nonwhite(rgba[base + 4 * (d.end + 1) ..][0..4]))) {
                interrupted = true;
                break;
            }
        }
        if (!interrupted) return null;
    }
    var crop_top = top;
    var crop_bottom = bottom;
    for (bands[0..n], 0..) |band, j| {
        try control.check();
        if (band.end - band.start > 12) return null;
        var uniform = true;
        for (band.start..band.end) |y| {
            var lo: u8 = 255;
            var hi: u8 = 0;
            for (box.left..box.right) |x| {
                const p = rgba[(y * w + x) * 4 ..][0..4];
                if (p[0] != p[1] or p[1] != p[2]) uniform = false;
                if (x < left or x >= right) {
                    if (nonwhite(p)) uniform = false;
                    continue;
                }
                const i = x - left;
                if (ref[4 * i] != 255 or (i > 0 and ref[4 * (i - 1)] != 255) or (i + 1 < width and ref[4 * (i + 1)] != 255)) continue;
                lo = @min(lo, p[0]);
                hi = @max(hi, p[0]);
            }
            if (hi == 255 or hi - lo > 1) uniform = false;
            // Reject ink over a crossing that is darker than both lines
            // composited together, allowing one rounding level.
            for (0..width) |i| {
                const vertical: u16 = ref[4 * i];
                const actual: u16 = rgba[(y * w + left + i) * 4];
                if (actual + 1 < vertical * lo / 255) uniform = false;
            }
        }
        if (!uniform) {
            if (j == row) crop_top = band.start else if (j == row + 1) crop_bottom = band.end else return null;
        }
    }
    var result = Plan{ .rows = n - 1, .columns = m - 1 };
    // A missing divider by itself is not a reason to transcribe an empty
    // row. Omit it only if all interior pixels are paper and borders match.
    var empty = crop_top == top and crop_bottom == bottom;
    for (top..bottom) |y| {
        for (box.left..box.right) |x| {
            const expected = if (x >= left + dividers[0].end and x < left + dividers[m - 1].start) 255 else reference[(x - box.left) * 4];
            const p = rgba[(y * w + x) * 4 ..][0..4];
            if (p[0] != expected or p[1] != expected or p[2] != expected) empty = false;
        }
    }
    if (!empty) {
        result.regions[0] = .{ .box = .{ .left = box.left, .right = box.right, .top = crop_top, .bottom = crop_bottom }, .cell = .{ .row = row, .column = 0, .column_span = m - 1 } };
        result.len = 1;
    }
    if (outside) |rest| {
        result.regions[result.len] = .{ .box = rest, .cell = null };
        result.len += 1;
    }
    return result;
}
