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
const syntax = @import("pdf_syntax");
const values = @import("pdf_values");
const Box = values.PageBox;

pub const Shape = values.RuledGridShape;

pub const max_samples = 2 * 1024 * 1024;

pub fn sampleCount(w: usize, h: usize) ?usize {
    if (w < 8 or h < 8 or w > 4096 or h > 4096 or w * h > max_samples) return null;
    return w * h;
}

// Exact test for an axis-aligned grid on opaque white paper. Even a level-254
// mark counts as ink. A rule must span the full grid and have a constant shade
// between intersections. Blank cells need no per-cell allocation.
pub fn classify(alloc: std.mem.Allocator, bytes: []const u8, w: usize, h: usize, cancellation: values.CancellationProbe) !?Shape {
    if (bytes.len != (sampleCount(w, h) orelse return null)) return null;
    const counts = try alloc.alloc(u16, w + h);
    defer alloc.free(counts);
    @memset(counts, 0);
    const xs = counts[0..w];
    const ys = counts[w..];
    var left = w;
    var right: usize = 0;
    var top = h;
    var bottom: usize = 0;
    for (ys, 0..) |*count, y| {
        if (y % 16 == 0) try cancellation.check();
        for (bytes[y * w ..][0..w], 0..) |pixel, x| {
            if (pixel == 255) continue;
            xs[x] += 1;
            count.* += 1;
            left = @min(left, x);
            right = @max(right, x);
        }
        if (count.* != 0) {
            top = @min(top, y);
            bottom = y;
        }
    }
    if (left >= right or top >= bottom) return null;
    const width = right - left + 1;
    const height = bottom - top + 1;
    const columns = ruleIntervals(xs[left .. right + 1], height) orelse return null;
    const rows = ruleIntervals(ys[top .. bottom + 1], width) orelse return null;
    if (rows.intervals == 1 and columns.intervals == 1) return null;
    for (top..bottom + 1) |y| {
        if (y % 16 == 0) try cancellation.check();
        const row_is_rule = candidateRule(ys[y], width);
        for (left..right + 1) |x| {
            const column_is_rule = candidateRule(xs[x], height);
            if (row_is_rule and column_is_rule) continue;
            const expected = if (row_is_rule) bytes[y * w + left + columns.first_gap] else if (column_is_rule) bytes[(top + rows.first_gap) * w + x] else 255;
            if ((row_is_rule or column_is_rule) and expected == 255) return null;
            if (bytes[y * w + x] != expected) return null;
        }
    }
    const wf: f64 = @floatFromInt(w);
    const hf: f64 = @floatFromInt(h);
    return .{ .rows = rows.intervals, .columns = columns.intervals, .bounds = .{
        .min_x = @as(f64, @floatFromInt(left)) / wf,
        .max_x = @as(f64, @floatFromInt(right + 1)) / wf,
        .min_y = @as(f64, @floatFromInt(h - bottom - 1)) / hf,
        .max_y = @as(f64, @floatFromInt(h - top)) / hf,
    } };
}

const Bands = struct { intervals: usize, first_gap: usize };

// Small white gaps at intersections occur in exported spreadsheets. Marginal
// counts only propose rules. Every pixel between intersections must still
// exactly match its rule shade or the white paper.
fn candidateRule(count: u16, span: usize) bool {
    return span - @as(usize, count) <= @min(4, span / 8);
}

fn ruleIntervals(counts: []const u16, span: usize) ?Bands {
    if (!candidateRule(counts[0], span) or !candidateRule(counts[counts.len - 1], span)) return null;
    var at: usize = 0;
    var bands: usize = 0;
    var first_gap: usize = 0;
    while (at < counts.len) {
        const start = at;
        while (at < counts.len and candidateRule(counts[at], span)) at += 1;
        if (at - start > 4) return null;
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

pub fn disjoint(a: Box, b: Box) bool {
    return a.max_x <= b.min_x or a.min_x >= b.max_x or a.max_y <= b.min_y or a.min_y >= b.max_y;
}

pub fn contains(outer: Box, inner: Box) bool {
    return outer.min_x <= inner.min_x and outer.max_x >= inner.max_x and outer.min_y <= inner.min_y and outer.max_y >= inner.max_y;
}

const State = struct {
    x: f64 = 0,
    y: f64 = 0,
    sx: f64 = 1,
    sy: f64 = 1,
    white: bool = false,
    fn rect(s: State, x: f64, y: f64, w: f64, h: f64) Box {
        return .{ .min_x = s.x + s.sx * x, .min_y = s.y + s.sy * y, .max_x = s.x + s.sx * (x + w), .max_y = s.y + s.sy * (y + h) };
    }
};

// Recognize a small, lossless subset of scanned pages. Unsupported paint,
// clip, font operations, transformations or malformed operand lists fall back
// to ordinary OCR. White rectangular borders may surround the image.
pub const Plate = struct { box: Box, text_chars: usize, text_bounds: std.ArrayList(Box) };

fn validBox(box: Box) bool {
    return std.math.isFinite(box.min_x) and std.math.isFinite(box.max_x) and
        std.math.isFinite(box.min_y) and std.math.isFinite(box.max_y) and
        box.min_x < box.max_x and box.min_y < box.max_y;
}

pub fn imagePlate(alloc: std.mem.Allocator, content: []const u8, image_name: []const u8, font_name: ?[]const u8, cancellation: values.CancellationProbe) !?Plate {
    var scanner = syntax.Scanner.init(alloc, content);
    defer scanner.deinit();
    var states: [16]State = undefined;
    states[0] = .{};
    var depth: usize = 0;
    var rects: [2]Box = undefined;
    var rect_count: usize = 0;
    var numbers: [6]f64 = undefined;
    var n: usize = 0;
    var name: enum { none, image, font } = .none;
    var string = false;
    var in_text = false;
    var font_size: f64 = 0;
    var line_x: f64 = 0;
    var line_y: f64 = 0;
    var advance_limit: f64 = 0;
    var text_bounds: std.ArrayList(Box) = .empty;
    defer text_bounds.deinit(alloc);
    var text_chars: usize = 0;
    var plate: ?Box = null;
    while (true) {
        try cancellation.check();
        var token = try scanner.readLexeme();
        defer token.deinit(alloc);
        const state = &states[depth];
        switch (token) {
            .eof => {
                if (depth != 0 or n != 0 or name != .none or string or in_text or rect_count != 0) return null;
                const box = plate orelse return null;
                const bounds = text_bounds;
                text_bounds = .empty;
                return .{ .box = box, .text_chars = text_chars, .text_bounds = bounds };
            },
            .integer, .real => {
                if (n == numbers.len or string) return null;
                const v: f64 = if (token == .integer) @floatFromInt(token.integer) else token.real;
                if (!std.math.isFinite(v) or @abs(v) > 1e9) return null;
                numbers[n] = v;
                n += 1;
            },
            .name => |v| {
                if (name != .none or n != 0 or string) return null;
                name = if (in_text and font_name != null and std.mem.eql(u8, v, font_name.?)) .font else if (!in_text and std.mem.eql(u8, v, image_name)) .image else return null;
            },
            .string => |v| {
                if (!in_text or n != 0 or name != .none or string or font_size == 0 or v.len == 0) return null;
                const before = text_chars;
                for (v) |c| {
                    if (c < 32 or c > 126) return null;
                    if (c != ' ') text_chars += 1;
                }
                // Printable ASCII in the three supported unmodified base fonts
                // advances by less than two ems per glyph. Include overhang and
                // descenders; extracted advance boxes alone need not enclose ink.
                advance_limit += 2 * font_size * @as(f64, @floatFromInt(v.len));
                if (text_chars != before) {
                    const box = state.rect(line_x - font_size, line_y - 0.5 * font_size, advance_limit + 2 * font_size, 1.5 * font_size);
                    if (!validBox(box)) return null;
                    try text_bounds.append(alloc, box);
                }
                string = true;
            },
            .keyword => |op| {
                const eq = std.mem.eql;
                if (name == .font) {
                    if (!eq(u8, op, "Tf") or n != 1 or numbers[0] <= 0) return null;
                    font_size = numbers[0];
                } else if (name == .image) {
                    if (!eq(u8, op, "Do") or n != 0 or plate != null or rect_count != 0) return null;
                    plate = state.rect(0, 0, 1, 1);
                    if (!validBox(plate.?)) return null;
                } else if (string) {
                    if (!eq(u8, op, "Tj")) return null;
                } else if (eq(u8, op, "q") and !in_text and n == 0) {
                    if (depth + 1 == states.len) return null;
                    states[depth + 1] = state.*;
                    depth += 1;
                } else if (eq(u8, op, "Q") and !in_text and n == 0) {
                    if (depth == 0) return null;
                    depth -= 1;
                } else if (eq(u8, op, "cm") and !in_text and n == 6) {
                    if (numbers[1] != 0 or numbers[2] != 0 or numbers[0] <= 0 or numbers[3] <= 0) return null;
                    state.x += state.sx * numbers[4];
                    state.y += state.sy * numbers[5];
                    state.sx *= numbers[0];
                    state.sy *= numbers[3];
                } else if (eq(u8, op, "g") and n == 1) {
                    state.white = numbers[0] == 1;
                } else if (eq(u8, op, "rg") and n == 3) {
                    state.white = numbers[0] == 1 and numbers[1] == 1 and numbers[2] == 1;
                } else if (eq(u8, op, "re") and !in_text and n == 4) {
                    if (rect_count == 2 or numbers[2] <= 0 or numbers[3] <= 0) return null;
                    rects[rect_count] = state.rect(numbers[0], numbers[1], numbers[2], numbers[3]);
                    if (!validBox(rects[rect_count])) return null;
                    rect_count += 1;
                } else if ((eq(u8, op, "f") or eq(u8, op, "f*")) and !in_text and n == 0) {
                    if (!state.white or rect_count == 0) return null;
                    if (plate) |p| {
                        var covers: usize = 0;
                        for (rects[0..rect_count]) |r| {
                            if (contains(r, p)) covers += 1 else if (!disjoint(p, r)) return null;
                        }
                        if (covers != 0 and !(covers == 2 and eq(u8, op, "f*"))) return null;
                    }
                    rect_count = 0;
                } else if (eq(u8, op, "n") and !in_text and n == 0) {
                    rect_count = 0;
                } else if (eq(u8, op, "BT") and !in_text and n == 0) {
                    in_text = true;
                    font_size = 0;
                    line_x = 0;
                    line_y = 0;
                    advance_limit = 0;
                } else if (eq(u8, op, "ET") and in_text and n == 0) {
                    in_text = false;
                } else if (eq(u8, op, "Td") and in_text and n == 2) {
                    line_x += numbers[0];
                    line_y += numbers[1];
                    advance_limit = 0;
                } else return null;
                string = false;
                name = .none;
                n = 0;
            },
            else => return null,
        }
    }
}

test "empty ruled grid rejects faint marks and nonuniform rule shading" {
    var pixels: [64 * 64]u8 = @splat(255);
    for (4..60) |x| for (6..56) |y| {
        if (x == 4 or x == 28 or x == 59 or y == 6 or y == 17 or y == 55) pixels[y * 64 + x] = 75;
    };
    const a = std.testing.allocator;
    const recognized = (try classify(a, &pixels, 64, 64, .{})).?;
    try std.testing.expectEqual(@as(usize, 2), recognized.rows);
    try std.testing.expectEqual(@as(usize, 2), recognized.columns);
    try std.testing.expectEqual(Box{ .min_x = 4, .max_x = 60, .min_y = 8, .max_y = 58 }, recognized.placedBounds(.{ .min_x = 0, .max_x = 64, .min_y = 0, .max_y = 64 }));
    for ([_]usize{ 64 * 12 + 9, 64 * 3 + 2, 64 * 6 + 21, 64 * 24 + 28 }) |index| {
        const saved = pixels[index];
        pixels[index] = 254;
        try std.testing.expectEqual(null, try classify(a, &pixels, 64, 64, .{}));
        pixels[index] = saved;
    }
    pixels[64 * 6 + 21] = 255;
    try std.testing.expectEqual(null, try classify(a, &pixels, 64, 64, .{}));
}

test "PDF grid proof rejects other paint, clipping, and partial white-out" {
    const a = std.testing.allocator;
    const image = "q 60 0 0 40 5 3 cm /Plate Do Q ";
    const label = "BT /Label 6 Tf 2 -8 Td (A B) Tj ET";
    var plate = (try imagePlate(a, image ++ "1 g 0 0 80 80 re 5 3 60 40 re f* " ++ label, "Plate", "Label", .{})).?;
    defer plate.text_bounds.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), plate.text_chars);
    try std.testing.expectEqual(Box{ .min_x = 5, .min_y = 3, .max_x = 65, .max_y = 43 }, plate.box);
    // A second Tj continues from the first show. Td moves from the line origin.
    var labels = (try imagePlate(a, image ++ "BT /Label 6 Tf 4 5 Td (A) Tj (W) Tj 0 30 Td (B) Tj ET", "Plate", "Label", .{})).?;
    defer labels.text_bounds.deinit(a);
    try std.testing.expect(labels.text_bounds.items[1].max_x > labels.text_bounds.items[0].max_x);
    try std.testing.expectEqual(labels.text_bounds.items[0].max_x, labels.text_bounds.items[2].max_x);
    try std.testing.expectEqual(labels.text_bounds.items[0].min_y + 30, labels.text_bounds.items[2].min_y);
    inline for (.{ "0 g 4 3 3 3 re f", "1 g 1 1 100 100 re f", "1 g 3 3 6 7 re f*", "W n", "/Other Do", "/Plate Do", "/gs gs", "BI", "BT (unmapped) Tj ET", "BT /Unknown 4 Tf (label) Tj ET" }) |suffix| {
        try std.testing.expectEqual(null, try imagePlate(a, image ++ suffix, "Plate", "Label", .{}));
    }
}

test "empty grid accepts single-column lists and white intersections but preserves cell evidence" {
    var pixels: [64 * 64]u8 = @splat(255);
    for (4..60) |x| for (6..56) |y| {
        if (x == 4 or x == 59 or y == 6 or y == 17 or y == 55) pixels[y * 64 + x] = 75;
    };
    pixels[17 * 64 + 4] = 255;
    const shape = (try classify(std.testing.allocator, &pixels, 64, 64, .{})).?;
    try std.testing.expectEqual(@as(usize, 1), shape.columns);
    try std.testing.expectEqual(@as(usize, 2), shape.rows);
    for ([_]usize{ 12 * 64 + 12, 17 * 64 + 15, 9 * 64 + 4 }) |i| {
        const old = pixels[i];
        pixels[i] = 254;
        try std.testing.expectEqual(null, try classify(std.testing.allocator, &pixels, 64, 64, .{}));
        pixels[i] = old;
    }
    for (5..59) |x| pixels[17 * 64 + x] = 255;
    try std.testing.expectEqual(null, try classify(std.testing.allocator, &pixels, 64, 64, .{}));
}
