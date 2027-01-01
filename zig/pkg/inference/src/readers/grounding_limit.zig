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

//! A private stop condition for grounded document reads. A long periodic
//! suffix alone is not evidence of a loop. Require a degenerate image
//! description, a solid run of block glyphs, a timestamp loop in a
//! narrow margin, or a runaway zero fill on a tiny image. Keep repeating
//! table rows, cells and ordinary numbers.
const std = @import("std");

const window = 256;
const lookback = 192;
const stride = 32;

fn periodic(tokens: []const i64) bool {
    if (tokens.len < window) return false;
    const tail = tokens[tokens.len - window ..];
    for (1..13) |period| {
        if (std.mem.eql(i64, tail[period..], tail[0 .. window - period])) return true;
    }
    return false;
}

// Inspect bounded output only. Check once per interval, even if a decode
// burst straddles it. An unavailable token piece simply disables this probe.
pub fn exhausted(tokenizer: anytype, ids: []const i64, generated: usize, accepted: usize, tiny: bool) bool {
    if (generated < window or generated > ids.len or generated % stride >= accepted) return false;
    const tail = ids[ids.len - @min(generated, window + lookback) ..];
    if (!periodic(tail)) return false;
    return inspect(tokenizer, tail, tiny);
}

fn inspect(tokenizer: anytype, tail: []const i64, tiny: bool) bool {
    var storage: [8192]u8 = undefined;
    var buffer = std.heap.FixedBufferAllocator.init(&storage);
    const a = buffer.allocator();
    var data: [8192]u8 = undefined;
    var used: usize = 0;
    var split: usize = 0;
    for (tail, 0..) |id, i| {
        if (i == tail.len - window) split = used;
        buffer.reset();
        const bytes = tokenizer.tokenBytes(a, std.math.cast(i32, id) orelse return false) catch return false;
        if (bytes.len == 0 or bytes.len > data.len - used) return false;
        @memcpy(data[used..][0..bytes.len], bytes);
        used += bytes.len;
    }
    const prefix = data[0..split];
    const repeated = data[split..used];
    return (tiny and runawayZeros(prefix, repeated)) or degenerate(prefix, repeated);
}

// A run longer than either image axis cannot fit as individual digits
// on one line. Require a complete, single text block and a numeric prefix.
// In particular, a repeated table cell, a changing ID or a later block
// without its opening marker in the bounded lookback is insufficient.
fn runawayZeros(prefix: []const u8, repeated: []const u8) bool {
    if (repeated.len < window or !std.mem.allEqual(u8, repeated, '0')) return false;
    const block = std.mem.trimStart(u8, prefix, " \r\n\t");
    if (!std.mem.startsWith(u8, block, "![text](")) return false;
    const close = std.mem.indexOfScalar(u8, block, ')') orelse return false;
    _ = boxDimensions(block[0..close]) orelse return false;
    return std.mem.findNone(u8, block[close + 1 ..], "0123456789 \t") == null;
}

fn degenerate(prefix: []const u8, repeated: []const u8) bool {
    if (repeated.len < window or std.mem.indexOfAny(u8, repeated, "\r\n<>|[]") != null) return false;
    const line = if (std.mem.lastIndexOfAny(u8, prefix, "\r\n")) |i| prefix[i + 1 ..] else prefix;
    const start = std.mem.lastIndexOf(u8, line, "![") orelse return false;
    const block = line[start..];
    const visual = std.mem.startsWith(u8, block, "![image](");
    const text = std.mem.startsWith(u8, block, "![text](");
    if (!visual and !text and !std.mem.startsWith(u8, block, "![aside_text](")) return false;
    const close = std.mem.indexOfScalar(u8, block, ')') orelse return false;
    if (std.mem.indexOfAny(u8, block[close + 1 ..], "<>|[]") != null) return false;
    if (visual) return std.mem.indexOfScalar(u8, repeated, ',') != null and
        std.mem.indexOfAny(u8, repeated, " \t") != null;
    if (std.mem.indexOfScalar(u8, repeated, ':') != null)
        return repeatedClock(block[0..close], block[close + 1 ..], repeated);
    if (!text) return false;
    // A UTF-8 glyph can straddle tokenizer pieces. Only accept a solid
    // run in a text block, never other low-diversity text or a table.
    if (repeated.len < 3 * 512) return false;
    const glyph = "█";
    const phase = std.mem.indexOfScalar(u8, glyph, repeated[0]) orelse return false;
    for (repeated, 0..) |b, i| if (b != glyph[(phase + i) % glyph.len]) return false;
    return true;
}

fn boxDimensions(header: []const u8) ?struct { w: u32, h: u32 } {
    const start = std.mem.indexOfScalar(u8, header, '(') orelse return null;
    var components = std.mem.splitScalar(u8, header[start + 1 ..], ',');
    var coords: [4]u32 = undefined;
    for (&coords) |*value| {
        const part = components.next() orelse return null;
        if (part.len == 0 or part.len > 4) return null;
        var n: u32 = 0;
        for (part) |b| {
            if (!std.ascii.isDigit(b)) return null;
            n = n * 10 + (b - '0');
        }
        if (n > 1000) return null;
        value.* = n;
    }
    if (components.next() != null or coords[0] >= coords[2] or coords[1] >= coords[3]) return null;
    const w = coords[2] - coords[0];
    const h = coords[3] - coords[1];
    return .{ .w = w, .h = h };
}

// In a narrow strip the model can keep copying a single clock reading
// until the page budget is gone. A repeated suffix in a schedule or a
// large block is ambiguous. Only stop on >=48 identical HH:MM entries,
// all on one line, with a single separator, inside a small grounded box.
// This is still an incomplete read. Never present a partial as completed.
fn repeatedClock(header: []const u8, prefix: []const u8, repeated: []const u8) bool {
    const box = boxDimensions(header) orelse return false;
    const w = box.w;
    const h = box.h;
    if (@min(w, h) > 80 or w * h > 35000) return false;

    // The token window can start or end halfway through the clock. Find
    // its phase from the first fully enclosed colon. Count a matching
    // suffix of the lookback too, without re-decoding the entire block.
    const colon = (std.mem.indexOfScalar(u8, repeated[2..], ':') orelse return false) + 2;
    const offset = colon - 2;
    const run = repeated[offset..];
    if (run.len < 8 or !std.ascii.isDigit(run[0]) or !std.ascii.isDigit(run[1]) or
        run[0] > '2' or (run[0] == '2' and run[1] > '3') or
        !std.ascii.isDigit(run[3]) or run[3] > '5' or !std.ascii.isDigit(run[4])) return false;
    const period: usize = if (std.mem.startsWith(u8, run[5..], ", ")) 7 else if (std.mem.startsWith(u8, run[5..], " H ")) 8 else return false;
    if (offset >= period or !std.mem.eql(u8, repeated[0..offset], run[period - offset .. period]) or
        !std.mem.eql(u8, run[period..], run[0 .. run.len - period])) return false;
    var n = offset;
    while (n + run.len < 48 * period and n - offset < prefix.len) : (n += 1) {
        if (prefix[prefix.len - 1 - (n - offset)] != run[period - 1 - n % period]) break;
    }
    return run.len + n >= 48 * period;
}

test "grounded OCR stops only a repeated visual list or a solid mask" {
    const T = struct {
        pub fn tokenBytes(_: @This(), a: std.mem.Allocator, id: i32) ![]u8 {
            return a.dupe(u8, switch (id) {
                1 => "![image](1,2,3,4) photograph ",
                2 => "item, ",
                3 => "![text](1,2,3,4) ",
                4 => "███",
                5 => "![table](1,2,3,4) ",
                6 => "</td><td>",
                7 => "value, ",
                else => return error.Unknown,
            });
        }
    };
    const t = T{};
    var ids: [324]i64 = @splat(2);
    ids[0] = 1;
    for (1..ids.len) |i| if (i % 2 == 0) {
        ids[i] = 7;
    };
    try std.testing.expect(exhausted(t, ids[0..320], 320, 1, false));
    try std.testing.expect(exhausted(t, &ids, 324, 8, false));
    try std.testing.expect(!exhausted(t, &ids, 324, 1, false));
    try std.testing.expect(!exhausted(t, ids[0..320], 288, 1, false)); // marker in prompt
    ids[0] = 3;
    try std.testing.expect(!exhausted(t, ids[0..320], 320, 1, false));
    @memset(ids[1..], 4);
    try std.testing.expect(exhausted(t, ids[0..320], 320, 1, false));
    ids[100] = 6;
    try std.testing.expect(!exhausted(t, ids[0..320], 320, 1, false));
    ids[0] = 5;
    @memset(ids[1..], 4);
    try std.testing.expect(!exhausted(t, ids[0..320], 320, 1, false));
    const phrase: [300][3]u8 = @splat("v, ".*);
    const cell: [100][12]u8 = @splat("<td>1, </td>".*);
    const mask: [200][3]u8 = @splat("█".*);
    try std.testing.expect(!degenerate("![image](0,1,2,3) a\n![table](1,2,3,4) ", std.mem.asBytes(&phrase)));
    try std.testing.expect(!degenerate("![image](0,1,2,3) a", std.mem.asBytes(&cell)));
    try std.testing.expect(!degenerate("![text](0,1,2,3) a", std.mem.asBytes(&mask)));
}

test "grounded OCR clock loops require a narrow text block and an unbroken timestamp run" {
    const narrow = "![text](110,310,180,770) 2020, ";
    const aside = "![aside_text](900,450,910,620) date ";
    const series: [52][7]u8 = @splat("14:30, ".*);
    const hourly: [50][8]u8 = @splat("09:21 H ".*);
    const digits: [52][7]u8 = @splat("12345, ".*);
    const lines: [52][8]u8 = @splat("14:30, \n".*);
    const times = std.mem.asBytes(&series);
    const hours = std.mem.asBytes(&hourly);
    try std.testing.expect(degenerate(narrow, times));
    try std.testing.expect(degenerate(aside, hours));
    for (0..8) |phase| {
        try std.testing.expect(degenerate(aside, hours[phase .. hours.len - 1]));
    }
    try std.testing.expect(degenerate(narrow ++ "14:30, ", times[0 .. 47 * 7]));
    try std.testing.expect(!degenerate(narrow, times[0 .. 47 * 7]));
    var changing = series;
    changing[27] = "14:31, ".*;
    try std.testing.expect(!degenerate(narrow, std.mem.asBytes(&changing)));
    @memset(&changing, "25:00, ".*);
    try std.testing.expect(!degenerate(narrow, std.mem.asBytes(&changing)));
    @memset(&changing, "10:60, ".*);
    try std.testing.expect(!degenerate(narrow, std.mem.asBytes(&changing)));
    try std.testing.expect(!degenerate(narrow, std.mem.asBytes(&digits)));
    try std.testing.expect(!degenerate(narrow, std.mem.asBytes(&lines)));
    try std.testing.expect(!degenerate("![table](10,10,20,90) ", times));
    try std.testing.expect(!degenerate("![text](10,10,20,90) <td>", times));
    try std.testing.expect(!degenerate("![text](0,0,980,910) ", hours));
    try std.testing.expect(!degenerate("![text](5,10,75,1010) ", hours));
    try std.testing.expect(!degenerate("![text](5,10,75) ", hours));
    try std.testing.expect(!degenerate("![text](5,10,75,10) ", hours));
    try std.testing.expect(!degenerate("![text](5,10,75,90,20) ", hours));
}

test "grounded OCR bounds single-line zero fills only on tiny inputs" {
    const T = struct {
        pub fn tokenBytes(_: @This(), _: std.mem.Allocator, id: i32) ![]const u8 {
            return switch (id) {
                0 => "0",
                1 => "![text](177,177,824,907) 0177 ",
                2 => "![table](177,177,824,907) ",
                3 => "![text](177,177,824,907) <td>",
                4 => "![text](177,177,824,907) ref ",
                5 => "![text](177,177,824,907) 0\n",
                else => "1",
            };
        }
    };
    // Replay the 1,024 token boundaries of a captured 88 × 149 crop.
    // The grounded header and the initial digits span 25 pieces, so the
    // first window includes real content and the second is all zeros.
    const Replay = struct {
        const pieces = [_][]const u8{ "![", "text", "](", "1", "7", ",", "8", "2", "4", "9", "0", ")", " " };
        pub fn tokenBytes(_: @This(), _: std.mem.Allocator, id: i32) ![]const u8 {
            return pieces[@intCast(id)];
        }
    };
    const captured = [_]i64{ 0, 1, 2, 3, 4, 4, 5, 3, 4, 4, 5, 6, 7, 8, 5, 9, 10, 4, 11, 12, 10, 3, 4, 4, 12 } ++ @as([999]i64, @splat(10));
    for (1..captured.len + 1) |n| {
        try std.testing.expect(!exhausted(Replay{}, captured[0..n], n, 1, false));
        if (n <= 288) try std.testing.expectEqual(n == 288, exhausted(Replay{}, captured[0..n], n, 1, true));
    }

    const t = T{};
    var ids: [292]i64 = @splat(0);
    ids[0] = 1;
    try std.testing.expect(!exhausted(t, &ids, 292, 8, false));
    try std.testing.expect(!exhausted(t, ids[0..256], 256, 1, true));
    try std.testing.expect(exhausted(t, ids[0..288], 288, 1, true));
    try std.testing.expect(exhausted(t, &ids, 292, 8, true));
    try std.testing.expect(!exhausted(t, &ids, 288, 1, true));
    ids[272] = 6;
    try std.testing.expect(!exhausted(t, &ids, 292, 8, true));
    ids[272] = 0;
    for (2..6) |i| {
        ids[0] = @intCast(i);
        try std.testing.expect(!exhausted(t, &ids, 292, 8, true));
    }
}
