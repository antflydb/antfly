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
//! description or a solid run of block glyphs in a single text block.
//! In particular, do not stop repeating rows, cells, or literal numbers.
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
pub fn exhausted(tokenizer: anytype, ids: []const i64, generated: usize, accepted: usize) bool {
    if (generated < window or generated > ids.len or generated % stride >= accepted) return false;
    const tail = ids[ids.len - @min(generated, window + lookback) ..];
    if (!periodic(tail)) return false;
    return inspect(tokenizer, tail);
}

fn inspect(tokenizer: anytype, tail: []const i64) bool {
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
    return degenerate(data[0..split], data[split..used]);
}

fn degenerate(prefix: []const u8, repeated: []const u8) bool {
    if (repeated.len < window or std.mem.indexOfAny(u8, repeated, "\r\n<>|[]") != null) return false;
    const line = if (std.mem.lastIndexOfAny(u8, prefix, "\r\n")) |i| prefix[i + 1 ..] else prefix;
    const start = std.mem.lastIndexOf(u8, line, "![") orelse return false;
    const block = line[start..];
    const visual = std.mem.startsWith(u8, block, "![image](");
    if (!visual and !std.mem.startsWith(u8, block, "![text](")) return false;
    const close = std.mem.indexOfScalar(u8, block, ')') orelse return false;
    if (std.mem.indexOfAny(u8, block[close + 1 ..], "<>|[]") != null) return false;
    if (visual) return std.mem.indexOfScalar(u8, repeated, ',') != null and
        std.mem.indexOfAny(u8, repeated, " \t") != null;
    // A UTF-8 glyph can straddle tokenizer pieces. Only accept a solid
    // run in a text block, never other low-diversity text or a table.
    if (repeated.len < 3 * 512) return false;
    const glyph = "█";
    const phase = std.mem.indexOfScalar(u8, glyph, repeated[0]) orelse return false;
    for (repeated, 0..) |b, i| if (b != glyph[(phase + i) % glyph.len]) return false;
    return true;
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
    try std.testing.expect(exhausted(t, ids[0..320], 320, 1));
    try std.testing.expect(exhausted(t, &ids, 324, 8));
    try std.testing.expect(!exhausted(t, &ids, 324, 1));
    try std.testing.expect(!exhausted(t, ids[0..320], 288, 1)); // marker in prompt
    ids[0] = 3;
    try std.testing.expect(!exhausted(t, ids[0..320], 320, 1));
    @memset(ids[1..], 4);
    try std.testing.expect(exhausted(t, ids[0..320], 320, 1));
    ids[100] = 6;
    try std.testing.expect(!exhausted(t, ids[0..320], 320, 1));
    ids[0] = 5;
    @memset(ids[1..], 4);
    try std.testing.expect(!exhausted(t, ids[0..320], 320, 1));
    const phrase: [300][3]u8 = @splat("v, ".*);
    const cell: [100][12]u8 = @splat("<td>1, </td>".*);
    const mask: [200][3]u8 = @splat("█".*);
    try std.testing.expect(!degenerate("![image](0,1,2,3) a\n![table](1,2,3,4) ", std.mem.asBytes(&phrase)));
    try std.testing.expect(!degenerate("![image](0,1,2,3) a", std.mem.asBytes(&cell)));
    try std.testing.expect(!degenerate("![text](0,1,2,3) a", std.mem.asBytes(&mask)));
}
