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

//! RIPEMD-160 for PostgreSQL value compatibility and legacy S2K reads.
//! Round schedule from https://homes.esat.kuleuven.be/~bosselae/ripemd/rmd160.txt
const std = @import("std");
const Self = @This();

pub const block_length = 64;
pub const digest_length = 20;
const State = [5]u32;
state: State = .{ 0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0 },
buffer: [block_length]u8 = undefined,
length: u64 = 0,

pub fn init(_: struct {}) Self {
    return .{};
}

pub fn hash(input: []const u8, out: *[digest_length]u8, _: struct {}) void {
    var ctx: Self = .{};
    ctx.update(input);
    ctx.final(out);
}

pub fn update(self: *Self, input: []const u8) void {
    var bytes = input;
    const used: usize = @intCast(self.length % block_length);
    self.length +%= input.len;
    if (used != 0) {
        const n = @min(input.len, block_length - used);
        @memcpy(self.buffer[used..][0..n], input[0..n]);
        if (used + n < block_length) return;
        self.compress(&self.buffer);
        bytes = bytes[n..];
    }
    while (bytes.len >= block_length) : (bytes = bytes[block_length..])
        self.compress(bytes[0..block_length]);
    @memcpy(self.buffer[0..bytes.len], bytes);
}

pub fn final(self: *Self, out: *[digest_length]u8) void {
    defer std.crypto.secureZero(u8, std.mem.asBytes(self));
    const used: usize = @intCast(self.length % block_length);
    self.buffer[used] = 0x80;
    @memset(self.buffer[used + 1 ..], 0);
    if (used >= 56) {
        self.compress(&self.buffer);
        @memset(self.buffer[0..56], 0);
    }
    std.mem.writeInt(u64, self.buffer[56..64], self.length *% 8, .little);
    self.compress(&self.buffer);
    for (self.state, 0..) |word, i| std.mem.writeInt(u32, out[4 * i ..][0..4], word, .little);
}

pub fn finalResult(self: *Self) [digest_length]u8 {
    var digest: [digest_length]u8 = undefined;
    self.final(&digest);
    return digest;
}

const Schedule = struct { k: u32, index: [16]u4, shift: [16]u5 };
const left = [_]Schedule{
    .{ .k = 0, .index = .{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 }, .shift = .{ 11, 14, 15, 12, 5, 8, 7, 9, 11, 13, 14, 15, 6, 7, 9, 8 } },
    .{ .k = 0x5a827999, .index = .{ 7, 4, 13, 1, 10, 6, 15, 3, 12, 0, 9, 5, 2, 14, 11, 8 }, .shift = .{ 7, 6, 8, 13, 11, 9, 7, 15, 7, 12, 15, 9, 11, 7, 13, 12 } },
    .{ .k = 0x6ed9eba1, .index = .{ 3, 10, 14, 4, 9, 15, 8, 1, 2, 7, 0, 6, 13, 11, 5, 12 }, .shift = .{ 11, 13, 6, 7, 14, 9, 13, 15, 14, 8, 13, 6, 5, 12, 7, 5 } },
    .{ .k = 0x8f1bbcdc, .index = .{ 1, 9, 11, 10, 0, 8, 12, 4, 13, 3, 7, 15, 14, 5, 6, 2 }, .shift = .{ 11, 12, 14, 15, 14, 15, 9, 8, 9, 14, 5, 6, 8, 6, 5, 12 } },
    .{ .k = 0xa953fd4e, .index = .{ 4, 0, 5, 9, 7, 12, 2, 10, 14, 1, 3, 8, 11, 6, 15, 13 }, .shift = .{ 9, 15, 5, 11, 6, 8, 13, 12, 5, 12, 13, 14, 11, 8, 5, 6 } },
};
const right = [_]Schedule{
    .{ .k = 0x50a28be6, .index = .{ 5, 14, 7, 0, 9, 2, 11, 4, 13, 6, 15, 8, 1, 10, 3, 12 }, .shift = .{ 8, 9, 9, 11, 13, 15, 15, 5, 7, 7, 8, 11, 14, 14, 12, 6 } },
    .{ .k = 0x5c4dd124, .index = .{ 6, 11, 3, 7, 0, 13, 5, 10, 14, 15, 8, 12, 4, 9, 1, 2 }, .shift = .{ 9, 13, 15, 7, 12, 8, 9, 11, 7, 7, 12, 7, 6, 15, 13, 11 } },
    .{ .k = 0x6d703ef3, .index = .{ 15, 5, 1, 3, 7, 14, 6, 9, 11, 8, 12, 2, 10, 0, 4, 13 }, .shift = .{ 9, 7, 15, 11, 8, 6, 6, 14, 12, 13, 5, 14, 13, 13, 7, 5 } },
    .{ .k = 0x7a6d76e9, .index = .{ 8, 6, 4, 1, 3, 11, 15, 0, 5, 12, 2, 13, 9, 7, 10, 14 }, .shift = .{ 15, 5, 8, 11, 14, 14, 6, 14, 6, 9, 12, 9, 12, 5, 15, 8 } },
    .{ .k = 0, .index = .{ 12, 15, 10, 4, 1, 5, 8, 7, 6, 2, 13, 14, 0, 3, 9, 11 }, .shift = .{ 8, 5, 12, 9, 12, 5, 14, 6, 8, 13, 6, 5, 15, 13, 11, 11 } },
};

inline fn step(comptime round: usize, s: State, word: u32, shift: u5) State {
    const x = s[1];
    const y = s[2];
    const z = s[3];
    const f = switch (round) {
        0 => x ^ y ^ z,
        1 => (x & y) | (~x & z),
        2 => (x | ~y) ^ z,
        3 => (x & z) | (y & ~z),
        4 => x ^ (y | ~z),
        else => unreachable,
    };
    const b = std.math.rotl(u32, s[0] +% f +% word, shift) +% s[4];
    return .{ s[4], b, x, std.math.rotl(u32, y, 10), z };
}

fn compress(self: *Self, block: *const [block_length]u8) void {
    var words: [16]u32 = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&words));
    for (&words, 0..) |*word, i| word.* = std.mem.readInt(u32, block[i * 4 ..][0..4], .little);
    var a = self.state;
    var b = self.state;
    inline for (left, right, 0..) |l, r, round| {
        for (0..16) |i| {
            a = step(round, a, words[l.index[i]] +% l.k, l.shift[i]);
            b = step(4 - round, b, words[r.index[i]] +% r.k, r.shift[i]);
        }
    }
    const prior = self.state;
    inline for (0..5) |i| self.state[i] = prior[(i + 1) % 5] +% a[(i + 2) % 5] +% b[(i + 3) % 5];
}

test "pgcrypto RIPEMD-160 PostgreSQL 18.7 block boundaries and streaming splits" {
    const input: [128]u8 = @splat('a');
    for ([_]struct { usize, []const u8 }{
        .{ 0, "9c1185a5c5e9fc54612808977ee8f548b2258d31" },
        .{ 55, "0d8a8c9063a48576a7c97e9f95253a6e53ff6765" },
        .{ 56, "e72334b46c83cc70bef979e15453706c95b888be" },
        .{ 63, "e640041293fe663b9bf3f8c21ffecac03819e6b2" },
        .{ 64, "9dfb7d374ad924f3f88de96291c33e9abed53e32" },
        .{ 65, "99724bb11811e7166af38f671b6a082d8ab4960b" },
        .{ 128, "8dfdfb32b2ed5cb41a73478b4fd60cc5b4648b15" },
    }) |case| {
        var expected: [20]u8 = undefined;
        _ = try std.fmt.hexToBytes(&expected, case[1]);
        for (0..case[0] + 1) |split| {
            var ctx: Self = .{};
            ctx.update(input[0..split]);
            ctx.update(input[split..case[0]]);
            try std.testing.expectEqualSlices(u8, &expected, &ctx.finalResult());
        }
    }
}
