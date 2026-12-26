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

//! SM3 (GB/T 32905-2016) for PostgreSQL digest and HMAC value functions.
const std = @import("std");
const Self = @This();

pub const block_length = 64;
pub const digest_length = 32;
const State = [8]u32;
state: State = .{ 0x7380166f, 0x4914b2b9, 0x172442d7, 0xda8a0600, 0xa96f30bc, 0x163138aa, 0xe38dee4d, 0xb0fb0e4e },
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
    std.mem.writeInt(u64, self.buffer[56..64], self.length *% 8, .big);
    self.compress(&self.buffer);
    for (self.state, 0..) |word, i| std.mem.writeInt(u32, out[4 * i ..][0..4], word, .big);
}

inline fn rol(x: u32, shift: u5) u32 {
    return std.math.rotl(u32, x, shift);
}

fn compress(self: *Self, block: *const [block_length]u8) void {
    var words: [68]u32 = undefined;
    defer std.crypto.secureZero(u32, &words);
    for (0..16) |i| words[i] = std.mem.readInt(u32, block[i * 4 ..][0..4], .big);
    for (16..68) |i| {
        const x = words[i - 16] ^ words[i - 9] ^ rol(words[i - 3], 15);
        const p1 = x ^ rol(x, 15) ^ rol(x, 23);
        words[i] = p1 ^ rol(words[i - 13], 7) ^ words[i - 6];
    }
    var v = self.state;
    defer std.crypto.secureZero(u32, &v);
    for (0..64) |i| {
        const a, const b, const c, const d, const e, const f, const g, const h = v;
        const t: u32 = if (i < 16) 0x79cc4519 else 0x7a879d8a;
        const a12 = rol(a, 12);
        const ss1 = rol(a12 +% e +% rol(t, @truncate(i)), 7);
        const ss2 = ss1 ^ a12;
        const ff = if (i < 16) a ^ b ^ c else (a & b) | (a & c) | (b & c);
        const gg = if (i < 16) e ^ f ^ g else (e & f) | (~e & g);
        const tt1 = ff +% d +% ss2 +% (words[i] ^ words[i + 4]);
        const tt2 = gg +% h +% ss1 +% words[i];
        const p0 = tt2 ^ rol(tt2, 9) ^ rol(tt2, 17);
        v = .{ tt1, a, rol(b, 9), c, p0, e, rol(f, 19), g };
    }
    for (&self.state, v) |*word, result| word.* ^= result;
}
