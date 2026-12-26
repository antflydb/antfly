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

//! AES-192 for PostgreSQL value compatibility only. Zig has AES-128 and
//! AES-256 contexts. Use its AES block primitives for the 12-round variant.
const std = @import("std");
const Block = std.crypto.core.aes.Block;
const Self = @This();
pub const key_bits = 192;

keys: [13]Block,

pub fn initEnc(key: [24]u8) Self {
    // FIPS 197, KEYEXPANSION with Nk=6. Byte order follows the input on
    // all platforms. Repeating RotWord makes ShiftRows a no-op, leaving
    // SubWord and the round constant XOR to the provider's last round.
    var expanded: [52][4]u8 = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&expanded));
    std.mem.asBytes(&expanded)[0..24].* = key;
    var rcon: u8 = 1;
    for (6..expanded.len) |i| {
        var word = expanded[i - 1];
        if (i % 6 == 0) {
            const rotated: [4][4]u8 = @splat(.{ word[1], word[2], word[3], word[0] });
            var rc: [16]u8 = @splat(0);
            rc[0] = rcon;
            word = Block.fromBytes(std.mem.asBytes(&rotated)).encryptLast(Block.fromBytes(&rc)).toBytes()[0..4].*;
            rcon <<= 1;
        }
        for (&expanded[i], word, expanded[i - 6]) |*out, a, b| out.* = a ^ b;
    }
    var ctx: Self = undefined;
    for (&ctx.keys, 0..) |*round_key, i| round_key.* = Block.fromBytes(std.mem.asBytes(&expanded)[16 * i ..][0..16]);
    return ctx;
}

pub fn initDec(key: [24]u8) Self {
    var ctx = initEnc(key);
    for (ctx.keys[1..12]) |*k| k.* = k.invMixColumns();
    return ctx;
}

pub fn encrypt(self: *const Self, dst: *[16]u8, src: *const [16]u8) void {
    var block = Block.fromBytes(src).xorBlocks(self.keys[0]);
    inline for (1..12) |i| block = block.encrypt(self.keys[i]);
    dst.* = block.encryptLast(self.keys[12]).toBytes();
}

pub fn decrypt(self: *const Self, dst: *[16]u8, src: *const [16]u8) void {
    var block = Block.fromBytes(src).xorBlocks(self.keys[12]);
    inline for (1..12) |i| block = block.decrypt(self.keys[12 - i]);
    dst.* = block.decryptLast(self.keys[0]).toBytes();
}

pub fn decryptWide(self: *const Self, comptime lanes: usize, dst: *[lanes * 16]u8, src: *const [lanes * 16]u8) void {
    if (!std.crypto.core.aes.has_hardware_support) {
        for (0..lanes) |i| self.decrypt(dst[i * 16 ..][0..16], src[i * 16 ..][0..16]);
        return;
    }
    var blocks: [lanes]Block = undefined;
    inline for (&blocks, 0..) |*block, i| block.* = Block.fromBytes(src[16 * i ..][0..16]).xorBlocks(self.keys[12]);
    inline for (1..12) |i| blocks = Block.parallel.decryptWide(lanes, blocks, self.keys[12 - i]);
    blocks = Block.parallel.decryptLastWide(lanes, blocks, self.keys[0]);
    inline for (blocks, 0..) |block, i| dst[16 * i ..][0..16].* = block.toBytes();
}

pub fn xorWide(self: *const Self, comptime lanes: usize, dst: *[lanes * 16]u8, src: *const [lanes * 16]u8, feedback: [lanes * 16]u8) void {
    // Zig 0.17's software Block.parallel.encryptWide does not compile.
    // Apply the same rounds to each lane when AES instructions are absent.
    if (!std.crypto.core.aes.has_hardware_support) {
        var mask: [16]u8 = undefined;
        defer std.crypto.secureZero(u8, &mask);
        for (0..lanes) |i| {
            const pos = i * 16;
            self.encrypt(&mask, feedback[pos..][0..16]);
            dst[pos..][0..16].* = Block.fromBytes(&mask).xorBytes(src[pos..][0..16]);
        }
        return;
    }
    var blocks: [lanes]Block = undefined;
    inline for (&blocks, 0..) |*block, i| block.* = Block.fromBytes(feedback[16 * i ..][0..16]).xorBlocks(self.keys[0]);
    inline for (1..12) |i| blocks = Block.parallel.encryptWide(lanes, blocks, self.keys[i]);
    blocks = Block.parallel.encryptLastWide(lanes, blocks, self.keys[12]);
    inline for (blocks, 0..) |block, i| dst[16 * i ..][0..16].* = block.xorBytes(src[16 * i ..][0..16]);
}

test "pgcrypto AES-192 FIPS 197 Appendix C.2" {
    var key: [24]u8 = undefined;
    for (&key, 0..) |*byte, i| byte.* = @intCast(i);
    var plain: [16]u8 = undefined;
    var expected: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&plain, "00112233445566778899aabbccddeeff");
    _ = try std.fmt.hexToBytes(&expected, "dda97ca4864cdfe06eaf70a0ec0d7191");
    var out: [16]u8 = undefined;
    initEnc(key).encrypt(&out, &plain);
    try std.testing.expectEqualSlices(u8, &expected, &out);
    initDec(key).decrypt(&out, &expected);
    try std.testing.expectEqualSlices(u8, &plain, &out);
}
