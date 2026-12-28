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

//! Raw SQL compatibility operations only. These modes provide no integrity,
//! and PostgreSQL defaults to an all-zero IV. Storage and managed fields
//! must always use the authenticated encryption provider.
const std = @import("std");
const aes = std.crypto.core.aes;
const Context = @import("numeric/value.zig").Context;

const Block = [16]u8;
const Mode = enum { cbc, ecb, cfb };
const eql = std.ascii.eqlIgnoreCase;

pub const Cipher = struct {
    mode: Mode,
    padded: bool,
    decrypt: bool,

    pub fn parse(name: []const u8, decrypt: bool, work: *Context) !Cipher {
        try work.charge(1 + name.len / 64);
        var parts = std.mem.splitScalar(u8, name, '/');
        var algorithm = std.mem.splitScalar(u8, parts.first(), '-');
        const base = algorithm.first();
        if (!eql(base, "aes") and !eql(base, "rijndael")) return error.InvalidPgcryptoCipher;
        const mode_name = algorithm.next() orelse "cbc";
        if (algorithm.next() != null) return error.InvalidPgcryptoCipher;
        const mode: Mode = if (eql(mode_name, "cbc")) .cbc else if (eql(mode_name, "ecb")) .ecb else if (eql(mode_name, "cfb")) .cfb else return error.InvalidPgcryptoCipher;
        var padding: []const u8 = "pkcs";
        while (parts.next()) |option| {
            try work.pollCheckpoint(option.len + 1);
            if (option.len == 0) continue;
            if (option.len < 4 or !eql(option[0..4], "pad:")) return error.InvalidPgcryptoCipher;
            padding = option[4..];
        }
        if (!eql(padding, "pkcs") and !eql(padding, "none")) return error.InvalidPgcryptoCipher;
        return .{ .mode = mode, .padded = mode != .cfb and eql(padding, "pkcs"), .decrypt = decrypt };
    }

    pub fn capacity(self: Cipher, n: usize) !usize {
        if (self.mode == .cfb) return n;
        if (self.padded and !self.decrypt)
            return std.math.add(usize, n, 16 - n % 16) catch error.SqlProgramLimitExceeded;
        if (n % 16 != 0 or (n == 0 and self.padded)) return error.PgcryptoCipherFailure;
        return n;
    }

    pub fn transform(self: Cipher, out: []u8, data: []const u8, key: []const u8, iv: []const u8, work: *Context) !usize {
        errdefer std.crypto.secureZero(u8, out);
        if (out.len != try self.capacity(data.len)) return error.InvalidSqlBackendResponse;
        try work.charge(4 + if (self.mode == .cfb) @as(usize, 0) else out.len / 16);
        // PostgreSQL chooses the next supported key width, zero-fills
        // short keys and truncates excess bytes at 256 bits.
        switch (key.len) {
            0...16 => try self.blocks(aes.Aes128, out, data, key, iv, work),
            17...24 => try self.blocks(@import("pgcrypto_aes192.zig"), out, data, key, iv, work),
            else => try self.blocks(aes.Aes256, out, data, key, iv, work),
        }
        if (!self.decrypt or !self.padded) return out.len;
        const pad = out[out.len - 1];
        // Visit the entire final block before returning one generic error.
        var mismatch: u8 = @intFromBool(pad == 0) | @as(u8, @intFromBool(pad > 16));
        for (0..16) |i| {
            const mask = @as(u8, 0) -% @as(u8, @intFromBool(i < pad));
            mismatch |= (out[out.len - 1 - i] ^ pad) & mask;
        }
        if (mismatch != 0) return error.PgcryptoCipherFailure;
        std.crypto.secureZero(u8, out[out.len - pad ..]);
        return out.len - pad;
    }

    fn blocks(self: Cipher, comptime Aes: type, out: []u8, data: []const u8, key: []const u8, iv: []const u8, work: *Context) !void {
        var normalized = @as([Aes.key_bits / 8]u8, @splat(0));
        defer std.crypto.secureZero(u8, &normalized);
        const key_len = @min(normalized.len, key.len);
        @memcpy(normalized[0..key_len], key[0..key_len]);
        var feedback: Block = @splat(0);
        defer std.crypto.secureZero(u8, &feedback);
        const iv_len = @min(16, iv.len);
        @memcpy(feedback[0..iv_len], iv[0..iv_len]);
        if (self.mode == .cfb) {
            const pgp = @import("pgcrypto_value.zig");
            @memcpy(out, data);
            if (self.decrypt) {
                try pgp.cryptCfbWithIv(Aes, true, out, &normalized, feedback, work);
            } else {
                try pgp.cryptCfbWithIv(Aes, false, out, &normalized, feedback, work);
            }
            return;
        }
        var tmp: Block = undefined;
        defer std.crypto.secureZero(u8, &tmp);
        var at: usize = 0;
        if (self.decrypt) {
            var ctx = Aes.initDec(normalized);
            defer std.crypto.secureZero(u8, std.mem.asBytes(&ctx));
            // Round the lane count up to divide each 4 KiB cancellation
            // interval evenly. AES-128 stays scalar because its shorter
            // schedule did not amortize grouping on arm64.
            const lanes = comptime std.math.ceilPowerOfTwoAssert(usize, aes.Block.parallel.optimal_parallel_blocks);
            const width = 16 * lanes;
            while (Aes.key_bits > 128 and lanes > 1 and data.len - at >= width) : (at += width) {
                if (at % 4096 == 0) try work.pollCheckpoint(@min(data.len - at, 4096));
                const src = data[at..][0..width];
                const dst = out[at..][0..width];
                if (self.mode == .cbc) {
                    // Save the preceding ciphertext for each lane before
                    // overwriting any input during in-place decryption.
                    var previous: [width]u8 = undefined;
                    previous[0..16].* = feedback;
                    @memcpy(previous[16..], src[0 .. width - 16]);
                    feedback = src[width - 16 ..].*;
                    ctx.decryptWide(lanes, dst, src);
                    inline for (0..lanes) |i| {
                        const block = dst[i * 16 ..][0..16];
                        block.* = aes.Block.fromBytes(block).xorBytes(previous[i * 16 ..][0..16]);
                    }
                } else ctx.decryptWide(lanes, dst, src);
            }
            while (at < data.len) : (at += 16) {
                if (at % 4096 == 0) try work.pollCheckpoint(@min(data.len - at, 4096));
                const input = data[at..][0..16];
                ctx.decrypt(&tmp, input);
                if (self.mode == .cbc) {
                    for (&tmp, feedback) |*byte, mask| byte.* ^= mask;
                    feedback = input.*;
                }
                out[at..][0..16].* = tmp;
            }
            return;
        }
        var ctx = Aes.initEnc(normalized);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&ctx));
        while (at < out.len) : (at += 16) {
            if (at % 4096 == 0) try work.pollCheckpoint(@min(out.len - at, 4096));
            const n = @min(16, data.len - at);
            const input = data[at..][0..n];
            @memcpy(tmp[0..n], input);
            @memset(tmp[n..], @intCast(16 - n));
            if (self.mode == .cbc) for (&tmp, feedback) |*byte, mask| {
                byte.* ^= mask;
            };
            ctx.encrypt(&feedback, &tmp);
            out[at..][0..16].* = feedback;
        }
    }
};

test "pgcrypto raw AES interoperates with PostgreSQL 18.7 without storage keys" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var encrypted: [64]u8 = undefined;
    var plaintext: [64]u8 = undefined;
    var expected: [64]u8 = undefined;
    for ([_]struct { []const u8, []const u8, []const u8, []const u8 }{
        .{ "aes", "a", "bbbbbbbbbbbbbbbbb", "1042a2ea593dae3c50bda0d9e16e29cb" },
        .{ "aes-ecb", "aaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbbbbbb", "b056f92a3af8edec3de6cf1f811fd8b5" },
        .{ "aes-cfb", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbb", "1c664c064785a306cc05beb46b6a50a6e11f2426d731a0f65841113a9a7e5fa2c9" },
        .{ "aes", "", "bbbbbbbbbbbbbbbb", "a1e1d5997925c165c6649173249c7e2c" },
        .{ "rijndael-cbc", "a", "bbbbbbbb", "c852895ef2c36998be5b5cb3c8502d29" },
        .{ "aes-cbc/pad:none", "aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb", "4739ded7284b0059d257b940a9893946" },
        .{ "AES-ECB", "aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb", "44971e715853a821c79e589bcd3ca9cee0ef1bc923582fa8b7c26ec5655d2e06" },
        .{ "aes-cfb", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb", "23e2cfe2417f4a5f9b0792e2b1c051ac9759090f546bac9a6705268854ed5232d7" },
        .{ "aes/pad:pkcs", "a", "bbbbbbbbbbbbbbbbbbbbbbbbb", "ce31c2e58124212e7c785a1d6cde90c3" },
        .{ "aes", "a", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "47947054212ef106aa98f65520631869" },
    }) |case| {
        const enc = try Cipher.parse(case[0], false, &work);
        const dec = try Cipher.parse(case[0], true, &work);
        const n = try enc.transform(encrypted[0..try enc.capacity(case[1].len)], case[1], case[2], "ccc", &work);
        try std.testing.expectEqualSlices(u8, try std.fmt.hexToBytes(&expected, case[3]), encrypted[0..n]);
        const len = try dec.transform(plaintext[0..n], encrypted[0..n], case[2], "ccc", &work);
        try std.testing.expectEqualSlices(u8, case[1], plaintext[0..len]);
    }
}

test "pgcrypto raw AES rejects invalid padding and over-budget work" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var out: Block = @splat(1);
    const dec = try Cipher.parse("aes", true, &work);
    const enc = try Cipher.parse("aes/pad:none", false, &work);
    try std.testing.expectError(error.InvalidPgcryptoCipher, Cipher.parse("aes-ctr", false, &work));
    try std.testing.expectError(error.InvalidPgcryptoCipher, Cipher.parse("aes/pad:bad", false, &work));
    try std.testing.expectError(error.PgcryptoCipherFailure, enc.capacity(15));
    try std.testing.expectError(error.PgcryptoCipherFailure, dec.capacity(0));
    try std.testing.expectError(error.PgcryptoCipherFailure, dec.transform(&out, "aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb", "ccc", &work));
    try std.testing.expect(std.mem.allEqual(u8, &out, 0));
    work.remaining = 1;
    try std.testing.expectError(error.SqlProgramLimitExceeded, enc.transform(&out, "aaaaaaaaaaaaaaaa", "", "", &work));
}

test "pgcrypto raw AES CBC and ECB decrypt in-place across group and page boundaries" {
    const Cancel = struct {
        polls: u8 = 0,

        fn check(ptr: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.polls += 1;
            if (self.polls == 3) return error.QueryCanceled;
        }
    };
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var plain: [8192]u8 = undefined;
    for (&plain, 0..) |*v, i| v.* = @truncate(i ^ (i >> 8));
    const key = plain[0..32];
    const iv = plain[15..31];
    var encrypted: [plain.len + 16]u8 = undefined;
    for ([_][]const u8{ "aes-cbc", "aes-ecb", "aes-cbc/pad:none", "aes-ecb/pad:none" }) |name| {
        const enc = try Cipher.parse(name, false, &work);
        const dec = try Cipher.parse(name, true, &work);
        for ([_]usize{ 16, 24, 32 }) |key_len| {
            for ([_]usize{ 0, 15, 16, 32, 48, 63, 64, 65, 80, 112, 128, 144, 4080, 4095, 4096, 4097, 4112, 8192 }) |n| {
                if (!enc.padded and n % 16 != 0) continue;
                const buffer = encrypted[0..try enc.capacity(n)];
                _ = try enc.transform(buffer, plain[0..n], key[0..key_len], iv, &work);
                const len = try dec.transform(buffer, buffer, key[0..key_len], iv, &work);
                try std.testing.expectEqual(n, len);
                try std.testing.expectEqualSlices(u8, plain[0..n], buffer[0..n]);
                try std.testing.expect(std.mem.allEqual(u8, buffer[len..], 0));
            }
            var cancel: Cancel = .{};
            var limited: Context = .{ .alloc = std.testing.failing_allocator, .ptr = &cancel, .checkpoint = Cancel.check };
            // Admission and the first page succeed. Cancellation at the
            // second page must discard the entire output, including page one.
            const buffer = encrypted[0..try enc.capacity(plain.len)];
            _ = try enc.transform(buffer, &plain, key[0..key_len], iv, &work);
            try std.testing.expectError(error.QueryCanceled, dec.transform(buffer, buffer, key[0..key_len], iv, &limited));
            try std.testing.expect(std.mem.allEqual(u8, buffer, 0));
        }
    }
}
