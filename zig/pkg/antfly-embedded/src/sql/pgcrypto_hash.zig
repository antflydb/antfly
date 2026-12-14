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

//! Bounded hashing for PostgreSQL pgcrypto value functions.
const std = @import("std");
const Context = @import("numeric/value.zig").Context;

pub const Algorithm = enum {
    md5,
    sha1,
    ripemd160,
    sha224,
    sha256,
    sha384,
    sha512,
    @"sha512-224",
    @"sha512-256",
    @"sha3-224",
    @"sha3-256",
    @"sha3-384",
    @"sha3-512",
    blake2s256,
    blake2b512,

    pub fn parse(name: []const u8) !Algorithm {
        if (std.ascii.eqlIgnoreCase(name, "rmd160") or std.ascii.eqlIgnoreCase(name, "ripemd")) return .ripemd160;
        inline for (std.enums.values(Algorithm)) |algorithm| {
            const tag = @tagName(algorithm);
            if (std.ascii.eqlIgnoreCase(name, tag)) return algorithm;
            const alias: ?[]const u8 = comptime switch (algorithm) {
                .ripemd160 => "ripemd-160",
                .sha1, .sha224, .sha256, .sha384, .sha512 => "sha-" ++ tag[3..],
                .@"sha512-224", .@"sha512-256" => "sha-512/" ++ tag[7..],
                .blake2s256, .blake2b512 => tag[0..7] ++ "-" ++ tag[7..],
                else => null,
            };
            if (alias) |other| {
                if (std.ascii.eqlIgnoreCase(name, other)) return algorithm;
            }
        }
        return error.InvalidPgcryptoHash;
    }

    fn hashType(comptime algorithm: Algorithm) type {
        return switch (algorithm) {
            .md5 => std.crypto.hash.Md5,
            .sha1 => std.crypto.hash.Sha1,
            .ripemd160 => @import("pgcrypto_ripemd160.zig"),
            .sha224 => std.crypto.hash.sha2.Sha224,
            .sha256 => std.crypto.hash.sha2.Sha256,
            .sha384 => std.crypto.hash.sha2.Sha384,
            .sha512 => std.crypto.hash.sha2.Sha512,
            .@"sha512-224" => std.crypto.hash.sha2.Sha512_224,
            .@"sha512-256" => std.crypto.hash.sha2.Sha512_256,
            .@"sha3-224" => std.crypto.hash.sha3.Sha3_224,
            .@"sha3-256" => std.crypto.hash.sha3.Sha3_256,
            .@"sha3-384" => std.crypto.hash.sha3.Sha3_384,
            .@"sha3-512" => std.crypto.hash.sha3.Sha3_512,
            .blake2s256 => std.crypto.hash.blake2.Blake2s256,
            .blake2b512 => std.crypto.hash.blake2.Blake2b512,
        };
    }

    pub fn outputSize(algorithm: Algorithm) usize {
        return switch (algorithm) {
            inline else => |tag| hashType(tag).digest_length,
        };
    }

    pub fn compute(algorithm: Algorithm, out: []u8, data: []const u8, key: ?[]const u8, work: *Context) !void {
        switch (algorithm) {
            inline else => |tag| try computeHash(hashType(tag), out[0..hashType(tag).digest_length], data, key, work),
        }
    }
};

fn computeHash(comptime Hash: type, out: *[Hash.digest_length]u8, data: []const u8, key: ?[]const u8, work: *Context) !void {
    try work.charge(2 + data.len / Hash.block_length);
    if (key) |input_key| {
        try work.charge(4 + input_key.len / Hash.block_length);
        var normalized: [Hash.digest_length]u8 = undefined;
        defer std.crypto.secureZero(u8, &normalized);
        const mac_key = if (input_key.len > Hash.block_length) blk: {
            var hash = Hash.init(.{});
            defer std.crypto.secureZero(u8, std.mem.asBytes(&hash));
            try update(&hash, input_key, work);
            hash.final(&normalized);
            break :blk &normalized;
        } else input_key;
        var mac = std.crypto.auth.hmac.Hmac(Hash).init(mac_key);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&mac));
        try update(&mac, data, work);
        mac.final(out);
    } else {
        var hash = Hash.init(.{});
        defer std.crypto.secureZero(u8, std.mem.asBytes(&hash));
        try update(&hash, data, work);
        hash.final(out);
    }
}

// Work is charged by the caller. Poll even when a single input spans many blocks.
pub fn update(sha: anytype, bytes: []const u8, work: *Context) !void {
    var rest = bytes;
    while (rest.len != 0) {
        const n = @min(rest.len, 4096);
        try work.pollCheckpoint(n);
        sha.update(rest[0..n]);
        rest = rest[n..];
    }
}

test "pgcrypto SHA3, SHA512/t and BLAKE2 HMAC match PostgreSQL 18.7" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var result: [64]u8 = undefined;
    var expected: [64]u8 = undefined;
    for ([_]struct { []const u8, []const u8 }{
        .{ "RIPEMD-160", "67fdce738ebfc7372bcd38f03c023b5746724d18" },
        .{ "SHA3-256", "09b6dbab8d11795ca7c8d82f1cf91682013c7cb980abbb25473be4ae7f7b5683" },
        .{ "SHA-512/224", "28bc0433ef684ea9877c2f2437aa0ccfc2e8eb3a9b4c731606877b4f" },
        .{ "sha512-256", "f367b7ca80ab2cf85c23e58b73a8fd525a6fa2c66ff105804a2d4cf4df06e129" },
        .{ "BLAKE2s-256", "0018bfddc0c878b3e270c6e59b35af01e164a42d89499c9447a90b58a4d60eb3" },
        .{ "blake2b512", "05cc4815438d5cfe68fff446b8df57828cc96189de4b4e928e3f06d815d64e5bc15124a02ffd39859b3e2476da03bc0235ca86df623af2a5631779809e9fd04a" },
    }) |case| {
        const algo = try Algorithm.parse(case[0]);
        try algo.compute(&result, "abc", "key", &work);
        try std.testing.expectEqualSlices(u8, try std.fmt.hexToBytes(&expected, case[1]), result[0..algo.outputSize()]);
    }
    try std.testing.expectError(error.InvalidPgcryptoHash, Algorithm.parse("sha512/256"));
}
