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
    @"md5-sha1",
    sm3,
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

    // PostgreSQL's OpenSSL provider also resolves exact ASN.1 digest
    // identifiers. Keep the supported set independent of host providers.
    const digest_oids = std.StaticStringMap(Algorithm).initComptime(.{
        .{ "1.2.840.113549.2.5", .md5 },
        .{ "1.3.14.3.2.26", .sha1 },
        .{ "1.3.36.3.2.1", .ripemd160 },
        .{ "1.2.156.10197.1.401", .sm3 },
        .{ "1.3.6.1.4.1.1722.12.2.2.8", .blake2s256 },
        .{ "1.3.6.1.4.1.1722.12.2.1.16", .blake2b512 },
        .{ "2.16.840.1.101.3.4.2.1", .sha256 },
        .{ "2.16.840.1.101.3.4.2.2", .sha384 },
        .{ "2.16.840.1.101.3.4.2.3", .sha512 },
        .{ "2.16.840.1.101.3.4.2.4", .sha224 },
        .{ "2.16.840.1.101.3.4.2.5", .@"sha512-224" },
        .{ "2.16.840.1.101.3.4.2.6", .@"sha512-256" },
        .{ "2.16.840.1.101.3.4.2.7", .@"sha3-224" },
        .{ "2.16.840.1.101.3.4.2.8", .@"sha3-256" },
        .{ "2.16.840.1.101.3.4.2.9", .@"sha3-384" },
        .{ "2.16.840.1.101.3.4.2.10", .@"sha3-512" },
    });

    // PostgreSQL's OpenSSL digest lookup recognizes protocol and signature names
    // as aliases for the underlying hash. They never request an RSA operation.
    // Match exact spellings apart from case, including the asymmetric slash
    // and hyphen conventions for truncated SHA-512. Signature OIDs stay out.
    const openssl_aliases = std.StaticStringMapWithEql(Algorithm, std.ascii.eqlIgnoreCase).initComptime(.{
        // These names select ordinary digest and HMAC operations, with
        // no SSL protocol negotiation or SSL-specific MAC construction.
        .{ "SSL3-MD5", .md5 },
        .{ "SSL3-SHA1", .sha1 },
        .{ "RSA-MD5", .md5 },
        .{ "md5WithRSAEncryption", .md5 },
        .{ "RSA-SM3", .sm3 },
        .{ "sm3WithRSAEncryption", .sm3 },
        .{ "RSA-RIPEMD160", .ripemd160 },
        .{ "ripemd160WithRSA", .ripemd160 },
        .{ "RSA-SHA1", .sha1 },
        .{ "RSA-SHA1-2", .sha1 },
        .{ "sha1WithRSAEncryption", .sha1 },
        .{ "RSA-SHA224", .sha224 },
        .{ "sha224WithRSAEncryption", .sha224 },
        .{ "RSA-SHA256", .sha256 },
        .{ "sha256WithRSAEncryption", .sha256 },
        .{ "RSA-SHA384", .sha384 },
        .{ "sha384WithRSAEncryption", .sha384 },
        .{ "RSA-SHA512", .sha512 },
        .{ "sha512WithRSAEncryption", .sha512 },
        .{ "RSA-SHA512/224", .@"sha512-224" },
        .{ "sha512-224WithRSAEncryption", .@"sha512-224" },
        .{ "RSA-SHA512/256", .@"sha512-256" },
        .{ "sha512-256WithRSAEncryption", .@"sha512-256" },
        .{ "RSA-SHA3-224", .@"sha3-224" },
        .{ "id-rsassa-pkcs1-v1_5-with-sha3-224", .@"sha3-224" },
        .{ "RSA-SHA3-256", .@"sha3-256" },
        .{ "id-rsassa-pkcs1-v1_5-with-sha3-256", .@"sha3-256" },
        .{ "RSA-SHA3-384", .@"sha3-384" },
        .{ "id-rsassa-pkcs1-v1_5-with-sha3-384", .@"sha3-384" },
        .{ "RSA-SHA3-512", .@"sha3-512" },
        .{ "id-rsassa-pkcs1-v1_5-with-sha3-512", .@"sha3-512" },
    });

    pub fn parse(name: []const u8) !Algorithm {
        if (name.len != 0 and std.ascii.isDigit(name[0]))
            return digest_oids.get(name) orelse error.InvalidPgcryptoHash;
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
                switch (algorithm) {
                    .sha224, .sha256, .sha384, .sha512, .@"sha512-224", .@"sha512-256" => {
                        if (std.ascii.eqlIgnoreCase(name, "sha2" ++ other[3..])) return algorithm;
                    },
                    else => {},
                }
            }
        }
        return openssl_aliases.get(name) orelse error.InvalidPgcryptoHash;
    }

    fn hashType(comptime algorithm: Algorithm) type {
        return switch (algorithm) {
            .md5 => std.crypto.hash.Md5,
            .@"md5-sha1" => Md5Sha1,
            .sm3 => @import("pgcrypto_sm3.zig"),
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

// OpenSSL exposes MD5-SHA1 as one digest. Its HMAC applies a single
// pair of pads to the composite digest, including for long key reduction.
const Md5Sha1 = struct {
    pub const block_length = 64;
    pub const digest_length = 36;
    md5: std.crypto.hash.Md5,
    sha1: std.crypto.hash.Sha1,

    pub fn init(_: struct {}) Md5Sha1 {
        return .{ .md5 = .init(.{}), .sha1 = .init(.{}) };
    }

    pub fn hash(input: []const u8, out: *[digest_length]u8, _: struct {}) void {
        var ctx = init(.{});
        ctx.update(input);
        ctx.final(out);
    }

    pub fn update(self: *Md5Sha1, bytes: []const u8) void {
        self.md5.update(bytes);
        self.sha1.update(bytes);
    }

    pub fn final(self: *Md5Sha1, out: *[digest_length]u8) void {
        defer std.crypto.secureZero(u8, std.mem.asBytes(self));
        self.md5.final(out[0..16]);
        self.sha1.final(out[16..36]);
    }
};

fn computeHash(comptime Hash: type, out: *[Hash.digest_length]u8, data: []const u8, key: ?[]const u8, work: *Context) !void {
    const hashes: u64 = if (Hash == Md5Sha1) 2 else 1;
    try work.charge(hashes * (2 + data.len / Hash.block_length));
    if (key) |input_key| {
        try work.charge(hashes * (4 + input_key.len / Hash.block_length));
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
        .{ "ssl3-MD5", "d2fe98063f876b03193afb49b4979591" },
        .{ "SSL3-sha1", "4fd0b215276ef12f2b3e4c8ecac2811498b656fc" },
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
    try std.testing.expectError(error.InvalidPgcryptoHash, Algorithm.parse("SSL3-SHA-1"));
}

test "pgcrypto SM3 handles PostgreSQL 18.7 padding boundaries, long keys and split writes" {
    const input: [8192]u8 = @splat('a');
    var key: [255]u8 = undefined;
    for (&key, 0..) |*byte, i| byte.* = @intCast(i);
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var output: [32]u8 = undefined;
    var expected: [32]u8 = undefined;
    const Sm3 = @import("pgcrypto_sm3.zig");
    for ([_]struct { usize, []const u8, []const u8 }{
        .{ 0, "1ab21d8355cfa17f8e61194831e81a8f22bec8c728fefb747ed035eb5082aa2b", "b2bf20464f0e05ee77189f10740023f53a53ff961adf9415496e01c44f1c01da" },
        .{ 55, "288337eef51eec62e7544d7270424c8dbe656254c99852870a73b2453a6a7fb1", "d32904076fdd9448d5d0da7f760b83c25442f946605373b8dae41a681df6b60e" },
        .{ 56, "ba00ebedaab54065a5fd4f9f56326016203166bcee3eed44ea868d59d67aa3c8", "665f28b63bd6176e7851fa7095e7bdbba7a2d7fe1320f59832a64be747a49f85" },
        .{ 63, "587308543551881ebd70d27ad358ff5dcdf24ac54822e2f7b7c3edce0985d21b", "c41a02ad52d22f6f9b22bc6198fa69ccd6dc33955f6a3d25b4207e1c15430de4" },
        .{ 64, "616ec433c359e7c2b19f360e2b8f2a1b6e9ed76b8dc1a7d207b31a5341c611e9", "dde8046db304ad3991973e00510e9bc615bc0f98be68707b66995c9ef72c9f58" },
        .{ 65, "3d1d94afa238ec3e2bbc20ad504702b24c16f2889c94973f2f8da3526c44e4bc", "f874b6a4a32ad35eb4b6c1a8a47cd969732296bccc672d898291238ea7b1fb57" },
        .{ 8192, "7006d9a2982604371c52655adef25c3e1e31df7f46e28ebe2f5a27acc1dd751c", "65be8ed019cad66776f3d2b731f7f764e80988250a97e2c46661461fbc0e50d7" },
    }) |case| {
        const data = input[0..case[0]];
        var hash = Sm3.init(.{});
        var chunks = std.mem.window(u8, data, 13, 13);
        while (chunks.next()) |chunk| hash.update(chunk);
        hash.final(&output);
        try std.testing.expectEqualSlices(u8, try std.fmt.hexToBytes(&expected, case[1]), &output);
        try Algorithm.sm3.compute(&output, data, &key, &work);
        try std.testing.expectEqualSlices(u8, try std.fmt.hexToBytes(&expected, case[2]), &output);
    }
    work.remaining = 1;
    try std.testing.expectError(error.SqlProgramLimitExceeded, Algorithm.sm3.compute(&output, &input, null, &work));
}

test "pgcrypto SHA2 aliases follow PostgreSQL 18.7" {
    for ([_]Algorithm{ .sha224, .sha256, .sha384, .sha512, .@"sha512-224", .@"sha512-256" }, [_][]const u8{ "SHA2-224", "sha2-256", "SHA2-384", "sha2-512", "SHA2-512/224", "SHA2-512/256" }) |expected, alias|
        try std.testing.expectEqual(expected, try Algorithm.parse(alias));
    try std.testing.expectError(error.InvalidPgcryptoHash, Algorithm.parse("sha2-512-224"));
    try std.testing.expectError(error.InvalidPgcryptoHash, Algorithm.parse("sm-3"));
}

test "pgcrypto digest object identifiers select exact PostgreSQL 18.7 algorithms" {
    const nist = "2.16.840.1.101.3.4.2.";
    for ([_]Algorithm{ .sha256, .sha384, .sha512, .sha224, .@"sha512-224", .@"sha512-256", .@"sha3-224", .@"sha3-256", .@"sha3-384", .@"sha3-512" }, 1..) |expected, suffix| {
        var buffer: [32]u8 = undefined;
        const oid = try std.fmt.bufPrint(&buffer, nist ++ "{d}", .{suffix});
        try std.testing.expectEqual(expected, try Algorithm.parse(oid));
    }
    // The digest identifier also selects the hash used by HMAC. Its
    // distinct HMAC algorithm identifier is not a digest identifier.
    for ([_][]const u8{ "1.2.840.113549.2.9", "OID." ++ nist ++ "1", nist ++ "01", nist ++ "1 ", nist ++ "1.1", nist ++ "15" }) |invalid|
        try std.testing.expectError(error.InvalidPgcryptoHash, Algorithm.parse(invalid));
}

test "pgcrypto PostgreSQL 18.7 signature names select hashes for digest and HMAC" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var digest: [64]u8 = undefined;
    var mac: [64]u8 = undefined;
    const algo = try Algorithm.parse("sHa256withrsaENCRYPTION");
    try algo.compute(&digest, "abc", null, &work);
    try (try Algorithm.parse("rsa-sha256")).compute(&mac, "abc", "key", &work);
    try std.testing.expectEqualStrings("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", &std.fmt.bytesToHex(digest[0..32].*, .lower));
    try std.testing.expectEqualStrings("9c196e32dc0175f86f4b1cb89289d6619de6bee699e4c378e68309ed97a1a6ab", &std.fmt.bytesToHex(mac[0..32].*, .lower));
    try std.testing.expectEqual(Algorithm.@"sha512-224", try Algorithm.parse("RSA-SHA512/224"));
    try std.testing.expectEqual(Algorithm.@"sha3-512", try Algorithm.parse("id-rsassa-pkcs1-v1_5-with-sha3-512"));
    for ([_][]const u8{ "RSA-SHA-256", "RSA-SHA512-224", "sha512/224WithRSAEncryption", "sha3-256WithRSAEncryption", "RSA-MD5-SHA1", "1.2.840.113549.1.1.11" }) |invalid|
        try std.testing.expectError(error.InvalidPgcryptoHash, Algorithm.parse(invalid));
}
