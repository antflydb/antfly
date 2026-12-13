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
    sha224,
    sha256,
    sha384,
    sha512,

    pub fn parse(name: []const u8) !Algorithm {
        inline for (std.enums.values(Algorithm)) |algorithm| {
            const tag = @tagName(algorithm);
            if (std.ascii.eqlIgnoreCase(name, tag)) return algorithm;
            if (comptime algorithm != .md5) {
                if (std.ascii.eqlIgnoreCase(name, "sha-" ++ tag[3..])) return algorithm;
            }
        }
        return error.InvalidPgcryptoHash;
    }

    fn hashType(comptime algorithm: Algorithm) type {
        return switch (algorithm) {
            .md5 => std.crypto.hash.Md5,
            .sha1 => std.crypto.hash.Sha1,
            .sha224 => std.crypto.hash.sha2.Sha224,
            .sha256 => std.crypto.hash.sha2.Sha256,
            .sha384 => std.crypto.hash.sha2.Sha384,
            .sha512 => std.crypto.hash.sha2.Sha512,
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
