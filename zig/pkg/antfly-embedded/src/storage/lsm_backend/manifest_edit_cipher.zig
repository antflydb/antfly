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

//! Authenticated envelope for one encoded live manifest edit. The header
//! authenticates the plaintext length before recovery classifies a torn tail.
//! Each body page uses a distinct nonce under a fresh per-edit key.
const std = @import("std");
const Protection = @import("wal_cipher.zig").Protection;
const Suite = @import("run_cipher.zig").Suite;
const Hkdf = std.crypto.kdf.hkdf.Hkdf(std.crypto.auth.hmac.sha2.HmacSha384);
const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;

const magic = "AFMEDIT1";
const aes_magic = "AFMEDIT2";
const salt_end = magic.len + 32;
const len_end = salt_end + 8;
pub const header_len = len_end + tag_len;
pub const page_len = 64 * 1024;
pub const tag_len = 16;

fn editKey(scope: *const Protection, suite: Suite, segment: u64, sequence: u64, salt: *const [32]u8) [32]u8 {
    var key = switch (suite) {
        .chacha20_poly1305 => scope.manifestKey("antfly/directory/manifest-edit-key/v1"),
        .aes_256_gcm => scope.manifestKey("antfly/directory/manifest-edit-key/aes256-gcm/v1"),
    };
    defer std.crypto.secureZero(u8, &key);
    var identity: [16]u8 = undefined;
    std.mem.writeInt(u64, identity[0..8], segment, .little);
    std.mem.writeInt(u64, identity[8..16], sequence, .little);
    var result: [32]u8 = undefined;
    if (suite == .aes_256_gcm) {
        var extracted = Hkdf.extract(salt, &key);
        defer std.crypto.secureZero(u8, &extracted);
        Hkdf.expand(&result, &identity, extracted);
        return result;
    }
    var mac = Hmac.init(&key);
    mac.update(&identity);
    mac.update(salt);
    mac.final(&result);
    return result;
}

fn nonce(page: u64) [12]u8 {
    var result: [12]u8 = @splat(0);
    std.mem.writeInt(u64, result[4..], page, .little);
    return result;
}

pub fn sealedSize(plain: usize) !usize {
    const pages = try std.math.divCeil(usize, plain, page_len);
    return std.math.add(usize, try std.math.add(usize, header_len, plain), try std.math.mul(usize, pages, tag_len));
}

pub fn sealAlloc(allocator: std.mem.Allocator, scope: *const Protection, segment: u64, sequence: u64, encoded: []const u8) ![]u8 {
    if (scope.runs == null) return error.LsmProtectionModeMismatch;
    const wire = try allocator.alloc(u8, try sealedSize(encoded.len));
    errdefer allocator.free(wire);
    const suite: Suite = if (scope.write_suite == .aes256_gcm) .aes_256_gcm else .chacha20_poly1305;
    @memcpy(wire[0..magic.len], if (suite == .aes_256_gcm) aes_magic else magic);
    const salt = wire[magic.len..salt_end];
    try scope.io.randomSecure(salt);
    var key = editKey(scope, suite, segment, sequence, salt);
    defer std.crypto.secureZero(u8, &key);
    var plain_len: [8]u8 = undefined;
    std.mem.writeInt(u64, &plain_len, encoded.len, .little);
    suite.encrypt(wire[salt_end..len_end], wire[len_end..header_len], &plain_len, wire[0..salt_end], nonce(std.math.maxInt(u64)), key);
    var remaining = encoded;
    var dest = wire[header_len..];
    var page: u64 = 0;
    while (remaining.len != 0) : (page += 1) {
        const n = @min(page_len, remaining.len);
        suite.encrypt(dest[0..n], dest[n..][0..tag_len], remaining[0..n], wire[0..header_len], nonce(page), key);
        dest = dest[n + tag_len ..];
        remaining = remaining[n..];
    }
    return wire;
}

pub const Frame = struct {
    suite: Suite,
    key: [32]u8,
    header: [header_len]u8,
    length: usize,
    wire_len: usize,

    pub fn deinit(self: *Frame) void {
        std.crypto.secureZero(u8, &self.key);
    }

    pub fn openPage(self: *const Frame, page: u64, data: []u8, tag: [tag_len]u8) !void {
        self.suite.decrypt(data, data, tag, &self.header, nonce(page), self.key) catch |err| {
            std.crypto.secureZero(u8, data);
            return err;
        };
    }
};

/// A short header whose known prefix matches this codec can be an interrupted
/// append. A complete header must authenticate even if its body is incomplete.
pub fn openHeader(scope: *const Protection, segment: u64, sequence: u64, bytes: []const u8, limit: usize) !?Frame {
    if (scope.runs == null) return error.LsmProtectionModeMismatch;
    const prefix = @min(bytes.len, magic.len);
    const suite: Suite = if (std.mem.eql(u8, bytes[0..prefix], magic[0..prefix]))
        .chacha20_poly1305
    else if (std.mem.eql(u8, bytes[0..prefix], aes_magic[0..prefix]))
        .aes_256_gcm
    else
        return error.InvalidManifest;
    if (bytes.len < header_len) return null;
    var key = editKey(scope, suite, segment, sequence, bytes[magic.len..salt_end]);
    defer std.crypto.secureZero(u8, &key);
    var plain_len: [8]u8 = undefined;
    try suite.decrypt(&plain_len, bytes[salt_end..len_end], bytes[len_end..header_len].*, bytes[0..salt_end], nonce(std.math.maxInt(u64)), key);
    const length = std.math.cast(usize, std.mem.readInt(u64, &plain_len, .little)) orelse return error.FileTooBig;
    const wire_len = try sealedSize(length);
    if (wire_len > limit) return error.FileTooBig;
    if (length < 28) return error.InvalidManifest;
    return .{ .suite = suite, .key = key, .header = bytes[0..header_len].*, .length = length, .wire_len = wire_len };
}
