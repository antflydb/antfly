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

//! The native Lite file owns one random data key. Rewrapping this key only
//! changes its AFSE envelope. Each authenticated write has a fresh nonce,
//! including rewrites at the same position after a crash or restored copy.
const std = @import("std");
const record = @import("../../common/secret_record.zig");
const XChaCha = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
const Hkdf = std.crypto.kdf.hkdf.Hkdf(std.crypto.auth.hmac.sha2.HmacSha384);

pub const Suite = enum {
    xchacha20_poly1305,
    aes256_gcm,

    pub fn name(self: Suite) []const u8 {
        return switch (self) {
            .xchacha20_poly1305 => "xchacha20-poly1305",
            .aes256_gcm => "aes256-gcm",
        };
    }

    pub fn keyScope(self: Suite) []const u8 {
        return switch (self) {
            .xchacha20_poly1305 => "antfly/lite-file-key/v1",
            .aes256_gcm => "antfly/lite-file-key/aes256-gcm/v1",
        };
    }
};

fn selectWriteSuite(requested: ?Suite, setting: ?[]const u8) !Suite {
    const value = setting orelse return requested orelse .xchacha20_poly1305;
    const required: Suite = if (std.mem.eql(u8, value, "aes256-gcm"))
        .aes256_gcm
    else if (std.mem.eql(u8, value, "xchacha20-poly1305"))
        .xchacha20_poly1305
    else
        return error.InvalidLiteWriteCipherPolicy;
    if (requested) |suite| if (suite != required) return error.LiteWriteCipherPolicyMismatch;
    return required;
}

pub fn writeSuite(requested: ?Suite) !Suite {
    return selectWriteSuite(requested, @import("antfly_platform").env.getenvSlice("ANTFLY_LITE_WRITE_CIPHER"));
}

test "Lite file write cipher policy selects the enrolled suite and rejects incompatible writers" {
    try std.testing.expectEqual(Suite.xchacha20_poly1305, try selectWriteSuite(null, null));
    try std.testing.expectEqual(Suite.aes256_gcm, try selectWriteSuite(.aes256_gcm, null));
    try std.testing.expectEqual(Suite.aes256_gcm, try selectWriteSuite(null, "aes256-gcm"));
    try std.testing.expectEqual(Suite.xchacha20_poly1305, try selectWriteSuite(.xchacha20_poly1305, "xchacha20-poly1305"));
    try std.testing.expectError(error.LiteWriteCipherPolicyMismatch, selectWriteSuite(.xchacha20_poly1305, "aes256-gcm"));
    try std.testing.expectError(error.LiteWriteCipherPolicyMismatch, selectWriteSuite(.aes256_gcm, "xchacha20-poly1305"));
    try std.testing.expectError(error.InvalidLiteWriteCipherPolicy, selectWriteSuite(null, ""));
}

pub const FileCipher = struct {
    const Envelope = record.KeyEnvelope(@sizeOf(record.DataKey), error.InvalidLiteFileKey);
    file_id: [16]u8,
    key: record.DataKey,
    suite: Suite = .xchacha20_poly1305,
    const salt_len = XChaCha.nonce_length;
    const tag_len = XChaCha.tag_length;
    pub const overhead = salt_len + tag_len;

    pub fn create(io: std.Io) !FileCipher {
        return createWithSuite(io, .xchacha20_poly1305);
    }

    pub fn createWithSuite(io: std.Io, suite: Suite) !FileCipher {
        var file: FileCipher = .{ .file_id = undefined, .key = undefined, .suite = suite };
        errdefer file.deinit();
        try io.randomSecure(&file.file_id);
        try io.randomSecure(&file.key);
        return file;
    }

    pub fn deinit(self: *FileCipher) void {
        std.crypto.secureZero(u8, &self.key);
    }

    fn identity(suite: Suite, id: *const [32]u8) record.Identity {
        return .{ .scope = suite.keyScope(), .key = id, .revision = 1 };
    }

    pub fn wrap(self: *const FileCipher, allocator: std.mem.Allocator, io: std.Io, provider: record.KeyProvider) ![]u8 {
        const id = std.fmt.bytesToHex(self.file_id, .lower);
        return (Envelope{ .provider = provider, .identity = identity(self.suite, &id) }).wrap(allocator, io, &self.key);
    }

    pub fn envelopeSuite(file_id: [16]u8, envelope: []const u8) !Suite {
        const view = try record.decode(envelope);
        const id = std.fmt.bytesToHex(file_id, .lower);
        if (view.ciphertext.len != XChaCha.key_length) return error.InvalidLiteFileKey;
        for ([_]Suite{ .xchacha20_poly1305, .aes256_gcm }) |suite| {
            if (view.identity.eql(identity(suite, &id))) return suite;
        }
        return error.CorruptInput;
    }

    pub fn unlock(_: std.mem.Allocator, provider: record.KeyProvider, file_id: [16]u8, envelope: []const u8) !FileCipher {
        var dependency: record.KeyDependency = undefined;
        return unlockWithDependency(provider, file_id, envelope, &dependency);
    }

    /// The authenticated descriptor borrows the caller's envelope bytes.
    pub fn unlockWithDependency(provider: record.KeyProvider, file_id: [16]u8, envelope: []const u8, dependency: *record.KeyDependency) !FileCipher {
        const suite = try envelopeSuite(file_id, envelope);
        const id = std.fmt.bytesToHex(file_id, .lower);
        var file: FileCipher = .{ .file_id = file_id, .key = undefined, .suite = suite };
        dependency.* = try (Envelope{ .provider = provider, .identity = identity(suite, &id) }).unlock(envelope, &file.key);
        return file;
    }

    fn associated(self: *const FileCipher, comptime domain: []const u8, offset: u64, binding: anytype) [domain.len + 16 + 8 + binding.len]u8 {
        var aad: [domain.len + 16 + 8 + binding.len]u8 = undefined;
        @memcpy(aad[0..domain.len], domain);
        @memcpy(aad[domain.len..][0..16], &self.file_id);
        std.mem.writeInt(u64, aad[domain.len + 16 ..][0..8], offset, .little);
        @memcpy(aad[domain.len + 24 ..], binding);
        return aad;
    }

    /// The destination holds ciphertext, nonce and tag in that order.
    pub fn sealAt(self: *const FileCipher, io: std.Io, comptime domain: []const u8, offset: u64, binding: anytype, plaintext: []const u8, stored: []u8) !void {
        std.debug.assert(stored.len >= overhead and stored.len - overhead == plaintext.len);
        const nonce = stored[plaintext.len..][0..salt_len];
        try io.randomSecure(nonce);
        self.sealWithNonce(domain, offset, binding, plaintext, stored, nonce.*);
    }

    fn sealWithNonce(self: *const FileCipher, comptime domain: []const u8, offset: u64, binding: anytype, plaintext: []const u8, stored: []u8, nonce: [salt_len]u8) void {
        stored[plaintext.len..][0..salt_len].* = nonce;
        const aad = self.associated(domain, offset, binding);
        const ciphertext = stored[0..plaintext.len];
        const tag = stored[plaintext.len + salt_len ..][0..tag_len];
        switch (self.suite) {
            .xchacha20_poly1305 => XChaCha.encrypt(ciphertext, tag, plaintext, &aad, nonce, self.key),
            .aes256_gcm => {
                var key = self.aesRecordKey(nonce);
                defer std.crypto.secureZero(u8, &key);
                Aes.encrypt(ciphertext, tag, plaintext, &aad, nonce[0..Aes.nonce_length].*, key);
            },
        }
    }

    pub fn openAt(self: *const FileCipher, comptime domain: []const u8, offset: u64, binding: anytype, stored: []const u8, plain: []u8) !void {
        if (stored.len < overhead or stored.len - overhead != plain.len) return error.InvalidLiteCiphertext;
        errdefer std.crypto.secureZero(u8, plain);
        const aad = self.associated(domain, offset, binding);
        const ciphertext = stored[0..plain.len];
        const tag = stored[plain.len + salt_len ..][0..tag_len].*;
        const nonce = stored[plain.len..][0..salt_len].*;
        switch (self.suite) {
            .xchacha20_poly1305 => try XChaCha.decrypt(plain, ciphertext, tag, &aad, nonce, self.key),
            .aes256_gcm => {
                var key = self.aesRecordKey(nonce);
                defer std.crypto.secureZero(u8, &key);
                try Aes.decrypt(plain, ciphertext, tag, &aad, nonce[0..Aes.nonce_length].*, key);
            },
        }
    }

    /// Preserve the 192-bit random value on disk and give each AES-GCM write
    /// its own key. A short GCM nonce can repeat under a different record key,
    /// including when a file is reopened or copied before more writes.
    fn aesRecordKey(self: *const FileCipher, salt: [salt_len]u8) [Aes.key_length]u8 {
        var extracted = Hkdf.extract(&salt, &self.key);
        defer std.crypto.secureZero(u8, &extracted);
        var key: [Aes.key_length]u8 = undefined;
        Hkdf.expand(&key, "antfly/lite/aes256-gcm/record/v1", extracted);
        return key;
    }

    const page_domain = "antfly/lite/data-page/v1";
    const max_batch_bytes = 64 * 1024;

    fn validatePageRange(page_size: usize, offset: u64, len: usize) !void {
        if (page_size < 4096 or page_size > max_batch_bytes or !std.math.isPowerOfTwo(page_size) or
            offset % page_size != 0 or len % page_size != 0) return error.InvalidLitePageRange;
        _ = try std.math.add(u64, offset, len);
    }

    /// Pages keep their physical size and alignment. The last 40 bytes of
    /// each logical page are reserved for its nonce and tag. The header,
    /// page kind, payload and remaining padding are all confidential.
    pub fn writePages(self: *const FileCipher, allocator: std.mem.Allocator, io: std.Io, file: std.Io.File, page_size: usize, offset: u64, pages: []const u8) !void {
        try validatePageRange(page_size, offset, pages.len);
        if (pages.len == 0) return;
        const payload = page_size - overhead;
        var pos: usize = 0;
        while (pos < pages.len) : (pos += page_size) {
            if (!std.mem.allEqual(u8, pages[pos + payload ..][0..overhead], 0)) return error.LitePageExceedsEncryptedCapacity;
        }
        const buffer = try allocator.alloc(u8, @min(pages.len, max_batch_bytes));
        defer allocator.free(buffer);
        var nonces: [max_batch_bytes / 4096][salt_len]u8 = undefined;
        pos = 0;
        while (pos < pages.len) {
            const len = @min(pages.len - pos, buffer.len);
            const count = len / page_size;
            try io.randomSecure(std.mem.sliceAsBytes(nonces[0..count]));
            for (nonces[0..count], 0..) |nonce, i| {
                const start = i * page_size;
                self.sealWithNonce(page_domain, offset + pos + start, &[0]u8{}, pages[pos + start ..][0..payload], buffer[start..][0..page_size], nonce);
            }
            try file.writePositionalAll(io, buffer[0..len], offset + pos);
            pos += len;
        }
    }

    pub fn openPages(self: *const FileCipher, page_size: usize, offset: u64, out: []u8) !void {
        try validatePageRange(page_size, offset, out.len);
        errdefer std.crypto.secureZero(u8, out);
        var pos: usize = 0;
        while (pos < out.len) : (pos += page_size) {
            const page = out[pos..][0..page_size];
            const payload = page_size - overhead;
            try self.openAt(page_domain, offset + pos, &[0]u8{}, page, page[0..payload]);
            @memset(page[payload..], 0);
        }
    }
};

test "Lite AES-GCM record derivation includes the full random salt" {
    const cipher: FileCipher = .{ .file_id = @splat(0x11), .key = @splat(0x22), .suite = .aes256_gcm };
    const text = "authenticated page";
    const domain = "test page";
    var first: [text.len + FileCipher.overhead]u8 = undefined;
    var second: @TypeOf(first) = undefined;
    const salt: [FileCipher.salt_len]u8 = @splat(0x44);
    var another = salt;
    another[another.len - 1] ^= 1;
    cipher.sealWithNonce(domain, 4096, &[0]u8{}, text, &first, salt);
    cipher.sealWithNonce(domain, 4096, &[0]u8{}, text, &second, another);
    try std.testing.expect(!std.mem.eql(u8, first[0..text.len], second[0..text.len]));
    var read: [text.len]u8 = undefined;
    try cipher.openAt(domain, 4096, &[0]u8{}, &second, &read);
    try std.testing.expectEqualStrings(text, &read);
    try std.testing.expectError(error.AuthenticationFailed, cipher.openAt(domain, 8192, &[0]u8{}, &second, &read));
    try std.testing.expectEqualSlices(u8, &@as([text.len]u8, @splat(0)), &read);
}
