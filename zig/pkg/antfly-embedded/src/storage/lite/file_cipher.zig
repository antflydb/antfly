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
const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;

pub const FileCipher = struct {
    file_id: [16]u8,
    key: record.DataKey,
    pub const overhead = Aead.nonce_length + Aead.tag_length;

    pub fn create(io: std.Io) !FileCipher {
        var file: FileCipher = undefined;
        errdefer file.deinit();
        try io.randomSecure(&file.file_id);
        try io.randomSecure(&file.key);
        return file;
    }

    pub fn deinit(self: *FileCipher) void {
        std.crypto.secureZero(u8, &self.key);
    }

    fn identity(id: *const [32]u8) record.Identity {
        return .{ .scope = "antfly/lite-file-key/v1", .key = id, .revision = 1 };
    }

    pub fn wrap(self: *const FileCipher, allocator: std.mem.Allocator, io: std.Io, provider: record.KeyProvider) ![]u8 {
        const id = std.fmt.bytesToHex(self.file_id, .lower);
        return record.seal(allocator, io, provider, identity(&id), &self.key);
    }

    pub fn checkEnvelope(file_id: [16]u8, envelope: []const u8) !void {
        const view = try record.decode(envelope);
        const id = std.fmt.bytesToHex(file_id, .lower);
        if (view.ciphertext.len != Aead.key_length) return error.InvalidLiteFileKey;
        if (!view.identity.eql(identity(&id))) return error.CorruptInput;
    }

    pub fn unlock(allocator: std.mem.Allocator, provider: record.KeyProvider, file_id: [16]u8, envelope: []const u8) !FileCipher {
        try checkEnvelope(file_id, envelope);
        const id = std.fmt.bytesToHex(file_id, .lower);
        var plain = try record.open(allocator, provider, identity(&id), envelope);
        defer plain.deinit(allocator);
        return .{ .file_id = file_id, .key = plain.bytes[0..Aead.key_length].* };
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
        const nonce = stored[plaintext.len..][0..Aead.nonce_length];
        try io.randomSecure(nonce);
        self.sealWithNonce(domain, offset, binding, plaintext, stored, nonce.*);
    }

    fn sealWithNonce(self: *const FileCipher, comptime domain: []const u8, offset: u64, binding: anytype, plaintext: []const u8, stored: []u8, nonce: [Aead.nonce_length]u8) void {
        stored[plaintext.len..][0..Aead.nonce_length].* = nonce;
        Aead.encrypt(stored[0..plaintext.len], stored[plaintext.len + Aead.nonce_length ..][0..Aead.tag_length], plaintext, &self.associated(domain, offset, binding), nonce, self.key);
    }

    pub fn openAt(self: *const FileCipher, comptime domain: []const u8, offset: u64, binding: anytype, stored: []const u8, plain: []u8) !void {
        if (stored.len < overhead or stored.len - overhead != plain.len) return error.InvalidLiteCiphertext;
        errdefer std.crypto.secureZero(u8, plain);
        Aead.decrypt(plain, stored[0..plain.len], stored[plain.len + Aead.nonce_length ..][0..Aead.tag_length].*, &self.associated(domain, offset, binding), stored[plain.len..][0..Aead.nonce_length].*, self.key) catch return error.AuthenticationFailed;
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
        var nonces: [max_batch_bytes / 4096][Aead.nonce_length]u8 = undefined;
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
