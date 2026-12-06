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

    pub fn unlock(allocator: std.mem.Allocator, provider: record.KeyProvider, file_id: [16]u8, envelope: []const u8) !FileCipher {
        if ((try record.decode(envelope)).ciphertext.len != Aead.key_length) return error.InvalidLiteFileKey;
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
        Aead.encrypt(stored[0..plaintext.len], stored[plaintext.len + Aead.nonce_length ..][0..Aead.tag_length], plaintext, &self.associated(domain, offset, binding), nonce.*, self.key);
    }

    pub fn openAt(self: *const FileCipher, comptime domain: []const u8, offset: u64, binding: anytype, stored: []const u8, plain: []u8) !void {
        if (stored.len < overhead or stored.len - overhead != plain.len) return error.InvalidLiteCiphertext;
        errdefer std.crypto.secureZero(u8, plain);
        Aead.decrypt(plain, stored[0..plain.len], stored[plain.len + Aead.nonce_length ..][0..Aead.tag_length].*, &self.associated(domain, offset, binding), stored[plain.len..][0..Aead.nonce_length].*, self.key) catch return error.AuthenticationFailed;
    }
};
