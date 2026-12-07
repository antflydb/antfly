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

//! Directory WAL v2. A fixed authenticated header protects the extent before
//! recovery can use it to classify the tail. Each pair of XChaCha20-Poly1305
//! messages uses a random nonce prefix and distinct low bits for header/body.
const std = @import("std");
const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;

pub const version = 2;
pub const header_len = 60;
pub const overhead = header_len + Aead.tag_length;
pub const Lane = enum(u8) { main, changefeed };

/// The caller owns the unwrapped data key for the lifetime of the WAL owner.
/// scope_id identifies one physical store incarnation across reopen and copy.
pub const Protection = struct {
    managed: bool = false,
    index_format: @import("../../common/directory_key.zig").IndexFormat = .primary,
    runs: ?@import("run_cipher.zig").Protection = null,
    io: std.Io,
    scope_id: [16]u8,
    key: [Aead.key_length]u8,

    /// A table DEK may protect several stores and data formats. Only this
    /// store's domain-separated WAL subkey is retained by its backend.
    pub fn initForStore(io: std.Io, table_key: *const [32]u8, scope_id: [16]u8) Protection {
        return deriveWal(io, table_key, scope_id, "antfly/directory-wal/store-key/v2");
    }

    fn deriveWal(io: std.Io, table_key: *const [32]u8, scope_id: [16]u8, comptime wal_domain: []const u8) Protection {
        const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
        var derive = Hmac.init(table_key);
        derive.update(wal_domain);
        derive.update(&scope_id);
        var result = Protection{ .io = io, .scope_id = scope_id, .key = undefined };
        derive.final(&result.key);
        return result;
    }

    /// New directory stores can enroll both the WAL and immutable table runs.
    pub fn initForDirectory(io: std.Io, table_key: *const [32]u8, scope_id: [16]u8) Protection {
        var scope = deriveWal(io, table_key, scope_id, "antfly/directory/wal-store-key/v1");
        scope.runs = .initForStore(io, table_key, scope_id);
        return scope;
    }

    pub fn initForManaged(io: std.Io, material: *const @import("../../common/directory_key.zig").Material) Protection {
        var scope = initForDirectory(io, &material.key, material.store_id);
        scope.managed = true;
        scope.index_format = material.index_format;
        return scope;
    }

    pub fn deriveIndex(self: *const Protection, name: []const u8, comptime purpose: []const u8) Protection {
        var key = self.controlTag(purpose, name);
        defer std.crypto.secureZero(u8, &key);
        return .initForDirectory(self.io, &key, self.scope_id);
    }

    pub fn runMarker(self: *const Protection) [64]u8 {
        if (self.index_format == .paged_vector_metadata) return self.directoryMarker("antfly/directory/required-mode/v14", "managed-directory-through-paged-vector-metadata");
        if (self.index_format == .paged_postings) return self.directoryMarker("antfly/directory/required-mode/v13", "managed-directory-through-paged-postings");
        if (self.index_format == .source_vectors) return self.directoryMarker("antfly/directory/required-mode/v12", "managed-directory-through-source-vectors");
        if (self.index_format == .dense_lsm) return self.directoryMarker("antfly/directory/required-mode/v11", "managed-directory-through-dense-lsm");
        if (self.index_format == .posting_wal) return self.directoryMarker("antfly/directory/required-mode/v10", "managed-directory-through-hbc-posting-wal");
        if (self.index_format == .posting_segments) return self.directoryMarker("antfly/directory/required-mode/v9", "managed-primary-text-sparse-leann-exact-vectors-and-posting-segments");
        if (self.index_format == .vector_blocks) return self.directoryMarker("antfly/directory/required-mode/v8", "managed-primary-text-sparse-leann-and-exact-vector-storage");
        if (self.index_format == .vector_wal) return self.directoryMarker("antfly/directory/required-mode/v7", "managed-primary-text-sparse-leann-and-vector-wal");
        if (self.index_format == .leann) return self.directoryMarker("antfly/directory/required-mode/v6", "managed-primary-text-sparse-and-leann");
        if (self.index_format == .sparse) return self.directoryMarker("antfly/directory/required-mode/v5", "managed-primary-text-and-sparse-indexes");
        if (self.index_format == .text) return self.directoryMarker("antfly/directory/required-mode/v4", "managed-primary-and-text-indexes");
        if (self.managed) return self.directoryMarker("antfly/directory/required-mode/v3", "managed-wal-runs-and-manifests");
        return self.directoryMarker("antfly/directory/required-mode/v2", "wal-runs-and-manifests");
    }

    pub fn legacyRunMarker(self: *const Protection) [64]u8 {
        return self.directoryMarker("antfly/directory/required-mode/v1", "wal-and-runs");
    }

    fn directoryMarker(self: *const Protection, comptime label: []const u8, comptime mode: []const u8) [64]u8 {
        var result: [64]u8 = undefined;
        result[0..32].* = self.controlTag(label, mode);
        result[32..].* = self.controlTag("antfly/directory-wal/required-run-key/v1", &self.runs.?.key);
        return result;
    }

    /// Live manifest lanes require both subkeys enrolled in the directory.
    pub fn manifestKey(self: *const Protection, comptime domain_label: []const u8) [32]u8 {
        return self.controlTag(domain_label, &self.runs.?.key);
    }

    pub fn indexTag(self: *const Protection, segment: u64, size: u64) [32]u8 {
        var encoded: [16]u8 = undefined;
        std.mem.writeInt(u64, encoded[0..8], segment, .little);
        std.mem.writeInt(u64, encoded[8..16], size, .little);
        if (self.runs != null) return self.controlTag("antfly/directory/manifest-mode/current-segment/v1", &encoded);
        return self.controlTag("antfly/directory-wal/current-segment/v2", &encoded);
    }

    pub fn controlTag(self: *const Protection, comptime label: []const u8, payload: []const u8) [32]u8 {
        const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
        var mac = Hmac.init(&self.key);
        mac.update(label);
        mac.update(&self.scope_id);
        mac.update(payload);
        var tag: [32]u8 = undefined;
        mac.final(&tag);
        return tag;
    }

    pub fn deinit(self: *Protection) void {
        if (self.runs) |*runs| runs.deinit();
        std.crypto.secureZero(u8, &self.key);
    }
};

pub const Position = struct {
    lane: Lane,
    segment: u64,
    offset: u64,
};

const domain = "antfly/directory-wal/v2";
fn associated(protection: *const Protection, position: Position, prefix: *const [8]u8) [domain.len + 41]u8 {
    var bytes: [domain.len + 41]u8 = undefined;
    @memcpy(bytes[0..domain.len], domain);
    const binding = bytes[domain.len..];
    @memcpy(binding[0..16], &protection.scope_id);
    binding[16] = @backingInt(position.lane);
    std.mem.writeInt(u64, binding[17..25], position.segment, .little);
    std.mem.writeInt(u64, binding[25..33], position.offset, .little);
    binding[33..41].* = prefix.*;
    return bytes;
}

/// The caller encodes the payload directly in its final allocation.
pub fn seal(protection: *const Protection, position: Position, magic: u32, sequence: u64, frame: []u8) !void {
    const data = frame[header_len .. frame.len - Aead.tag_length];
    const len = std.math.cast(u32, data.len) orelse return error.Overflow;
    std.mem.writeInt(u32, frame[0..4], magic, .little);
    std.mem.writeInt(u16, frame[4..6], version, .little);
    std.mem.writeInt(u16, frame[6..8], header_len, .little);
    const nonce = frame[8..32];
    try protection.io.randomSecure(nonce);
    nonce[0] &= 0xfe;
    const aad = associated(protection, position, frame[0..8]);
    var metadata: [12]u8 = undefined;
    std.mem.writeInt(u32, metadata[0..4], len, .little);
    std.mem.writeInt(u64, metadata[4..12], sequence, .little);
    Aead.encrypt(frame[32..44], frame[44..60], &metadata, &aad, nonce.*, protection.key);
    var body_nonce = nonce.*;
    body_nonce[0] |= 1;
    Aead.encrypt(data, frame[frame.len - Aead.tag_length ..][0..Aead.tag_length], data, frame[0..header_len], body_nonce, protection.key);
}

pub const Frame = struct { sequence: u64, payload: []u8, size: usize };

pub const Header = struct { len: usize, sequence: u64 };

/// Validate the encoded length and position before allocating or determining
/// whether an incomplete final record is a recoverable write interruption.
pub fn openHeader(protection: *const Protection, position: Position, bytes: []const u8) !?Header {
    if (bytes.len == 5 and bytes[4] != version) return error.UnsupportedLsmWalVersion;
    if (bytes.len < 6) return null;
    if (std.mem.readInt(u16, bytes[4..6], .little) != version) return error.UnsupportedLsmWalVersion;
    if (bytes.len == 7 and bytes[6] != header_len) return error.UnsupportedLsmWalHeader;
    if (bytes.len < 8) return null;
    if (std.mem.readInt(u16, bytes[6..8], .little) != header_len) return error.UnsupportedLsmWalHeader;
    if (bytes.len < header_len) return null;
    const nonce = bytes[8..32].*;
    if (nonce[0] & 1 != 0) return error.AuthenticationFailed;
    const aad = associated(protection, position, bytes[0..8]);
    var metadata: [12]u8 = undefined;
    try Aead.decrypt(&metadata, bytes[32..44], bytes[44..60].*, &aad, nonce, protection.key);
    return .{ .len = std.mem.readInt(u32, metadata[0..4], .little), .sequence = std.mem.readInt(u64, metadata[4..12], .little) };
}

/// Returns null only for a compatible prefix or an authenticated incomplete
/// body. A complete record is decrypted in place before its consumer runs.
pub fn open(protection: *const Protection, position: Position, bytes: []u8) !?Frame {
    const header = (try openHeader(protection, position, bytes)) orelse return null;
    const len = header.len;
    const size = try std.math.add(usize, overhead, len);
    if (bytes.len < size) return null;
    const data = bytes[header_len..][0..len];
    var nonce = bytes[8..32].*;
    nonce[0] |= 1;
    Aead.decrypt(data, data, bytes[size - Aead.tag_length ..][0..Aead.tag_length].*, bytes[0..header_len], nonce, protection.key) catch |err| {
        std.crypto.secureZero(u8, data);
        return err;
    };
    return .{ .payload = data, .sequence = header.sequence, .size = size };
}
