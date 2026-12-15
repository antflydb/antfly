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

//! The authenticated WAL header protects the extent before recovery can use
//! it to classify the tail. Each record has distinct header and body nonces.
const std = @import("std");
const directory_key = @import("../../common/directory_key.zig");
const XChaCha = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
const Hkdf = std.crypto.kdf.hkdf.Hkdf(std.crypto.auth.hmac.sha2.HmacSha384);

pub const Suite = directory_key.WalCipher;
const tag_len = XChaCha.tag_length;
pub const header_len = 60;
pub const overhead = header_len + tag_len;
pub const Lane = enum(u8) { main, changefeed };

/// Domain separation shared by writers and retained-file readers for the
/// child stores that use the directory LSM formats.
pub const IndexLsmScope = enum {
    text_catalog,
    text_wal,
    sparse,
    hbc_compatibility,
    graph_forward,
    graph_reverse,
    change_journal,

    pub const journal_name = "change_journal";

    pub fn minimumIndexFormat(self: IndexLsmScope) directory_key.IndexFormat {
        return switch (self) {
            .change_journal => .primary,
            .text_catalog, .text_wal => .text,
            .sparse => .sparse,
            .hbc_compatibility => .dense_lsm,
            .graph_forward, .graph_reverse => .graph,
        };
    }

    pub fn derive(self: IndexLsmScope, parent: *const Protection, index_name: []const u8) Protection {
        return switch (self) {
            .change_journal => parent.deriveIndex(index_name, "antfly/directory/change-journal/v1"),
            .text_catalog => parent.deriveIndex(index_name, "antfly/directory/text-main/v1"),
            .text_wal => parent.deriveIndex(index_name, "antfly/directory/text-wal/v1"),
            .sparse => parent.deriveIndex(index_name, "antfly/directory/sparse-index/v1"),
            .graph_forward => parent.deriveIndex(index_name, "antfly/directory/graph-forward/v1"),
            .graph_reverse => parent.deriveIndex(index_name, "antfly/directory/graph-reverse/v1"),
            .hbc_compatibility => block: {
                var name_hash: [32]u8 = undefined;
                std.crypto.hash.sha2.Sha256.hash(index_name, &name_hash, .{});
                break :block hbcCompatibility(parent, &name_hash);
            },
        };
    }

    pub fn deriveEnrolled(self: IndexLsmScope, parent: *const Protection, index_name: []const u8) !Protection {
        if (index_name.len == 0) return error.InvalidArgument;
        if (self == .change_journal and !std.mem.eql(u8, index_name, journal_name)) return error.InvalidArgument;
        if (!parent.index_format.includes(self.minimumIndexFormat())) return error.LsmDirectoryIndexProtectionRequired;
        return self.derive(parent, index_name);
    }

    pub fn hbcCompatibility(parent: *const Protection, name_hash: *const [32]u8) Protection {
        return parent.deriveIndex(name_hash, "antfly/directory/hbc-compatibility-lsm/v1");
    }
};

/// The caller owns the unwrapped data key for the lifetime of the WAL owner.
/// scope_id identifies one physical store incarnation across reopen and copy.
pub const Protection = struct {
    managed: bool = false,
    write_suite: Suite = .xchacha20_poly1305,
    required_write_suite: ?Suite = null,
    index_format: @import("../../common/directory_key.zig").IndexFormat = .primary,
    runs: ?@import("run_cipher.zig").Protection = null,
    io: std.Io,
    scope_id: [16]u8,
    key: [XChaCha.key_length]u8,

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
        scope.required_write_suite = material.required_wal_cipher;
        if (scope.required_write_suite) |suite| scope.setWriteSuite(suite);
        return scope;
    }

    pub fn setWriteSuite(self: *Protection, suite: Suite) void {
        self.write_suite = self.required_write_suite orelse suite;
        if (self.runs) |*runs| {
            runs.write_suite = self.runWriteSuite();
        }
    }

    pub fn runWriteSuite(self: *const Protection) @import("run_cipher.zig").Suite {
        return if (self.write_suite == .aes256_gcm) .aes_256_gcm else @import("run_cipher.zig").default_suite;
    }

    pub fn deriveIndex(self: *const Protection, name: []const u8, comptime purpose: []const u8) Protection {
        var key = self.controlTag(purpose, name);
        defer std.crypto.secureZero(u8, &key);
        var derived = initForDirectory(self.io, &key, self.scope_id);
        derived.required_write_suite = self.required_write_suite;
        derived.setWriteSuite(self.write_suite);
        return derived;
    }

    pub fn deriveSourceVectors(self: *const Protection) ?Protection {
        if (!self.index_format.includes(.source_vectors)) return null;
        var derived = self.deriveIndex("source-vectors", "antfly/directory/source-vector-store/v1");
        derived.index_format = self.index_format;
        return derived;
    }

    pub fn runMarker(self: *const Protection) [64]u8 {
        if (self.index_format == .graph) return self.directoryMarker("antfly/directory/required-mode/v15", "managed-directory-through-graph");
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

    pub fn unloggedMarker(self: *const Protection) [64]u8 {
        var marker = self.runMarker();
        marker[0..32].* = self.controlTag("antfly/directory/sql-unlogged/v1", &marker);
        return marker;
    }

    pub fn legacyRunMarker(self: *const Protection) [64]u8 {
        return self.directoryMarker("antfly/directory/required-mode/v1", "wal-and-runs");
    }

    fn directoryMarker(self: *const Protection, comptime label: []const u8, comptime mode: []const u8) [64]u8 {
        var result: [64]u8 = undefined;
        result[0..32].* = self.controlTag(label, mode);
        if (self.required_write_suite) |suite| {
            var binding: [34]u8 = undefined;
            binding[0..32].* = result[0..32].*;
            std.mem.writeInt(u16, binding[32..34], @backingInt(suite), .little);
            result[0..32].* = self.controlTag("antfly/directory/required-write-suite/v1", &binding);
        }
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

const RecordCipher = struct {
    suite: Suite,
    key: [32]u8,

    fn init(protection: *const Protection, suite: Suite, salt: *const [24]u8) RecordCipher {
        return .{ .suite = suite, .key = switch (suite) {
            .xchacha20_poly1305 => protection.key,
            .aes256_gcm => blk: {
                var extracted = Hkdf.extract(salt, &protection.key);
                defer std.crypto.secureZero(u8, &extracted);
                var key: [32]u8 = undefined;
                Hkdf.expand(&key, "antfly/directory-wal/aes256-gcm/record/v1", extracted);
                break :blk key;
            },
        } };
    }

    fn deinit(self: *RecordCipher) void {
        std.crypto.secureZero(u8, &self.key);
    }

    fn encrypt(self: *const RecordCipher, ciphertext: []u8, tag: *[tag_len]u8, plain: []const u8, aad: []const u8, nonce: [24]u8) void {
        switch (self.suite) {
            .xchacha20_poly1305 => XChaCha.encrypt(ciphertext, tag, plain, aad, nonce, self.key),
            .aes256_gcm => Aes.encrypt(ciphertext, tag, plain, aad, nonce[0..Aes.nonce_length].*, self.key),
        }
    }

    fn decrypt(self: *const RecordCipher, plain: []u8, ciphertext: []const u8, tag: [tag_len]u8, aad: []const u8, nonce: [24]u8) !void {
        switch (self.suite) {
            .xchacha20_poly1305 => try XChaCha.decrypt(plain, ciphertext, tag, aad, nonce, self.key),
            .aes256_gcm => try Aes.decrypt(plain, ciphertext, tag, aad, nonce[0..Aes.nonce_length].*, self.key),
        }
    }
};

/// The caller encodes the payload directly in its final allocation.
pub fn seal(protection: *const Protection, position: Position, magic: u32, sequence: u64, frame: []u8) !void {
    const data = frame[header_len .. frame.len - tag_len];
    const len = std.math.cast(u32, data.len) orelse return error.Overflow;
    std.mem.writeInt(u32, frame[0..4], magic, .little);
    std.mem.writeInt(u16, frame[4..6], @backingInt(protection.write_suite), .little);
    std.mem.writeInt(u16, frame[6..8], header_len, .little);
    const nonce = frame[8..32];
    try protection.io.randomSecure(nonce);
    nonce[0] &= 0xfe;
    var crypt = RecordCipher.init(protection, protection.write_suite, nonce);
    defer crypt.deinit();
    const aad = associated(protection, position, frame[0..8]);
    var metadata: [12]u8 = undefined;
    std.mem.writeInt(u32, metadata[0..4], len, .little);
    std.mem.writeInt(u64, metadata[4..12], sequence, .little);
    crypt.encrypt(frame[32..44], frame[44..60], &metadata, &aad, nonce.*);
    var body_nonce = nonce.*;
    body_nonce[0] |= 1;
    crypt.encrypt(data, frame[frame.len - tag_len ..][0..tag_len], data, frame[0..header_len], body_nonce);
}

pub const Frame = struct { sequence: u64, payload: []u8, size: usize };

fn readSuite(bytes: []const u8) !?Suite {
    if (bytes.len < 5) return null;
    const prefix = if (bytes.len == 5) @as(u16, bytes[4]) else std.mem.readInt(u16, bytes[4..6], .little);
    const suite = std.enums.fromInt(Suite, prefix) orelse return error.UnsupportedLsmWalVersion;
    if (bytes.len == 7 and bytes[6] != header_len) return error.UnsupportedLsmWalHeader;
    if (bytes.len < 8) return null;
    if (std.mem.readInt(u16, bytes[6..8], .little) != header_len) return error.UnsupportedLsmWalHeader;
    return if (bytes.len < header_len) null else suite;
}

pub const VerifiedHeader = struct {
    len: usize,
    sequence: u64,
    wire: [header_len]u8,
    crypt: RecordCipher,

    pub fn suite(self: *const VerifiedHeader) Suite {
        return self.crypt.suite;
    }

    pub fn deinit(self: *VerifiedHeader) void {
        self.crypt.deinit();
    }

    pub fn openBody(self: *const VerifiedHeader, bytes: []u8) !?Frame {
        const size = try std.math.add(usize, overhead, self.len);
        if (bytes.len < size) return null;
        const data = bytes[header_len..][0..self.len];
        var nonce = self.wire[8..32].*;
        nonce[0] |= 1;
        self.crypt.decrypt(data, data, bytes[size - tag_len ..][0..tag_len].*, &self.wire, nonce) catch |err| {
            std.crypto.secureZero(u8, data);
            return err;
        };
        return .{ .payload = data, .sequence = self.sequence, .size = size };
    }
};

/// The authenticated metadata is the only source of the body length.
/// Keep the record key for callers that read the header and body separately.
pub fn openHeader(protection: *const Protection, position: Position, bytes: []const u8) !?VerifiedHeader {
    const suite = (try readSuite(bytes)) orelse return null;
    const nonce = bytes[8..32];
    if (nonce[0] & 1 != 0) return error.AuthenticationFailed;
    var crypt = RecordCipher.init(protection, suite, nonce);
    errdefer crypt.deinit();
    const aad = associated(protection, position, bytes[0..8]);
    var metadata: [12]u8 = undefined;
    try crypt.decrypt(&metadata, bytes[32..44], bytes[44..60].*, &aad, nonce.*);
    return .{
        .len = std.mem.readInt(u32, metadata[0..4], .little),
        .sequence = std.mem.readInt(u64, metadata[4..12], .little),
        .wire = bytes[0..header_len].*,
        .crypt = crypt,
    };
}

/// A compatible torn prefix or an authenticated incomplete body ends the log.
pub fn open(protection: *const Protection, position: Position, bytes: []u8) !?Frame {
    var header = (try openHeader(protection, position, bytes)) orelse return null;
    defer header.deinit();
    return header.openBody(bytes);
}
