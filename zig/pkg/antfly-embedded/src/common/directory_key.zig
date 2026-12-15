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

//! The AFSE ciphertext contains the 16-byte store ID followed by the
//! 32-byte directory data key. Indexed owners append a format byte.
//! A pinned writer appends the format byte and its two-byte cipher suite.
//! The authenticated owner survives path moves.
//! A wrapping-key change only requires replacing this small file.
const std = @import("std");
const record = @import("secret_record.zig");
const contract = @import("secret_contract.zig");

pub const basename = "directory.key";
const scope = "antfly/directory-primary-key/v1";
const payload_bytes = 16 + @sizeOf(record.DataKey);
const pinned_payload_bytes = payload_bytes + 1 + @sizeOf(u16);
pub const max_envelope_bytes = record.header_bytes + scope.len + 2 * contract.max_identity_bytes +
    record.max_wrapped_key_bytes + pinned_payload_bytes + std.crypto.aead.chacha_poly.XChaCha20Poly1305.tag_length;

/// Cumulative formats authenticated in the owner envelope. The primary-only
/// format omits the byte. Each later value adds one durable index format.
pub const IndexFormat = enum(u8) {
    primary = 0,
    text = 1,
    sparse = 2,
    leann = 3,
    vector_wal = 4,
    vector_blocks = 5,
    posting_segments = 6,
    posting_wal = 7,
    dense_lsm = 8,
    source_vectors = 9,
    paged_postings = 10,
    paged_vector_metadata = 11,
    graph = 12,

    /// Required for new policy-bound tables and selected by SDK mounts.
    pub const current: IndexFormat = .graph;

    pub fn includes(self: IndexFormat, minimum: IndexFormat) bool {
        return @backingInt(self) >= @backingInt(minimum);
    }
};

pub const WalCipher = enum(u16) {
    xchacha20_poly1305 = 2,
    aes256_gcm = 3,

    pub fn name(self: WalCipher) []const u8 {
        return switch (self) {
            .xchacha20_poly1305 => "xchacha20-poly1305",
            .aes256_gcm => "aes256-gcm",
        };
    }
};

pub const Managed = struct {
    io: std.Io,
    provider: record.KeyProvider,
    /// Stable, unique owner supplied by the caller. Visible in the envelope
    /// and KMS context, so use an opaque catalog identifier for sensitive names.
    owner: []const u8,
    /// Creation policy. Existing roots take the authenticated on-disk version.
    index_format: IndexFormat = .primary,
    /// Required authenticated coverage on creation and reopen.
    minimum_index_format: IndexFormat = .primary,
    /// Policy for new records. Existing records identify their own suite.
    wal_cipher: ?WalCipher = null,
    /// Exact suite required on writable mounts and stored in fresh envelopes.
    required_wal_cipher: ?WalCipher = null,

    fn identity(self: Managed) record.Identity {
        return .{ .scope = scope, .key = self.owner, .revision = 1 };
    }
};

const Envelope = record.KeyEnvelopeSet(&.{ payload_bytes, payload_bytes + 1, pinned_payload_bytes }, error.CorruptInput);

fn keyEnvelope(managed: Managed) Envelope {
    return .{ .provider = managed.provider, .identity = managed.identity() };
}

pub const Material = struct {
    key: record.DataKey,
    store_id: [16]u8,
    index_format: IndexFormat = .primary,
    required_wal_cipher: ?WalCipher = null,

    pub fn create(io: std.Io) !Material {
        var material: Material = .{ .key = undefined, .store_id = undefined };
        errdefer material.deinit();
        try io.randomSecure(&material.store_id);
        try io.randomSecure(&material.key);
        return material;
    }

    pub fn deinit(self: *Material) void {
        std.crypto.secureZero(u8, &self.key);
    }

    pub fn wrap(self: *const Material, alloc: std.mem.Allocator, io: std.Io, managed: Managed) ![]u8 {
        if (!self.index_format.includes(managed.minimum_index_format)) return error.LsmDirectoryIndexProtectionRequired;
        var payload: [pinned_payload_bytes]u8 = undefined;
        defer std.crypto.secureZero(u8, &payload);
        @memcpy(payload[0..16], &self.store_id);
        @memcpy(payload[16..payload_bytes], &self.key);
        payload[payload_bytes] = @backingInt(self.index_format);
        const len = if (self.required_wal_cipher) |suite| pinned: {
            std.mem.writeInt(u16, payload[payload_bytes + 1 ..][0..2], @backingInt(suite), .little);
            break :pinned pinned_payload_bytes;
        } else payload_bytes + @as(usize, @intFromBool(self.index_format != .primary));
        return keyEnvelope(managed).wrap(alloc, io, payload[0..len]);
    }
};

pub fn open(_: std.mem.Allocator, managed: Managed, encoded: []const u8) !Material {
    var dependency: record.KeyDependency = undefined;
    return unlock(managed, encoded, &dependency);
}

/// The dependency borrows the authenticated input. Only the key material
/// outlives the envelope on a normal directory mount.
pub fn unlock(managed: Managed, encoded: []const u8, dependency: *record.KeyDependency) !Material {
    if (encoded.len > max_envelope_bytes) return error.CorruptInput;
    var buffer: [pinned_payload_bytes]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    const opened = try keyEnvelope(managed).unlock(encoded, &buffer);
    const payload = buffer[0..opened.len];
    const format: IndexFormat = if (payload.len == payload_bytes) .primary else blk: {
        const encoded_format = std.enums.fromInt(IndexFormat, payload[payload_bytes]) orelse return error.CorruptInput;
        if (encoded_format == .primary and payload.len != pinned_payload_bytes) return error.CorruptInput;
        break :blk encoded_format;
    };
    if (!format.includes(managed.minimum_index_format)) return error.LsmDirectoryIndexProtectionRequired;
    const required: ?WalCipher = if (payload.len == pinned_payload_bytes)
        std.enums.fromInt(WalCipher, std.mem.readInt(u16, payload[payload_bytes + 1 ..][0..2], .little)) orelse return error.CorruptInput
    else
        null;
    dependency.* = opened.dependency;
    return .{ .index_format = format, .required_wal_cipher = required, .store_id = payload[0..16].*, .key = payload[16..][0..32].* };
}

/// Describe the exact retained envelope after authenticating its material
/// against the owner from the independent retention catalog.
pub fn verifyRetainedEnvelopeJson(alloc: std.mem.Allocator, managed: Managed, encoded: []const u8) ![]u8 {
    var view: record.KeyDependency = undefined;
    var material = try unlock(managed, encoded, &view);
    defer material.deinit();
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(encoded, &digest, .{});
    return view.reportJson(alloc, .directory, .{
        .format = "directory_key",
        .size_bytes = encoded.len,
        .sha256 = std.fmt.bytesToHex(digest, .lower)[0..],
        .store_id = std.fmt.bytesToHex(material.store_id, .lower)[0..],
        .index_format = @tagName(material.index_format),
        .required_wal_cipher = if (material.required_wal_cipher) |suite| suite.name() else null,
    }, .{});
}

test "managed directory key binds the owner and preserves store identity across key retirement" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Keyring = @import("secret_keyring.zig").Keyring;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "a.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.json", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"}]}
    });
    const path_a = try tmp.dir.realPathFileAlloc(io, "a.json", alloc);
    defer alloc.free(path_a);
    const path_b = try tmp.dir.realPathFileAlloc(io, "b.json", alloc);
    defer alloc.free(path_b);
    var ring_a = Keyring{ .alloc = alloc, .io = io, .path = path_a };
    var ring_b = Keyring{ .alloc = alloc, .io = io, .path = path_b };
    const old = Managed{ .io = io, .provider = ring_a.provider(), .owner = "owner-1" };
    const new = Managed{ .io = io, .provider = ring_b.provider(), .owner = old.owner };
    var material = try Material.create(io);
    defer material.deinit();
    var second = try Material.create(io);
    defer second.deinit();
    try std.testing.expect(!std.mem.eql(u8, &material.store_id, &second.store_id));
    try std.testing.expect(!std.mem.eql(u8, &material.key, &second.key));
    const envelope = try material.wrap(alloc, io, old);
    defer alloc.free(envelope);
    try std.testing.expect(std.mem.indexOf(u8, envelope, &material.key) == null);
    try std.testing.expectError(error.Unavailable, open(alloc, new, envelope));
    // Substitution is rejected before contacting even an unavailable provider.
    try std.testing.expectError(error.CorruptInput, open(alloc, .{ .io = io, .provider = ring_b.provider(), .owner = "owner-2" }, envelope));
    try tmp.dir.writeFile(io, .{ .sub_path = basename, .data = envelope });
    const retained = try tmp.dir.realPathFileAlloc(io, basename, alloc);
    defer alloc.free(retained);
    const files = @import("backup_files.zig");
    const report_bytes = try files.verifyDirectoryKey(alloc, io, retained, old.owner, path_a);
    defer alloc.free(report_bytes);
    var report = try std.json.parseFromSlice(std.json.Value, alloc, report_bytes, .{});
    defer report.deinit();
    try std.testing.expectEqualStrings("a", report.value.object.get("wrapping_key_id").?.string);
    const descriptor = report.value.object.get("key_dependency").?.object;
    try std.testing.expectEqualStrings(old.owner, descriptor.get("member").?.string);
    try std.testing.expectEqualStrings("directory", descriptor.get("role").?.string);
    try std.testing.expectEqualStrings(report.value.object.get("envelope_cipher").?.string, descriptor.get("cipher").?.string);
    try std.testing.expectEqualStrings(&std.fmt.bytesToHex(material.store_id, .lower), report.value.object.get("store_id").?.string);
    try std.testing.expect(std.mem.indexOf(u8, report_bytes, &std.fmt.bytesToHex(material.key, .lower)) == null);
    var expected_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(envelope, &expected_digest, .{});
    try std.testing.expectEqualStrings(&std.fmt.bytesToHex(expected_digest, .lower), report.value.object.get("sha256").?.string);
    try std.testing.expectError(error.Unavailable, files.verifyDirectoryKey(alloc, io, retained, old.owner, path_b));
    try std.testing.expectError(error.CorruptInput, files.verifyDirectoryKey(alloc, io, retained, "owner-2", path_a));
    const tampered = try alloc.dupe(u8, envelope);
    defer alloc.free(tampered);
    tampered[tampered.len - 1] ^= 1;
    try std.testing.expectError(error.CorruptInput, open(alloc, old, tampered));
    try tmp.dir.writeFile(io, .{ .sub_path = basename, .data = tampered });
    try std.testing.expectError(error.CorruptInput, files.verifyDirectoryKey(alloc, io, retained, old.owner, path_a));
    var current = try open(alloc, old, envelope);
    defer current.deinit();
    try std.testing.expect(current.index_format == .primary);
    // Rewrapping cannot promote an old primary to a wider coverage claim.
    var requested = new;
    requested.index_format = .text;
    const still_legacy = try current.wrap(alloc, io, requested);
    defer alloc.free(still_legacy);
    var legacy = try open(alloc, requested, still_legacy);
    defer legacy.deinit();
    try std.testing.expect(legacy.index_format == .primary);
    second.index_format = .text;
    const with_text = try second.wrap(alloc, io, new);
    defer alloc.free(with_text);
    var enrolled = try open(alloc, new, with_text);
    defer enrolled.deinit();
    try std.testing.expect(enrolled.index_format == .text);
    requested.index_format = .leann;
    var historical = try open(alloc, requested, with_text);
    defer historical.deinit();
    try std.testing.expect(historical.index_format == .text);

    second.index_format = .sparse;
    const indexed = try second.wrap(alloc, io, new);
    defer alloc.free(indexed);
    var full = try open(alloc, new, indexed);
    defer full.deinit();
    try std.testing.expect(full.index_format == .sparse);
    const still_sparse = try full.wrap(alloc, io, requested);
    defer alloc.free(still_sparse);
    var old_indexed = try open(alloc, requested, still_sparse);
    defer old_indexed.deinit();
    try std.testing.expectEqual(IndexFormat.sparse, old_indexed.index_format);
    second.index_format = .leann;
    const graph_owner = try second.wrap(alloc, io, new);
    defer alloc.free(graph_owner);
    var graph = try open(alloc, requested, graph_owner);
    defer graph.deinit();
    try std.testing.expectEqual(IndexFormat.leann, graph.index_format);
    const rotated = try current.wrap(alloc, io, new);
    defer alloc.free(rotated);
    try std.testing.expectEqual(.aes256_gcm, (try record.decode(rotated)).cipher);
    var restored = try open(alloc, new, rotated);
    defer restored.deinit();
    try std.testing.expectEqualSlices(u8, &material.store_id, &restored.store_id);
    try std.testing.expectEqualSlices(u8, &material.key, &restored.key);
    try std.testing.expectError(error.Unavailable, open(alloc, old, rotated));
    current.required_wal_cipher = .aes256_gcm;
    const pinned = try current.wrap(alloc, io, new);
    defer alloc.free(pinned);
    var reopened = try open(alloc, new, pinned);
    defer reopened.deinit();
    try std.testing.expectEqual(IndexFormat.primary, reopened.index_format);
    try std.testing.expectEqual(WalCipher.aes256_gcm, reopened.required_wal_cipher.?);
    try std.testing.expectEqual(current.store_id, reopened.store_id);
    try std.testing.expectEqual(current.key, reopened.key);
    const invalid = try record.seal(alloc, io, old.provider, old.identity(), "short");
    defer alloc.free(invalid);
    try std.testing.expectError(error.CorruptInput, open(alloc, old, invalid));
    try std.testing.expectError(error.EntropyUnavailable, Material.create(std.Io.failing));
}
