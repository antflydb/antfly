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

//! AFB2's representation-neutral manifest and native-file block codecs.
//!
//! AFB is a transport envelope, not the backup catalog. Native and portable
//! are explicit representations inside the same envelope; full and delta are
//! explicit snapshot modes. Repository retention, refs, and deduplication live
//! in backup_repository.zig and address complete manifests by SHA-256.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Crc32 = @import("antfly_hash").Crc32;

pub const manifest_schema_version: u32 = 1;
pub const protected_cohort_reader_version: u32 = 9;
pub const producer_input_reader_version: u32 = 10;
// A protected cohort must still require its policy bundle when it also
// carries producer inputs. Preserve that signal in the minimum reader.
pub const protected_producer_input_reader_version: u32 = 11;
pub const portable_shards_reader_version: u32 = 12;
pub const context_audience_source_copy_reader_version: u32 = 13;
pub const context_audience_restore_reader_version: u32 = 14;
pub const artifact_lineage_reader_version: u32 = 15;
// A protected cohort with audience or lineage records requires both
// the new evidence format and mandatory policy-bundle verification.
pub const protected_artifact_reader_version: u32 = 16;
pub const afb_reader_version = protected_artifact_reader_version;

pub fn requiresPolicyBundle(version: u32) bool {
    return version == protected_cohort_reader_version or version == protected_producer_input_reader_version or version == protected_artifact_reader_version;
}

pub const base_afb_reader_version: u32 = 2;
pub const source_generation_admission_reader_version: u32 = 3;
pub const source_proof_reader_version: u32 = 5;
pub const relationship_reader_version: u32 = 6;
pub const retirement_reader_version: u32 = 8;
pub const max_manifest_bytes: usize = 16 * 1024 * 1024;
pub const max_objects: usize = 1_000_000;
pub const max_path_bytes: usize = 4096;
const blob_header_fixed_bytes: usize = 4 + 4 + 4 + 8 + 8 + 1 + std.crypto.hash.sha2.Sha256.digest_length;
pub const max_blob_header_bytes: usize = blob_header_fixed_bytes + max_path_bytes + 128;
pub const blob_chunk_prefix_bytes: usize = 12;
pub const native_chunk_target_bytes: usize = 4 * 1024 * 1024;
pub const trailer_magic = [8]u8{ 'A', 'F', 'B', '2', 'I', 'D', 'X', '\n' };
pub const trailer_size: usize = 32;

pub const Representation = enum { portable, native, portable_shards };
pub const SnapshotMode = enum { full, delta };
pub const Compression = enum { none, zstd };

pub const Encryption = struct {
    algorithm: []const u8,
    key_id: []const u8,
};

pub const Compatibility = struct {
    min_afb_reader: u32 = base_afb_reader_version,
    storage_engine: []const u8 = "",
    min_antfly_version: []const u8 = "",
};

pub const ObjectDescriptor = struct {
    logical_path: []const u8,
    role: []const u8,
    size_bytes: u64,
    sha256: []const u8,
};

pub const BlobDescriptor = struct {
    sha256: []const u8,
    logical_size_bytes: u64,
    stored_size_bytes: u64,
    compression: Compression = .none,
    /// Full bundles include every unique blob. Delta manifests still describe
    /// the complete materialized snapshot, but set this false for content
    /// supplied by the exact declared base manifest.
    included: bool = true,
};

pub const Manifest = struct {
    schema_version: u32 = manifest_schema_version,
    /// Logical identities are carried in the root manifest rather than
    /// inferred from a filename. Empty values are reserved for embedded/Lite
    /// exports that are intentionally rebound by the importer.
    backup_id: []const u8 = "",
    table_name: []const u8 = "",
    representation: Representation,
    mode: SnapshotMode = .full,
    /// Required for deltas and forbidden for full snapshots. This identifies
    /// the complete parent manifest, never a mutable ref name.
    parent_manifest_sha256: ?[]const u8 = null,
    created_at_unix_ns: i128 = 0,
    compatibility: Compatibility = .{},
    compression: Compression = .none,
    encryption: ?Encryption = null,
    /// Complete materialized inventory. In delta mode only descriptors marked
    /// by the unique blob inventory have records in this container; restore
    /// resolves the others from the exact parent manifest before publication.
    objects: []const ObjectDescriptor = &.{},
    /// Digest-sorted unique physical inventory. Logical objects map paths and
    /// roles to these blobs, so duplicate content is emitted exactly once.
    blobs: []const BlobDescriptor = &.{},
};

/// A delta base is one canonical manifest identity, never a caller-assembled
/// digest plus an unrelated blob list. Writers validate the digest against the
/// complete manifest before omitting any payload bytes.
pub const ExactBase = struct {
    manifest_sha256: []const u8,
    manifest: Manifest,

    pub fn validate(self: @This(), alloc: std.mem.Allocator) !void {
        try validateSha256(self.manifest_sha256);
        const encoded = try encodeManifestAlloc(alloc, self.manifest);
        defer alloc.free(encoded);
        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(encoded, &digest, .{});
        const actual = std.fmt.bytesToHex(digest, .lower);
        if (!std.mem.eql(u8, &actual, self.manifest_sha256))
            return error.BackupBaseMismatch;
    }

    pub fn containsBlob(self: @This(), digest: []const u8) bool {
        return findBlob(self.manifest.blobs, digest) != null;
    }
};

pub const CaptureMode = union(enum) {
    full,
    delta: ExactBase,
};

pub fn encodeManifestAlloc(alloc: std.mem.Allocator, manifest: Manifest) ![]u8 {
    try validateManifest(manifest);
    const encoded = try std.json.Stringify.valueAlloc(alloc, manifest, .{});
    errdefer alloc.free(encoded);
    if (encoded.len > max_manifest_bytes) return error.BackupManifestTooLarge;
    return encoded;
}

pub const ParsedManifest = std.json.Parsed(Manifest);

pub fn parseManifest(alloc: std.mem.Allocator, encoded: []const u8) !ParsedManifest {
    if (encoded.len == 0 or encoded.len > max_manifest_bytes) return error.BackupManifestTooLarge;
    var parsed = record_reader.parseFromSlice(Manifest, alloc, encoded, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = false,
    }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidBackupManifest,
    };
    errdefer parsed.deinit();
    try validateManifest(parsed.value);
    return parsed;
}

pub fn validateManifest(manifest: Manifest) !void {
    if (manifest.schema_version != manifest_schema_version) return error.UnsupportedBackupManifestVersion;
    if (manifest.compatibility.min_afb_reader > afb_reader_version) return error.UnsupportedBackupManifestVersion;
    if (manifest.representation == .portable_shards and (manifest.compatibility.min_afb_reader < portable_shards_reader_version or
        manifest.mode != .full or manifest.backup_id.len == 0 or manifest.objects.len < 3))
        return error.InvalidBackupManifest;
    for (manifest.objects) |object| {
        if (std.mem.eql(u8, object.role, "producer_input_batch") and
            (manifest.representation != .portable or manifest.compatibility.min_afb_reader < producer_input_reader_version))
            return error.InvalidBackupManifest;
        if (std.mem.eql(u8, object.role, "graph_relationship_batch") and manifest.compatibility.min_afb_reader < relationship_reader_version)
            return error.InvalidBackupManifest;
        if (std.mem.eql(u8, object.role, "artifact_lineage_batch") and manifest.compatibility.min_afb_reader < artifact_lineage_reader_version)
            return error.InvalidBackupManifest;
    }
    if ((manifest.backup_id.len == 0) != (manifest.table_name.len == 0) or
        manifest.backup_id.len > 128 or manifest.table_name.len > 4096)
        return error.InvalidBackupManifest;
    if (manifest.backup_id.len > 0) {
        if (std.mem.eql(u8, manifest.backup_id, ".") or std.mem.eql(u8, manifest.backup_id, ".."))
            return error.InvalidBackupManifest;
        for (manifest.backup_id) |char| {
            if (!std.ascii.isAlphanumeric(char) and char != '-' and char != '_' and char != '.')
                return error.InvalidBackupManifest;
        }
    }
    switch (manifest.mode) {
        .full => if (manifest.parent_manifest_sha256 != null) return error.InvalidBackupManifest,
        .delta => {
            const parent = manifest.parent_manifest_sha256 orelse return error.InvalidBackupManifest;
            try validateSha256(parent);
        },
    }
    if (manifest.objects.len > max_objects or manifest.blobs.len > max_objects)
        return error.BackupManifestTooLarge;
    if ((manifest.objects.len == 0) != (manifest.blobs.len == 0))
        return error.IncompleteBackupInventory;

    var previous_digest: ?[]const u8 = null;
    for (manifest.blobs) |blob| {
        try validateSha256(blob.sha256);
        if (blob.compression != manifest.compression)
            return error.InvalidBackupManifest;
        if (blob.compression == .none and blob.logical_size_bytes != blob.stored_size_bytes)
            return error.InvalidBackupManifest;
        if (manifest.mode == .full and !blob.included)
            return error.IncompleteBackupInventory;
        if (previous_digest) |previous| {
            if (std.mem.order(u8, previous, blob.sha256) != .lt)
                return error.NonCanonicalBackupManifest;
        }
        previous_digest = blob.sha256;
    }
    var previous_path: ?[]const u8 = null;
    for (manifest.objects) |object| {
        try validateRelativePath(object.logical_path);
        if (object.role.len == 0 or object.role.len > 128)
            return error.InvalidBackupManifest;
        try validateSha256(object.sha256);
        if (previous_path) |previous| {
            if (std.mem.order(u8, previous, object.logical_path) != .lt)
                return error.NonCanonicalBackupManifest;
        }
        previous_path = object.logical_path;
        const blob = findBlob(manifest.blobs, object.sha256) orelse
            return error.IncompleteBackupInventory;
        if (blob.logical_size_bytes != object.size_bytes)
            return error.InvalidBackupManifest;
    }
    if (manifest.encryption) |encryption| {
        if (encryption.algorithm.len == 0 or encryption.algorithm.len > 64 or
            encryption.key_id.len == 0 or encryption.key_id.len > 1024)
            return error.InvalidBackupManifest;
    }
}

pub fn findBlob(blobs: []const BlobDescriptor, digest: []const u8) ?*const BlobDescriptor {
    var low: usize = 0;
    var high: usize = blobs.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        switch (std.mem.order(u8, blobs[mid].sha256, digest)) {
            .lt => low = mid + 1,
            .gt => high = mid,
            .eq => return &blobs[mid],
        }
    }
    return null;
}

pub fn blobIndex(blobs: []const BlobDescriptor, digest: []const u8) ?usize {
    const found = findBlob(blobs, digest) orelse return null;
    return (@intFromPtr(found) - @intFromPtr(blobs.ptr)) / @sizeOf(BlobDescriptor);
}

pub fn objectLowerBound(objects: []const ObjectDescriptor, path: []const u8) usize {
    var low: usize = 0;
    var high = objects.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        if (std.mem.lessThan(u8, objects[mid].logical_path, path)) low = mid + 1 else high = mid;
    }
    return low;
}

pub fn findObject(objects: []const ObjectDescriptor, path: []const u8) ?ObjectDescriptor {
    const at = objectLowerBound(objects, path);
    if (at == objects.len or !std.mem.eql(u8, objects[at].logical_path, path)) return null;
    return objects[at];
}

/// Validates payload capabilities implemented by the current reader. Schema
/// validation remains separate so tooling can inspect a future bundle and
/// report its metadata without accidentally claiming it can restore it.
pub fn validateReadablePayloadFeatures(manifest: Manifest) !void {
    if (manifest.encryption != null) return error.UnsupportedBackupEncryption;
    if (manifest.compression != .none) return error.UnsupportedBackupCompression;
    for (manifest.blobs) |blob| {
        if (blob.compression != .none) return error.UnsupportedBackupCompression;
    }
}

/// Bound both the materialized object inventory and the included payload
/// stream. Extraction writes included blobs even when no object references
/// them, while deduplicated blobs can materialize into several objects.
pub fn validatePreparationSizeLimit(manifest: Manifest, limit: u64) !void {
    var object_bytes: u64 = 0;
    for (manifest.objects) |object| {
        if (object.size_bytes > limit -| object_bytes) return error.BackupExpansionLimitExceeded;
        object_bytes += object.size_bytes;
    }
    var blob_bytes: u64 = 0;
    for (manifest.blobs) |blob| {
        if (!blob.included) continue;
        if (blob.logical_size_bytes > limit -| blob_bytes) return error.BackupExpansionLimitExceeded;
        blob_bytes += blob.logical_size_bytes;
    }
}

pub fn validateSha256(value: []const u8) !void {
    if (value.len != std.crypto.hash.sha2.Sha256.digest_length * 2)
        return error.InvalidBackupDigest;
    for (value) |char| {
        if (!std.ascii.isDigit(char) and !(char >= 'a' and char <= 'f'))
            return error.InvalidBackupDigest;
    }
}

pub fn validateRelativePath(path: []const u8) !void {
    if (path.len == 0 or path.len > max_path_bytes or std.fs.path.isAbsolute(path))
        return error.InvalidBackupPath;
    var components = std.mem.splitAny(u8, path, "/\\");
    while (components.next()) |component| {
        if (component.len == 0 or std.mem.eql(u8, component, ".") or
            std.mem.eql(u8, component, "..")) return error.InvalidBackupPath;
    }
}

pub const BlobHeader = struct {
    ordinal: u32,
    logical_path: []const u8,
    role: []const u8,
    logical_size_bytes: u64,
    stored_size_bytes: u64,
    compression: Compression = .none,
    sha256: [std.crypto.hash.sha2.Sha256.digest_length]u8,
};

pub fn encodeBlobHeaderAlloc(alloc: std.mem.Allocator, header: BlobHeader) ![]u8 {
    try validateRelativePath(header.logical_path);
    if (header.role.len == 0 or header.role.len > 128)
        return error.InvalidBackupManifest;
    const fixed = 4 + 4 + 4 + 8 + 8 + 1 + header.sha256.len;
    const variable = std.math.add(usize, header.logical_path.len, header.role.len) catch return error.BackupBlockTooLarge;
    const total = std.math.add(usize, fixed, variable) catch return error.BackupBlockTooLarge;
    var out = try alloc.alloc(u8, total);
    var pos: usize = 0;
    std.mem.writeInt(u32, out[pos..][0..4], header.ordinal, .little);
    pos += 4;
    std.mem.writeInt(u32, out[pos..][0..4], @intCast(header.logical_path.len), .little);
    pos += 4;
    @memcpy(out[pos..][0..header.logical_path.len], header.logical_path);
    pos += header.logical_path.len;
    std.mem.writeInt(u32, out[pos..][0..4], @intCast(header.role.len), .little);
    pos += 4;
    @memcpy(out[pos..][0..header.role.len], header.role);
    pos += header.role.len;
    std.mem.writeInt(u64, out[pos..][0..8], header.logical_size_bytes, .little);
    pos += 8;
    std.mem.writeInt(u64, out[pos..][0..8], header.stored_size_bytes, .little);
    pos += 8;
    out[pos] = @backingInt(header.compression);
    pos += 1;
    @memcpy(out[pos..][0..header.sha256.len], &header.sha256);
    return out;
}

pub const DecodedBlobHeader = struct {
    ordinal: u32,
    logical_path: []u8,
    role: []u8,
    logical_size_bytes: u64,
    stored_size_bytes: u64,
    compression: Compression,
    sha256: [std.crypto.hash.sha2.Sha256.digest_length]u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.logical_path);
        alloc.free(self.role);
        self.* = undefined;
    }
};

pub fn decodeBlobHeader(alloc: std.mem.Allocator, encoded: []const u8) !DecodedBlobHeader {
    const fixed_without_strings = blob_header_fixed_bytes;
    if (encoded.len < fixed_without_strings) return error.InvalidNativeFileHeader;
    const path_len = std.mem.readInt(u32, encoded[4..8], .little);
    if (path_len == 0 or path_len > max_path_bytes or encoded.len < 8 + path_len + 4)
        return error.InvalidNativeFileHeader;
    const path = try alloc.dupe(u8, encoded[8..][0..path_len]);
    errdefer alloc.free(path);
    try validateRelativePath(path);
    var pos: usize = 8 + path_len;
    const role_len = std.mem.readInt(u32, encoded[pos..][0..4], .little);
    pos += 4;
    if (role_len == 0 or role_len > 128 or encoded.len != fixed_without_strings + path_len + role_len)
        return error.InvalidNativeFileHeader;
    const role = try alloc.dupe(u8, encoded[pos..][0..role_len]);
    errdefer alloc.free(role);
    pos += role_len;
    const logical_size_bytes = std.mem.readInt(u64, encoded[pos..][0..8], .little);
    pos += 8;
    const stored_size_bytes = std.mem.readInt(u64, encoded[pos..][0..8], .little);
    pos += 8;
    const compression = std.enums.fromInt(Compression, encoded[pos]) orelse return error.InvalidNativeFileHeader;
    pos += 1;
    return .{
        .ordinal = std.mem.readInt(u32, encoded[0..4], .little),
        .logical_path = path,
        .role = role,
        .logical_size_bytes = logical_size_bytes,
        .stored_size_bytes = stored_size_bytes,
        .compression = compression,
        .sha256 = encoded[pos..][0..std.crypto.hash.sha2.Sha256.digest_length].*,
    };
}

pub const BlobChunk = struct {
    ordinal: u32,
    offset: u64,
    bytes: []const u8,
};

pub fn blobChunkPrefix(ordinal: u32, offset: u64) [blob_chunk_prefix_bytes]u8 {
    var prefix: [blob_chunk_prefix_bytes]u8 = undefined;
    std.mem.writeInt(u32, prefix[0..4], ordinal, .little);
    std.mem.writeInt(u64, prefix[4..12], offset, .little);
    return prefix;
}

pub fn encodeBlobChunkAlloc(alloc: std.mem.Allocator, chunk: BlobChunk) ![]u8 {
    if (chunk.bytes.len == 0 or chunk.bytes.len > native_chunk_target_bytes)
        return error.BackupBlockTooLarge;
    const out = try alloc.alloc(u8, blob_chunk_prefix_bytes + chunk.bytes.len);
    out[0..blob_chunk_prefix_bytes].* = blobChunkPrefix(chunk.ordinal, chunk.offset);
    @memcpy(out[blob_chunk_prefix_bytes..], chunk.bytes);
    return out;
}

pub fn decodeBlobChunk(encoded: []const u8) !BlobChunk {
    if (encoded.len <= blob_chunk_prefix_bytes or encoded.len > blob_chunk_prefix_bytes + native_chunk_target_bytes)
        return error.InvalidNativeFileChunk;
    return .{
        .ordinal = std.mem.readInt(u32, encoded[0..4], .little),
        .offset = std.mem.readInt(u64, encoded[4..12], .little),
        .bytes = encoded[12..],
    };
}

pub const FooterIndexEntry = struct {
    sha256: [std.crypto.hash.sha2.Sha256.digest_length]u8,
    header_offset: u64,
    stored_size_bytes: u64,
};

pub fn decodeFooterIndexEntry(encoded: *const [48]u8) FooterIndexEntry {
    return .{ .sha256 = encoded[0..32].*, .header_offset = std.mem.readInt(u64, encoded[32..40], .little), .stored_size_bytes = std.mem.readInt(u64, encoded[40..48], .little) };
}

pub const Trailer = struct {
    footer_offset: u64,
    footer_payload_size: u64,
};

/// Fixed final bytes make the footer range-addressable without an O(bundle)
/// scan. CRC covers magic, offsets, and reserved bytes so a torn or fabricated
/// locator fails before any positional blob read.
pub fn encodeTrailer(trailer: Trailer) [trailer_size]u8 {
    var out: [trailer_size]u8 = @splat(0);
    @memcpy(out[0..trailer_magic.len], &trailer_magic);
    std.mem.writeInt(u64, out[8..16], trailer.footer_offset, .little);
    std.mem.writeInt(u64, out[16..24], trailer.footer_payload_size, .little);
    std.mem.writeInt(u32, out[28..32], Crc32.hash(out[0..28]), .little);
    return out;
}

pub fn decodeTrailer(encoded: *const [trailer_size]u8, bundle_size: u64) !Trailer {
    if (bundle_size < trailer_size) return error.InvalidBundleFooter;
    if (!std.mem.eql(u8, encoded[0..trailer_magic.len], &trailer_magic) or
        std.mem.readInt(u32, encoded[28..32], .little) != Crc32.hash(encoded[0..28]))
        return error.InvalidBundleFooter;
    const trailer: Trailer = .{
        .footer_offset = std.mem.readInt(u64, encoded[8..16], .little),
        .footer_payload_size = std.mem.readInt(u64, encoded[16..24], .little),
    };
    const body_end = bundle_size - trailer_size;
    // Framing belongs to backup_codec. This representation-neutral layer only
    // proves the locator is in bounds; the reader must prove that the located
    // block is the final footer and has the declared payload size.
    if (trailer.footer_offset >= body_end or
        trailer.footer_payload_size > body_end - trailer.footer_offset)
        return error.InvalidBundleFooter;
    return trailer;
}

pub fn encodeFooterIndexAlloc(alloc: std.mem.Allocator, entries: []const FooterIndexEntry) ![]u8 {
    if (entries.len > max_objects) return error.BackupManifestTooLarge;
    const entry_size = std.crypto.hash.sha2.Sha256.digest_length + 8 + 8;
    const payload_size = std.math.mul(usize, entries.len, entry_size) catch return error.BackupBlockTooLarge;
    const out = try alloc.alloc(u8, 4 + payload_size);
    std.mem.writeInt(u32, out[0..4], @intCast(entries.len), .little);
    var pos: usize = 4;
    for (entries) |entry| {
        @memcpy(out[pos..][0..entry.sha256.len], &entry.sha256);
        pos += entry.sha256.len;
        std.mem.writeInt(u64, out[pos..][0..8], entry.header_offset, .little);
        pos += 8;
        std.mem.writeInt(u64, out[pos..][0..8], entry.stored_size_bytes, .little);
        pos += 8;
    }
    return out;
}

pub fn decodeFooterIndexAlloc(alloc: std.mem.Allocator, encoded: []const u8) ![]FooterIndexEntry {
    if (encoded.len < 4) return error.InvalidBundleFooter;
    const count = std.mem.readInt(u32, encoded[0..4], .little);
    if (count > max_objects) return error.InvalidBundleFooter;
    const entry_size = std.crypto.hash.sha2.Sha256.digest_length + 8 + 8;
    if (encoded.len != 4 + @as(usize, count) * entry_size) return error.InvalidBundleFooter;
    const entries = try alloc.alloc(FooterIndexEntry, count);
    var pos: usize = 4;
    for (entries) |*entry| {
        entry.* = decodeFooterIndexEntry(encoded[pos..][0..48]);
        pos += entry_size;
    }
    return entries;
}

test "AFB2 manifest separates representation from snapshot mode" {
    const alloc = std.testing.allocator;
    const encoded = try encodeManifestAlloc(alloc, .{
        .representation = .native,
        .mode = .delta,
        .parent_manifest_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        .objects = &.{.{
            .logical_path = "indexes/dense/segment-1",
            .role = "dense_projection",
            .size_bytes = 42,
            .sha256 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
        }},
        .blobs = &.{.{
            .sha256 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
            .logical_size_bytes = 42,
            .stored_size_bytes = 42,
        }},
    });
    defer alloc.free(encoded);
    var parsed = try parseManifest(alloc, encoded);
    defer parsed.deinit();
    try std.testing.expectEqual(Representation.native, parsed.value.representation);
    try std.testing.expectEqual(SnapshotMode.delta, parsed.value.mode);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.objects.len);
}

test "AFB2 preparation limit includes unreferenced blobs and deduplicated objects" {
    const first = "0000000000000000000000000000000000000000000000000000000000000000";
    const second = "1111111111111111111111111111111111111111111111111111111111111111";
    const manifest: Manifest = .{
        .representation = .native,
        .objects = &.{.{ .logical_path = "backup/MANIFEST.json", .role = "manifest", .size_bytes = 16, .sha256 = first }},
        .blobs = &.{
            .{ .sha256 = first, .logical_size_bytes = 16, .stored_size_bytes = 16 },
            .{ .sha256 = second, .logical_size_bytes = 4 * 1024 * 1024, .stored_size_bytes = 4 * 1024 * 1024 },
        },
    };
    try validateManifest(manifest);
    try validateReadablePayloadFeatures(manifest);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, validatePreparationSizeLimit(manifest, 1024 * 1024));
    try validatePreparationSizeLimit(manifest, 4 * 1024 * 1024 + 16);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, validatePreparationSizeLimit(manifest, 4 * 1024 * 1024 + 15));

    const deduplicated: Manifest = .{
        .representation = .native,
        .objects = &.{
            .{ .logical_path = "a", .role = "native_file", .size_bytes = 16, .sha256 = first },
            .{ .logical_path = "b", .role = "native_file", .size_bytes = 16, .sha256 = first },
        },
        .blobs = manifest.blobs[0..1],
    };
    try validateManifest(deduplicated);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, validatePreparationSizeLimit(deduplicated, 31));
    try validatePreparationSizeLimit(deduplicated, 32);

    var oversized = manifest;
    oversized.objects = &.{.{ .logical_path = "large", .role = "native_file", .size_bytes = std.math.maxInt(u64), .sha256 = first }};
    oversized.blobs = &.{
        .{ .sha256 = first, .logical_size_bytes = std.math.maxInt(u64), .stored_size_bytes = std.math.maxInt(u64) },
        .{ .sha256 = second, .logical_size_bytes = 1, .stored_size_bytes = 1 },
    };
    try validateManifest(oversized);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, validatePreparationSizeLimit(oversized, std.math.maxInt(u64)));
}

test "AFB2 manifest rejects ambiguous delta and traversal paths" {
    try std.testing.expectError(error.InvalidBackupManifest, validateManifest(.{
        .representation = .portable,
        .mode = .delta,
    }));
    try std.testing.expectError(error.InvalidBackupPath, validateRelativePath("indexes/../store"));
    try std.testing.expectError(error.InvalidBackupPath, validateRelativePath("/absolute"));
}

test "AFB2 delta base binds inventory and identity to one canonical manifest" {
    const alloc = std.testing.allocator;
    const manifest: Manifest = .{ .representation = .native };
    const encoded = try encodeManifestAlloc(alloc, manifest);
    defer alloc.free(encoded);
    var digest_bytes: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(encoded, &digest_bytes, .{});
    const digest = std.fmt.bytesToHex(digest_bytes, .lower);

    try (ExactBase{ .manifest_sha256 = &digest, .manifest = manifest }).validate(alloc);
    try std.testing.expectError(
        error.BackupBaseMismatch,
        (ExactBase{
            .manifest_sha256 = "0000000000000000000000000000000000000000000000000000000000000000",
            .manifest = manifest,
        }).validate(alloc),
    );
}

test "AFB2 readers fail closed on declared unsupported payload features" {
    try std.testing.expectError(error.UnsupportedBackupCompression, validateReadablePayloadFeatures(.{
        .representation = .native,
        .compression = .zstd,
    }));
    try std.testing.expectError(error.UnsupportedBackupEncryption, validateReadablePayloadFeatures(.{
        .representation = .portable,
        .encryption = .{ .algorithm = "aes-256-gcm", .key_id = "quickstart" },
    }));
}

test "AFB2 trailer locates the footer without scanning payloads" {
    const encoded = encodeTrailer(.{ .footer_offset = 100, .footer_payload_size = 42 });
    const decoded = try decodeTrailer(&encoded, 100 + 10 + 42 + trailer_size);
    try std.testing.expectEqual(@as(u64, 100), decoded.footer_offset);
    try std.testing.expectEqual(@as(u64, 42), decoded.footer_payload_size);

    var corrupt = encoded;
    corrupt[12] ^= 1;
    try std.testing.expectError(
        error.InvalidBundleFooter,
        decodeTrailer(&corrupt, 100 + 10 + 42 + trailer_size),
    );
}

test "AFB2 relationship inventory requires reader version three" {
    try std.testing.expectEqual(@as(u32, 2), (Compatibility{}).min_afb_reader);
    try std.testing.expectError(error.InvalidBackupManifest, validateManifest(.{
        .representation = .portable,
        .objects = &.{.{ .logical_path = "relationships", .role = "graph_relationship_batch", .size_bytes = 1, .sha256 = "" }},
    }));
    try std.testing.expectError(error.UnsupportedBackupManifestVersion, validateManifest(.{
        .representation = .portable,
        .compatibility = .{ .min_afb_reader = afb_reader_version + 1 },
    }));
}

test "AFB2 artifact lineage inventory requires the lineage reader" {
    try std.testing.expectError(error.InvalidBackupManifest, validateManifest(.{
        .representation = .portable,
        .compatibility = .{ .min_afb_reader = context_audience_restore_reader_version },
        .objects = &.{.{ .logical_path = "lineage", .role = "artifact_lineage_batch", .size_bytes = 1, .sha256 = "" }},
    }));
}
