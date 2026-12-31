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

//! Streaming AFB2 native bundle packing and staged extraction.
//!
//! Native capture produces an immutable directory before this layer runs.
//! Packing hashes that generation, emits its complete manifest, then streams
//! each blob in bounded chunks. A second stat fences source mutation. Restore
//! writes only to a caller-owned staging directory and verifies every digest;
//! publication remains the restore owner's atomic generation swap.

const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const backup_codec = @import("backup_codec.zig");
const bundle = @import("backup_bundle.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const native_backup = @import("db/native_backup.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;

const Sha256 = std.crypto.hash.sha2.Sha256;
const io_buffer_bytes: usize = 256 * 1024;

const SourceFile = struct {
    logical_path: []u8,
    size_bytes: u64,
    sha256: [Sha256.digest_length]u8,
    sha256_hex: [Sha256.digest_length * 2]u8,
    stat: std.Io.File.Stat,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.logical_path);
        self.* = undefined;
    }
};

const SourceBlob = struct {
    sha256: [Sha256.digest_length]u8,
    size_bytes: u64,
    source_index: usize,
    included: bool,
};

const NativeDigestInventory = struct {
    const Entry = struct {
        size_bytes: u64,
        sha256: [Sha256.digest_length]u8,
    };

    entries: std.StringHashMapUnmanaged(Entry) = .empty,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        var keys = self.entries.keyIterator();
        while (keys.next()) |key| alloc.free(key.*);
        self.entries.deinit(alloc);
        self.* = undefined;
    }
};

const ExtractingBlob = struct {
    header: bundle.DecodedBlobHeader,
    file: ?std.Io.File,
    hasher: Sha256,
    written: u64,
};

const CountingOutput = struct {
    writer: *std.Io.Writer,
    offset: u64 = 0,

    fn header(self: *@This(), value: backup_codec.FileHeader) !void {
        try backup_codec.writeHeaderTo(self.writer, value);
        self.offset += backup_codec.header_size;
    }

    fn block(self: *@This(), kind: backup_codec.BlockType, payload: []const u8) !void {
        try backup_codec.writeBlockTo(self.writer, kind, payload);
        self.offset += backup_codec.block_envelope_overhead + payload.len;
    }

    fn blobChunk(self: *@This(), ordinal: u32, chunk_offset: u64, bytes: []const u8) !void {
        if (bytes.len == 0 or bytes.len > bundle.native_chunk_target_bytes)
            return error.BackupBlockTooLarge;
        const prefix = bundle.blobChunkPrefix(ordinal, chunk_offset);
        try backup_codec.writeBlockPartsTo(self.writer, .blob_chunk, &.{ &prefix, bytes });
        self.offset += backup_codec.block_envelope_overhead + prefix.len + bytes.len;
    }
};

pub const VerifiedNativeTree = struct {
    path: []const u8,
    stat_digest: [Sha256.digest_length]u8,
};

pub const VerifiedNativeManifest = struct {
    path: []const u8,
    sha256: [Sha256.digest_length]u8,
};

pub const PortableShardFile = struct { path: []const u8, size: u64, digest: []const u8 };

pub const PackOptions = struct {
    cancellation: CancellationToken = .none,
    header_backup_id: [16]u8 = @as([16]u8, @splat(0)),
    backup_id: []const u8 = "",
    table_name: []const u8 = "",
    created_at_unix_ns: i64 = 0,
    storage_engine: []const u8 = "antfly-native",
    capture: bundle.CaptureMode = .full,
    verified_trees: []const VerifiedNativeTree = &.{},
    verified_manifest: ?VerifiedNativeManifest = null,
    /// Server portable shard files whose identities the table manifest declares.
    portable_shards: []const PortableShardFile = &.{},
};

pub fn readManifestFromFile(
    alloc: std.mem.Allocator,
    io: std.Io,
    source: std.Io.File,
    source_size: u64,
) !bundle.ParsedManifest {
    return readManifestFromFileLimited(alloc, io, source, source_size, backup_codec.max_block_payload_bytes);
}

pub fn readManifestFromFileLimited(alloc: std.mem.Allocator, io: std.Io, source: std.Io.File, source_size: u64, max_block_bytes: usize) !bundle.ParsedManifest {
    return readManifestFromReaderLimited(alloc, backup_codec.FileReader.init(io, source, source_size), max_block_bytes);
}

pub fn readManifestFromReaderLimited(alloc: std.mem.Allocator, source: backup_codec.FileReader, max_block_bytes: usize) !bundle.ParsedManifest {
    var reader = source;
    reader.max_block_bytes = max_block_bytes;
    return readManifestAtCursor(alloc, &reader);
}

fn readManifestAtCursor(alloc: std.mem.Allocator, reader: *backup_codec.FileReader) !bundle.ParsedManifest {
    const header = try reader.readHeader();
    if (header.format_version != backup_codec.format_version)
        return error.BackupArtifactFormatMismatch;
    const manifest_block = try reader.readBlock(alloc);
    defer alloc.free(manifest_block.payload);
    if (manifest_block.block_type != .bundle_manifest) return error.InvalidBackupManifest;
    return parseFileManifest(alloc, header, manifest_block.payload);
}

fn parseFileManifest(alloc: std.mem.Allocator, header: backup_codec.FileHeader, bytes: []const u8) !bundle.ParsedManifest {
    var parsed = try bundle.parseManifest(alloc, bytes);
    errdefer parsed.deinit();
    if (parsed.value.representation == .portable_shards and (header.table_count != 1 or
        header.shard_count != parsed.value.objects.len - 1)) return error.InvalidBackupManifest;
    return parsed;
}

/// Read and verify one included native object without extracting the archive.
pub fn readNativeObjectAlloc(
    alloc: std.mem.Allocator,
    io: std.Io,
    source: std.Io.File,
    source_size: u64,
    manifest: bundle.Manifest,
    path: []const u8,
    max_bytes: usize,
) ![]u8 {
    return readNativeObjectFromReader(alloc, backup_codec.FileReader.init(io, source, source_size), manifest, path, max_bytes);
}

pub fn readNativeObjectFromReader(alloc: std.mem.Allocator, source: backup_codec.FileReader, manifest: bundle.Manifest, path: []const u8, max_bytes: usize) ![]u8 {
    if (manifest.representation == .portable or manifest.mode != .full) return error.BackupArtifactFormatMismatch;
    const object = bundle.findObject(manifest.objects, path) orelse return error.BackupArtifactMissing;
    if (object.size_bytes > max_bytes) return error.BackupManifestTooLarge;
    var digest: [Sha256.digest_length]u8 = undefined;
    _ = std.fmt.hexToBytes(&digest, object.sha256) catch return error.InvalidBackupManifest;
    const ordinal = bundle.blobIndex(manifest.blobs, object.sha256) orelse return error.InvalidBackupManifest;
    const descriptor = manifest.blobs[ordinal];
    const index_entry_bytes = Sha256.digest_length + 2 * @sizeOf(u64);
    const index_count_bytes = @sizeOf(u32);
    const expected_footer_size = index_count_bytes + manifest.blobs.len * index_entry_bytes;
    var reader = source;
    const trailer = try readTrailerFromReader(&reader);
    if (trailer.footer_payload_size != expected_footer_size) return error.InvalidBundleFooter;
    reader.size -= bundle.trailer_size;
    reader.pos = trailer.footer_offset;
    // A full bundle includes every digest-sorted blob in ordinal order.
    const offset_in_footer = index_count_bytes + ordinal * index_entry_bytes;
    var count_bytes: [index_count_bytes]u8 = undefined;
    var entry_bytes: [index_entry_bytes]u8 = undefined;
    try reader.readPlainBlockRegion(.footer_index, expected_footer_size, &count_bytes, offset_in_footer, &entry_bytes);
    if (reader.hasRemaining() or std.mem.readInt(u32, &count_bytes, .little) != manifest.blobs.len)
        return error.InvalidBundleFooter;
    const entry = bundle.decodeFooterIndexEntry(&entry_bytes);
    if (!std.mem.eql(u8, &entry.sha256, &digest)) return error.InvalidBundleFooter;
    if (entry.header_offset >= trailer.footer_offset or entry.stored_size_bytes != object.size_bytes)
        return error.InvalidBundleFooter;

    reader = source;
    reader.size = trailer.footer_offset;
    reader.pos = entry.header_offset;
    const header_block = try reader.readPlainBlock(alloc, .blob_header, bundle.max_blob_header_bytes);
    defer alloc.free(header_block.payload);
    if (header_block.block_type != .blob_header) return error.InvalidBackupManifest;
    var header = try bundle.decodeBlobHeader(alloc, header_block.payload);
    defer header.deinit(alloc);
    if (!descriptor.included or descriptor.compression != .none or
        descriptor.logical_size_bytes != object.size_bytes or descriptor.stored_size_bytes != object.size_bytes or
        header.ordinal != ordinal or header.compression != .none or header.logical_size_bytes != object.size_bytes or
        header.stored_size_bytes != object.size_bytes or !std.mem.eql(u8, &header.sha256, &digest) or
        !std.mem.eql(u8, header.role, "native_blob") or
        !std.mem.startsWith(u8, header.logical_path, "blobs/") or
        !std.mem.eql(u8, header.logical_path["blobs/".len..], object.sha256))
        return error.BackupArtifactIntegrityMismatch;

    const body = try alloc.alloc(u8, @intCast(object.size_bytes));
    errdefer alloc.free(body);
    var offset: usize = 0;
    while (offset < body.len) {
        const block = try reader.readPlainBlock(alloc, .blob_chunk, bundle.blob_chunk_prefix_bytes + @min(bundle.native_chunk_target_bytes, body.len - offset));
        defer alloc.free(block.payload);
        if (block.block_type != .blob_chunk) return error.InvalidNativeFileChunk;
        const chunk = try bundle.decodeBlobChunk(block.payload);
        if (chunk.ordinal != ordinal or chunk.offset != offset or chunk.bytes.len == 0 or chunk.bytes.len > body.len - offset)
            return error.InvalidNativeFileChunk;
        @memcpy(body[offset..][0..chunk.bytes.len], chunk.bytes);
        offset += chunk.bytes.len;
    }
    var actual: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(body, &actual, .{});
    if (!std.mem.eql(u8, &actual, &digest)) return error.BackupArtifactIntegrityMismatch;
    return body;
}

fn readTrailerFromReader(reader: *backup_codec.FileReader) !bundle.Trailer {
    if (reader.size < backup_codec.header_size + bundle.trailer_size)
        return error.InvalidBundleFooter;
    var encoded: [bundle.trailer_size]u8 = undefined;
    const offset = reader.size - bundle.trailer_size;
    if (try reader.readAt(&encoded, offset) != encoded.len)
        return error.InvalidBundleFooter;
    return try bundle.decodeTrailer(&encoded, reader.size);
}

pub fn packNativeDirectoryToWriter(
    alloc: std.mem.Allocator,
    io: std.Io,
    source_root: []const u8,
    sink: *std.Io.Writer,
    options: PackOptions,
) !void {
    return try packNativePathsToWriter(alloc, io, source_root, &.{}, sink, options);
}

/// Packs a complete native table generation from selected roots beneath a
/// backup repository directory. An empty selection means the whole directory;
/// otherwise only exact files and descendants of selected directories enter
/// the manifest, preventing unrelated backups from leaking into one bundle.
pub const packNativePathsToWriter = packFilePathsToWriter;

pub fn packFilePathsToWriter(
    alloc: std.mem.Allocator,
    io: std.Io,
    source_root: []const u8,
    selected_roots: []const []const u8,
    sink: *std.Io.Writer,
    options: PackOptions,
) !void {
    const cancellation = options.cancellation;
    try cancellation.check();
    const snapshot_mode: bundle.SnapshotMode = switch (options.capture) {
        .full => .full,
        .delta => |base| blk: {
            try base.validate(alloc);
            if (base.manifest.representation != .native or
                !std.mem.eql(u8, options.backup_id, base.manifest.backup_id) or
                !std.mem.eql(u8, options.table_name, base.manifest.table_name))
                return error.BackupBaseMismatch;
            break :blk .delta;
        },
    };
    const parent_manifest_sha256: ?[]const u8 = switch (options.capture) {
        .full => null,
        .delta => |base| base.manifest_sha256,
    };
    const portable = options.portable_shards.len != 0;
    if (portable and (selected_roots.len != 0 or options.verified_trees.len != 0)) return error.InvalidBackupManifest;
    var files = if (portable) try collectPortableShardFiles(alloc, io, source_root, options) else native: {
        for (selected_roots, 0..) |path, index| {
            try cancellation.check();
            try bundle.validateRelativePath(path);
            for (selected_roots[0..index]) |previous| {
                if (std.mem.eql(u8, path, previous)) return error.InvalidBackupManifest;
            }
        }
        var native_inventory = try loadNativeDigestInventory(alloc, io, source_root, selected_roots, cancellation);
        defer native_inventory.deinit(alloc);
        break :native try collectSourceFiles(alloc, io, source_root, selected_roots, &native_inventory, cancellation);
    };
    defer {
        for (files.items) |*file| file.deinit(alloc);
        files.deinit(alloc);
    }
    if (files.items.len == 0) return error.BackupArtifactMissing;

    if (options.verified_manifest) |expected| {
        const index = sourceFileLowerBound(files.items, expected.path);
        if (index == files.items.len or !std.mem.eql(u8, files.items[index].logical_path, expected.path) or
            !std.mem.eql(u8, &files.items[index].sha256, &expected.sha256))
            return error.BackupArtifactIntegrityMismatch;
    }
    for (options.verified_trees) |tree| try verifyNativeTreeGeneration(alloc, files.items, tree, cancellation);

    const objects = try alloc.alloc(bundle.ObjectDescriptor, files.items.len);
    defer alloc.free(objects);
    for (files.items, 0..) |*file, index| {
        if (index % 256 == 0) try cancellation.check();
        objects[index] = .{
            .logical_path = file.logical_path,
            .role = if (!portable) "native_file" else if (std.mem.eql(u8, file.logical_path, options.verified_manifest.?.path)) "table_manifest" else "portable_shard",
            .size_bytes = file.size_bytes,
            .sha256 = &file.sha256_hex,
        };
    }
    var source_blobs = std.ArrayListUnmanaged(SourceBlob).empty;
    defer source_blobs.deinit(alloc);
    try source_blobs.ensureTotalCapacity(alloc, files.items.len);
    for (files.items, 0..) |*file, source_index| {
        if (source_index % 256 == 0) try cancellation.check();
        source_blobs.appendAssumeCapacity(.{
            .sha256 = file.sha256,
            .size_bytes = file.size_bytes,
            .source_index = source_index,
            .included = switch (options.capture) {
                .full => true,
                .delta => |base| !base.containsBlob(&file.sha256_hex),
            },
        });
    }
    stable_sort.sort(SourceBlob, source_blobs.items, {}, struct {
        fn lessThan(_: void, lhs: SourceBlob, rhs: SourceBlob) bool {
            return std.mem.order(u8, &lhs.sha256, &rhs.sha256) == .lt;
        }
    }.lessThan);
    var unique_len: usize = 0;
    for (source_blobs.items) |candidate| {
        try cancellation.check();
        if (unique_len > 0 and std.mem.eql(u8, &source_blobs.items[unique_len - 1].sha256, &candidate.sha256)) {
            if (source_blobs.items[unique_len - 1].size_bytes != candidate.size_bytes or
                source_blobs.items[unique_len - 1].included != candidate.included)
                return error.InvalidBackupManifest;
            // Only one copy is emitted. Check the remaining source paths too
            // so a damaged repository shard cannot hide behind deduplication.
            if (portable) {
                const duplicate = files.items[candidate.source_index];
                const file = try openBundleSource(io, source_root, duplicate.logical_path);
                defer file.close(io);
                var hash = Sha256.init(.{});
                try @import("../api/backups.zig").hashFileContentsCancellable(io, file, duplicate.stat, &hash, cancellation);
                if (!std.mem.eql(u8, &hash.finalResult(), &candidate.sha256)) return error.BackupArtifactIntegrityMismatch;
            }
            continue;
        }
        source_blobs.items[unique_len] = candidate;
        unique_len += 1;
    }
    source_blobs.items.len = unique_len;

    const blobs = try alloc.alloc(bundle.BlobDescriptor, source_blobs.items.len);
    defer alloc.free(blobs);
    for (source_blobs.items, 0..) |blob, index| {
        if (index % 256 == 0) try cancellation.check();
        blobs[index] = .{
            .sha256 = &files.items[blob.source_index].sha256_hex,
            .logical_size_bytes = blob.size_bytes,
            .stored_size_bytes = blob.size_bytes,
            .included = blob.included,
        };
    }
    try cancellation.check();
    const manifest_bytes = try bundle.encodeManifestAlloc(alloc, .{
        .backup_id = options.backup_id,
        .table_name = options.table_name,
        .representation = if (portable) .portable_shards else .native,
        .mode = snapshot_mode,
        .parent_manifest_sha256 = parent_manifest_sha256,
        .created_at_unix_ns = options.created_at_unix_ns,
        .compatibility = .{ .storage_engine = if (portable) "" else options.storage_engine, .min_afb_reader = if (portable) bundle.portable_shards_reader_version else bundle.base_afb_reader_version },
        .objects = objects,
        .blobs = blobs,
    });
    defer alloc.free(manifest_bytes);

    try cancellation.check();
    var out: CountingOutput = .{ .writer = sink };
    try out.header(.{
        .format_version = backup_codec.format_version,
        .flags = 0,
        .created_at_ns = options.created_at_unix_ns,
        .backup_id = options.header_backup_id,
        .table_count = 1,
        .shard_count = if (portable) @intCast(options.portable_shards.len) else 1,
    });
    try out.block(.bundle_manifest, manifest_bytes);

    var footer_entries = std.ArrayListUnmanaged(bundle.FooterIndexEntry).empty;
    defer footer_entries.deinit(alloc);
    try footer_entries.ensureTotalCapacity(
        alloc,
        std.math.cast(u32, includedBlobCount(blobs)) orelse return error.BackupManifestTooLarge,
    );
    var chunk_buffer = try alloc.alloc(u8, bundle.native_chunk_target_bytes);
    defer alloc.free(chunk_buffer);
    var touched: usize = 0;
    defer std.crypto.secureZero(u8, chunk_buffer[0..touched]);

    for (source_blobs.items, 0..) |blob, ordinal| {
        try cancellation.check();
        if (!blob.included) continue;
        const source = files.items[blob.source_index];
        try footer_entries.append(alloc, .{
            .sha256 = blob.sha256,
            .header_offset = out.offset,
            .stored_size_bytes = blob.size_bytes,
        });
        const digest_hex = std.fmt.bytesToHex(blob.sha256, .lower);
        const blob_path = try std.fmt.allocPrint(alloc, "blobs/{s}", .{digest_hex});
        defer alloc.free(blob_path);
        const header_payload = try bundle.encodeBlobHeaderAlloc(alloc, .{
            .ordinal = @intCast(ordinal),
            .logical_path = blob_path,
            .role = "native_blob",
            .logical_size_bytes = blob.size_bytes,
            .stored_size_bytes = blob.size_bytes,
            .sha256 = blob.sha256,
        });
        defer alloc.free(header_payload);
        try out.block(.blob_header, header_payload);

        const file = try openBundleSource(io, source_root, source.logical_path);
        defer file.close(io);
        var offset: u64 = 0;
        var emitted_hasher = Sha256.init(.{});
        while (offset < blob.size_bytes) {
            try cancellation.check();
            const wanted: usize = @intCast(@min(@as(u64, chunk_buffer.len), blob.size_bytes - offset));
            touched = @max(touched, wanted);
            const read = try file.readPositionalAll(io, chunk_buffer[0..wanted], offset);
            if (read != wanted) return error.SourceFileChanged;
            emitted_hasher.update(chunk_buffer[0..wanted]);
            try out.blobChunk(@intCast(ordinal), offset, chunk_buffer[0..wanted]);
            offset += wanted;
        }
        var emitted_digest: [Sha256.digest_length]u8 = undefined;
        emitted_hasher.final(&emitted_digest);
        if (!std.mem.eql(u8, &emitted_digest, &blob.sha256)) return error.SourceFileChanged;
        const final_stat = try file.stat(io);
        if (!sameFileGeneration(source.stat, final_stat)) return error.SourceFileChanged;
    }

    try cancellation.check();
    const footer = try bundle.encodeFooterIndexAlloc(alloc, footer_entries.items);
    defer alloc.free(footer);
    const footer_offset = out.offset;
    try out.block(.footer_index, footer);
    const trailer = bundle.encodeTrailer(.{
        .footer_offset = footer_offset,
        .footer_payload_size = footer.len,
    });
    try cancellation.check();
    try sink.writeAll(&trailer);
}

fn openBundleSource(io: std.Io, root: []const u8, relative: []const u8) !std.Io.File {
    try bundle.validateRelativePath(relative);
    var dir = try std.Io.Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
    defer dir.close(io);
    var parts = std.mem.splitScalar(u8, relative, '/');
    var part = parts.next().?;
    while (parts.next()) |next| {
        const child = try dir.openDir(io, part, .{ .follow_symlinks = false });
        dir.close(io);
        dir = child;
        part = next;
    }
    return dir.openFile(io, part, .{ .follow_symlinks = false, .allow_directory = false });
}

// A portable server manifest already holds the SHA-256 of each shard. Open
// only its named files and verify the digest as the archive sink consumes them.
fn collectPortableShardFiles(alloc: std.mem.Allocator, io: std.Io, root: []const u8, options: PackOptions) !std.ArrayListUnmanaged(SourceFile) {
    const metadata = options.verified_manifest orelse return error.InvalidBackupManifest;
    if (options.capture != .full or options.portable_shards.len < 2 or options.portable_shards.len >= bundle.max_objects)
        return error.InvalidBackupManifest;
    var files = std.ArrayListUnmanaged(SourceFile).empty;
    errdefer {
        for (files.items) |*file| file.deinit(alloc);
        files.deinit(alloc);
    }
    try files.ensureTotalCapacity(alloc, options.portable_shards.len + 1);
    for (0..options.portable_shards.len + 1) |i| {
        try options.cancellation.check();
        const shard = if (i == 0) null else options.portable_shards[i - 1];
        const path = if (shard) |entry| entry.path else metadata.path;
        var digest = metadata.sha256;
        if (shard) |entry| {
            try bundle.validateSha256(entry.digest);
            _ = try std.fmt.hexToBytes(&digest, entry.digest);
        }
        const file = try openBundleSource(io, root, path);
        defer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file) return error.UnsupportedFileType;
        if (shard) |entry| if (stat.size != entry.size) return error.BackupArtifactIntegrityMismatch;
        files.appendAssumeCapacity(.{ .logical_path = try alloc.dupe(u8, path), .size_bytes = stat.size, .sha256 = digest, .sha256_hex = std.fmt.bytesToHex(digest, .lower), .stat = stat });
    }
    stable_sort.sort(SourceFile, files.items, {}, struct {
        fn less(_: void, a: SourceFile, b: SourceFile) bool {
            return std.mem.lessThan(u8, a.logical_path, b.logical_path);
        }
    }.less);
    for (files.items[1..], files.items[0 .. files.items.len - 1]) |file, previous| {
        if (std.mem.eql(u8, file.logical_path, previous.logical_path)) return error.InvalidBackupManifest;
    }
    return files;
}

fn sourceFileLowerBound(files: []const SourceFile, key: []const u8) usize {
    var lo: usize = 0;
    var hi = files.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (std.mem.lessThan(u8, files[mid].logical_path, key)) lo = mid + 1 else hi = mid;
    }
    return lo;
}

fn verifyNativeTreeGeneration(alloc: std.mem.Allocator, files: []const SourceFile, tree: VerifiedNativeTree, cancellation: CancellationToken) !void {
    try cancellation.check();
    const backups = @import("../api/backups.zig");
    const prefix = try std.fmt.allocPrint(alloc, "{s}/", .{tree.path});
    defer alloc.free(prefix);
    const start = sourceFileLowerBound(files, prefix);
    var end = start;
    while (end < files.len and std.mem.startsWith(u8, files[end].logical_path, prefix)) : (end += 1) {}
    var hasher = Sha256.init(.{});
    backups.hashArtifactU64(&hasher, @intCast(end - start));
    for (files[start..end], 0..) |file, index| {
        if (index % 256 == 0) try cancellation.check();
        backups.hashArtifactBytes(&hasher, file.logical_path[prefix.len..]);
        backups.hashLocalArtifactStat(&hasher, file.stat);
    }
    var digest: [Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    if (!std.mem.eql(u8, &digest, &tree.stat_digest)) return error.SourceFileChanged;
}

fn collectSourceFiles(
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    selected_roots: []const []const u8,
    native_inventory: *const NativeDigestInventory,
    cancellation: CancellationToken,
) !std.ArrayListUnmanaged(SourceFile) {
    try cancellation.check();
    var result = std.ArrayListUnmanaged(SourceFile).empty;
    errdefer {
        for (result.items) |*file| file.deinit(alloc);
        result.deinit(alloc);
    }
    var dir = if (std.fs.path.isAbsolute(root))
        try std.Io.Dir.openDirAbsolute(io, root, .{ .iterate = true, .follow_symlinks = false })
    else
        try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true, .follow_symlinks = false });
    defer dir.close(io);
    var walker = try dir.walk(alloc);
    defer walker.deinit();
    // The first block must contain the complete native inventory. Reject a
    // source as soon as its worst-case JSON representation cannot fit instead
    // of collecting an arbitrarily large file list only to fail encoding.
    var manifest_budget_used: usize = 16 * 1024;
    while (try walker.next(io)) |entry| {
        try cancellation.check();
        switch (entry.kind) {
            .directory => {},
            .file => {
                if (!pathSelected(entry.path, selected_roots)) continue;
                if (result.items.len >= bundle.max_objects) return error.BackupManifestTooLarge;
                try bundle.validateRelativePath(entry.path);
                const logical_path = try normalizedPathAlloc(alloc, entry.path);
                errdefer alloc.free(logical_path);
                const escaped_path_budget = std.math.mul(usize, logical_path.len, 6) catch
                    return error.BackupManifestTooLarge;
                const descriptor_budget = std.math.add(usize, escaped_path_budget, 512) catch
                    return error.BackupManifestTooLarge;
                manifest_budget_used = std.math.add(usize, manifest_budget_used, descriptor_budget) catch
                    return error.BackupManifestTooLarge;
                if (manifest_budget_used > bundle.max_manifest_bytes)
                    return error.BackupManifestTooLarge;
                const absolute_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, entry.path });
                defer alloc.free(absolute_path);
                var file = if (std.fs.path.isAbsolute(absolute_path))
                    try std.Io.Dir.openFileAbsolute(io, absolute_path, .{})
                else
                    try std.Io.Dir.cwd().openFile(io, absolute_path, .{});
                defer file.close(io);
                const stat = try file.stat(io);
                const inventory_entry = native_inventory.entries.get(logical_path);
                if (inventory_entry) |known| if (known.size_bytes != stat.size)
                    return error.SourceFileChanged;
                var digest: [Sha256.digest_length]u8 = undefined;
                if (inventory_entry) |known| {
                    digest = known.sha256;
                    if (!sameFileGeneration(stat, try file.stat(io))) return error.SourceFileChanged;
                } else {
                    var hasher = Sha256.init(.{});
                    try @import("../api/backups.zig").hashFileContentsCancellable(io, file, stat, &hasher, cancellation);
                    hasher.final(&digest);
                }
                try result.append(alloc, .{
                    .logical_path = logical_path,
                    .size_bytes = stat.size,
                    .sha256 = digest,
                    .sha256_hex = std.fmt.bytesToHex(digest, .lower),
                    .stat = stat,
                });
            },
            else => return error.UnsupportedFileType,
        }
    }
    stable_sort.sort(SourceFile, result.items, {}, struct {
        fn lessThan(_: void, lhs: SourceFile, rhs: SourceFile) bool {
            return std.mem.order(u8, lhs.logical_path, rhs.logical_path) == .lt;
        }
    }.lessThan);
    return result;
}

/// Native capture already hashed every immutable artifact before publishing
/// its generation manifest. Reuse that authenticated inventory so packing
/// streams large LSM/index files once instead of reading the entire snapshot
/// once to hash and again to emit. Files outside a native generation (for
/// example table metadata) retain the ordinary hash pass.
fn loadNativeDigestInventory(
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    selected_roots: []const []const u8,
    cancellation: CancellationToken,
) !NativeDigestInventory {
    var result = NativeDigestInventory{};
    errdefer result.deinit(alloc);
    if (selected_roots.len == 0) {
        try loadOneNativeDigestInventory(alloc, io, root, "", &result, cancellation);
    } else {
        for (selected_roots) |selected| {
            try loadOneNativeDigestInventory(alloc, io, root, selected, &result, cancellation);
        }
    }
    return result;
}

fn loadOneNativeDigestInventory(
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []const u8,
    relative_root: []const u8,
    result: *NativeDigestInventory,
    cancellation: CancellationToken,
) !void {
    try cancellation.check();
    const manifest_path = if (relative_root.len == 0)
        try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, native_backup.manifest_file_name })
    else
        try std.fmt.allocPrint(alloc, "{s}/{s}/{s}", .{ root, relative_root, native_backup.manifest_file_name });
    defer alloc.free(manifest_path);
    var file = if (std.fs.path.isAbsolute(manifest_path))
        std.Io.Dir.openFileAbsolute(io, manifest_path, .{}) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => return,
            else => return err,
        }
    else
        std.Io.Dir.cwd().openFile(io, manifest_path, .{}) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => return,
            else => return err,
        };
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.size == 0 or stat.size > native_backup.max_manifest_bytes)
        return error.InvalidNativeBackupManifest;
    const encoded = read: {
        const raw = try alloc.alloc(u8, @intCast(stat.size));
        errdefer alloc.free(raw);
        var offset: usize = 0;
        while (offset < raw.len) {
            try cancellation.check();
            const chunk = raw[offset..][0..@min(raw.len - offset, io_buffer_bytes)];
            if (try file.readPositionalAll(io, chunk, offset) != chunk.len) return error.SourceFileChanged;
            offset += chunk.len;
        }
        try cancellation.check();
        if (!sameFileGeneration(stat, try file.stat(io))) return error.SourceFileChanged;
        break :read raw;
    };
    var loaded = try native_backup.parseOwnedManifestBytes(alloc, encoded);
    defer loaded.deinit();
    for (loaded.value().artifacts) |artifact| {
        try cancellation.check();
        const logical_path = if (relative_root.len == 0)
            try normalizedPathAlloc(alloc, artifact.path)
        else blk: {
            const joined = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ relative_root, artifact.path });
            defer alloc.free(joined);
            break :blk try normalizedPathAlloc(alloc, joined);
        };
        errdefer alloc.free(logical_path);
        var digest: [Sha256.digest_length]u8 = undefined;
        _ = std.fmt.hexToBytes(&digest, artifact.sha256) catch return error.InvalidNativeBackupManifest;
        const inserted = try result.entries.getOrPut(alloc, logical_path);
        if (inserted.found_existing) {
            if (inserted.value_ptr.size_bytes != artifact.size_bytes or
                !std.mem.eql(u8, &inserted.value_ptr.sha256, &digest))
                return error.InvalidNativeBackupManifest;
            alloc.free(logical_path);
            continue;
        }
        inserted.value_ptr.* = .{ .size_bytes = artifact.size_bytes, .sha256 = digest };
    }
}

fn pathSelected(path: []const u8, selected_roots: []const []const u8) bool {
    if (selected_roots.len == 0) return true;
    for (selected_roots) |root| {
        if (std.mem.eql(u8, path, root)) return true;
        if (path.len > root.len and std.mem.startsWith(u8, path, root) and
            (path[root.len] == '/' or path[root.len] == std.fs.path.sep))
            return true;
    }
    return false;
}

fn normalizedPathAlloc(alloc: std.mem.Allocator, path: []const u8) ![]u8 {
    const owned = try alloc.dupe(u8, path);
    if (std.fs.path.sep != '/') for (owned) |*char| if (char.* == std.fs.path.sep) {
        char.* = '/';
    };
    return owned;
}

fn sameFileGeneration(lhs: std.Io.File.Stat, rhs: std.Io.File.Stat) bool {
    return lhs.inode == rhs.inode and lhs.size == rhs.size and
        std.meta.eql(lhs.mtime, rhs.mtime) and std.meta.eql(lhs.ctime, rhs.ctime);
}

/// Exact parent content provider used only for blobs omitted by an AFB2 delta.
/// Implementations may stream from a repository, another bundle, or a local
/// content cache, but must materialize precisely the requested digest.
pub const NativeBaseBlobSource = struct {
    manifest_sha256: []const u8,
    context: *anyopaque,
    materialize: *const fn (
        context: *anyopaque,
        alloc: std.mem.Allocator,
        io: std.Io,
        sha256: []const u8,
        logical_size_bytes: u64,
        destination_path: []const u8,
    ) anyerror!void,
};

/// Extracts a self-contained native AFB2 bundle into a new staging directory.
/// The destination must not exist. On any failure it is removed recursively.
pub fn extractNativeFileToStagingDirectory(
    alloc: std.mem.Allocator,
    io: std.Io,
    source: std.Io.File,
    source_size: u64,
    staging_root: []const u8,
) !void {
    return try extractNativeFileToStagingDirectoryWithBase(
        alloc,
        io,
        source,
        source_size,
        staging_root,
        null,
    );
}

/// Extracts full or delta native AFB2. A delta is admitted only with a source
/// pinned to the exact parent manifest digest declared by the bundle.
pub fn extractNativeFileToStagingDirectoryWithBase(
    alloc: std.mem.Allocator,
    io: std.Io,
    source: std.Io.File,
    source_size: u64,
    staging_root: []const u8,
    base: ?NativeBaseBlobSource,
) !void {
    return extractNativeFileToStagingDirectoryOptions(alloc, io, source, source_size, staging_root, base, .none, false, backup_codec.max_block_payload_bytes);
}

/// Cancellable inspection uses private scratch; existing restore entry points
/// retain their portable path handling and default directory permissions.
pub fn extractNativeFileToStagingDirectoryCancellable(alloc: std.mem.Allocator, io: std.Io, source: std.Io.File, source_size: u64, staging_root: []const u8, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    return extractNativeFileToStagingDirectoryCancellableLimited(alloc, io, source, source_size, staging_root, cancellation, backup_codec.max_block_payload_bytes);
}

pub fn extractNativeFileToStagingDirectoryCancellableLimited(alloc: std.mem.Allocator, io: std.Io, source: std.Io.File, source_size: u64, staging_root: []const u8, cancellation: @import("antfly_cancellation").CancellationToken, max_block_bytes: usize) !void {
    return extractNativeFileToStagingDirectoryOptions(alloc, io, source, source_size, staging_root, null, cancellation, true, max_block_bytes);
}

fn extractNativeFileToStagingDirectoryOptions(alloc: std.mem.Allocator, io: std.Io, source: std.Io.File, source_size: u64, staging_root: []const u8, base: ?NativeBaseBlobSource, cancellation: @import("antfly_cancellation").CancellationToken, private_scratch: bool, max_block_bytes: usize) !void {
    return extractReaderToStagingDirectory(alloc, io, backup_codec.FileReader.init(io, source, source_size), staging_root, base, cancellation, private_scratch, max_block_bytes);
}

pub fn extractReaderToStagingDirectory(alloc: std.mem.Allocator, io: std.Io, source: backup_codec.FileReader, staging_root: []const u8, base: ?NativeBaseBlobSource, cancellation: @import("antfly_cancellation").CancellationToken, private_scratch: bool, max_block_bytes: usize) !void {
    try cancellation.check();
    if (pathExists(io, staging_root)) return error.PathAlreadyExists;
    const blob_root = try std.fmt.allocPrint(alloc, "{s}.afb2-blobs", .{staging_root});
    defer alloc.free(blob_root);
    if (pathExists(io, blob_root)) return error.PathAlreadyExists;
    if (private_scratch) try createPrivateExtractionDirectory(io, staging_root) else try fs_paths.createDirPathPortable(io, staging_root);
    errdefer std.Io.Dir.cwd().deleteTree(io, staging_root) catch {};
    if (private_scratch) try createPrivateExtractionDirectory(io, blob_root) else try fs_paths.createDirPathPortable(io, blob_root);
    defer std.Io.Dir.cwd().deleteTree(io, blob_root) catch {};

    var reader = source;
    const trailer = try readTrailerFromReader(&reader);
    reader.size -= bundle.trailer_size;
    reader.max_block_bytes = max_block_bytes;
    var parsed_manifest = try readManifestAtCursor(alloc, &reader);
    defer parsed_manifest.deinit();
    try bundle.validateReadablePayloadFeatures(parsed_manifest.value);
    if (parsed_manifest.value.representation == .portable)
        return error.BackupArtifactFormatMismatch;
    switch (parsed_manifest.value.mode) {
        .full => if (base != null) return error.UnexpectedBackupBase,
        .delta => {
            const required = parsed_manifest.value.parent_manifest_sha256.?;
            const supplied = base orelse return error.BackupBaseRequired;
            try bundle.validateSha256(supplied.manifest_sha256);
            if (!std.mem.eql(u8, required, supplied.manifest_sha256))
                return error.BackupBaseMismatch;
        },
    }

    try scanIncludedBlobs(alloc, io, &reader, trailer, parsed_manifest.value, cancellation, .{ .directory = blob_root });

    for (parsed_manifest.value.blobs) |blob| {
        try cancellation.check();
        const blob_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ blob_root, blob.sha256 });
        defer alloc.free(blob_path);
        if (!blob.included) {
            const source_base = base orelse return error.BackupBaseRequired;
            try source_base.materialize(
                source_base.context,
                alloc,
                io,
                blob.sha256,
                blob.logical_size_bytes,
                blob_path,
            );
            // Included blobs were authenticated while their chunks streamed to
            // disk. Only externally materialized parent blobs need this second
            // read before entering the staged generation.
            try verifyFileDigest(io, blob_path, blob.logical_size_bytes, blob.sha256);
        }
    }

    var blob_reference_counts = std.StringHashMapUnmanaged(usize).empty;
    defer blob_reference_counts.deinit(alloc);
    try blob_reference_counts.ensureTotalCapacity(
        alloc,
        std.math.cast(u32, parsed_manifest.value.blobs.len) orelse return error.BackupManifestTooLarge,
    );
    for (parsed_manifest.value.objects) |object| {
        try cancellation.check();
        const result = blob_reference_counts.getOrPutAssumeCapacity(object.sha256);
        if (!result.found_existing) result.value_ptr.* = 0;
        result.value_ptr.* = std.math.add(usize, result.value_ptr.*, 1) catch
            return error.BackupManifestTooLarge;
    }
    for (parsed_manifest.value.objects) |object| {
        try cancellation.check();
        const blob_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ blob_root, object.sha256 });
        defer alloc.free(blob_path);
        const destination = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ staging_root, object.logical_path });
        defer alloc.free(destination);
        if (std.fs.path.dirname(destination)) |parent| try fs_paths.createDirPathPortable(io, parent);
        // Earlier references receive independent files. The final reference
        // can take the verified blob itself, including when it was shared.
        const remaining = blob_reference_counts.getPtr(object.sha256).?;
        remaining.* -= 1;
        if (remaining.* == 0)
            try renameFilePortable(io, blob_path, destination)
        else
            try copyFileBoundedCancellable(io, blob_path, destination, object.size_bytes, cancellation);
    }
    try fs_paths.syncDirPortable(io, staging_root);
}

/// A clear bundle has no AFE frame tags. Pin the wire pages consumed by
/// the sequential inventory scan, then expose only those verified bytes to
/// positional blob readers. The digest table costs 128 KiB per GiB regardless
/// of how many tiny chunks the input uses. This pins a generation in memory,
/// and does not establish the origin of an unsigned archive.
const ClearPages = struct {
    const Digest = [Sha256.digest_length]u8;
    source: backup_codec.FileReader,
    start: u64,
    end: u64,
    digests: []Digest,
    admitted: usize = 0,
    cached: ?usize = null,
    buffer: [io_buffer_bytes]u8 = undefined,

    fn create(a: std.mem.Allocator, source: backup_codec.FileReader, start: u64, end: u64) !*ClearPages {
        if (start >= end) return error.IncompleteBackupInventory;
        const count = std.math.cast(usize, try std.math.divCeil(u64, end - start, io_buffer_bytes)) orelse return error.BackupArtifactTooLarge;
        const self = try a.create(ClearPages);
        errdefer a.destroy(self);
        self.* = .{ .source = source, .start = start, .end = end, .digests = try a.alloc(Digest, count) };
        return self;
    }

    fn destroy(self: *ClearPages, a: std.mem.Allocator) void {
        std.crypto.secureZero(u8, &self.buffer);
        a.free(self.digests);
        a.destroy(self);
    }

    fn load(self: *ClearPages, page: usize) !void {
        if (self.cached == page) return;
        self.cached = null;
        const offset = self.start + @as(u64, page) * io_buffer_bytes;
        const length: usize = @intCast(@min(self.end - offset, io_buffer_bytes));
        const bytes = self.buffer[0..length];
        if (try self.source.readAt(bytes, offset) != length) return error.SourceFileChanged;
        var digest: Digest = undefined;
        Sha256.hash(bytes, &digest, .{});
        if (page == self.admitted) {
            self.digests[page] = digest;
            self.admitted += 1;
        } else if (page > self.admitted or !std.mem.eql(u8, &digest, &self.digests[page])) {
            return error.SourceFileChanged;
        }
        self.cached = page;
    }

    fn read(ctx: *anyopaque, out: []u8, offset: u64) !usize {
        const self: *ClearPages = @ptrCast(@alignCast(ctx));
        if (offset < self.start or offset > self.end or out.len > self.end - offset)
            return error.SourceFileChanged;
        var copied: usize = 0;
        while (copied < out.len) {
            const pos = offset - self.start + copied;
            const inside: usize = @intCast(pos % io_buffer_bytes);
            try self.load(@intCast(pos / io_buffer_bytes));
            const n = @min(io_buffer_bytes - inside, out.len - copied);
            @memcpy(out[copied..][0..n], self.buffer[inside..][0..n]);
            copied += n;
        }
        return copied;
    }
};

/// Logical files in a full native or portable-shard bundle. The outer
/// descriptor and archive key stay mounted for the lifetime of the index.
pub const FileBundleIndex = struct {
    const Anchor = struct { logical: u64, wire: u64, plain_bytes: u32, data_offset: u64 };
    const Span = struct { first: usize = 0, count: usize = 0 };

    alloc: std.mem.Allocator,
    source: backup_codec.FileReader,
    manifest: bundle.ParsedManifest,
    spans: []Span,
    clear_pages: ?*ClearPages = null,
    anchors: std.ArrayList(Anchor) = .empty,
    cancellation: @import("antfly_cancellation").CancellationToken,

    pub fn init(alloc: std.mem.Allocator, source: backup_codec.FileReader, max_block_bytes: usize, cancellation: @import("antfly_cancellation").CancellationToken) !FileBundleIndex {
        try cancellation.check();
        var reader = source;
        const trailer = try readTrailerFromReader(&reader);
        reader.size -= bundle.trailer_size;
        reader.max_block_bytes = max_block_bytes;
        var manifest = try readManifestAtCursor(alloc, &reader);
        errdefer manifest.deinit();
        if (manifest.value.mode != .full or manifest.value.representation == .portable) return error.BackupArtifactFormatMismatch;
        try bundle.validateReadablePayloadFeatures(manifest.value);
        if (manifest.value.representation == .native) {
            // A file cannot also be a directory in a restored native tree.
            // Parents precede their children in the canonical object order.
            var files: std.StringHashMapUnmanaged(void) = .empty;
            defer files.deinit(alloc);
            try files.ensureTotalCapacity(alloc, @intCast(manifest.value.objects.len));
            for (manifest.value.objects) |object| {
                try cancellation.check();
                var parent = std.fs.path.dirnamePosix(object.logical_path);
                while (parent) |path| : (parent = std.fs.path.dirnamePosix(path)) {
                    if (files.contains(path)) return error.InvalidBackupManifest;
                }
                files.putAssumeCapacity(object.logical_path, {});
            }
        }
        const spans = try alloc.alloc(Span, manifest.value.blobs.len);
        errdefer alloc.free(spans);
        @memset(spans, .{});
        var self: FileBundleIndex = .{ .alloc = alloc, .source = source, .manifest = manifest, .spans = spans, .cancellation = cancellation };
        errdefer self.anchors.deinit(alloc);
        if (source.encrypted == null) self.clear_pages = try ClearPages.create(alloc, source, reader.pos, reader.size);
        errdefer if (self.clear_pages) |pages| pages.destroy(alloc);
        if (self.clear_pages) |pages| {
            reader.view = .{ .context = pages, .read = ClearPages.read };
            self.source.view = reader.view;
        }
        try scanIncludedBlobs(alloc, source.io, &reader, trailer, manifest.value, cancellation, .{ .index = &self });
        if (self.clear_pages) |pages| {
            if (pages.admitted != pages.digests.len) return error.IncompleteBackupInventory;
            pages.cached = null;
        }
        if (source.encrypted) |encrypted| try encrypted.checkUnchanged();
        return self;
    }

    pub fn deinit(self: *FileBundleIndex) void {
        if (self.clear_pages) |pages| pages.destroy(self.alloc);
        self.manifest.deinit();
        self.alloc.free(self.spans);
        self.anchors.deinit(self.alloc);
        self.* = undefined;
    }

    fn noteChunk(self: *FileBundleIndex, ordinal: u32, logical: u64, wire: u64, payload_offset: ?u64, len: usize) !void {
        const span = &self.spans[ordinal];
        if (span.count == 0) {
            span.first = self.anchors.items.len;
        } else {
            const last = self.anchors.items[self.anchors.items.len - 1];
            if (wire - last.wire < bundle.native_chunk_target_bytes and logical - last.logical < bundle.native_chunk_target_bytes) return;
        }
        try self.anchors.append(self.alloc, .{
            .logical = logical,
            .wire = wire,
            .plain_bytes = if (payload_offset != null) @intCast(len) else 0,
            .data_offset = if (payload_offset) |at| at + bundle.blob_chunk_prefix_bytes else 0,
        });
        span.count += 1;
    }

    pub fn openBlob(self: *const FileBundleIndex, digest: []const u8, size: u64) !Blob {
        const ordinal = bundle.blobIndex(self.manifest.value.blobs, digest) orelse return error.BackupArtifactMissing;
        if (self.manifest.value.blobs[ordinal].logical_size_bytes != size) return error.BackupArtifactIntegrityMismatch;
        const span = self.spans[ordinal];
        if (size != 0 and span.count == 0) return error.IncompleteBackupInventory;
        return .{ .index = self, .anchors = self.anchors.items[span.first..][0..span.count], .ordinal = ordinal, .size = size };
    }

    pub const Blob = struct {
        index: *const FileBundleIndex,
        anchors: []const Anchor,
        ordinal: usize,
        size: u64,
        block: ?[]u8 = null,
        start: u64 = 0,
        next_wire: u64 = 0,

        pub fn deinit(self: *Blob) void {
            if (self.block) |bytes| {
                std.crypto.secureZero(u8, bytes);
                self.index.alloc.free(bytes);
                self.block = null;
            }
        }

        pub fn reader(self: *Blob) backup_codec.FileReader {
            var result = backup_codec.FileReader.init(self.index.source.io, self.index.source.file, self.size);
            result.view = .{ .context = self, .read = read };
            return result;
        }

        fn read(ptr: *anyopaque, out: []u8, offset: u64) !usize {
            const self: *Blob = @ptrCast(@alignCast(ptr));
            const count: usize = @intCast(@min(out.len, self.size -| offset));
            var copied: usize = 0;
            while (copied < count) {
                const pos = offset + copied;
                const anchor = self.anchorAt(pos);
                // The admission pass verified the frame CRC and the whole blob
                // digest. AFE tags or pinned wire pages verify these bytes on
                // demand, so uncompressed chunks need no decode buffer.
                const inside = pos - anchor.logical;
                if (inside < anchor.plain_bytes) {
                    try self.index.cancellation.check();
                    const n: usize = @intCast(@min(count - copied, anchor.plain_bytes - inside));
                    if (try self.index.source.readAt(out[copied..][0..n], anchor.data_offset + inside) != n) return error.SourceFileChanged;
                    copied += n;
                    continue;
                }
                try self.load(pos, anchor);
                const data = self.block.?[bundle.blob_chunk_prefix_bytes..];
                const start: usize = @intCast(pos - self.start);
                const n = @min(count - copied, data.len - start);
                @memcpy(out[copied..][0..n], data[start..][0..n]);
                copied += n;
            }
            return copied;
        }

        fn anchorAt(self: *const Blob, pos: u64) Anchor {
            var low: usize = 0;
            var high = self.anchors.len;
            while (low + 1 < high) {
                const mid = low + (high - low) / 2;
                if (self.anchors[mid].logical <= pos) low = mid else high = mid;
            }
            return self.anchors[low];
        }

        fn load(self: *Blob, pos: u64, anchor: Anchor) !void {
            if (self.block) |bytes| {
                if (pos >= self.start and pos - self.start < bytes.len - bundle.blob_chunk_prefix_bytes) return;
            }
            var cursor = self.index.source;
            cursor.pos = anchor.wire;
            var logical = anchor.logical;
            if (self.block) |bytes| {
                const end = self.start + bytes.len - bundle.blob_chunk_prefix_bytes;
                if (end >= logical and end <= pos) {
                    logical = end;
                    cursor.pos = self.next_wire;
                }
                self.deinit();
            }
            while (true) {
                try self.index.cancellation.check();
                const frame = try cursor.readBlockLimited(self.index.alloc, bundle.blob_chunk_prefix_bytes + bundle.native_chunk_target_bytes);
                var take = false;
                defer if (!take) {
                    std.crypto.secureZero(u8, @constCast(frame.payload));
                    self.index.alloc.free(frame.payload);
                };
                if (frame.block_type != .blob_chunk) return error.InvalidNativeFileChunk;
                const chunk = try bundle.decodeBlobChunk(frame.payload);
                if (chunk.ordinal != self.ordinal or chunk.offset != logical or chunk.bytes.len > self.size -| logical) return error.InvalidNativeFileChunk;
                if (pos - logical < chunk.bytes.len) {
                    self.start = logical;
                    self.next_wire = cursor.pos;
                    self.block = @constCast(frame.payload);
                    take = true;
                    return;
                }
                logical += chunk.bytes.len;
            }
        }
    };
};

const BlobScanOutput = union(enum) { directory: []const u8, index: *FileBundleIndex };

fn scanIncludedBlobs(alloc: std.mem.Allocator, io: std.Io, reader: *backup_codec.FileReader, trailer: bundle.Trailer, manifest: bundle.Manifest, cancellation: @import("antfly_cancellation").CancellationToken, output: BlobScanOutput) !void {
    var next_blob_index = nextIncludedBlobIndex(manifest.blobs, 0);
    var footer_seen = false;
    var observed_footer = std.ArrayListUnmanaged(bundle.FooterIndexEntry).empty;
    defer observed_footer.deinit(alloc);
    var current: ?ExtractingBlob = null;
    defer if (current) |*active| {
        if (active.file) |file| file.close(io);
        active.header.deinit(alloc);
    };

    while (reader.hasRemaining()) {
        try cancellation.check();
        const block_offset = reader.pos;
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);
        switch (block.block_type) {
            .blob_header => {
                try finishExtractedBlob(alloc, io, &current);
                var blob_header = try bundle.decodeBlobHeader(alloc, block.payload);
                errdefer blob_header.deinit(alloc);
                const blob_index = next_blob_index orelse return error.IncompleteBackupInventory;
                const descriptor = manifest.blobs[blob_index];
                if (blob_header.ordinal != blob_index or blob_header.compression != descriptor.compression)
                    return error.InvalidBackupManifest;
                const expected_hex = std.fmt.bytesToHex(blob_header.sha256, .lower);
                const expected_blob_path = try std.fmt.allocPrint(alloc, "blobs/{s}", .{expected_hex});
                defer alloc.free(expected_blob_path);
                if (!std.mem.eql(u8, descriptor.sha256, &expected_hex) or
                    !std.mem.eql(u8, expected_blob_path, blob_header.logical_path) or
                    !std.mem.eql(u8, blob_header.role, "native_blob") or
                    descriptor.logical_size_bytes != blob_header.logical_size_bytes or
                    descriptor.stored_size_bytes != blob_header.stored_size_bytes)
                    return error.BackupArtifactIntegrityMismatch;
                try observed_footer.append(alloc, .{
                    .sha256 = blob_header.sha256,
                    .header_offset = block_offset,
                    .stored_size_bytes = blob_header.stored_size_bytes,
                });
                const file = switch (output) {
                    .directory => |dir| file: {
                        const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ dir, descriptor.sha256 });
                        defer alloc.free(path);
                        break :file try fs_paths.createFilePortable(io, path, .{ .truncate = true, .exclusive = true });
                    },
                    .index => null,
                };
                current = .{ .header = blob_header, .file = file, .hasher = Sha256.init(.{}), .written = 0 };
                next_blob_index = nextIncludedBlobIndex(manifest.blobs, blob_index + 1);
            },
            .blob_chunk => {
                const active = if (current) |*value| value else return error.InvalidBackupManifest;
                const chunk = try bundle.decodeBlobChunk(block.payload);
                if (chunk.ordinal != active.header.ordinal or chunk.offset != active.written or
                    chunk.bytes.len > active.header.stored_size_bytes -| active.written)
                    return error.InvalidNativeFileChunk;
                switch (output) {
                    .directory => try active.file.?.writePositionalAll(io, chunk.bytes, active.written),
                    .index => |index| try index.noteChunk(chunk.ordinal, chunk.offset, block_offset, reader.plain_payload_offset, chunk.bytes.len),
                }
                active.hasher.update(chunk.bytes);
                active.written += chunk.bytes.len;
            },
            .footer_index => {
                try finishExtractedBlob(alloc, io, &current);
                if (block_offset != trailer.footer_offset or block.payload.len != trailer.footer_payload_size)
                    return error.InvalidBundleFooter;
                const footer = try bundle.decodeFooterIndexAlloc(alloc, block.payload);
                defer alloc.free(footer);
                if (footer.len != observed_footer.items.len or
                    footer.len != includedBlobCount(manifest.blobs))
                    return error.InvalidBundleFooter;
                for (footer, observed_footer.items) |declared, observed| {
                    if (!std.meta.eql(declared, observed)) return error.InvalidBundleFooter;
                }
                footer_seen = true;
                if (reader.hasRemaining()) return error.InvalidBundleFooter;
            },
            else => return error.InvalidBackupManifest,
        }
    }
    try finishExtractedBlob(alloc, io, &current);
    if (!footer_seen or next_blob_index != null)
        return error.IncompleteBackupInventory;
}

fn nextIncludedBlobIndex(blobs: []const bundle.BlobDescriptor, start: usize) ?u32 {
    for (blobs[start..], start..) |blob, index| {
        if (blob.included) return @intCast(index);
    }
    return null;
}

fn includedBlobCount(blobs: []const bundle.BlobDescriptor) usize {
    var count: usize = 0;
    for (blobs) |blob| if (blob.included) {
        count += 1;
    };
    return count;
}

fn verifyFileDigest(io: std.Io, path: []const u8, expected_size: u64, expected_hex: []const u8) !void {
    var file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.size != expected_size) return error.BackupArtifactIntegrityMismatch;
    var hasher = Sha256.init(.{});
    var buffer: [io_buffer_bytes]u8 = undefined;
    var offset: u64 = 0;
    while (offset < stat.size) {
        const wanted: usize = @intCast(@min(@as(u64, buffer.len), stat.size - offset));
        const read = try file.readPositionalAll(io, buffer[0..wanted], offset);
        if (read != wanted) return error.BackupArtifactIntegrityMismatch;
        hasher.update(buffer[0..wanted]);
        offset += wanted;
    }
    var digest: [Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    const actual_hex = std.fmt.bytesToHex(digest, .lower);
    if (!std.mem.eql(u8, &actual_hex, expected_hex)) return error.BackupArtifactIntegrityMismatch;
}

fn copyFileBounded(io: std.Io, source_path: []const u8, destination_path: []const u8, size: u64) !void {
    return copyFileBoundedCancellable(io, source_path, destination_path, size, .none);
}

fn copyFileBoundedCancellable(io: std.Io, source_path: []const u8, destination_path: []const u8, size: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    var source = if (std.fs.path.isAbsolute(source_path))
        try std.Io.Dir.openFileAbsolute(io, source_path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, source_path, .{});
    defer source.close(io);
    var destination = try fs_paths.createFilePortable(io, destination_path, .{ .truncate = true, .exclusive = true });
    defer destination.close(io);
    var buffer: [io_buffer_bytes]u8 = undefined;
    var offset: u64 = 0;
    while (offset < size) {
        try cancellation.check();
        const wanted: usize = @intCast(@min(@as(u64, buffer.len), size - offset));
        const read = try source.readPositionalAll(io, buffer[0..wanted], offset);
        if (read != wanted) return error.BackupArtifactIntegrityMismatch;
        try destination.writePositionalAll(io, buffer[0..wanted], offset);
        offset += wanted;
    }
    try destination.sync(io);
}

fn renameFilePortable(io: std.Io, source_path: []const u8, destination_path: []const u8) !void {
    if (std.fs.path.isAbsolute(source_path) and std.fs.path.isAbsolute(destination_path))
        try std.Io.Dir.renameAbsolute(source_path, destination_path, io)
    else
        try std.Io.Dir.rename(std.Io.Dir.cwd(), source_path, std.Io.Dir.cwd(), destination_path, io);
}

fn finishExtractedBlob(
    alloc: std.mem.Allocator,
    io: std.Io,
    current: *?ExtractingBlob,
) !void {
    if (current.*) |*active| {
        if (active.written != active.header.stored_size_bytes) return error.BackupArtifactIntegrityMismatch;
        var actual: [Sha256.digest_length]u8 = undefined;
        active.hasher.final(&actual);
        if (!std.crypto.timing_safe.eql(@TypeOf(actual), actual, active.header.sha256))
            return error.BackupArtifactIntegrityMismatch;
        if (active.file) |file| {
            try file.sync(io);
            file.close(io);
        }
        active.header.deinit(alloc);
        current.* = null;
    }
}

fn createPrivateExtractionDirectory(io: std.Io, path: []const u8) !void {
    // Keep the shared path helper's support for symlinked absolute ancestors.
    // Create only the new leaf with private permissions, without a chmod window.
    if (std.fs.path.dirname(path)) |parent| try fs_paths.createDirPathPortable(io, parent);
    if (std.fs.path.isAbsolute(path)) {
        try std.Io.Dir.createDirAbsolute(io, path, .fromMode(0o700));
    } else {
        try std.Io.Dir.cwd().createDir(io, path, .fromMode(0o700));
    }
}

fn pathExists(io: std.Io, path: []const u8) bool {
    var dir = if (std.fs.path.isAbsolute(path))
        std.Io.Dir.openDirAbsolute(io, path, .{}) catch return false
    else
        std.Io.Dir.cwd().openDir(io, path, .{}) catch return false;
    dir.close(io);
    return true;
}

test "AFB2 native and portable exports stop between blob chunks and retry the same source" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const size = bundle.native_chunk_target_bytes + io_buffer_bytes;
    var digest: [32]u8 = undefined;
    {
        const payload = try a.alloc(u8, size);
        defer a.free(payload);
        @memset(payload, 'b');
        Sha256.hash(payload, &digest, .{});
        try tmp.dir.writeFile(io, .{ .sub_path = "first.afb", .data = payload });
    }
    const meta = "table metadata";
    try tmp.dir.writeFile(io, .{ .sub_path = "test-metadata.json", .data = meta });
    try tmp.dir.writeFile(io, .{ .sub_path = "second.afb", .data = "shard" });
    var meta_hash: [32]u8 = undefined;
    var second: [32]u8 = undefined;
    Sha256.hash(meta, &meta_hash, .{});
    Sha256.hash("shard", &second, .{});
    const shards = [_]PortableShardFile{
        .{ .path = "first.afb", .size = size, .digest = &std.fmt.bytesToHex(digest, .lower) },
        .{ .path = "second.afb", .size = 5, .digest = &std.fmt.bytesToHex(second, .lower) },
    };
    const Stop = struct {
        sink: *std.Io.Writer.Discarding,

        fn check(ptr: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            if (self.sink.fullCount() >= bundle.native_chunk_target_bytes) return error.DeadlineExceeded;
        }
    };
    for ([_]bool{ false, true }) |portable| {
        var sink = std.Io.Writer.Discarding.init(&.{});
        const stop: Stop = .{ .sink = &sink };
        var options: PackOptions = .{
            .backup_id = "test",
            .table_name = "docs",
            .portable_shards = if (portable) &shards else &.{},
            .verified_manifest = .{ .path = "test-metadata.json", .sha256 = meta_hash },
            .cancellation = .{ .ptr = &stop, .check_fn = Stop.check },
        };
        try std.testing.expectError(error.DeadlineExceeded, packFilePathsToWriter(a, io, root, &.{}, &sink.writer, options));
        try std.testing.expect(sink.fullCount() >= bundle.native_chunk_target_bytes and sink.fullCount() < size);
        var retry = std.Io.Writer.Discarding.init(&.{});
        options.cancellation = .none;
        try packFilePathsToWriter(a, io, root, &.{}, &retry.writer, options);
        try std.testing.expect(retry.fullCount() > size);
    }
}

test "AFB2 portable shard export verifies every deduplicated source and seals the reader floor" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const contents = "identical empty shard";
    const meta = "table metadata";
    try tmp.dir.writeFile(io, .{ .sub_path = "test-metadata.json", .data = meta });
    var meta_hash: [32]u8 = undefined;
    var shard_hash: [32]u8 = undefined;
    Sha256.hash(meta, &meta_hash, .{});
    Sha256.hash(contents, &shard_hash, .{});
    const digest = std.fmt.bytesToHex(shard_hash, .lower);
    var shards: [2]PortableShardFile = undefined;
    for ([_][]const u8{ "first.afb", "second.afb" }, &shards) |name, *entry| {
        try tmp.dir.writeFile(io, .{ .sub_path = name, .data = contents });
        entry.* = .{ .path = name, .size = contents.len, .digest = &digest };
    }
    const opts: PackOptions = .{ .backup_id = "test", .table_name = "docs", .portable_shards = &shards, .verified_manifest = .{ .path = "test-metadata.json", .sha256 = meta_hash } };
    const file = try tmp.dir.createFile(io, "packed", .{ .read = true });
    defer file.close(io);
    var buffer: [4096]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try packFilePathsToWriter(a, io, root, &.{}, &writer.interface, opts);
    try writer.end();
    var manifest = try readManifestFromFile(a, io, file, (try file.stat(io)).size);
    defer manifest.deinit();
    try std.testing.expectEqual(bundle.Representation.portable_shards, manifest.value.representation);
    try std.testing.expectEqual(bundle.portable_shards_reader_version, manifest.value.compatibility.min_afb_reader);
    try std.testing.expectEqual(@as(usize, 2), manifest.value.blobs.len);
    try std.testing.expectEqual(@as(usize, 3), manifest.value.objects.len);
    const staged = try std.fs.path.join(a, &.{ root, "restored" });
    defer a.free(staged);
    try extractNativeFileToStagingDirectory(a, io, file, (try file.stat(io)).size, staged);
    for ([_][]const u8{ "restored/first.afb", "restored/second.afb" }) |path| {
        const bytes = try tmp.dir.readFileAlloc(io, path, a, .limited(contents.len + 1));
        defer a.free(bytes);
        try std.testing.expectEqualStrings(contents, bytes);
    }
    // A restored shard may be changed independently even if its source
    // shared a blob with another shard.
    try tmp.dir.writeFile(io, .{ .sub_path = "restored/first.afb", .data = "changed" });
    const sibling = try tmp.dir.readFileAlloc(io, "restored/second.afb", a, .limited(contents.len + 1));
    defer a.free(sibling);
    try std.testing.expectEqualStrings(contents, sibling);
    var underdeclared = manifest.value;
    underdeclared.compatibility.min_afb_reader -= 1;
    try std.testing.expectError(error.InvalidBackupManifest, bundle.validateManifest(underdeclared));
    for (shards) |entry| {
        try tmp.dir.writeFile(io, .{ .sub_path = entry.path, .data = "X" ++ contents[1..] });
        var sink: std.Io.Writer.Allocating = .init(a);
        defer sink.deinit();
        if (packFilePathsToWriter(a, io, root, &.{}, &sink.writer, opts)) return error.TestUnexpectedResult else |err| switch (err) {
            error.BackupArtifactIntegrityMismatch, error.SourceFileChanged => {},
            else => return err,
        }
        try tmp.dir.writeFile(io, .{ .sub_path = entry.path, .data = contents });
    }
}

test "AFB2 native digest inventory accepts repeated entries and rejects conflicting generations" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    try tmp.dir.writeFile(io, .{ .sub_path = "store.bin", .data = "first" });
    _ = try native_backup.finalizeCapture(alloc, io, root, 1, &.{});
    var inventory = try loadNativeDigestInventory(alloc, io, root, &.{}, .none);
    defer inventory.deinit(alloc);
    const original = inventory.entries.get("store.bin") orelse return error.TestUnexpectedResult;
    try loadOneNativeDigestInventory(alloc, io, root, "", &inventory, .none);

    // A repeated root may change between reads. Neither an equal-length
    // substitution nor a size mismatch may replace the first owned entry.
    for ([_][]const u8{ "other", "longer" }) |replacement| {
        try tmp.dir.writeFile(io, .{ .sub_path = "store.bin", .data = replacement });
        _ = try native_backup.finalizeCapture(alloc, io, root, 2, &.{});
        try std.testing.expectError(error.InvalidNativeBackupManifest, loadOneNativeDigestInventory(alloc, io, root, "", &inventory, .none));
        try std.testing.expectEqual(1, inventory.entries.count());
        try std.testing.expectEqualDeep(original, inventory.entries.get("store.bin").?);
    }
}

test "AFB2 positional native reads reject substituted bytes after inventory verification" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const payload = try a.alloc(u8, 2 * io_buffer_bytes + 123);
    defer a.free(payload);
    io.random(payload);
    try tmp.dir.writeFile(io, .{ .sub_path = "data", .data = payload });
    const file = try tmp.dir.createFile(io, "bundle", .{ .read = true });
    defer file.close(io);
    var buffer: [8192]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try packNativePathsToWriter(a, io, root, &.{"data"}, &writer.interface, .{});
    try writer.end();
    var index = try FileBundleIndex.init(a, backup_codec.FileReader.init(io, file, try file.length(io)), 8 << 20, .none);
    defer index.deinit();
    const object = index.manifest.value.objects[0];
    var blob = try index.openBlob(object.sha256, object.size_bytes);
    defer blob.deinit();
    var slice: [41]u8 = undefined;
    const offset = io_buffer_bytes - 9;
    try std.testing.expectEqual(slice.len, try blob.reader().readAt(&slice, offset));
    try std.testing.expectEqualSlices(u8, payload[offset..][0..slice.len], &slice);
    const anchor = blob.anchors[0];
    try std.testing.expect(anchor.plain_bytes > 0);
    try file.writePositionalAll(io, &.{payload[0] ^ 1}, anchor.data_offset);
    try std.testing.expectError(error.SourceFileChanged, blob.reader().readAt(&slice, 0));
    try std.testing.expectError(error.SourceFileChanged, blob.reader().readAt(&slice, 0));
}

test "AFB2 native directory round trips through staged extraction" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var output_tmp = std.testing.tmpDir(.{});
    defer output_tmp.cleanup();

    const source_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/native", .{source_tmp.sub_path});
    defer alloc.free(source_root);
    try fs_paths.createDirPathPortable(io, source_root);
    const nested = try std.fmt.allocPrint(alloc, "{s}/indexes/dense", .{source_root});
    defer alloc.free(nested);
    try fs_paths.createDirPathPortable(io, nested);
    const primary_path = try std.fmt.allocPrint(alloc, "{s}/store.bin", .{source_root});
    defer alloc.free(primary_path);
    const dense_path = try std.fmt.allocPrint(alloc, "{s}/segment.bin", .{nested});
    defer alloc.free(dense_path);
    try writeTestFile(io, primary_path, "primary-state");
    try writeTestFile(io, dense_path, "searchable-dense-generation");

    var archive: std.ArrayList(u8) = .empty;
    defer archive.deinit(alloc);
    var allocating = std.Io.Writer.Allocating.fromArrayList(alloc, &archive);
    try packNativeDirectoryToWriter(alloc, io, source_root, &allocating.writer, .{});
    archive = allocating.toArrayList();

    const archive_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/native.afb", .{output_tmp.sub_path});
    defer alloc.free(archive_path);
    try writeTestFile(io, archive_path, archive.items);
    var archive_file = try std.Io.Dir.cwd().openFile(io, archive_path, .{});
    defer archive_file.close(io);
    const restore_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/restored", .{output_tmp.sub_path});
    defer alloc.free(restore_root);
    try extractNativeFileToStagingDirectory(alloc, io, archive_file, archive.items.len, restore_root);

    const restored_dense_path = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/segment.bin", .{restore_root});
    defer alloc.free(restored_dense_path);
    const restored = try std.Io.Dir.cwd().readFileAlloc(io, restored_dense_path, alloc, .limited(1024));
    defer alloc.free(restored);
    try std.testing.expectEqualStrings("searchable-dense-generation", restored);

    if (@import("builtin").os.tag != .windows) {
        // Absolute temporary roots may contain symlinks (for example /tmp on
        // macOS). Both existing restore and private inspection must accept them.
        try output_tmp.dir.symLink(io, ".", "directory-link", .{ .is_directory = true });
        const output_root = try output_tmp.dir.realPathFileAlloc(io, ".", alloc);
        defer alloc.free(output_root);
        const legacy = try std.fmt.allocPrint(alloc, "{s}/directory-link/legacy", .{output_root});
        defer alloc.free(legacy);
        const private = try std.fmt.allocPrint(alloc, "{s}/directory-link/private", .{output_root});
        defer alloc.free(private);
        const reference = try std.fmt.allocPrint(alloc, "{s}/directory-link/reference", .{output_root});
        defer alloc.free(reference);
        try fs_paths.createDirPathPortable(io, reference);
        try extractNativeFileToStagingDirectory(alloc, io, archive_file, archive.items.len, legacy);
        try extractNativeFileToStagingDirectoryCancellable(alloc, io, archive_file, archive.items.len, private, .none);
        const reference_stat = try std.Io.Dir.cwd().statFile(io, reference, .{});
        const legacy_stat = try std.Io.Dir.cwd().statFile(io, legacy, .{});
        const private_stat = try std.Io.Dir.cwd().statFile(io, private, .{});
        try std.testing.expectEqual(reference_stat.permissions.toMode(), legacy_stat.permissions.toMode());
        try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), private_stat.permissions.toMode() & 0o777);
        for ([_][]const u8{ legacy, private }) |root| {
            const content_path = try std.fmt.allocPrint(alloc, "{s}/indexes/dense/segment.bin", .{root});
            defer alloc.free(content_path);
            const content = try std.Io.Dir.cwd().readFileAlloc(io, content_path, alloc, .limited(1024));
            defer alloc.free(content);
            try std.testing.expectEqualStrings("searchable-dense-generation", content);
        }
    }
}

const TestBaseBlobContext = struct {
    root: []const u8,
    manifest: bundle.Manifest,
};

fn materializeTestBaseBlob(
    context_ptr: *anyopaque,
    alloc: std.mem.Allocator,
    io: std.Io,
    sha256: []const u8,
    logical_size_bytes: u64,
    destination_path: []const u8,
) !void {
    const context: *TestBaseBlobContext = @ptrCast(@alignCast(context_ptr));
    for (context.manifest.objects) |object| {
        if (!std.mem.eql(u8, object.sha256, sha256)) continue;
        if (object.size_bytes != logical_size_bytes) return error.BackupArtifactIntegrityMismatch;
        const source_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ context.root, object.logical_path });
        defer alloc.free(source_path);
        return try copyFileBounded(io, source_path, destination_path, logical_size_bytes);
    }
    return error.BackupBlobMissing;
}

test "AFB2 native delta requires and resolves the exact parent manifest" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/base", .{tmp.sub_path});
    defer alloc.free(base_root);
    const child_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/child", .{tmp.sub_path});
    defer alloc.free(child_root);
    try fs_paths.createDirPathPortable(io, base_root);
    try fs_paths.createDirPathPortable(io, child_root);
    const base_store = try std.fmt.allocPrint(alloc, "{s}/store.bin", .{base_root});
    defer alloc.free(base_store);
    const base_segment = try std.fmt.allocPrint(alloc, "{s}/segment.bin", .{base_root});
    defer alloc.free(base_segment);
    const child_store = try std.fmt.allocPrint(alloc, "{s}/store.bin", .{child_root});
    defer alloc.free(child_store);
    const child_segment = try std.fmt.allocPrint(alloc, "{s}/segment.bin", .{child_root});
    defer alloc.free(child_segment);
    try writeTestFile(io, base_store, "unchanged-primary");
    try writeTestFile(io, base_segment, "old-segment");
    try writeTestFile(io, child_store, "unchanged-primary");
    try writeTestFile(io, child_segment, "new-segment");

    var base_archive: std.ArrayList(u8) = .empty;
    defer base_archive.deinit(alloc);
    var base_writer = std.Io.Writer.Allocating.fromArrayList(alloc, &base_archive);
    try packNativeDirectoryToWriter(alloc, io, base_root, &base_writer.writer, .{});
    base_archive = base_writer.toArrayList();
    const base_archive_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/base.afb", .{tmp.sub_path});
    defer alloc.free(base_archive_path);
    try writeTestFile(io, base_archive_path, base_archive.items);
    var base_file = try std.Io.Dir.cwd().openFile(io, base_archive_path, .{});
    defer base_file.close(io);
    var base_manifest = try readManifestFromFile(alloc, io, base_file, base_archive.items.len);
    defer base_manifest.deinit();
    const base_manifest_bytes = try bundle.encodeManifestAlloc(alloc, base_manifest.value);
    defer alloc.free(base_manifest_bytes);
    var parent_digest_bytes: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(base_manifest_bytes, &parent_digest_bytes, .{});
    const parent_digest = std.fmt.bytesToHex(parent_digest_bytes, .lower);

    var delta_archive: std.ArrayList(u8) = .empty;
    defer delta_archive.deinit(alloc);
    var delta_writer = std.Io.Writer.Allocating.fromArrayList(alloc, &delta_archive);
    try packNativeDirectoryToWriter(alloc, io, child_root, &delta_writer.writer, .{
        .capture = .{ .delta = .{
            .manifest_sha256 = &parent_digest,
            .manifest = base_manifest.value,
        } },
    });
    delta_archive = delta_writer.toArrayList();
    const delta_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/delta.afb", .{tmp.sub_path});
    defer alloc.free(delta_path);
    try writeTestFile(io, delta_path, delta_archive.items);
    var delta_file = try std.Io.Dir.cwd().openFile(io, delta_path, .{});
    defer delta_file.close(io);

    const missing_base_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/missing-base", .{tmp.sub_path});
    defer alloc.free(missing_base_root);
    try std.testing.expectError(
        error.BackupBaseRequired,
        extractNativeFileToStagingDirectory(alloc, io, delta_file, delta_archive.items.len, missing_base_root),
    );

    var base_context: TestBaseBlobContext = .{ .root = base_root, .manifest = base_manifest.value };
    const restored_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/restored-delta", .{tmp.sub_path});
    defer alloc.free(restored_root);
    try extractNativeFileToStagingDirectoryWithBase(
        alloc,
        io,
        delta_file,
        delta_archive.items.len,
        restored_root,
        .{
            .manifest_sha256 = &parent_digest,
            .context = &base_context,
            .materialize = materializeTestBaseBlob,
        },
    );
    const restored_store = try std.fmt.allocPrint(alloc, "{s}/store.bin", .{restored_root});
    defer alloc.free(restored_store);
    const restored_segment = try std.fmt.allocPrint(alloc, "{s}/segment.bin", .{restored_root});
    defer alloc.free(restored_segment);
    const store_bytes = try std.Io.Dir.cwd().readFileAlloc(io, restored_store, alloc, .limited(1024));
    defer alloc.free(store_bytes);
    const segment_bytes = try std.Io.Dir.cwd().readFileAlloc(io, restored_segment, alloc, .limited(1024));
    defer alloc.free(segment_bytes);
    try std.testing.expectEqualStrings("unchanged-primary", store_bytes);
    try std.testing.expectEqualStrings("new-segment", segment_bytes);
}

fn writeTestFile(io: std.Io, path: []const u8, contents: []const u8) !void {
    var file = try fs_paths.createFilePortable(io, path, .{ .truncate = true });
    defer file.close(io);
    try file.writePositionalAll(io, contents, 0);
    try file.sync(io);
}
