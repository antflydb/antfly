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

const std = @import("std");
const transfer = @import("native_backup_transfer.zig");
const native = @import("native_backup_repository.zig");
const replay = @import("native_restore_replay.zig");
const repository = @import("../storage/backup_repository.zig");
const birth = @import("../metadata/native_primary_birth.zig");
const local = @import("antfly_local_sources");
const afe = local.storage_encrypted_backup;
const portable = local.storage_portable_backup;
const codec = local.storage_backup_codec;
const Allocator = std.mem.Allocator;
const Context = local.api_operation.RequestContext;
const max_catalog_bytes = 16 * 1024 * 1024;
const max_catalog_wire = max_catalog_bytes + 128 * 1024;
const max_portable_bytes = local.storage_lite_restore_staging.max_afb_file_bytes;

pub const Keyrings = struct {
    catalog: []const u8,
    shards: []const u8,
};

pub const Shard = struct {
    ciphertext_path: []const u8,
    range: birth.BackupPlan.Range,
    receipt: birth.BackupReceipt,
};

/// The scratch generation owns only verified ciphertext. Catalog metadata is
/// decoded in memory and belongs to this recovery handle.
pub const Prepared = struct {
    io: std.Io,
    arena: std.heap.ArenaAllocator,
    directory: []const u8,
    manifest_sha256: [64]u8,
    catalog: native.Catalog,
    shards: []const Shard,

    pub fn restoreSource(self: *const Prepared) !birth.RestoreSource {
        var source: birth.RestoreSource = .{ .manifest_sha256 = undefined, .table_id = self.catalog.plan.table.table_id };
        _ = try std.fmt.hexToBytes(&source.manifest_sha256, &self.manifest_sha256);
        try source.validate();
        return source;
    }

    /// The metadata owner reserves the archived definition under the target
    /// name and encryption policy. The source binding survives request retry.
    pub fn destinationRequest(self: *const Prepared, alloc: Allocator, name: []const u8, policy: local.common_table_storage.PrimaryKeyPolicyId) !birth.CreateRequest {
        try @import("tables.zig").validateInternalTableMutationName(name);
        const table = self.catalog.plan.table;
        const source = try self.restoreSource();
        var storage = table.storage;
        storage.primary_key_policy_id = policy;
        const description = try alloc.dupe(u8, table.description);
        errdefer alloc.free(description);
        const schema = try alloc.dupe(u8, table.schema_json);
        errdefer alloc.free(schema);
        const indexes = try alloc.dupe(u8, table.indexes_json);
        return .{
            .name = name,
            .protect_public_name = true,
            .restore_source = source,
            .definition = .{
                .storage = storage,
                .num_shards = table.min_ranges,
                .description = description,
                .schema_json = schema,
                .indexes_json = indexes,
            },
        };
    }

    pub fn validateDestinationRange(self: *const Prepared, request: birth.RestoreRouteRequest, route: birth.RestoreRoute) !void {
        if (request.ordinal >= self.shards.len or !std.meta.eql(request, route.request) or
            !std.meta.eql(request.source, try self.restoreSource())) return error.CatalogGenerationChanged;
        const archived = self.shards[request.ordinal].range;
        if (!std.mem.eql(u8, archived.start_key, route.range.start_key))
            return error.CatalogGenerationChanged;
        if (archived.end_key) |end| {
            if (!std.mem.eql(u8, end, route.range.end_key orelse return error.CatalogGenerationChanged))
                return error.CatalogGenerationChanged;
        } else if (route.range.end_key != null) return error.CatalogGenerationChanged;
    }

    /// Read only the verified shard generation. Plaintext is borrowed from
    /// the authenticated block and erased before moving to the next block.
    pub fn visitReplayBatches(self: *const Prepared, alloc: Allocator, ordinal: u32, shard_keyring: []const u8, context: Context, sink: anytype) !void {
        if (ordinal >= self.shards.len) return error.InvalidBackupRequest;
        try context.ensureActive();
        const shard = self.shards[ordinal];
        const file = try std.Io.Dir.openFileAbsolute(self.io, shard.ciphertext_path, .{ .follow_symlinks = false });
        defer file.close(self.io);
        if (!try file.tryLock(self.io, .shared)) return error.WriterLocked;
        defer file.unlock(self.io);
        var keyring: local.common_secret_keyring.Keyring = .{ .alloc = alloc, .io = self.io, .path = shard_keyring };
        var view = try afe.IndexedFile.initUnderSharedLock(alloc, self.io, file, keyring.provider(), shard.receipt.artifact_size_bytes, max_portable_bytes, context.cancellation);
        defer view.deinit();
        try requireReplayCiphertext(self.io, file, shard.receipt, context);
        const Visitor = struct {
            alloc: Allocator,
            context: Context,
            writer: @TypeOf(sink),

            fn visit(state: @This(), payload: []const u8) anyerror!void {
                try state.context.ensureActive();
                const rows = try codec.decodeDocumentBatchBorrowed(state.alloc, payload);
                defer state.alloc.free(rows);
                var batch: [replay.max_rows]replay.Put = undefined;
                var count: usize = 0;
                var bytes: usize = 0;
                for (rows) |row| {
                    try requireReplayableDocument(row);
                    const size = row.key.len + row.value.len;
                    if (count == batch.len or (count != 0 and bytes + size > 512 * 1024)) {
                        try state.writer.write(batch[0..count]);
                        count = 0;
                        bytes = 0;
                    }
                    batch[count] = .{ .key = row.key, .json = row.value };
                    count += 1;
                    bytes += size;
                }
                if (count != 0) try state.writer.write(batch[0..count]);
            }
        };
        try portable.visitVerifiedEncryptedPortableDocuments(alloc, &view, context.cancellation, Visitor{ .alloc = alloc, .context = context, .writer = sink }, Visitor.visit);
        try context.ensureActive();
    }

    pub fn deinit(self: *Prepared) void {
        transfer.removeScratch(self.io, self.directory);
        self.arena.deinit();
        self.* = undefined;
    }
};

fn requireReplayCiphertext(io: std.Io, file: std.Io.File, receipt: birth.BackupReceipt, context: Context) !void {
    const stat = try file.stat(io);
    if (stat.kind != .file or stat.size != receipt.artifact_size_bytes) return error.BackupArtifactIntegrityMismatch;
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    var buffer: [64 * 1024]u8 = undefined;
    var position: u64 = 0;
    while (position < receipt.artifact_size_bytes) {
        try context.ensureActive();
        const count: usize = @intCast(@min(buffer.len, receipt.artifact_size_bytes - position));
        if (try file.readPositionalAll(io, buffer[0..count], position) != count)
            return error.BackupArtifactIntegrityMismatch;
        digest.update(buffer[0..count]);
        position += count;
    }
    if (!std.mem.eql(u8, &digest.finalResult(), &receipt.artifact_sha256))
        return error.BackupArtifactIntegrityMismatch;
}

fn requireReplayableDocument(row: codec.DocumentEntry) !void {
    // The reserved native document schema has no TTL. This logical copy
    // writes new row versions in the destination namespace. Source sidecars
    // are valid archive metadata even for a table without expiration.
    if (row.value_flags & ~codec.doc_value_flag_ttl_source != 0)
        return error.UnsupportedBackupFormat;
}

pub fn prepare(alloc: Allocator, io: std.Io, backend: repository.Backend, staging_root: []const u8, backup_id: []const u8, keyrings: Keyrings, context: Context) !Prepared {
    try context.ensureActive();
    var snapshot = try repository.resolveSnapshot(alloc, backend, backup_id);
    defer snapshot.deinit();
    const manifest = snapshot.manifest.value;
    if (manifest.representation != .portable or manifest.mode != .full or manifest.compression != .none or manifest.encryption != null or
        !std.mem.eql(u8, manifest.compatibility.storage_engine, native.representation))
        return error.UnsupportedBackupFormat;

    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    const directory = try transfer.createScratch(a, io, staging_root);
    errdefer transfer.removeScratch(io, directory);
    const catalog_object = findObject(manifest, native.catalog_path) orelse return error.IncompleteBackupInventory;
    if (!std.mem.eql(u8, catalog_object.role, "catalog") or !std.mem.eql(u8, catalog_object.content_sha256, manifest.catalog_sha256) or
        catalog_object.logical_size_bytes == 0 or catalog_object.logical_size_bytes > max_catalog_wire)
        return error.BackupIntegrityFailure;
    const catalog_path = try std.fs.path.join(a, &.{ directory, native.catalog_path });
    try materialize(alloc, io, backend, catalog_object, catalog_path, context);
    const catalog = try openCatalog(a, alloc, io, catalog_path, keyrings.catalog);
    if (catalog.version != 1 or !std.mem.eql(u8, catalog.backup_id, backup_id) or catalog.plan.table.table_id != manifest.table_id or
        !std.mem.eql(u8, catalog.plan.table.name, manifest.table_name))
        return error.BackupIntegrityFailure;
    try repository.validateBackupId(catalog.attempt_id);
    try catalog.plan.requireCoverage(a, catalog.attempt_id, catalog.receipts);
    if (manifest.shards.len != catalog.plan.ranges.len or manifest.objects.len != manifest.shards.len + 1)
        return error.IncompleteBackupInventory;

    const shards = try a.alloc(Shard, catalog.plan.ranges.len);
    for (catalog.plan.ranges, catalog.receipts, shards) |range, receipt, *shard| {
        const record = findShard(manifest, range.group_id) orelse return error.IncompleteBackupInventory;
        const name = try std.fmt.allocPrint(a, "shard-{d}.afe", .{range.group_id});
        try requireShardBinding(range, receipt, record, name);
        const object = findObject(manifest, name) orelse return error.IncompleteBackupInventory;
        const digest = std.fmt.bytesToHex(receipt.artifact_sha256, .lower);
        if (!std.mem.eql(u8, object.role, "encrypted_shard") or !std.mem.eql(u8, &digest, object.content_sha256) or
            object.logical_size_bytes != receipt.artifact_size_bytes)
            return error.BackupIntegrityFailure;
        if (object.logical_size_bytes > native.max_shard_bytes) return error.BackupInputLimitExceeded;
        shard.* = .{ .ciphertext_path = try std.fs.path.join(a, &.{ directory, name }), .range = range, .receipt = receipt };
    }

    for (shards) |shard| {
        const name = std.fs.path.basename(shard.ciphertext_path);
        const object = findObject(manifest, name).?;
        try materialize(alloc, io, backend, object, shard.ciphertext_path, context);
        try verifyShard(alloc, io, catalog, shard, keyrings.shards, context);
    }
    return .{
        .io = io,
        .arena = arena,
        .directory = directory,
        .manifest_sha256 = snapshot.ref.value.manifest_sha256[0..64].*,
        .catalog = catalog,
        .shards = shards,
    };
}

fn findObject(manifest: repository.Manifest, path: []const u8) ?repository.ObjectRef {
    const i = std.sort.binarySearch(repository.ObjectRef, manifest.objects, path, struct {
        fn compare(key: []const u8, object: repository.ObjectRef) std.math.Order {
            return std.mem.order(u8, key, object.logical_path);
        }
    }.compare) orelse return null;
    return manifest.objects[i];
}

fn findShard(manifest: repository.Manifest, group: u64) ?repository.Shard {
    const i = std.sort.binarySearch(repository.Shard, manifest.shards, group, struct {
        fn compare(expected: u64, shard: repository.Shard) std.math.Order {
            return std.math.order(expected, shard.group_id);
        }
    }.compare) orelse return null;
    return manifest.shards[i];
}

fn requireShardBinding(range: birth.BackupPlan.Range, receipt: birth.BackupReceipt, record: repository.Shard, name: []const u8) !void {
    if (record.object_paths.len != 1 or !std.mem.eql(u8, record.object_paths[0], name) or
        record.capture_revision != receipt.applied_index or record.checkpoint_revision != receipt.document_index or
        !encodedKeyEqual(record.start_key_base64, range.start_key))
        return error.BackupIntegrityFailure;
    if (range.end_key) |end| {
        if (!encodedKeyEqual(record.end_key_base64 orelse return error.BackupIntegrityFailure, end)) return error.BackupIntegrityFailure;
    } else if (record.end_key_base64 != null) return error.BackupIntegrityFailure;
}

fn encodedKeyEqual(encoded: []const u8, expected: []const u8) bool {
    // Native initial-range keys are at most four ASCII bytes.
    var buf: [8]u8 = undefined;
    const encoder = std.base64.standard.Encoder;
    if (encoder.calcSize(expected.len) > buf.len) return false;
    return std.mem.eql(u8, encoded, encoder.encode(&buf, expected));
}

fn openCatalog(a: Allocator, alloc: Allocator, io: std.Io, path: []const u8, keyring_path: []const u8) !native.Catalog {
    const file = try std.Io.Dir.openFileAbsolute(io, path, .{ .follow_symlinks = false });
    defer file.close(io);
    var read_buffer: [64 * 1024]u8 = undefined;
    var file_reader = file.reader(io, &read_buffer);
    var keyring: local.common_secret_keyring.Keyring = .{ .alloc = alloc, .io = io, .path = keyring_path };
    var plaintext = std.Io.Writer.Allocating.init(alloc);
    defer {
        std.crypto.secureZero(u8, plaintext.written());
        plaintext.deinit();
    }
    var metadata = try afe.open(alloc, keyring.provider(), &file_reader.interface, &plaintext.writer, max_catalog_bytes);
    defer metadata.deinit(alloc);
    if (metadata.bytes.len != 0) return error.BackupIntegrityFailure;
    return std.json.parseFromSliceLeaky(native.Catalog, a, plaintext.written(), .{ .allocate = .alloc_always });
}

fn materialize(alloc: Allocator, io: std.Io, backend: repository.Backend, object: repository.ObjectRef, path: []const u8, context: Context) !void {
    try context.ensureActive();
    const blob_path = try repository.blobPathAlloc(alloc, object.content_sha256);
    defer alloc.free(blob_path);
    try backend.materialize_blob_to_file(backend.context, io, blob_path, path, object.logical_size_bytes, object.content_sha256);
    try context.ensureActive();
}

fn verifyShard(a: Allocator, io: std.Io, catalog: native.Catalog, shard: Shard, keyring_path: []const u8, context: Context) !void {
    const file = try std.Io.Dir.openFileAbsolute(io, shard.ciphertext_path, .{ .follow_symlinks = false });
    defer file.close(io);
    if (!try file.tryLock(io, .shared)) return error.WriterLocked;
    defer file.unlock(io);
    var keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    var view = try afe.IndexedFile.initUnderSharedLock(a, io, file, keyring.provider(), shard.receipt.artifact_size_bytes, max_portable_bytes, context.cancellation);
    defer view.deinit();
    if (view.manifest.bytes.len != 0) return error.BackupIntegrityFailure;
    {
        var reader = codec.FileReader.initEncrypted(&view);
        const header = try reader.readHeader();
        if (header.format_version != codec.format_version or header.table_count != 1 or header.shard_count != 1)
            return error.UnsupportedBackupFormat;
        const block = try reader.readBlock(a);
        defer a.free(block.payload);
        if (block.block_type != .bundle_manifest) return error.BackupIntegrityFailure;
        const bundle = try local.storage_backup_bundle.parseManifest(a, block.payload);
        defer bundle.deinit();
        if (bundle.value.representation != .portable or bundle.value.mode != .full or
            !std.mem.eql(u8, bundle.value.table_name, catalog.plan.table.name) or
            !std.mem.eql(u8, bundle.value.backup_id, catalog.attempt_id))
            return error.BackupIntegrityFailure;
    }
    var verifier: ShardVerifier = .{ .alloc = a, .range = shard.range, .table_id = catalog.plan.table.table_id };
    _ = try portable.inspectEncryptedPortableBlocks(a, &view, .{ .cancellation = context.cancellation }, &verifier, ShardVerifier.visit);
    if (!verifier.saw_namespace) return error.BackupIntegrityFailure;
    try context.ensureActive();
}

const ShardVerifier = struct {
    alloc: Allocator,
    range: birth.BackupPlan.Range,
    table_id: u64,
    saw_namespace: bool = false,

    fn visit(self: *ShardVerifier, kind: codec.BlockType, bytes: []const u8) !void {
        switch (kind) {
            .doc_identity_batch => {
                var entries = try codec.KeyValueBatchReader.init(bytes);
                while (try entries.next()) |entry| {
                    if (!std.mem.eql(u8, entry.key, &local.storage_internal_keys.identity_namespace_key)) continue;
                    var expected: [24]u8 = undefined;
                    local.storage_db_doc_identity.encodeNamespace(&expected, .{
                        .table_id = self.table_id,
                        .shard_id = self.range.group_id,
                        .range_id = self.range.range_id,
                    });
                    if (self.saw_namespace or !std.mem.eql(u8, &expected, entry.value)) return error.BackupIntegrityFailure;
                    self.saw_namespace = true;
                }
            },
            .document_batch => {
                const rows = try codec.decodeDocumentBatchBorrowed(self.alloc, bytes);
                defer self.alloc.free(rows);
                for (rows) |row| {
                    try requireReplayableDocument(row);
                    if (std.mem.lessThan(u8, row.key, self.range.start_key) or
                        (self.range.end_key != null and !std.mem.lessThan(u8, row.key, self.range.end_key.?)))
                        return error.BackupIntegrityFailure;
                }
            },
            else => {},
        }
    }
};
