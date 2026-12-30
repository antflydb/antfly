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
const record_reader = @import("antfly-json").records;
const transfer = @import("native_backup_transfer.zig");
const native = @import("native_backup_repository.zig");
const replay = @import("native_restore_replay.zig");
const transcript = @import("native_restore_transcript.zig");
const repository = @import("../storage/backup_repository.zig");
const birth = @import("../metadata/native_primary_birth.zig");
const local = @import("antfly_local_sources");
const afe = local.storage_encrypted_backup;
const KeyDependency = local.common_secret_record.KeyDependency;
const Registration = KeyDependency.Registration;
const portable = local.storage_portable_backup;
const codec = local.storage_backup_codec;
const Allocator = std.mem.Allocator;
const Context = local.api_operation.RequestContext;
const max_catalog_bytes = native.max_catalog_bytes;
const max_catalog_wire = native.max_catalog_wire;
const max_portable_bytes = local.storage_lite_restore_staging.max_afb_file_bytes;

pub const Keyrings = struct {
    catalog: []const u8,
    shards: []const u8,
};

pub const Shard = struct {
    ciphertext_path: []const u8,
    range: birth.BackupPlan.Range,
    receipt: birth.BackupReceipt,
    verified: VerifiedRows = .{},

    pub fn archivePage(self: Shard, start: replay.Position, next: replay.Position, complete: bool) replay.ArchivePage {
        return .{
            .source_group_id = self.range.group_id,
            .source_range_id = self.range.range_id,
            .ciphertext_sha256 = self.receipt.artifact_sha256,
            .row_count = self.verified.count,
            .version_floor = self.verified.version_floor,
            .logical_digest = self.verified.logical_digest,
            .start = start,
            .next = next,
            .complete = complete,
        };
    }
};

pub const VerifiedRows = struct {
    count: u64 = 0,
    version_floor: u64 = 0,
    logical_digest: transcript.Digest = transcript.empty,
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
    // Only registrations from authenticated streams live here. Their owned
    // bytes use the caller's allocator, never a pointer to the moved arena.
    catalog_registration: Registration,
    shard_registrations: []Registration,
    restore_job_id: ?u64 = null,

    pub fn catalogDependency(self: *const Prepared) KeyDependency {
        return self.catalog_registration.value;
    }

    pub fn shardDependency(self: *const Prepared, ordinal: usize) !KeyDependency {
        if (ordinal >= self.shards.len) return error.InvalidBackupRequest;
        return self.shard_registrations[ordinal].value;
    }

    pub fn restoreSource(self: *const Prepared) !birth.RestoreSource {
        var source: birth.RestoreSource = .{ .manifest_sha256 = undefined, .table_id = self.catalog.plan.table.table_id, .job_id = self.restore_job_id };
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
    pub fn visitReplayBatches(self: *const Prepared, alloc: Allocator, ordinal: u32, shard_keyring: []const u8, start: replay.Position, context: Context, sink: anytype) !void {
        if (ordinal >= self.shards.len) return error.InvalidBackupRequest;
        try context.ensureActive();
        const shard = self.shards[ordinal];
        const file = try std.Io.Dir.openFileAbsolute(self.io, shard.ciphertext_path, .{ .follow_symlinks = false });
        defer file.close(self.io);
        if (!try file.tryLock(self.io, .shared)) return error.WriterLocked;
        defer file.unlock(self.io);
        var keyring: local.common_secret_keyring.Keyring = .{ .alloc = alloc, .io = self.io, .path = shard_keyring };
        var view = try afe.IndexedFile.initVerifiedCiphertextUnderSharedLock(alloc, self.io, file, keyring.provider(), .{
            .size_bytes = shard.receipt.artifact_size_bytes,
            .sha256 = shard.receipt.artifact_sha256,
        }, max_portable_bytes, context.deadlineCancellation());
        defer view.deinit();
        if (!view.dependency().eql(try self.shardDependency(ordinal))) return error.BackupIntegrityFailure;
        try context.ensureActive();
        const Visitor = struct {
            context: Context,
            writer: @TypeOf(sink),

            fn visit(state: @This(), position: replay.Position, payload: []const u8) anyerror!void {
                try state.context.ensureActive();
                var rows = try codec.DocumentBatchReader.init(payload);
                if (position.row > rows.remaining) return error.InvalidBackupReplayPosition;
                for (0..position.row) |skipped| {
                    if (skipped % verification_row_interval == 0) try state.context.ensureActive();
                    _ = try rows.next();
                }
                var index = position.row;
                var batch: [replay.max_rows]replay.Put = undefined;
                var count: usize = 0;
                var bytes: usize = 0;
                while (try rows.next()) |row| : (index += 1) {
                    try requireReplayableDocument(row);
                    const size = row.key.len + row.value.len;
                    if (count == batch.len or (count != 0 and bytes + size > 512 * 1024)) {
                        try state.context.ensureActive();
                        try state.writer.write(batch[0..count], .{ .object = position.object, .row = @intCast(index) });
                        count = 0;
                        bytes = 0;
                    }
                    batch[count] = .{ .key = row.key, .json = row.value, .version = row.timestamp_ns, .ttl_source_ns = row.ttl_source_ns };
                    count += 1;
                    bytes += size;
                }
                if (count != 0) {
                    try state.context.ensureActive();
                    try state.writer.write(batch[0..count], .{ .object = position.object + 1 });
                }
            }
        };
        try portable.visitVerifiedEncryptedPortableDocuments(alloc, &view, start, context.deadlineCancellation(), Visitor{ .context = context, .writer = sink }, Visitor.visit);
        try context.ensureActive();
    }

    pub fn deinit(self: *Prepared) void {
        transfer.removeScratch(self.io, self.directory);
        for (self.shard_registrations) |*held| held.deinit();
        self.catalog_registration.deinit();
        self.arena.deinit();
        self.* = undefined;
    }
};

fn requireReplayableDocument(row: codec.DocumentEntry) !void {
    // This restore preserves the archived row version and optional TTL
    // source sidecar in the destination namespace.
    if (row.value_flags & ~codec.doc_value_flag_ttl_source != 0)
        return error.UnsupportedBackupFormat;
}

pub fn prepare(alloc: Allocator, io: std.Io, backend: repository.Backend, staging_root: []const u8, backup_id: []const u8, keyrings: Keyrings, context: Context) !Prepared {
    try context.ensureActive();
    if (backend.attestation == null) return error.NativeRestoreManifestRequired;
    var snapshot = try repository.resolveSnapshot(alloc, backend, backup_id);
    defer snapshot.deinit();
    return prepareManifest(alloc, io, backend, staging_root, backup_id, snapshot.ref.value.manifest_sha256[0..64].*, snapshot.manifest.value, keyrings, context);
}

pub const SourcePin = struct {
    source: birth.RestoreSource,
    manifest_policy: repository.manifest_attestation.PolicyPin,
};

pub fn pinSource(alloc: Allocator, backend: repository.Backend, backup_id: []const u8) !SourcePin {
    if (backend.attestation == null) return error.NativeRestoreManifestRequired;
    var snapshot = try repository.resolveSnapshot(alloc, backend, backup_id);
    defer snapshot.deinit();
    return pinResolvedSnapshot(snapshot);
}

pub fn pinResolvedSnapshot(snapshot: repository.ResolvedSnapshot) !SourcePin {
    try requireSupportedManifest(snapshot.manifest.value);
    var source: birth.RestoreSource = .{ .manifest_sha256 = undefined, .table_id = snapshot.manifest.value.table_id };
    _ = try std.fmt.hexToBytes(&source.manifest_sha256, snapshot.ref.value.manifest_sha256);
    try source.validate();
    return .{ .source = source, .manifest_policy = snapshot.manifest_pin.policy orelse return error.NativeRestoreManifestRequired };
}

pub fn preparePinned(alloc: Allocator, io: std.Io, backend: repository.Backend, staging_root: []const u8, backup_id: []const u8, source_pin: SourcePin, keyrings: Keyrings, context: Context) !Prepared {
    try context.ensureActive();
    const source = source_pin.source;
    try source.validate();
    const digest = std.fmt.bytesToHex(source.manifest_sha256, .lower);
    const pinned = try repository.resolvePinnedManifest(alloc, backend, backup_id, .{ .sha256 = digest, .policy = source_pin.manifest_policy });
    defer pinned.deinit();
    if (pinned.value.table_id != source.table_id) return error.BackupIntegrityFailure;
    return prepareManifest(alloc, io, backend, staging_root, backup_id, digest, pinned.value, keyrings, context);
}

fn requireSupportedManifest(manifest: repository.Manifest) !void {
    if (manifest.representation != .portable or manifest.mode != .full or manifest.compression != .none or manifest.encryption != null or
        !std.mem.eql(u8, manifest.compatibility.storage_engine, native.representation))
        return error.UnsupportedBackupFormat;
    // The generic repository supports deduplicated blobs. Native recovery
    // needs one independently authenticated stream per object.
    if (manifest.objects.len != manifest.shards.len + 1 or manifest.blobs.len != manifest.objects.len)
        return error.IncompleteBackupInventory;
}

fn prepareManifest(alloc: Allocator, io: std.Io, backend: repository.Backend, staging_root: []const u8, backup_id: []const u8, manifest_sha256: [64]u8, manifest: repository.Manifest, keyrings: Keyrings, context: Context) !Prepared {
    try context.ensureActive();
    try requireSupportedManifest(manifest);
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    var catalog_registration: ?Registration = null;
    errdefer if (catalog_registration) |*held| held.deinit();
    const shard_registrations = try a.alloc(Registration, manifest.shards.len);
    var registered: usize = 0;
    errdefer for (shard_registrations[0..registered]) |*held| held.deinit();
    const directory = try transfer.createScratch(a, io, staging_root);
    errdefer transfer.removeScratch(io, directory);
    const catalog_object = findObject(manifest, native.catalog_path) orelse return error.IncompleteBackupInventory;
    if (!std.mem.eql(u8, catalog_object.role, "catalog") or !std.mem.eql(u8, catalog_object.content_sha256, manifest.catalog_sha256) or
        catalog_object.logical_size_bytes == 0 or catalog_object.logical_size_bytes > max_catalog_wire)
        return error.BackupIntegrityFailure;
    const catalog_path = try std.fs.path.join(a, &.{ directory, native.catalog_path });
    try materialize(alloc, io, backend, catalog_object, catalog_path, context);
    const opened_catalog = try openCatalog(a, alloc, io, catalog_path, keyrings.catalog, catalog_object, context);
    catalog_registration = opened_catalog.registration;
    var streams: native.StreamSet = .{};
    defer streams.deinit(alloc);
    try streams.add(alloc, opened_catalog.registration.value.identity.key);
    const catalog = opened_catalog.value;
    if (catalog.version != 1 or !std.mem.eql(u8, catalog.backup_id, backup_id) or catalog.plan.table.table_id != manifest.table_id or
        !std.mem.eql(u8, catalog.plan.table.name, manifest.table_name))
        return error.BackupIntegrityFailure;
    try repository.validateBackupId(catalog.attempt_id);
    try catalog.plan.requireCoverage(a, catalog.attempt_id, catalog.receipts);
    if (manifest.shards.len != catalog.plan.ranges.len) return error.IncompleteBackupInventory;

    const shards = try a.alloc(Shard, catalog.plan.ranges.len);
    for (catalog.plan.ranges, catalog.receipts, shards, 0..) |range, receipt, *shard, ordinal| {
        if (ordinal % 64 == 0) try context.ensureActive();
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

    for (shards) |*shard| {
        const name = std.fs.path.basename(shard.ciphertext_path);
        const object = findObject(manifest, name).?;
        try materialize(alloc, io, backend, object, shard.ciphertext_path, context);
        const verified = try verifyShard(alloc, io, catalog, shard.*, keyrings.shards, context);
        shard.verified = verified.rows;
        shard_registrations[registered] = verified.registration;
        registered += 1;
        try streams.add(alloc, verified.registration.value.identity.key);
    }
    try context.ensureActive();
    return .{
        .io = io,
        .arena = arena,
        .directory = directory,
        .manifest_sha256 = manifest_sha256,
        .catalog = catalog,
        .shards = shards,
        .catalog_registration = catalog_registration.?,
        .shard_registrations = shard_registrations,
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

const VerifiedCatalog = struct {
    value: native.Catalog,
    registration: Registration,
};

fn openCatalog(a: Allocator, alloc: Allocator, io: std.Io, path: []const u8, keyring_path: []const u8, object: repository.ObjectRef, context: Context) !VerifiedCatalog {
    const file = try std.Io.Dir.openFileAbsolute(io, path, .{ .follow_symlinks = false });
    defer file.close(io);
    if (!try file.tryLock(io, .shared)) return error.WriterLocked;
    defer file.unlock(io);
    const stat = try file.stat(io);
    if (stat.kind != .file or stat.size != object.logical_size_bytes) return error.BackupIntegrityFailure;
    var read_buffer: [64 * 1024]u8 = undefined;
    var file_reader = file.reader(io, &read_buffer);
    var hash_buffer: [64]u8 = undefined;
    var hashed = std.Io.Reader.Hashed(std.crypto.hash.sha2.Sha256).init(&file_reader.interface, .init(.{}), &hash_buffer);
    var keyring: local.common_secret_keyring.Keyring = .{ .alloc = alloc, .io = io, .path = keyring_path };
    try context.ensureActive();
    var opener = try afe.Opener.init(alloc, keyring.provider(), &hashed.reader, max_catalog_bytes);
    defer opener.deinit(alloc);
    if (opener.manifest.bytes.len != 0) return error.BackupIntegrityFailure;
    // The signed ciphertext size bounds the plaintext. A single allocation
    // avoids leaving old plaintext buffers behind when the catalog grows.
    const plaintext = try alloc.alloc(u8, @intCast(@min(stat.size, max_catalog_bytes)));
    defer alloc.free(plaintext);
    var used: usize = 0;
    defer std.crypto.secureZero(u8, plaintext[0..used]);
    while (true) {
        try context.ensureActive();
        const frame = try opener.nextFrame() orelse break;
        if (frame.len > plaintext.len - used) return error.BackupIntegrityFailure;
        @memcpy(plaintext[used..][0..frame.len], frame);
        used += frame.len;
    }
    const digest = std.fmt.bytesToHex(hashed.hasher.finalResult(), .lower);
    if (!std.mem.eql(u8, &digest, object.content_sha256)) return error.BackupIntegrityFailure;
    const catalog = try record_reader.parseFromSliceLeaky(native.Catalog, a, plaintext[0..used], .{ .allocate = .alloc_always });
    try context.ensureActive();
    return .{ .value = catalog, .registration = try (try opener.completedDependency()).register(alloc) };
}

fn materialize(alloc: Allocator, io: std.Io, backend: repository.Backend, object: repository.ObjectRef, path: []const u8, context: Context) !void {
    try context.ensureActive();
    const blob_path = try repository.blobPathAlloc(alloc, object.content_sha256);
    defer alloc.free(blob_path);
    try backend.materialize_blob_to_file(backend.context, io, blob_path, path, object.logical_size_bytes, object.content_sha256);
    try context.ensureActive();
}

const VerifiedShard = struct {
    rows: VerifiedRows,
    registration: Registration,
};

fn verifyShard(a: Allocator, io: std.Io, catalog: native.Catalog, shard: Shard, keyring_path: []const u8, context: Context) !VerifiedShard {
    const file = try std.Io.Dir.openFileAbsolute(io, shard.ciphertext_path, .{ .follow_symlinks = false });
    defer file.close(io);
    if (!try file.tryLock(io, .shared)) return error.WriterLocked;
    defer file.unlock(io);
    var claim = try transfer.readShardClaim(a, io, file);
    defer claim.deinit(a);
    var keyring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    var view = try afe.IndexedFile.initVerifiedCiphertextUnderSharedLock(a, io, file, keyring.provider(), .{
        .size_bytes = shard.receipt.artifact_size_bytes,
        .sha256 = shard.receipt.artifact_sha256,
    }, max_portable_bytes, context.deadlineCancellation());
    defer view.deinit();
    try claim.requireAuthenticated(view.dependency(), view.payloadCipher());
    if (view.manifest.bytes.len != 0) return error.BackupIntegrityFailure;
    {
        var reader = codec.FileReader.initEncrypted(&view);
        const header = try reader.readHeader();
        if (header.format_version != codec.format_version or header.table_count != 1 or header.shard_count != 1)
            return error.UnsupportedBackupFormat;
        const block = try reader.readBlock(a);
        defer {
            std.crypto.secureZero(u8, @constCast(block.payload));
            a.free(block.payload);
        }
        if (block.block_type != .bundle_manifest) return error.BackupIntegrityFailure;
        const bundle = try local.storage_backup_bundle.parseManifest(a, block.payload);
        defer bundle.deinit();
        if (bundle.value.representation != .portable or bundle.value.mode != .full or
            !std.mem.eql(u8, bundle.value.table_name, catalog.plan.table.name) or
            !std.mem.eql(u8, bundle.value.backup_id, catalog.attempt_id))
            return error.BackupIntegrityFailure;
    }
    var verifier: ShardVerifier = .{ .alloc = a, .range = shard.range, .table_id = catalog.plan.table.table_id, .context = &context };
    defer verifier.clearPreviousKey();
    _ = try portable.inspectEncryptedPortableBlocks(a, &view, .{ .cancellation = context.deadlineCancellation() }, &verifier, ShardVerifier.visit);
    if (!verifier.saw_namespace) return error.BackupIntegrityFailure;
    try context.ensureActive();
    verifier.verified.version_floor = @max(verifier.verified.version_floor, verifier.watermark orelse 0);
    return .{ .rows = verifier.verified, .registration = try view.dependency().register(a) };
}

// A single admitted block can contain many small rows. Bound the work
// between owner checkpoints without a job-store lookup for every row.
const verification_row_interval = 4096;

const ShardVerifier = struct {
    context: *const Context,
    alloc: Allocator,
    range: birth.BackupPlan.Range,
    table_id: u64,
    saw_namespace: bool = false,
    last_key: ?[]u8 = null,
    watermark: ?u64 = null,
    verified: VerifiedRows = .{},

    fn clearPreviousKey(self: *ShardVerifier) void {
        if (self.last_key) |key| {
            std.crypto.secureZero(u8, key);
            self.alloc.free(key);
            self.last_key = null;
        }
    }

    fn visit(self: *ShardVerifier, kind: codec.BlockType, bytes: []const u8) !void {
        switch (kind) {
            .doc_identity_batch => {
                var entries = try codec.KeyValueBatchReader.init(bytes);
                while (try entries.next()) |entry| {
                    if (entries.remaining % verification_row_interval == 0) try self.context.ensureActive();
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
            .metadata_batch => {
                var entries = try codec.KeyValueBatchReader.init(bytes);
                while (try entries.next()) |entry| {
                    if (entries.remaining % verification_row_interval == 0) try self.context.ensureActive();
                    if (!std.mem.eql(u8, entry.key, local.storage_ttl.document_version_watermark_key)) continue;
                    if (self.watermark != null or entry.value.len != 8) return error.BackupIntegrityFailure;
                    self.watermark = std.mem.readInt(u64, entry.value[0..8], .little);
                }
            },
            .document_batch => {
                var rows = try codec.DocumentBatchReader.init(bytes);
                const row_count = rows.remaining;
                var previous: ?[]const u8 = self.last_key;
                while (try rows.next()) |row| {
                    if (rows.remaining % verification_row_interval == 0) try self.context.ensureActive();
                    try requireReplayableDocument(row);
                    if (std.mem.lessThan(u8, row.key, self.range.start_key) or
                        (self.range.end_key != null and !std.mem.lessThan(u8, row.key, self.range.end_key.?)))
                        return error.BackupIntegrityFailure;
                    if (previous) |key| {
                        if (!std.mem.lessThan(u8, key, row.key)) return error.BackupIntegrityFailure;
                    }
                    previous = row.key;
                    self.verified.version_floor = @max(self.verified.version_floor, row.timestamp_ns);
                    const logical_row: transcript.Row = .{ .key = row.key, .json = row.value, .version = row.timestamp_ns, .ttl_source_ns = row.ttl_source_ns };
                    self.verified.logical_digest = transcript.append(self.verified.logical_digest, logical_row.digest());
                }
                self.verified.count = std.math.add(u64, self.verified.count, row_count) catch return error.BackupIntegrityFailure;
                if (row_count != 0) {
                    const key = try self.alloc.dupe(u8, previous.?);
                    self.clearPreviousKey();
                    self.last_key = key;
                }
            },
            else => {},
        }
    }
};
