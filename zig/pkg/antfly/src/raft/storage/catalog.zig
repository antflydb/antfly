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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const builtin = @import("builtin");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const snapshot_files = @import("../../storage/snapshot_files.zig");
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const raft_engine = @import("raft_engine");
const platform_sync = @import("antfly_platform").sync;

const Sha256 = std.crypto.hash.sha2.Sha256;
const replica_catalog_header = "ANTFLY_REPLICA_CATALOG 2";
const replica_catalog_footer_prefix = "ANTFLY_REPLICA_CATALOG_SHA256 ";
const replica_catalog_digest_domain = "antfly-replica-catalog-v2\x00";
const max_replica_catalog_record_bytes = 64 * 1024;
const max_replica_catalog_records = 1_000_000;
const max_replica_catalog_bytes = 256 * 1024 * 1024;

const TestPersistFailureBoundary = enum {
    before_publish,
    after_publish,
};

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

fn nextRevision(current: u64) !u64 {
    if (current == std.math.maxInt(u64)) return error.ReplicaCatalogRevisionExhausted;
    return current + 1;
}

fn updateCatalogDigest(hasher: *Sha256, record: []const u8) void {
    var encoded_len: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded_len, @intCast(record.len), .little);
    hasher.update(&encoded_len);
    hasher.update(record);
}

fn finalizeCatalogDigest(hasher: *Sha256, record_count: usize) [Sha256.digest_length]u8 {
    var encoded_count: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded_count, @intCast(record_count), .little);
    hasher.update(&encoded_count);
    var digest: [Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return digest;
}

fn parseCatalogFooter(line: []const u8) !struct {
    record_count: usize,
    digest: [Sha256.digest_length]u8,
} {
    if (!std.mem.startsWith(u8, line, replica_catalog_footer_prefix))
        return error.InvalidReplicaCatalog;
    const payload = line[replica_catalog_footer_prefix.len..];
    const separator = std.mem.indexOfScalar(u8, payload, ' ') orelse
        return error.InvalidReplicaCatalog;
    if (separator == 0 or separator + 1 >= payload.len) return error.InvalidReplicaCatalog;
    const record_count = std.fmt.parseInt(usize, payload[0..separator], 10) catch
        return error.InvalidReplicaCatalog;
    const encoded_digest = payload[separator + 1 ..];
    if (encoded_digest.len != Sha256.digest_length * 2) return error.InvalidReplicaCatalog;
    var digest: [Sha256.digest_length]u8 = undefined;
    _ = std.fmt.hexToBytes(&digest, encoded_digest) catch return error.InvalidReplicaCatalog;
    return .{ .record_count = record_count, .digest = digest };
}

pub const ReplicaBootstrapMode = enum {
    empty,
    persisted,
    fetch_snapshot,
    quepaxa_genesis,
    native_raft_return,
};

pub const SnapshotBootstrapRecord = struct {
    from_node_id: u64,
    term: u64 = 0,
    snapshot_id: []const u8,
    uri: []const u8 = "",
    format: raft_engine.runtime.snapshot_transport_iface.SnapshotArtifactFormat = .unknown,

    /// Keep the durable catalog predecessor-readable during the decoder-first
    /// rollout. The isolated v2 URI is already a lossless discriminator for
    /// Antfly snapshot artifacts, so emitting `format` here would only make a
    /// node rollback reject an otherwise valid local catalog as an unknown JSON
    /// field. The default parser still accepts catalogs written by development
    /// builds that included the explicit field.
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("from_node_id");
        try writer.write(self.from_node_id);
        try writer.objectField("term");
        try writer.write(self.term);
        try writer.objectField("snapshot_id");
        try writer.write(self.snapshot_id);
        try writer.objectField("uri");
        try writer.write(self.uri);
        try writer.endObject();
    }

    pub fn inferFormat(snapshot_id: []const u8, uri: []const u8) raft_engine.runtime.snapshot_transport_iface.SnapshotArtifactFormat {
        const v2_routes = [_][]const u8{
            "/raft/v2/snapshot/upload",
            "/raft/v2/snapshot/fetch",
        };
        for (v2_routes) |route| {
            const pos = std.mem.lastIndexOf(u8, uri, route) orelse continue;
            const suffix = uri[pos + route.len ..];
            if (suffix.len == snapshot_id.len + 1 and suffix[0] == '/' and
                std.mem.eql(u8, suffix[1..], snapshot_id))
                return .chunked_manifest_v2;
        }
        return .unknown;
    }

    pub fn effectiveFormat(self: SnapshotBootstrapRecord) raft_engine.runtime.snapshot_transport_iface.SnapshotArtifactFormat {
        if (self.format != .unknown) return self.format;
        return inferFormat(self.snapshot_id, self.uri);
    }

    pub fn clone(self: SnapshotBootstrapRecord, alloc: std.mem.Allocator) !SnapshotBootstrapRecord {
        var cloned = SnapshotBootstrapRecord{
            .from_node_id = self.from_node_id,
            .term = self.term,
            .snapshot_id = try alloc.dupe(u8, self.snapshot_id),
            .uri = "",
            .format = self.effectiveFormat(),
        };
        errdefer alloc.free(cloned.snapshot_id);
        cloned.uri = try alloc.dupe(u8, self.uri);
        return cloned;
    }

    pub fn deinit(self: *SnapshotBootstrapRecord, alloc: std.mem.Allocator) void {
        alloc.free(self.snapshot_id);
        alloc.free(self.uri);
        self.* = undefined;
    }

    pub fn toRuntime(self: SnapshotBootstrapRecord, alloc: std.mem.Allocator) !raft_engine.runtime.replica.SnapshotBootstrap {
        var runtime = raft_engine.runtime.replica.SnapshotBootstrap{
            .from = self.from_node_id,
            .term = self.term,
            .locator = .{
                .snapshot_id = try alloc.dupe(u8, self.snapshot_id),
                .uri = "",
                .format = self.effectiveFormat(),
            },
            .fetch_immediately = true,
        };
        errdefer alloc.free(runtime.locator.snapshot_id);
        runtime.locator.uri = try alloc.dupe(u8, self.uri);
        return runtime;
    }
};

pub const BackupRestoreBootstrapRecord = struct {
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    location: []const u8,
    snapshot_path: []const u8,
    connection: []const u8,
    artifact_size_bytes: u64,
    artifact_sha256: []const u8,
    native_manifest_size_bytes: u64 = 0,
    native_manifest_sha256: []const u8 = "",

    /// Destination binding travels with bootstrap so the first staged import
    /// uses the new incarnation, before any serving DB can be opened.
    destination_table_name: []const u8 = "",
    destination_table_id: u64 = 0,
    destination_shard_id: u64 = 0,
    destination_range_id: u64 = 0,

    pub fn validate(self: BackupRestoreBootstrapRecord) !void {
        if (self.destination_table_name.len > 1024 or
            ((self.destination_table_name.len == 0) != (self.destination_table_id == 0)) or
            ((self.destination_table_name.len == 0) != (self.destination_shard_id == 0)) or
            ((self.destination_table_name.len == 0) != (self.destination_range_id == 0))) return error.InvalidBackupRestoreBootstrap;
        for (self.destination_table_name) |c| if (c < 0x20 or c == 0x7f) return error.InvalidBackupRestoreBootstrap;
        if (self.backup_id.len == 0 or
            self.backup_id.len > 128 or
            self.artifact_backup_id.len == 0 or
            self.artifact_backup_id.len > 128 or
            self.location.len == 0 or
            self.location.len > 4096 or
            self.snapshot_path.len == 0 or
            self.snapshot_path.len > 4096 or
            self.connection.len == 0 or
            self.connection.len > 256 or
            self.artifact_sha256.len != std.crypto.hash.sha2.Sha256.digest_length * 2 or
            ((self.native_manifest_size_bytes == 0) != (self.native_manifest_sha256.len == 0)) or
            (self.native_manifest_sha256.len != 0 and
                self.native_manifest_sha256.len != std.crypto.hash.sha2.Sha256.digest_length * 2))
        {
            return error.InvalidBackupRestoreBootstrap;
        }
        for (self.backup_id) |c| {
            if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.')
                return error.InvalidBackupRestoreBootstrap;
        }
        for (self.artifact_backup_id) |c| {
            if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.')
                return error.InvalidBackupRestoreBootstrap;
        }
        if (std.mem.eql(u8, self.backup_id, ".") or
            std.mem.eql(u8, self.backup_id, "..") or
            std.mem.eql(u8, self.artifact_backup_id, ".") or
            std.mem.eql(u8, self.artifact_backup_id, "..") or
            std.mem.indexOfScalar(u8, self.location, 0) != null or
            std.mem.indexOfScalar(u8, self.connection, 0) != null or
            std.fs.path.isAbsolute(self.snapshot_path) or
            std.mem.indexOfScalar(u8, self.snapshot_path, '\\') != null or
            std.mem.indexOfScalar(u8, self.snapshot_path, 0) != null)
        {
            return error.InvalidBackupRestoreBootstrap;
        }
        var components = std.mem.splitScalar(u8, self.snapshot_path, '/');
        while (components.next()) |component| {
            if (component.len == 0 or
                std.mem.eql(u8, component, ".") or
                std.mem.eql(u8, component, ".."))
            {
                return error.InvalidBackupRestoreBootstrap;
            }
        }
        for (self.artifact_sha256) |c| {
            if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f'))
                return error.InvalidBackupRestoreBootstrap;
        }
        for (self.native_manifest_sha256) |c| {
            if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f'))
                return error.InvalidBackupRestoreBootstrap;
        }
    }

    pub fn clone(self: BackupRestoreBootstrapRecord, alloc: std.mem.Allocator) !BackupRestoreBootstrapRecord {
        var cloned = BackupRestoreBootstrapRecord{
            .destination_table_id = self.destination_table_id,
            .destination_shard_id = self.destination_shard_id,
            .destination_range_id = self.destination_range_id,
            .backup_id = "",
            .artifact_backup_id = "",
            .location = "",
            .snapshot_path = "",
            .connection = "",
            .artifact_size_bytes = self.artifact_size_bytes,
            .artifact_sha256 = "",
            .native_manifest_size_bytes = self.native_manifest_size_bytes,
            .native_manifest_sha256 = "",
        };
        cloned.backup_id = try alloc.dupe(u8, self.backup_id);
        errdefer alloc.free(cloned.backup_id);
        cloned.artifact_backup_id = try alloc.dupe(u8, self.artifact_backup_id);
        errdefer alloc.free(cloned.artifact_backup_id);
        cloned.location = try alloc.dupe(u8, self.location);
        errdefer alloc.free(cloned.location);
        cloned.snapshot_path = try alloc.dupe(u8, self.snapshot_path);
        errdefer alloc.free(cloned.snapshot_path);
        cloned.connection = try alloc.dupe(u8, self.connection);
        errdefer alloc.free(cloned.connection);
        cloned.artifact_sha256 = try alloc.dupe(u8, self.artifact_sha256);
        errdefer alloc.free(cloned.artifact_sha256);
        cloned.native_manifest_sha256 = try alloc.dupe(u8, self.native_manifest_sha256);
        errdefer alloc.free(cloned.native_manifest_sha256);
        cloned.destination_table_name = try alloc.dupe(u8, self.destination_table_name);
        return cloned;
    }

    pub fn deinit(self: *BackupRestoreBootstrapRecord, alloc: std.mem.Allocator) void {
        alloc.free(self.destination_table_name);
        alloc.free(self.backup_id);
        alloc.free(self.artifact_backup_id);
        alloc.free(self.location);
        alloc.free(self.snapshot_path);
        alloc.free(self.connection);
        alloc.free(self.artifact_sha256);
        alloc.free(self.native_manifest_sha256);
        self.* = undefined;
    }
};

pub const ReplicaBootstrapSource = union(enum) {
    empty,
    persisted,
    quepaxa_genesis,
    native_raft_return,
    raft_snapshot_fetch: SnapshotBootstrapRecord,
    backup_db_snapshot_restore: BackupRestoreBootstrapRecord,
};

pub const ReplicaRecord = struct {
    group_id: u64,
    replica_id: u64,
    local_node_id: u64,
    bootstrap_mode: ReplicaBootstrapMode = .persisted,
    metadata_version: u64 = 0,
    /// Metadata-issued physical admission generation for an unpublished
    /// initial-FK child. Stable across placement refreshes, rotated when a
    /// removed/replaced replica is admitted again, and persisted in this
    /// local catalog before the owner is made live. Zero means this is not
    /// such an owner; it is never by itself a cancellation/deletion proof.
    initial_fk_root_generation: u64 = 0,
    snapshot_bootstrap: ?SnapshotBootstrapRecord = null,
    backup_restore_bootstrap: ?BackupRestoreBootstrapRecord = null,
    /// The independent approval required for a returned native shard.
    native_return_plan: ?[32]u8 = null,

    pub fn jsonStringify(self: ReplicaRecord, writer: anytype) !void {
        try writer.beginObject();
        const fields = @typeInfo(ReplicaRecord).@"struct";
        inline for (fields.field_names, fields.field_types) |name, field_type| {
            const value = @field(self, name);
            var emit_field = true;
            if (@typeInfo(field_type) == .optional) {
                const is_return_plan = comptime std.mem.eql(u8, name, "native_return_plan");
                // Ordinary placements retain the previous durable JSON shape.
                emit_field = value != null or (!is_return_plan and writer.options.emit_null_optional_fields);
            }
            if (emit_field) {
                try writer.objectField(name);
                try writer.write(value);
            }
        }
        try writer.endObject();
    }

    pub fn validateNativeReturn(self: ReplicaRecord) !void {
        if (self.bootstrap_mode != .native_raft_return) {
            if (self.native_return_plan != null) return error.InvalidNativeRaftReturnPlacement;
            return;
        }
        const plan = self.native_return_plan orelse return error.InvalidNativeRaftReturnPlacement;
        if (std.mem.allEqual(u8, &plan, 0) or self.initial_fk_root_generation != 0 or
            self.snapshot_bootstrap != null or self.backup_restore_bootstrap != null)
            return error.InvalidNativeRaftReturnPlacement;
    }

    pub fn clone(self: ReplicaRecord, alloc: std.mem.Allocator) !ReplicaRecord {
        var cloned = self;
        cloned.snapshot_bootstrap = null;
        cloned.backup_restore_bootstrap = null;
        if (self.snapshot_bootstrap) |record| {
            cloned.snapshot_bootstrap = try record.clone(alloc);
        }
        errdefer if (cloned.snapshot_bootstrap) |*record| record.deinit(alloc);
        cloned.backup_restore_bootstrap = if (self.backup_restore_bootstrap) |record|
            try record.clone(alloc)
        else
            null;
        return cloned;
    }

    pub fn deinit(self: *ReplicaRecord, alloc: std.mem.Allocator) void {
        if (self.snapshot_bootstrap) |*record| record.deinit(alloc);
        if (self.backup_restore_bootstrap) |*record| record.deinit(alloc);
        self.* = undefined;
    }

    pub fn bootstrapSource(self: ReplicaRecord) ReplicaBootstrapSource {
        if (self.bootstrap_mode == .quepaxa_genesis) return .quepaxa_genesis;
        if (self.bootstrap_mode == .native_raft_return) return .native_raft_return;
        if (self.backup_restore_bootstrap) |record| return .{ .backup_db_snapshot_restore = record };
        if (self.snapshot_bootstrap) |record| return .{ .raft_snapshot_fetch = record };
        return switch (self.bootstrap_mode) {
            .empty => .empty,
            .persisted, .fetch_snapshot => .persisted,
            .quepaxa_genesis, .native_raft_return => unreachable,
        };
    }
};

pub fn eqlReplicaRecord(left: ReplicaRecord, right: ReplicaRecord) bool {
    if (left.group_id != right.group_id) return false;
    if (left.replica_id != right.replica_id) return false;
    if (left.local_node_id != right.local_node_id) return false;
    if (left.bootstrap_mode != right.bootstrap_mode) return false;
    if (left.metadata_version != right.metadata_version) return false;
    if (left.initial_fk_root_generation != right.initial_fk_root_generation) return false;
    if (!std.meta.eql(left.native_return_plan, right.native_return_plan)) return false;
    if ((left.snapshot_bootstrap == null) != (right.snapshot_bootstrap == null)) return false;
    if ((left.backup_restore_bootstrap == null) != (right.backup_restore_bootstrap == null)) return false;
    if (left.snapshot_bootstrap) |snapshot| {
        const other = right.snapshot_bootstrap.?;
        if (snapshot.from_node_id != other.from_node_id) return false;
        if (snapshot.term != other.term) return false;
        if (snapshot.effectiveFormat() != other.effectiveFormat()) return false;
        if (!std.mem.eql(u8, snapshot.snapshot_id, other.snapshot_id)) return false;
        if (!std.mem.eql(u8, snapshot.uri, other.uri)) return false;
    }
    if (left.backup_restore_bootstrap) |backup| {
        const other = right.backup_restore_bootstrap.?;
        if (!std.mem.eql(u8, backup.backup_id, other.backup_id)) return false;
        if (!std.mem.eql(u8, backup.artifact_backup_id, other.artifact_backup_id)) return false;
        if (!std.mem.eql(u8, backup.location, other.location)) return false;
        if (!std.mem.eql(u8, backup.snapshot_path, other.snapshot_path)) return false;
        if (!std.mem.eql(u8, backup.connection, other.connection)) return false;
        if (backup.artifact_size_bytes != other.artifact_size_bytes) return false;
        if (!std.mem.eql(u8, backup.artifact_sha256, other.artifact_sha256)) return false;
        if (backup.native_manifest_size_bytes != other.native_manifest_size_bytes) return false;
        if (!std.mem.eql(u8, backup.native_manifest_sha256, other.native_manifest_sha256)) return false;
        if (!std.mem.eql(u8, backup.destination_table_name, other.destination_table_name) or
            backup.destination_table_id != other.destination_table_id or
            backup.destination_shard_id != other.destination_shard_id or
            backup.destination_range_id != other.destination_range_id) return false;
    }
    return true;
}

pub fn freeReplicaRecords(alloc: std.mem.Allocator, records: []ReplicaRecord) void {
    for (records) |*record| record.deinit(alloc);
    alloc.free(records);
}

pub fn freeRuntimeBootstrap(alloc: std.mem.Allocator, bootstrap: *raft_engine.runtime.ReplicaBootstrap) void {
    switch (bootstrap.*) {
        .fetch_snapshot => |*snapshot| {
            alloc.free(snapshot.locator.snapshot_id);
            alloc.free(snapshot.locator.uri);
        },
        else => {},
    }
    bootstrap.* = undefined;
}

pub fn runtimeBootstrapFromRecord(
    alloc: std.mem.Allocator,
    record: ReplicaRecord,
) !raft_engine.runtime.ReplicaBootstrap {
    try record.validateNativeReturn();
    return switch (record.bootstrapSource()) {
        .empty => .empty,
        .persisted => .persisted,
        .quepaxa_genesis => error.WrongReplicaConsensus,
        .native_raft_return => error.ReplicaAdmissionRejected,
        .raft_snapshot_fetch => |snapshot| .{ .fetch_snapshot = try snapshot.toRuntime(alloc) },
        .backup_db_snapshot_restore => .persisted,
    };
}

pub const ReplicaCatalog = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        upsert_replica: *const fn (ptr: *anyopaque, record: ReplicaRecord) anyerror!void,
        remove_replica: *const fn (ptr: *anyopaque, group_id: u64) anyerror!bool,
        contains_replica: *const fn (ptr: *anyopaque, group_id: u64) bool,
        list_replicas: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator) anyerror![]ReplicaRecord,
        snapshot_replicas: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator) anyerror!ReplicaCatalogSnapshot,
        read_replica: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) anyerror!ReplicaCatalogPoint,
        revision: *const fn (ptr: *anyopaque) ReplicaCatalogToken,
        try_revision: ?*const fn (*anyopaque) ?ReplicaCatalogToken = null,
        apply_batch: *const fn (
            ptr: *anyopaque,
            expected_token: ReplicaCatalogToken,
            upserts: []const ReplicaRecord,
            removals: []const u64,
        ) anyerror!ReplicaCatalogToken,
        prepare_batch: *const fn (
            ptr: *anyopaque,
            expected_token: ReplicaCatalogToken,
            upserts: []const ReplicaRecord,
            removals: []const u64,
        ) anyerror!PreparedReplicaCatalogBatch,
    };

    pub fn upsertReplica(self: ReplicaCatalog, record: ReplicaRecord) !void {
        try validateReplicaRecord(record);
        return try self.vtable.upsert_replica(self.ptr, record);
    }

    pub fn removeReplica(self: ReplicaCatalog, group_id: u64) !bool {
        return try self.vtable.remove_replica(self.ptr, group_id);
    }

    pub fn containsReplica(self: ReplicaCatalog, group_id: u64) bool {
        return self.vtable.contains_replica(self.ptr, group_id);
    }

    pub fn listReplicas(self: ReplicaCatalog, alloc: std.mem.Allocator) ![]ReplicaRecord {
        return try self.vtable.list_replicas(self.ptr, alloc);
    }

    /// Captures membership and its revision under one catalog lock. Reconcilers
    /// must use this instead of separately listing records and reading the
    /// revision, which would allow an intervening writer to make a stale diff
    /// pass the optimistic revision fence.
    pub fn snapshotReplicas(self: ReplicaCatalog, alloc: std.mem.Allocator) !ReplicaCatalogSnapshot {
        return try self.vtable.snapshot_replicas(self.ptr, alloc);
    }

    /// A bounded point read with the same revision fence as a full snapshot.
    /// The record is cloned while holding the catalog mutex, so the caller
    /// owns it even if another thread replaces or retires the catalog entry.
    pub fn readReplica(self: ReplicaCatalog, alloc: std.mem.Allocator, group_id: u64) !ReplicaCatalogPoint {
        return try self.vtable.read_replica(self.ptr, alloc, group_id);
    }

    /// Frozen readers must never wait behind a catalog writer. A miss
    /// disables durable placement evidence for this capture only.
    pub fn tryToken(self: ReplicaCatalog) ?ReplicaCatalogToken {
        const read = self.vtable.try_revision orelse return null;
        return read(self.ptr);
    }

    pub fn token(self: ReplicaCatalog) ReplicaCatalogToken {
        return self.vtable.revision(self.ptr);
    }

    /// Numeric revision is exposed for diagnostics and observability only.
    /// Mutations require the opaque token returned by `token` or a snapshot.
    pub fn revision(self: ReplicaCatalog) u64 {
        return self.token().revision;
    }

    pub fn applyBatch(
        self: ReplicaCatalog,
        expected_token: ReplicaCatalogToken,
        upserts: []const ReplicaRecord,
        removals: []const u64,
    ) !ReplicaCatalogToken {
        for (upserts) |record| try validateReplicaRecord(record);
        return try self.vtable.apply_batch(self.ptr, expected_token, upserts, removals);
    }

    /// Performs allocation, cloning, serialization, and file fsync before the
    /// caller enters a correctness-critical publication barrier. `commit`
    /// performs only the optimistic revision check and atomic publication.
    pub fn prepareBatch(
        self: ReplicaCatalog,
        expected_token: ReplicaCatalogToken,
        upserts: []const ReplicaRecord,
        removals: []const u64,
    ) !PreparedReplicaCatalogBatch {
        for (upserts) |record| try validateReplicaRecord(record);
        return try self.vtable.prepare_batch(self.ptr, expected_token, upserts, removals);
    }
};

test "replica catalog frozen admission does not block behind a writer" {
    var backing = MemoryReplicaCatalog.init(std.testing.allocator);
    defer backing.deinit();
    const iface = backing.catalog();
    try std.testing.expectEqual(iface.token(), iface.tryToken().?);
    try std.testing.expect(backing.mutex.tryLock());
    defer backing.mutex.unlock();
    try std.testing.expect(iface.tryToken() == null);
}

/// Opaque optimistic-concurrency capability for one catalog generation.
/// Reconciliation carries this value forward across admission and retirement
/// instead of reconstructing a fence from a newly observed integer.
pub const ReplicaCatalogToken = struct {
    revision: u64,
};

/// An owned catalog transaction whose expensive preparation has completed.
/// Handles are single-use and must always be deinitialized, including after a
/// successful commit. Implementations may transfer the retired generation to
/// the handle so reclamation stays out of a caller's publication barrier;
/// callers should therefore defer deinit until after releasing that barrier.
pub const PreparedReplicaCatalogBatch = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        commit: *const fn (ptr: *anyopaque) anyerror!ReplicaCatalogToken,
        deinit: *const fn (ptr: *anyopaque) void,
    };

    pub fn commit(self: *PreparedReplicaCatalogBatch) !ReplicaCatalogToken {
        return try self.vtable.commit(self.ptr);
    }

    pub fn deinit(self: *PreparedReplicaCatalogBatch) void {
        self.vtable.deinit(self.ptr);
        self.* = undefined;
    }
};

pub const ReplicaCatalogSnapshot = struct {
    token: ReplicaCatalogToken,
    records: []ReplicaRecord,

    pub fn deinit(self: *ReplicaCatalogSnapshot, alloc: std.mem.Allocator) void {
        freeReplicaRecords(alloc, self.records);
        self.* = undefined;
    }
};

pub const ReplicaCatalogPoint = struct {
    token: ReplicaCatalogToken,
    record: ?ReplicaRecord,

    pub fn deinit(self: *ReplicaCatalogPoint, alloc: std.mem.Allocator) void {
        if (self.record) |*record| record.deinit(alloc);
        self.* = undefined;
    }
};

pub const MemoryReplicaCatalog = struct {
    alloc: std.mem.Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    current_revision: u64 = 1,
    records: std.AutoHashMapUnmanaged(u64, ReplicaRecord) = .empty,
    test_prepared_reclamations: if (builtin.is_test) usize else void = if (builtin.is_test) 0 else {},

    pub fn init(alloc: std.mem.Allocator) MemoryReplicaCatalog {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *MemoryReplicaCatalog) void {
        var it = self.records.valueIterator();
        while (it.next()) |record| record.deinit(self.alloc);
        self.records.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn catalog(self: *MemoryReplicaCatalog) ReplicaCatalog {
        return .{
            .ptr = self,
            .vtable = &.{
                .upsert_replica = upsertReplica,
                .remove_replica = removeReplica,
                .contains_replica = containsReplica,
                .list_replicas = listReplicas,
                .snapshot_replicas = snapshotReplicas,
                .read_replica = readReplica,
                .revision = revision,
                .try_revision = tryRevision,
                .apply_batch = applyBatch,
                .prepare_batch = prepareBatch,
            },
        };
    }

    fn upsertReplica(ptr: *anyopaque, record: ReplicaRecord) !void {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.records.getPtr(record.group_id)) |existing| {
            if (eqlReplicaRecord(existing.*, record)) return;
        }
        const next_revision = try nextRevision(self.current_revision);
        const owned = try record.clone(self.alloc);
        errdefer {
            var cleanup = owned;
            cleanup.deinit(self.alloc);
        }
        if (self.records.getPtr(record.group_id)) |existing| {
            existing.deinit(self.alloc);
            existing.* = owned;
            self.current_revision = next_revision;
            return;
        }
        try self.records.put(self.alloc, record.group_id, owned);
        self.current_revision = next_revision;
    }

    fn removeReplica(ptr: *anyopaque, group_id: u64) !bool {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (!self.records.contains(group_id)) return false;
        const next_revision = try nextRevision(self.current_revision);
        const removed = self.records.fetchRemove(group_id) orelse unreachable;
        var record = removed.value;
        record.deinit(self.alloc);
        self.current_revision = next_revision;
        return true;
    }

    fn containsReplica(ptr: *anyopaque, group_id: u64) bool {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return self.records.contains(group_id);
    }

    fn listReplicas(ptr: *anyopaque, alloc: std.mem.Allocator) ![]ReplicaRecord {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return try cloneReplicaRecordsFromMap(alloc, &self.records);
    }

    fn snapshotReplicas(ptr: *anyopaque, alloc: std.mem.Allocator) !ReplicaCatalogSnapshot {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return .{
            .token = .{ .revision = self.current_revision },
            .records = try cloneReplicaRecordsFromMap(alloc, &self.records),
        };
    }

    fn readReplica(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !ReplicaCatalogPoint {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const record = self.records.get(group_id);
        return .{
            .token = .{ .revision = self.current_revision },
            .record = if (record) |value| try value.clone(alloc) else null,
        };
    }

    fn tryRevision(ptr: *anyopaque) ?ReplicaCatalogToken {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        return .{ .revision = self.current_revision };
    }

    fn revision(ptr: *anyopaque) ReplicaCatalogToken {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return .{ .revision = self.current_revision };
    }

    fn applyBatch(
        ptr: *anyopaque,
        expected_token: ReplicaCatalogToken,
        upserts: []const ReplicaRecord,
        removals: []const u64,
    ) !ReplicaCatalogToken {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.current_revision != expected_token.revision) return error.ReplicaCatalogRevisionChanged;
        if (upserts.len == 0 and removals.len == 0) return .{ .revision = self.current_revision };
        if (replicaBatchClearlyNoOp(&self.records, upserts, removals)) return .{ .revision = self.current_revision };

        var next = try cloneReplicaMapFromMap(self.alloc, &self.records);
        errdefer deinitReplicaMap(self.alloc, &next);
        try applyReplicaBatchToMap(self.alloc, &next, upserts, removals);
        if (replicaMapsEqual(&self.records, &next)) {
            deinitReplicaMap(self.alloc, &next);
            return .{ .revision = self.current_revision };
        }
        const next_revision = try nextRevision(self.current_revision);
        deinitReplicaMap(self.alloc, &self.records);
        self.records = next;
        self.current_revision = next_revision;
        return .{ .revision = next_revision };
    }

    const PreparedBatch = struct {
        owner: *MemoryReplicaCatalog,
        expected_token: ReplicaCatalogToken,
        next: std.AutoHashMapUnmanaged(u64, ReplicaRecord) = .empty,
        retired: std.AutoHashMapUnmanaged(u64, ReplicaRecord) = .empty,
        changed: bool,
        commit_attempted: bool = false,
        map_transferred: bool = false,

        fn commitOpaque(ptr: *anyopaque) !ReplicaCatalogToken {
            const self: *PreparedBatch = @ptrCast(@alignCast(ptr));
            if (self.commit_attempted) return error.ReplicaCatalogBatchAlreadyCommitted;
            self.commit_attempted = true;
            lockAtomic(&self.owner.mutex);
            defer self.owner.mutex.unlock();
            if (self.owner.current_revision != self.expected_token.revision)
                return error.ReplicaCatalogRevisionChanged;
            if (!self.changed) return .{ .revision = self.owner.current_revision };
            const next_revision = try nextRevision(self.owner.current_revision);
            self.retired = self.owner.records;
            self.owner.records = self.next;
            self.next = .empty;
            self.map_transferred = true;
            self.owner.current_revision = next_revision;
            return .{ .revision = next_revision };
        }

        fn deinitOpaque(ptr: *anyopaque) void {
            const self: *PreparedBatch = @ptrCast(@alignCast(ptr));
            if (!self.map_transferred) deinitReplicaMap(self.owner.alloc, &self.next);
            if (builtin.is_test and self.retired.count() != 0)
                self.owner.test_prepared_reclamations += 1;
            deinitReplicaMap(self.owner.alloc, &self.retired);
            const alloc = self.owner.alloc;
            alloc.destroy(self);
        }
    };

    fn prepareBatch(
        ptr: *anyopaque,
        expected_token: ReplicaCatalogToken,
        upserts: []const ReplicaRecord,
        removals: []const u64,
    ) !PreparedReplicaCatalogBatch {
        const self: *MemoryReplicaCatalog = @ptrCast(@alignCast(ptr));
        const prepared = try self.alloc.create(PreparedBatch);
        errdefer self.alloc.destroy(prepared);
        prepared.* = .{
            .owner = self,
            .expected_token = expected_token,
            .changed = false,
        };
        errdefer deinitReplicaMap(self.alloc, &prepared.next);

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.current_revision != expected_token.revision)
            return error.ReplicaCatalogRevisionChanged;
        if (upserts.len == 0 and removals.len == 0 or
            replicaBatchClearlyNoOp(&self.records, upserts, removals))
        {
            return .{
                .ptr = prepared,
                .vtable = &.{
                    .commit = PreparedBatch.commitOpaque,
                    .deinit = PreparedBatch.deinitOpaque,
                },
            };
        }
        prepared.next = try cloneReplicaMapFromMap(self.alloc, &self.records);
        try applyReplicaBatchToMap(self.alloc, &prepared.next, upserts, removals);
        prepared.changed = !replicaMapsEqual(&self.records, &prepared.next);
        return .{
            .ptr = prepared,
            .vtable = &.{
                .commit = PreparedBatch.commitOpaque,
                .deinit = PreparedBatch.deinitOpaque,
            },
        };
    }
};

pub const FileReplicaCatalog = struct {
    alloc: std.mem.Allocator,
    io_impl: std.Io.Threaded,
    path: []const u8,
    mutex: std.atomic.Mutex = .unlocked,
    current_revision: u64 = 1,
    records: std.AutoHashMapUnmanaged(u64, ReplicaRecord) = .empty,
    test_persist_failure_boundary: if (builtin.is_test) ?TestPersistFailureBoundary else void = if (builtin.is_test) null else {},
    test_prepared_reclamations: if (builtin.is_test) usize else void = if (builtin.is_test) 0 else {},

    pub fn init(alloc: std.mem.Allocator, path: []const u8) !FileReplicaCatalog {
        var self = FileReplicaCatalog{
            .alloc = alloc,
            .io_impl = threaded_io_limits.initService(alloc),
            .path = try alloc.dupe(u8, path),
        };
        errdefer {
            deinitReplicaMap(alloc, &self.records);
            alloc.free(self.path);
            self.io_impl.deinit();
        }
        self.cleanupPreparedArtifacts() catch |err| {
            std.log.warn(
                "replica catalog prepared-image cleanup deferred path={s} err={s}",
                .{ self.path, @errorName(err) },
            );
        };
        try self.load();
        return self;
    }

    pub fn deinit(self: *FileReplicaCatalog) void {
        var it = self.records.valueIterator();
        while (it.next()) |record| record.deinit(self.alloc);
        self.records.deinit(self.alloc);
        self.alloc.free(self.path);
        self.io_impl.deinit();
        self.* = undefined;
    }

    pub fn catalog(self: *FileReplicaCatalog) ReplicaCatalog {
        return .{
            .ptr = self,
            .vtable = &.{
                .upsert_replica = upsertReplica,
                .remove_replica = removeReplica,
                .contains_replica = containsReplica,
                .list_replicas = listReplicas,
                .snapshot_replicas = snapshotReplicas,
                .read_replica = readReplica,
                .revision = revision,
                .try_revision = tryRevision,
                .apply_batch = applyBatch,
                .prepare_batch = prepareBatch,
            },
        };
    }

    fn upsertReplica(ptr: *anyopaque, record: ReplicaRecord) !void {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.records.getPtr(record.group_id)) |existing| {
            if (eqlReplicaRecord(existing.*, record)) return;
        }
        const next_revision = try nextRevision(self.current_revision);
        var owned = try record.clone(self.alloc);
        var map_owns_record = false;
        defer if (!map_owns_record) owned.deinit(self.alloc);

        const entry = try self.records.getOrPut(self.alloc, record.group_id);
        if (entry.found_existing) {
            var previous = entry.value_ptr.*;
            entry.value_ptr.* = owned;
            map_owns_record = true;
            var published = false;
            self.persist(&published) catch |err| {
                if (!published) {
                    entry.value_ptr.* = previous;
                    map_owns_record = false;
                } else {
                    previous.deinit(self.alloc);
                    self.current_revision = next_revision;
                }
                return err;
            };
            previous.deinit(self.alloc);
            self.current_revision = next_revision;
        } else {
            entry.value_ptr.* = owned;
            map_owns_record = true;
            var published = false;
            self.persist(&published) catch |err| {
                if (!published) {
                    _ = self.records.fetchRemove(record.group_id) orelse unreachable;
                    map_owns_record = false;
                } else {
                    self.current_revision = next_revision;
                }
                return err;
            };
            self.current_revision = next_revision;
        }
    }

    fn removeReplica(ptr: *anyopaque, group_id: u64) !bool {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (!self.records.contains(group_id)) return false;
        const next_revision = try nextRevision(self.current_revision);
        const removed = self.records.fetchRemove(group_id) orelse unreachable;
        var published = false;
        self.persist(&published) catch |err| {
            if (!published) {
                self.records.putAssumeCapacity(group_id, removed.value);
            } else {
                var record = removed.value;
                record.deinit(self.alloc);
                self.current_revision = next_revision;
            }
            return err;
        };
        var record = removed.value;
        record.deinit(self.alloc);
        self.current_revision = next_revision;
        return true;
    }

    fn containsReplica(ptr: *anyopaque, group_id: u64) bool {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return self.records.contains(group_id);
    }

    fn listReplicas(ptr: *anyopaque, alloc: std.mem.Allocator) ![]ReplicaRecord {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return try cloneReplicaRecordsFromMap(alloc, &self.records);
    }

    fn snapshotReplicas(ptr: *anyopaque, alloc: std.mem.Allocator) !ReplicaCatalogSnapshot {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return .{
            .token = .{ .revision = self.current_revision },
            .records = try cloneReplicaRecordsFromMap(alloc, &self.records),
        };
    }

    fn readReplica(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !ReplicaCatalogPoint {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const record = self.records.get(group_id);
        return .{
            .token = .{ .revision = self.current_revision },
            .record = if (record) |value| try value.clone(alloc) else null,
        };
    }

    fn tryRevision(ptr: *anyopaque) ?ReplicaCatalogToken {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        return .{ .revision = self.current_revision };
    }

    fn revision(ptr: *anyopaque) ReplicaCatalogToken {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return .{ .revision = self.current_revision };
    }

    fn applyBatch(
        ptr: *anyopaque,
        expected_token: ReplicaCatalogToken,
        upserts: []const ReplicaRecord,
        removals: []const u64,
    ) !ReplicaCatalogToken {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.current_revision != expected_token.revision) return error.ReplicaCatalogRevisionChanged;
        if (upserts.len == 0 and removals.len == 0) return .{ .revision = self.current_revision };
        if (replicaBatchClearlyNoOp(&self.records, upserts, removals)) return .{ .revision = self.current_revision };

        var next = try cloneReplicaMapFromMap(self.alloc, &self.records);
        errdefer deinitReplicaMap(self.alloc, &next);
        try applyReplicaBatchToMap(self.alloc, &next, upserts, removals);
        if (replicaMapsEqual(&self.records, &next)) {
            deinitReplicaMap(self.alloc, &next);
            return .{ .revision = self.current_revision };
        }
        const next_revision = try nextRevision(self.current_revision);

        var previous = self.records;
        self.records = next;
        var published = false;
        self.persist(&published) catch |err| {
            if (!published) {
                self.records = previous;
            } else {
                deinitReplicaMap(self.alloc, &previous);
                self.current_revision = next_revision;
                // Ownership moved into self.records even though durability
                // confirmation failed; keep errdefer from freeing the live
                // map through its local alias.
                next = .empty;
            }
            return err;
        };
        deinitReplicaMap(self.alloc, &previous);
        self.current_revision = next_revision;
        return .{ .revision = next_revision };
    }

    const PreparedBatch = struct {
        owner: *FileReplicaCatalog,
        expected_token: ReplicaCatalogToken,
        next: std.AutoHashMapUnmanaged(u64, ReplicaRecord) = .empty,
        retired: std.AutoHashMapUnmanaged(u64, ReplicaRecord) = .empty,
        staging_path: ?[]u8 = null,
        changed: bool,
        commit_attempted: bool = false,
        map_transferred: bool = false,
        staging_published: bool = false,

        fn commitOpaque(ptr: *anyopaque) !ReplicaCatalogToken {
            const self: *PreparedBatch = @ptrCast(@alignCast(ptr));
            if (self.commit_attempted) return error.ReplicaCatalogBatchAlreadyCommitted;
            self.commit_attempted = true;
            lockAtomic(&self.owner.mutex);
            defer self.owner.mutex.unlock();
            if (self.owner.current_revision != self.expected_token.revision)
                return error.ReplicaCatalogRevisionChanged;
            if (!self.changed) return .{ .revision = self.owner.current_revision };

            const next_revision = try nextRevision(self.owner.current_revision);
            const staging_path = self.staging_path orelse return error.MissingPreparedReplicaCatalog;
            if (std.fs.path.isAbsolute(self.owner.path)) {
                try std.Io.Dir.renameAbsolute(staging_path, self.owner.path, self.owner.io());
            } else {
                try std.Io.Dir.rename(
                    std.Io.Dir.cwd(),
                    staging_path,
                    std.Io.Dir.cwd(),
                    self.owner.path,
                    self.owner.io(),
                );
            }
            self.staging_published = true;

            // Once rename publishes the prepared image, process memory must
            // reflect it even if the following directory sync reports an
            // error. This avoids allowing a later write to resurrect the
            // pre-rename ownership set.
            self.retired = self.owner.records;
            self.owner.records = self.next;
            self.next = .empty;
            self.map_transferred = true;
            self.owner.current_revision = next_revision;
            try fs_paths.syncDirPortable(
                self.owner.io(),
                std.fs.path.dirname(self.owner.path) orelse ".",
            );
            return .{ .revision = next_revision };
        }

        fn deinitOpaque(ptr: *anyopaque) void {
            const self: *PreparedBatch = @ptrCast(@alignCast(ptr));
            if (!self.map_transferred) deinitReplicaMap(self.owner.alloc, &self.next);
            if (builtin.is_test and self.retired.count() != 0)
                self.owner.test_prepared_reclamations += 1;
            deinitReplicaMap(self.owner.alloc, &self.retired);
            if (self.staging_path) |path| {
                if (!self.staging_published) {
                    if (std.fs.path.isAbsolute(path)) {
                        std.Io.Dir.deleteFileAbsolute(self.owner.io(), path) catch {};
                    } else {
                        std.Io.Dir.cwd().deleteFile(self.owner.io(), path) catch {};
                    }
                }
                self.owner.alloc.free(path);
            }
            const alloc = self.owner.alloc;
            alloc.destroy(self);
        }
    };

    fn prepareBatch(
        ptr: *anyopaque,
        expected_token: ReplicaCatalogToken,
        upserts: []const ReplicaRecord,
        removals: []const u64,
    ) !PreparedReplicaCatalogBatch {
        const self: *FileReplicaCatalog = @ptrCast(@alignCast(ptr));
        const prepared = try self.alloc.create(PreparedBatch);
        errdefer self.alloc.destroy(prepared);
        prepared.* = .{
            .owner = self,
            .expected_token = expected_token,
            .changed = false,
        };
        errdefer deinitReplicaMap(self.alloc, &prepared.next);

        lockAtomic(&self.mutex);
        var catalog_locked = true;
        defer if (catalog_locked) self.mutex.unlock();
        if (self.current_revision != expected_token.revision)
            return error.ReplicaCatalogRevisionChanged;
        if (upserts.len == 0 and removals.len == 0 or
            replicaBatchClearlyNoOp(&self.records, upserts, removals))
        {
            return .{
                .ptr = prepared,
                .vtable = &.{
                    .commit = PreparedBatch.commitOpaque,
                    .deinit = PreparedBatch.deinitOpaque,
                },
            };
        }
        prepared.next = try cloneReplicaMapFromMap(self.alloc, &self.records);
        self.mutex.unlock();
        catalog_locked = false;

        try applyReplicaBatchToMap(self.alloc, &prepared.next, upserts, removals);
        prepared.changed = true;
        var entropy: [16]u8 = undefined;
        self.io().random(&entropy);
        const suffix = std.fmt.bytesToHex(entropy, .lower);
        prepared.staging_path = try std.fmt.allocPrint(
            self.alloc,
            "{s}.prepared-{s}",
            .{ self.path, &suffix },
        );
        errdefer {
            const path = prepared.staging_path.?;
            if (std.fs.path.isAbsolute(path)) {
                std.Io.Dir.deleteFileAbsolute(self.io(), path) catch {};
            } else {
                std.Io.Dir.cwd().deleteFile(self.io(), path) catch {};
            }
            self.alloc.free(path);
            prepared.staging_path = null;
        }
        var staging_published = false;
        try self.persistMapAtPath(
            &prepared.next,
            prepared.staging_path.?,
            &staging_published,
        );
        return .{
            .ptr = prepared,
            .vtable = &.{
                .commit = PreparedBatch.commitOpaque,
                .deinit = PreparedBatch.deinitOpaque,
            },
        };
    }

    fn load(self: *FileReplicaCatalog) !void {
        var file = (if (std.fs.path.isAbsolute(self.path))
            std.Io.Dir.openFileAbsolute(self.io(), self.path, .{})
        else
            std.Io.Dir.cwd().openFile(self.io(), self.path, .{})) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer file.close(self.io());
        const file_stat = try file.stat(self.io());
        if (file_stat.size > max_replica_catalog_bytes)
            return error.ReplicaCatalogTooLarge;

        var read_buffer: [max_replica_catalog_record_bytes + 1]u8 = undefined;
        var reader = file.reader(self.io(), &read_buffer);
        const header = (reader.interface.takeDelimiter('\n') catch |err| switch (err) {
            error.StreamTooLong => return error.InvalidReplicaCatalog,
            else => return err,
        }) orelse return error.InvalidReplicaCatalog;
        if (!std.mem.eql(u8, header, replica_catalog_header))
            return error.InvalidReplicaCatalog;

        var hasher = Sha256.init(.{});
        hasher.update(replica_catalog_digest_domain);
        var record_count: usize = 0;
        var footer_seen = false;
        while ((reader.interface.takeDelimiter('\n') catch |err| switch (err) {
            error.StreamTooLong => return error.ReplicaCatalogRecordTooLarge,
            else => return err,
        })) |line| {
            if (footer_seen or line.len == 0) return error.InvalidReplicaCatalog;
            if (std.mem.startsWith(u8, line, replica_catalog_footer_prefix)) {
                const footer = try parseCatalogFooter(line);
                if (footer.record_count != record_count) return error.InvalidReplicaCatalog;
                const actual_digest = finalizeCatalogDigest(&hasher, record_count);
                if (!std.crypto.timing_safe.eql(
                    [Sha256.digest_length]u8,
                    actual_digest,
                    footer.digest,
                )) return error.InvalidReplicaCatalogChecksum;
                footer_seen = true;
                continue;
            }
            if (line.len > max_replica_catalog_record_bytes)
                return error.ReplicaCatalogRecordTooLarge;
            if (record_count >= max_replica_catalog_records)
                return error.ReplicaCatalogTooLarge;
            updateCatalogDigest(&hasher, line);
            var parsed = record_reader.parseFromSlice(ReplicaRecord, self.alloc, line, .{
                .allocate = .alloc_always,
            }) catch return error.InvalidReplicaCatalog;
            defer parsed.deinit();
            try validateReplicaRecord(parsed.value);
            var record = try parsed.value.clone(self.alloc);
            errdefer record.deinit(self.alloc);
            if (self.records.contains(record.group_id))
                return error.InvalidReplicaCatalog;
            try self.records.put(self.alloc, record.group_id, record);
            record_count += 1;
        }
        if (!footer_seen) return error.InvalidReplicaCatalog;
    }

    /// Prepared images are private, never authoritative until renamed over
    /// the catalog, and may survive an unclean process exit. Remove only this
    /// catalog's namespaced files on startup so repeated crashes cannot grow
    /// the directory without bound.
    fn cleanupPreparedArtifacts(self: *FileReplicaCatalog) !void {
        const parent_path = std.fs.path.dirname(self.path) orelse ".";
        var dir = (if (std.fs.path.isAbsolute(parent_path))
            std.Io.Dir.openDirAbsolute(self.io(), parent_path, .{ .iterate = true })
        else
            std.Io.Dir.cwd().openDir(self.io(), parent_path, .{ .iterate = true })) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer dir.close(self.io());

        const prefix = try std.fmt.allocPrint(
            self.alloc,
            "{s}.prepared-",
            .{std.fs.path.basename(self.path)},
        );
        defer self.alloc.free(prefix);
        var iter = dir.iterateAssumeFirstIteration();
        while (try iter.next(self.io())) |entry| {
            if (entry.kind != .file or !std.mem.startsWith(u8, entry.name, prefix)) continue;
            dir.deleteFile(self.io(), entry.name) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
        }
    }

    fn persist(self: *FileReplicaCatalog, published: *bool) !void {
        return try self.persistMapAtPath(&self.records, self.path, published);
    }

    fn persistMapAtPath(
        self: *FileReplicaCatalog,
        records_map: *const std.AutoHashMapUnmanaged(u64, ReplicaRecord),
        path: []const u8,
        published: *bool,
    ) !void {
        published.* = false;
        const parent_dir = std.fs.path.dirname(path);
        if (parent_dir) |dir| try fs_paths.createDirPathPortable(self.io(), dir);

        const records = try self.alloc.alloc(*const ReplicaRecord, records_map.count());
        defer self.alloc.free(records);
        var values = records_map.valueIterator();
        var count: usize = 0;
        while (values.next()) |record| : (count += 1) records[count] = record;
        std.debug.assert(count == records.len);
        stable_sort.sort(*const ReplicaRecord, records, {}, struct {
            fn lessThan(_: void, lhs: *const ReplicaRecord, rhs: *const ReplicaRecord) bool {
                return lhs.group_id < rhs.group_id;
            }
        }.lessThan);
        try writeCatalogAtomicallyDurableWithFailure(
            self.alloc,
            self.io(),
            path,
            records,
            if (comptime builtin.is_test) self.test_persist_failure_boundary else {},
            published,
        );
    }

    fn io(self: *FileReplicaCatalog) std.Io {
        return self.io_impl.io();
    }

    fn listOwned(self: *FileReplicaCatalog, alloc: std.mem.Allocator) ![]ReplicaRecord {
        var out = try alloc.alloc(ReplicaRecord, self.records.count());
        var i: usize = 0;
        errdefer {
            for (out[0..i]) |*record| record.deinit(alloc);
            alloc.free(out);
        }
        var it = self.records.valueIterator();
        while (it.next()) |record| : (i += 1) out[i] = try record.clone(alloc);
        return out;
    }
};

fn cloneReplicaRecordsFromMap(
    alloc: std.mem.Allocator,
    records: *const std.AutoHashMapUnmanaged(u64, ReplicaRecord),
) ![]ReplicaRecord {
    var out = try alloc.alloc(ReplicaRecord, records.count());
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*record| record.deinit(alloc);
        alloc.free(out);
    }
    var it = records.valueIterator();
    while (it.next()) |record| : (initialized += 1) out[initialized] = try record.clone(alloc);
    return out;
}

fn cloneReplicaMapFromMap(
    alloc: std.mem.Allocator,
    records: *const std.AutoHashMapUnmanaged(u64, ReplicaRecord),
) !std.AutoHashMapUnmanaged(u64, ReplicaRecord) {
    var out = std.AutoHashMapUnmanaged(u64, ReplicaRecord).empty;
    errdefer deinitReplicaMap(alloc, &out);
    try out.ensureTotalCapacity(alloc, @intCast(records.count()));
    var it = records.valueIterator();
    while (it.next()) |record| {
        const owned = try record.clone(alloc);
        const entry = out.getOrPutAssumeCapacity(record.group_id);
        std.debug.assert(!entry.found_existing);
        entry.value_ptr.* = owned;
    }
    return out;
}

fn applyReplicaBatchToMap(
    alloc: std.mem.Allocator,
    records: *std.AutoHashMapUnmanaged(u64, ReplicaRecord),
    upserts: []const ReplicaRecord,
    removals: []const u64,
) !void {
    for (removals) |group_id| {
        const removed = records.fetchRemove(group_id) orelse continue;
        var record = removed.value;
        record.deinit(alloc);
    }
    try records.ensureUnusedCapacity(alloc, @intCast(upserts.len));
    for (upserts) |record| {
        var owned = try record.clone(alloc);
        const entry = records.getOrPutAssumeCapacity(record.group_id);
        if (entry.found_existing) entry.value_ptr.deinit(alloc);
        entry.value_ptr.* = owned;
        owned = undefined;
    }
}

fn deinitReplicaMap(
    alloc: std.mem.Allocator,
    records: *std.AutoHashMapUnmanaged(u64, ReplicaRecord),
) void {
    var it = records.valueIterator();
    while (it.next()) |record| record.deinit(alloc);
    records.deinit(alloc);
    records.* = .empty;
}

fn replicaMapsEqual(
    left: *const std.AutoHashMapUnmanaged(u64, ReplicaRecord),
    right: *const std.AutoHashMapUnmanaged(u64, ReplicaRecord),
) bool {
    if (left.count() != right.count()) return false;
    var it = left.iterator();
    while (it.next()) |entry| {
        const other = right.get(entry.key_ptr.*) orelse return false;
        if (!eqlReplicaRecord(entry.value_ptr.*, other)) return false;
    }
    return true;
}

/// Allocation-free fast path for the overwhelmingly common idempotent batch.
/// Ambiguous remove+upsert overlaps deliberately fall through to the exact
/// cloned-map comparison below rather than spending memory on a second index.
fn replicaBatchClearlyNoOp(
    records: *const std.AutoHashMapUnmanaged(u64, ReplicaRecord),
    upserts: []const ReplicaRecord,
    removals: []const u64,
) bool {
    for (upserts) |record| {
        const existing = records.get(record.group_id) orelse return false;
        if (!eqlReplicaRecord(existing, record)) return false;
    }
    for (removals) |group_id| {
        if (records.contains(group_id)) return false;
    }
    return true;
}

fn validateReplicaRecord(record: ReplicaRecord) !void {
    if (record.initial_fk_root_generation != 0 and record.metadata_version == 0)
        return error.InvalidReplicaCatalog;
    if (record.snapshot_bootstrap != null and record.backup_restore_bootstrap != null)
        return error.InvalidReplicaCatalog;
    if (record.backup_restore_bootstrap) |restore| {
        restore.validate() catch return error.InvalidReplicaCatalog;
    }
}

fn writeCatalogAtomicallyDurable(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    records: []const *const ReplicaRecord,
) !void {
    var published = false;
    return writeCatalogAtomicallyDurableWithFailure(
        alloc,
        io,
        path,
        records,
        if (comptime builtin.is_test) null else {},
        &published,
    );
}

fn writeCatalogAtomicallyDurableWithFailure(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    records: []const *const ReplicaRecord,
    failure_boundary: if (builtin.is_test) ?TestPersistFailureBoundary else void,
    published: *bool,
) !void {
    published.* = false;
    if (records.len > max_replica_catalog_records) return error.ReplicaCatalogTooLarge;
    // A process-local counter can collide with a temp file left by a crash
    // after restart. A 128-bit random suffix keeps stale files harmless while
    // exclusive creation still protects against an unexpected collision.
    var entropy: [16]u8 = undefined;
    io.random(&entropy);
    const suffix = std.fmt.bytesToHex(entropy, .lower);

    if (std.fs.path.dirname(path)) |parent| try fs_paths.createDirPathPortable(io, parent);
    for (0..8) |attempt| {
        const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp-{s}-{d}", .{ path, &suffix, attempt });
        defer alloc.free(tmp_path);

        // This routing catalog must be readable before a shard is mounted.
        // Keep its restore locators in the same private staging boundary as
        // the replica's checkpoint controls, including interrupted writes.
        var file = snapshot_files.create(io, .cwd(), tmp_path, .exclusive) catch |err| switch (err) {
            error.PathAlreadyExists => continue,
            else => return err,
        };
        var tmp_exists = true;
        defer if (tmp_exists) {
            if (std.fs.path.isAbsolute(tmp_path)) {
                std.Io.Dir.deleteFileAbsolute(io, tmp_path) catch {};
            } else {
                std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
            }
        };

        {
            defer file.close(io);
            var buf: [4096]u8 = undefined;
            var writer = file.writer(io, &buf);
            try writer.interface.writeAll(replica_catalog_header);
            try writer.interface.writeByte('\n');
            var catalog_bytes: usize = replica_catalog_header.len + 1;
            var hasher = Sha256.init(.{});
            hasher.update(replica_catalog_digest_domain);
            var record_buffer: [max_replica_catalog_record_bytes]u8 = undefined;
            for (records) |record| {
                try validateReplicaRecord(record.*);
                var record_writer = std.Io.Writer.fixed(&record_buffer);
                std.json.Stringify.value(record.*, .{}, &record_writer) catch |err| switch (err) {
                    error.WriteFailed => return error.ReplicaCatalogRecordTooLarge,
                };
                const encoded_record = record_writer.buffered();
                catalog_bytes = std.math.add(usize, catalog_bytes, encoded_record.len + 1) catch
                    return error.ReplicaCatalogTooLarge;
                if (catalog_bytes > max_replica_catalog_bytes) return error.ReplicaCatalogTooLarge;
                updateCatalogDigest(&hasher, encoded_record);
                try writer.interface.writeAll(encoded_record);
                try writer.interface.writeByte('\n');
            }
            const digest = finalizeCatalogDigest(&hasher, records.len);
            const digest_hex = std.fmt.bytesToHex(digest, .lower);
            var footer_buffer: [replica_catalog_footer_prefix.len + 32 + 1 + Sha256.digest_length * 2]u8 = undefined;
            const footer = std.fmt.bufPrint(
                &footer_buffer,
                "{s}{d} {s}",
                .{ replica_catalog_footer_prefix, records.len, &digest_hex },
            ) catch return error.ReplicaCatalogTooLarge;
            catalog_bytes = std.math.add(usize, catalog_bytes, footer.len + 1) catch
                return error.ReplicaCatalogTooLarge;
            if (catalog_bytes > max_replica_catalog_bytes) return error.ReplicaCatalogTooLarge;
            try writer.interface.writeAll(footer);
            try writer.interface.writeByte('\n');
            try writer.end();
            try file.sync(io);
        }

        if (comptime builtin.is_test) {
            if (failure_boundary == .before_publish)
                return error.TestCatalogPersistBeforePublish;
        }

        if (std.fs.path.isAbsolute(path)) {
            try std.Io.Dir.renameAbsolute(tmp_path, path, io);
        } else {
            try std.Io.Dir.rename(std.Io.Dir.cwd(), tmp_path, std.Io.Dir.cwd(), path, io);
        }
        tmp_exists = false;
        published.* = true;
        if (comptime builtin.is_test) {
            if (failure_boundary == .after_publish)
                return error.TestCatalogPersistAfterPublish;
        }
        try fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".");
        return;
    }
    return error.ReplicaCatalogTemporaryPathCollision;
}

test "raft replica catalog storage module compiles" {
    _ = ReplicaBootstrapMode;
    _ = BackupRestoreBootstrapRecord;
    _ = ReplicaBootstrapSource;
    _ = SnapshotBootstrapRecord;
    _ = ReplicaRecord;
    _ = ReplicaCatalog;
    _ = MemoryReplicaCatalog;
    _ = FileReplicaCatalog;
    _ = freeReplicaRecords;
    _ = freeRuntimeBootstrap;
    _ = runtimeBootstrapFromRecord;
}

test "replica catalog rejects invalid backup restore authority and integrity bindings" {
    var replica_catalog = MemoryReplicaCatalog.init(std.testing.allocator);
    defer replica_catalog.deinit();
    const iface = replica_catalog.catalog();
    const valid_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    try std.testing.expectError(error.InvalidReplicaCatalog, iface.upsertReplica(.{
        .group_id = 11,
        .replica_id = 1,
        .local_node_id = 3,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-11",
            .artifact_backup_id = "snap-11",
            .location = "file:///tmp/backups",
            .snapshot_path = "../snap-11",
            .connection = "backup-store",
            .artifact_size_bytes = 1,
            .artifact_sha256 = valid_hash,
        },
    }));
    try std.testing.expectError(error.InvalidReplicaCatalog, iface.upsertReplica(.{
        .group_id = 11,
        .replica_id = 1,
        .local_node_id = 3,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-11",
            .artifact_backup_id = "snap-11",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap-11/groups/11",
            .connection = "",
            .artifact_size_bytes = 1,
            .artifact_sha256 = valid_hash,
        },
    }));
    try std.testing.expectError(error.InvalidReplicaCatalog, iface.upsertReplica(.{
        .group_id = 11,
        .replica_id = 1,
        .local_node_id = 3,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-11",
            .artifact_backup_id = "snap-11",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap-11/groups/11",
            .connection = "backup-store",
            .artifact_size_bytes = 1,
            .artifact_sha256 = "not-a-sha256",
        },
    }));
    const records = try iface.listReplicas(std.testing.allocator);
    defer freeReplicaRecords(std.testing.allocator, records);
    try std.testing.expectEqual(@as(usize, 0), records.len);
}

test "replica catalog persists artifact authority-only updates" {
    var replica_catalog = MemoryReplicaCatalog.init(std.testing.allocator);
    defer replica_catalog.deinit();
    const iface = replica_catalog.catalog();
    const hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    try iface.upsertReplica(.{
        .group_id = 11,
        .replica_id = 1,
        .local_node_id = 3,
        .backup_restore_bootstrap = .{
            .backup_id = "logical-backup",
            .artifact_backup_id = "artifact-v1",
            .location = "file:///tmp/backups",
            .snapshot_path = "logical-backup/groups/11",
            .connection = "backup-store",
            .artifact_size_bytes = 1,
            .artifact_sha256 = hash,
        },
    });
    const first_revision = iface.revision();
    try iface.upsertReplica(.{
        .group_id = 11,
        .replica_id = 1,
        .local_node_id = 3,
        .backup_restore_bootstrap = .{
            .backup_id = "logical-backup",
            .artifact_backup_id = "artifact-v2",
            .location = "file:///tmp/backups",
            .snapshot_path = "logical-backup/groups/11",
            .connection = "backup-store",
            .artifact_size_bytes = 1,
            .artifact_sha256 = hash,
        },
    });

    try std.testing.expect(iface.revision() > first_revision);
    const records = try iface.listReplicas(std.testing.allocator);
    defer freeReplicaRecords(std.testing.allocator, records);
    try std.testing.expectEqual(@as(usize, 1), records.len);
    try std.testing.expectEqualStrings(
        "artifact-v2",
        records[0].backup_restore_bootstrap.?.artifact_backup_id,
    );
}

test "memory replica catalog stores and lists records" {
    var replica_catalog = MemoryReplicaCatalog.init(std.testing.allocator);
    defer replica_catalog.deinit();

    try replica_catalog.catalog().upsertReplica(.{
        .group_id = 11,
        .replica_id = 2,
        .local_node_id = 3,
    });
    const records = try replica_catalog.catalog().listReplicas(std.testing.allocator);
    defer freeReplicaRecords(std.testing.allocator, records);
    try std.testing.expectEqual(@as(usize, 1), records.len);
    try std.testing.expectEqual(@as(u64, 11), records[0].group_id);
}

test "memory replica catalog point read owns its record and revision" {
    var backing = MemoryReplicaCatalog.init(std.testing.allocator);
    defer backing.deinit();
    const iface = backing.catalog();
    try iface.upsertReplica(.{
        .group_id = 11,
        .replica_id = 2,
        .local_node_id = 3,
        .metadata_version = 7,
        .initial_fk_root_generation = 7,
        .snapshot_bootstrap = .{
            .from_node_id = 3,
            .term = 1,
            .snapshot_id = "old-snapshot",
            .uri = "http://localhost/old-snapshot",
        },
    });
    var point = try iface.readReplica(std.testing.allocator, 11);
    defer point.deinit(std.testing.allocator);
    try std.testing.expectEqual(iface.token(), point.token);
    try iface.upsertReplica(.{
        .group_id = 11,
        .replica_id = 2,
        .local_node_id = 3,
        .metadata_version = 8,
        .initial_fk_root_generation = 8,
    });
    try std.testing.expectEqual(@as(u64, 7), point.record.?.initial_fk_root_generation);
    try std.testing.expectEqualStrings("old-snapshot", point.record.?.snapshot_bootstrap.?.snapshot_id);
    try std.testing.expect(point.token.revision < iface.revision());
    var missing = try iface.readReplica(std.testing.allocator, 999);
    defer missing.deinit(std.testing.allocator);
    try std.testing.expect(missing.record == null);
    try std.testing.expectEqual(iface.token(), missing.token);
}

test "memory replica catalog batch is revision fenced and publishes atomically" {
    var replica_catalog = MemoryReplicaCatalog.init(std.testing.allocator);
    defer replica_catalog.deinit();
    const iface = replica_catalog.catalog();

    try iface.upsertReplica(.{ .group_id = 11, .replica_id = 1, .local_node_id = 3 });
    const token = iface.token();
    const revision = token.revision;
    const committed_token = try iface.applyBatch(token, &.{
        .{ .group_id = 12, .replica_id = 2, .local_node_id = 3 },
        .{ .group_id = 13, .replica_id = 3, .local_node_id = 3 },
    }, &.{11});
    try std.testing.expectEqual(revision + 1, committed_token.revision);
    try std.testing.expectEqual(revision + 1, iface.revision());
    const converged_token = iface.token();
    const converged_revision = converged_token.revision;
    const no_op_token = try iface.applyBatch(converged_token, &.{
        .{ .group_id = 12, .replica_id = 2, .local_node_id = 3 },
        .{ .group_id = 13, .replica_id = 3, .local_node_id = 3 },
    }, &.{11});
    try std.testing.expectEqual(converged_revision, no_op_token.revision);
    try std.testing.expectEqual(converged_revision, iface.revision());

    try std.testing.expectError(
        error.ReplicaCatalogRevisionChanged,
        iface.applyBatch(token, &.{.{ .group_id = 14, .replica_id = 4, .local_node_id = 3 }}, &.{}),
    );
    const records = try iface.listReplicas(std.testing.allocator);
    defer freeReplicaRecords(std.testing.allocator, records);
    try std.testing.expectEqual(@as(usize, 2), records.len);
    for (records) |record| {
        try std.testing.expect(record.group_id == 12 or record.group_id == 13);
    }
}

test "prepared memory catalog reclaims retired maps after publication" {
    var replica_catalog = MemoryReplicaCatalog.init(std.testing.allocator);
    defer replica_catalog.deinit();
    const iface = replica_catalog.catalog();

    try iface.upsertReplica(.{ .group_id = 21, .replica_id = 1, .local_node_id = 3 });
    var prepared = try iface.prepareBatch(iface.token(), &.{}, &.{21});
    var prepared_live = true;
    defer if (prepared_live) prepared.deinit();
    _ = try prepared.commit();
    try std.testing.expectEqual(@as(usize, 0), replica_catalog.test_prepared_reclamations);
    try std.testing.expect(!iface.containsReplica(21));

    prepared.deinit();
    prepared_live = false;
    try std.testing.expectEqual(@as(usize, 1), replica_catalog.test_prepared_reclamations);
}

test "file replica catalog prepares durable images without publishing stale ownership" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/prepared-replica-catalog.json",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(path);

    {
        var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer replica_catalog.deinit();
        const iface = replica_catalog.catalog();
        try iface.upsertReplica(.{ .group_id = 41, .replica_id = 1, .local_node_id = 7 });
        try iface.upsertReplica(.{ .group_id = 42, .replica_id = 2, .local_node_id = 7 });

        var stale = try iface.prepareBatch(iface.token(), &.{}, &.{41});
        defer stale.deinit();
        // Preparation writes and fsyncs only a private image.
        try std.testing.expect(iface.containsReplica(41));
        try iface.upsertReplica(.{ .group_id = 43, .replica_id = 3, .local_node_id = 7 });
        try std.testing.expectError(error.ReplicaCatalogRevisionChanged, stale.commit());
        try std.testing.expect(iface.containsReplica(41));
        try std.testing.expect(iface.containsReplica(43));

        {
            var current = try iface.prepareBatch(iface.token(), &.{}, &.{41});
            var current_live = true;
            defer if (current_live) current.deinit();
            const committed = try current.commit();
            try std.testing.expectEqual(committed.revision, iface.revision());
            try std.testing.expect(!iface.containsReplica(41));
            try std.testing.expect(iface.containsReplica(42));
            try std.testing.expect(iface.containsReplica(43));
            try std.testing.expectEqual(@as(usize, 0), replica_catalog.test_prepared_reclamations);
            current.deinit();
            current_live = false;
            try std.testing.expectEqual(@as(usize, 1), replica_catalog.test_prepared_reclamations);
        }
    }

    const crash_debris = try std.fmt.allocPrint(
        std.testing.allocator,
        "{s}.prepared-crash-debris",
        .{path},
    );
    defer std.testing.allocator.free(crash_debris);
    {
        var debris = try fs_paths.createFilePortable(std.testing.io, crash_debris, .{
            .truncate = true,
            .exclusive = true,
        });
        debris.close(std.testing.io);
    }

    var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
    defer reopened.deinit();
    const reopened_iface = reopened.catalog();
    try std.testing.expect(!reopened_iface.containsReplica(41));
    try std.testing.expect(reopened_iface.containsReplica(42));
    try std.testing.expect(reopened_iface.containsReplica(43));
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().openFile(std.testing.io, crash_debris, .{}),
    );
}

test "file replica catalog never resurrects state after post-publication durability errors" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(
        std.testing.allocator,
        ".zig-cache/tmp/{s}/published-error-replica-catalog.json",
        .{tmp.sub_path},
    );
    defer std.testing.allocator.free(path);

    {
        var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer replica_catalog.deinit();
        const iface = replica_catalog.catalog();
        try iface.upsertReplica(.{ .group_id = 51, .replica_id = 1, .local_node_id = 7 });

        replica_catalog.test_persist_failure_boundary = .after_publish;
        try std.testing.expectError(error.TestCatalogPersistAfterPublish, iface.upsertReplica(.{
            .group_id = 51,
            .replica_id = 2,
            .local_node_id = 7,
        }));
        {
            const records = try iface.listReplicas(std.testing.allocator);
            defer freeReplicaRecords(std.testing.allocator, records);
            try std.testing.expectEqual(@as(usize, 1), records.len);
            try std.testing.expectEqual(@as(u64, 2), records[0].replica_id);
        }

        try std.testing.expectError(error.TestCatalogPersistAfterPublish, iface.upsertReplica(.{
            .group_id = 52,
            .replica_id = 3,
            .local_node_id = 7,
        }));
        try std.testing.expect(iface.containsReplica(52));
        try std.testing.expectError(error.TestCatalogPersistAfterPublish, iface.removeReplica(51));
        try std.testing.expect(!iface.containsReplica(51));

        const token = iface.token();
        try std.testing.expectError(
            error.TestCatalogPersistAfterPublish,
            iface.applyBatch(
                token,
                &.{.{ .group_id = 53, .replica_id = 4, .local_node_id = 7 }},
                &.{52},
            ),
        );
        try std.testing.expectEqual(token.revision + 1, iface.revision());
        try std.testing.expect(!iface.containsReplica(52));
        try std.testing.expect(iface.containsReplica(53));

        // A later successful write must extend the published image instead of
        // rebuilding it from the stale pre-rename map.
        replica_catalog.test_persist_failure_boundary = null;
        try iface.upsertReplica(.{ .group_id = 54, .replica_id = 5, .local_node_id = 7 });
    }

    var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
    defer reopened.deinit();
    const iface = reopened.catalog();
    try std.testing.expect(!iface.containsReplica(51));
    try std.testing.expect(!iface.containsReplica(52));
    try std.testing.expect(iface.containsReplica(53));
    try std.testing.expect(iface.containsReplica(54));
}

test "file replica catalog persists records across reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog.json", .{tmp.sub_path});
    defer std.testing.allocator.free(path);

    {
        var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer replica_catalog.deinit();
        try replica_catalog.catalog().upsertReplica(.{
            .group_id = 21,
            .replica_id = 2,
            .local_node_id = 5,
            .bootstrap_mode = .fetch_snapshot,
            .metadata_version = 9,
            .snapshot_bootstrap = .{
                .from_node_id = 4,
                .term = 7,
                .snapshot_id = "snap-21",
                .uri = "http://127.0.0.1:7777/raft/v2/snapshot/fetch/snap-21",
                .format = .chunked_manifest_v2,
            },
        });
    }

    {
        var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer reopened.deinit();
        const raw = try std.Io.Dir.cwd().readFileAlloc(
            reopened.io(),
            path,
            std.testing.allocator,
            .limited(max_replica_catalog_bytes),
        );
        defer std.testing.allocator.free(raw);
        if (comptime builtin.os.tag != .windows) {
            const stat = try std.Io.Dir.cwd().statFile(reopened.io(), path, .{});
            try std.testing.expectEqual(0, stat.permissions.toMode() & 0o077);
        }
        try std.testing.expect(std.mem.indexOf(u8, raw, "\"format\"") == null);
        const records = try reopened.catalog().listReplicas(std.testing.allocator);
        defer freeReplicaRecords(std.testing.allocator, records);
        try std.testing.expectEqual(@as(usize, 1), records.len);
        try std.testing.expectEqual(@as(u64, 21), records[0].group_id);
        try std.testing.expectEqual(ReplicaBootstrapMode.fetch_snapshot, records[0].bootstrap_mode);
        try std.testing.expectEqual(@as(u64, 9), records[0].metadata_version);
        try std.testing.expect(records[0].snapshot_bootstrap != null);
        try std.testing.expectEqual(@as(u64, 4), records[0].snapshot_bootstrap.?.from_node_id);
        try std.testing.expectEqual(@as(u64, 7), records[0].snapshot_bootstrap.?.term);
        try std.testing.expectEqualStrings("snap-21", records[0].snapshot_bootstrap.?.snapshot_id);
        try std.testing.expectEqual(
            raft_engine.runtime.snapshot_transport_iface.SnapshotArtifactFormat.chunked_manifest_v2,
            records[0].snapshot_bootstrap.?.format,
        );
    }
}

test "file replica catalog persists the metadata-issued initial FK root generation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/initial-fk-replica-catalog.json", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    {
        var catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer catalog.deinit();
        try std.testing.expectError(error.InvalidReplicaCatalog, catalog.catalog().upsertReplica(.{
            .group_id = 41,
            .replica_id = 2,
            .local_node_id = 3,
            .initial_fk_root_generation = 7,
        }));
        try catalog.catalog().upsertReplica(.{
            .group_id = 41,
            .replica_id = 2,
            .local_node_id = 3,
            .metadata_version = 7,
            .initial_fk_root_generation = 7,
        });
    }
    {
        var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer reopened.deinit();
        var point = try reopened.catalog().readReplica(std.testing.allocator, 41);
        defer point.deinit(std.testing.allocator);
        try std.testing.expectEqual(reopened.catalog().token(), point.token);
        try std.testing.expectEqual(@as(u64, 7), point.record.?.initial_fk_root_generation);
        const records = try reopened.catalog().listReplicas(std.testing.allocator);
        defer freeReplicaRecords(std.testing.allocator, records);
        try std.testing.expectEqual(@as(usize, 1), records.len);
        try std.testing.expectEqual(@as(u64, 7), records[0].initial_fk_root_generation);
        try std.testing.expectEqual(@as(u64, 7), records[0].metadata_version);
        try std.testing.expect(try reopened.catalog().removeReplica(41));
        try std.testing.expectEqual(@as(u64, 7), point.record.?.initial_fk_root_generation);
        var missing = try reopened.catalog().readReplica(std.testing.allocator, 41);
        defer missing.deinit(std.testing.allocator);
        try std.testing.expect(missing.record == null);
        try std.testing.expectEqual(reopened.catalog().token(), missing.token);
    }
}

test "file replica catalog reopens catalogs larger than one MiB" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog-large", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const uri = try std.testing.allocator.alloc(u8, 1100);
    defer std.testing.allocator.free(uri);
    @memset(uri, 'x');
    const upserts = try std.testing.allocator.alloc(ReplicaRecord, 1000);
    defer std.testing.allocator.free(upserts);
    for (upserts, 0..) |*record, i| {
        record.* = .{
            .group_id = @intCast(i + 1),
            .replica_id = @intCast(i + 1001),
            .local_node_id = 5,
            .bootstrap_mode = .fetch_snapshot,
            .snapshot_bootstrap = .{
                .from_node_id = 4,
                .term = 7,
                .snapshot_id = "snapshot",
                .uri = uri,
            },
        };
    }

    {
        var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer replica_catalog.deinit();
        const iface = replica_catalog.catalog();
        _ = try iface.applyBatch(iface.token(), upserts, &.{});
    }

    var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
    defer reopened.deinit();
    const records = try reopened.catalog().listReplicas(std.testing.allocator);
    defer freeReplicaRecords(std.testing.allocator, records);
    try std.testing.expectEqual(upserts.len, records.len);
    for (records) |record| try std.testing.expectEqual(uri.len, record.snapshot_bootstrap.?.uri.len);
}

test "file replica catalog round trips escaped bootstrap fields" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog-escaped", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    {
        var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer replica_catalog.deinit();
        try replica_catalog.catalog().upsertReplica(.{
            .group_id = 23,
            .replica_id = 4,
            .local_node_id = 6,
            .bootstrap_mode = .fetch_snapshot,
            .snapshot_bootstrap = .{
                .from_node_id = 8,
                .term = 9,
                .snapshot_id = "snapshot with spaces\nand a newline",
                .uri = "file:///tmp/snapshot path?q=hello world",
            },
        });
    }

    var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
    defer reopened.deinit();
    const records = try reopened.catalog().listReplicas(std.testing.allocator);
    defer freeReplicaRecords(std.testing.allocator, records);
    try std.testing.expectEqual(@as(usize, 1), records.len);
    try std.testing.expectEqualStrings(
        "snapshot with spaces\nand a newline",
        records[0].snapshot_bootstrap.?.snapshot_id,
    );
    try std.testing.expectEqualStrings(
        "file:///tmp/snapshot path?q=hello world",
        records[0].snapshot_bootstrap.?.uri,
    );
}

test "file replica catalog rejects records its loader cannot reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog-oversized", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const oversized_uri = try std.testing.allocator.alloc(u8, max_replica_catalog_record_bytes);
    defer std.testing.allocator.free(oversized_uri);
    @memset(oversized_uri, 'x');

    {
        var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer replica_catalog.deinit();
        const iface = replica_catalog.catalog();
        const revision_before = iface.revision();
        try std.testing.expectError(error.ReplicaCatalogRecordTooLarge, iface.upsertReplica(.{
            .group_id = 24,
            .replica_id = 5,
            .local_node_id = 7,
            .bootstrap_mode = .fetch_snapshot,
            .snapshot_bootstrap = .{
                .from_node_id = 9,
                .snapshot_id = "snapshot",
                .uri = oversized_uri,
            },
        }));
        try std.testing.expectEqual(revision_before, iface.revision());
        const records = try iface.listReplicas(std.testing.allocator);
        defer freeReplicaRecords(std.testing.allocator, records);
        try std.testing.expectEqual(@as(usize, 0), records.len);
    }

    var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
    defer reopened.deinit();
    const records = try reopened.catalog().listReplicas(std.testing.allocator);
    defer freeReplicaRecords(std.testing.allocator, records);
    try std.testing.expectEqual(@as(usize, 0), records.len);
}

test "file replica catalog rejects duplicate groups without leaking loaded records" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog-duplicate", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const first = ReplicaRecord{
        .group_id = 21,
        .replica_id = 2,
        .local_node_id = 5,
        .bootstrap_mode = .persisted,
        .metadata_version = 9,
    };
    const second = ReplicaRecord{
        .group_id = 21,
        .replica_id = 3,
        .local_node_id = 5,
        .bootstrap_mode = .persisted,
        .metadata_version = 10,
    };
    const records = [_]*const ReplicaRecord{ &first, &second };
    try writeCatalogAtomicallyDurable(std.testing.allocator, std.testing.io, path, &records);

    try std.testing.expectError(
        error.InvalidReplicaCatalog,
        FileReplicaCatalog.init(std.testing.allocator, path),
    );
}

test "file replica catalog rejects checksum mismatch and missing footer" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog-integrity", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const record = ReplicaRecord{
        .group_id = 31,
        .replica_id = 2,
        .local_node_id = 5,
        .bootstrap_mode = .persisted,
        .metadata_version = 9,
    };
    const records = [_]*const ReplicaRecord{&record};
    try writeCatalogAtomicallyDurable(std.testing.allocator, std.testing.io, path, &records);

    var encoded = try std.Io.Dir.cwd().readFileAlloc(
        std.testing.io,
        path,
        std.testing.allocator,
        .limited(max_replica_catalog_bytes),
    );
    defer std.testing.allocator.free(encoded);
    const replica_id = std.mem.indexOf(u8, encoded, "\"replica_id\":2") orelse
        return error.TestUnexpectedResult;
    encoded[replica_id + "\"replica_id\":".len] = '3';
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = encoded });
    try std.testing.expectError(
        error.InvalidReplicaCatalogChecksum,
        FileReplicaCatalog.init(std.testing.allocator, path),
    );

    const footer = std.mem.indexOf(u8, encoded, replica_catalog_footer_prefix) orelse
        return error.TestUnexpectedResult;
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{
        .sub_path = path,
        .data = encoded[0..footer],
    });
    try std.testing.expectError(
        error.InvalidReplicaCatalog,
        FileReplicaCatalog.init(std.testing.allocator, path),
    );
}

test "file replica catalog rejects an existing truncated empty file" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog-empty", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{
        .sub_path = path,
        .data = "",
    });

    try std.testing.expectError(
        error.InvalidReplicaCatalog,
        FileReplicaCatalog.init(std.testing.allocator, path),
    );
}

test "file replica catalog persists backup restore bootstrap records across reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog-restore.json", .{tmp.sub_path});
    defer std.testing.allocator.free(path);

    {
        var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer replica_catalog.deinit();
        try replica_catalog.catalog().upsertReplica(.{
            .group_id = 22,
            .replica_id = 3,
            .local_node_id = 6,
            .bootstrap_mode = .fetch_snapshot,
            .metadata_version = 10,
            .backup_restore_bootstrap = .{
                .backup_id = "snap-22",
                .artifact_backup_id = "snap-22",
                .location = "file:///tmp/backups",
                .snapshot_path = "snap-22/groups/22",
                .connection = "backup-store",
                .artifact_size_bytes = 4096,
                .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            },
        });
    }

    {
        var reopened = try FileReplicaCatalog.init(std.testing.allocator, path);
        defer reopened.deinit();
        const records = try reopened.catalog().listReplicas(std.testing.allocator);
        defer freeReplicaRecords(std.testing.allocator, records);
        try std.testing.expectEqual(@as(usize, 1), records.len);
        try std.testing.expect(records[0].backup_restore_bootstrap != null);
        try std.testing.expectEqualStrings("snap-22", records[0].backup_restore_bootstrap.?.backup_id);
        try std.testing.expectEqualStrings("file:///tmp/backups", records[0].backup_restore_bootstrap.?.location);
        try std.testing.expectEqualStrings("snap-22/groups/22", records[0].backup_restore_bootstrap.?.snapshot_path);
        try std.testing.expectEqualStrings("backup-store", records[0].backup_restore_bootstrap.?.connection);
        try std.testing.expectEqual(@as(u64, 4096), records[0].backup_restore_bootstrap.?.artifact_size_bytes);
        try std.testing.expectEqualStrings(
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            records[0].backup_restore_bootstrap.?.artifact_sha256,
        );
    }
}

test "file replica catalog rolls back failed durable upserts" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/replica-catalog.json", .{tmp.sub_path});
    defer std.testing.allocator.free(catalog_path);
    const unwritable_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer std.testing.allocator.free(unwritable_path);

    var replica_catalog = try FileReplicaCatalog.init(std.testing.allocator, catalog_path);
    defer replica_catalog.deinit();
    try replica_catalog.catalog().upsertReplica(.{
        .group_id = 23,
        .replica_id = 1,
        .local_node_id = 2,
        .metadata_version = 3,
    });

    std.testing.allocator.free(replica_catalog.path);
    replica_catalog.path = try std.testing.allocator.dupe(u8, unwritable_path);
    try std.testing.expectError(error.IsDir, replica_catalog.catalog().upsertReplica(.{
        .group_id = 23,
        .replica_id = 4,
        .local_node_id = 5,
        .metadata_version = 6,
    }));
    replica_catalog.catalog().upsertReplica(.{
        .group_id = 24,
        .replica_id = 7,
        .local_node_id = 8,
    }) catch |err| try std.testing.expect(err == error.IsDir);

    {
        const records = try replica_catalog.catalog().listReplicas(std.testing.allocator);
        defer freeReplicaRecords(std.testing.allocator, records);
        try std.testing.expectEqual(@as(usize, 1), records.len);
        try std.testing.expectEqual(@as(u64, 23), records[0].group_id);
        try std.testing.expectEqual(@as(u64, 1), records[0].replica_id);
        try std.testing.expectEqual(@as(u64, 3), records[0].metadata_version);
    }

    std.testing.allocator.free(replica_catalog.path);
    replica_catalog.path = try std.testing.allocator.dupe(u8, catalog_path);
    try replica_catalog.catalog().upsertReplica(.{
        .group_id = 23,
        .replica_id = 9,
        .local_node_id = 2,
        .metadata_version = 10,
    });
}
