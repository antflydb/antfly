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
const storage_source_options = @import("storage_source_options");
const backup_restore = @import("../raft/storage/backup_restore.zig");
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const backend_runtime_mod = @import("antfly_local_sources").storage_background_runtime;
const restore_state_contract = @import("../storage/restore_state_contract.zig");
const tables_api = @import("../api/tables.zig");
const metadata_api = @import("api.zig");
const doc_identity = @import("antfly_local_sources").storage_db_doc_identity;

pub const IndexActivationTarget = struct {
    metadata_group_id: u64,
    metadata_incarnation: metadata_api.MetadataClusterIncarnation,
    metadata_epoch: u64,
    table_id: u64,
    group_id: u64,
    identity_namespace: doc_identity.Namespace,
    table_name: []const u8,
    index_name: []const u8,
    indexes_json: []const u8,
    indexes_digest: [std.crypto.hash.sha2.Sha256.digest_length]u8,
};

pub const IndexActivationProgress = struct {
    pub const State = enum {
        accepted,
        observed,
        stale,
        action_required,
    };
    pub const FailureCode = enum {
        invalid_target,
        conflicting_target,
        unsupported,
        publication_failed,
        internal,
    };

    state: State,
    /// Identity observation and serving authority are independent. An owner
    /// can accept the exact incarnation before its first generation serves.
    serviceable: bool = false,
    error_code: ?FailureCode = null,
};

pub const ShardDbAdapter = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    // HTTP handlers and the resident data owner can be compiled in separate
    // archives. Translate failures in the callback's error domain, including
    // a leadership change between routing and index activation.
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    const BoundaryAbi = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub const VTable = struct {
        fetch_median_key: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) anyerror!?[]u8,
        schema_index_ready: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            group_id: u64,
            schema_version: u32,
            read_schema_version: u32,
        ) anyerror!bool,
        restore_state: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            group_id: u64,
        ) anyerror!?restore_state_contract.State = null,
        /// Hand an idempotent catalog index activation to the resident group
        /// owner. Acceptance means the process-lifetime owner durably owns the
        /// retry; corpus work and publication remain asynchronous.
        activate_index: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            target: IndexActivationTarget,
        ) anyerror!IndexActivationProgress = null,
    };

    pub fn fetchMedianKey(self: ShardDbAdapter, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
        return BoundaryAbi.call("fetch_median_key", self.boundary_dispatch, self.vtable.fetch_median_key, .{ self.ptr, alloc, group_id });
    }

    pub fn schemaIndexReady(
        self: ShardDbAdapter,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        group_id: u64,
        schema_version: u32,
        read_schema_version: u32,
    ) !bool {
        return BoundaryAbi.call("schema_index_ready", self.boundary_dispatch, self.vtable.schema_index_ready, .{ self.ptr, alloc, table_name, group_id, schema_version, read_schema_version });
    }

    pub fn restoreState(
        self: ShardDbAdapter,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        group_id: u64,
    ) !?restore_state_contract.State {
        const read = self.vtable.restore_state orelse return error.StorageKernelOwnerUnavailable;
        return BoundaryAbi.call("restore_state", self.boundary_dispatch, read, .{ self.ptr, alloc, table_name, group_id });
    }

    pub fn activateIndex(
        self: ShardDbAdapter,
        alloc: std.mem.Allocator,
        target: IndexActivationTarget,
    ) !IndexActivationProgress {
        const activate = self.vtable.activate_index orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("activate_index", self.boundary_dispatch, activate, .{ self.ptr, alloc, target });
    }
};

const PhysicalFallbackLocalShardDbAdapter = struct {
    replica_root_dir: []const u8,
    backend_runtime: ?*backend_runtime_mod.BackendRuntime = null,

    pub fn adapter(self: *@This()) ShardDbAdapter {
        return .{
            .ptr = self,
            .vtable = &.{
                .fetch_median_key = fetchMedianKey,
                .schema_index_ready = schemaIndexReady,
                .restore_state = restoreState,
            },
        };
    }

    fn openOptions(self: *const @This(), status_only: bool) db_mod.OpenOptions {
        return .{
            .open_mode = if (status_only) .status_only else .query_readonly,
            .start_index_workers = false,
            .ttl_cleanup = .{ .enabled = false },
            .transaction_recovery = .{ .enabled = false },
            .text_merge = .{ .enabled = false },
            .backend_runtime = self.backend_runtime,
        };
    }

    fn fetchMedianKey(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const path = try backup_restore.groupDbPathFromReplicaRoot(alloc, self.replica_root_dir, group_id);
        defer alloc.free(path);

        var db = db_mod.DB.open(alloc, path, self.openOptions(false)) catch |err| switch (err) {
            error.FileNotFound => return error.UnknownGroup,
            else => return err,
        };
        defer db.close();

        return db.findMedianKey(alloc) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
    }

    fn schemaIndexReady(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        group_id: u64,
        schema_version: u32,
        read_schema_version: u32,
    ) !bool {
        _ = table_name;
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const path = try backup_restore.groupDbPathFromReplicaRoot(alloc, self.replica_root_dir, group_id);
        defer alloc.free(path);

        var db = try db_mod.DB.open(alloc, path, self.openOptions(true));
        defer db.close();

        const stats = try db.stats(alloc);
        defer db_mod.types.freeDBStats(alloc, stats);

        return try dbStatsSchemaIndexReady(alloc, stats, schema_version, read_schema_version);
    }

    fn restoreState(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        _: []const u8,
        group_id: u64,
    ) !?restore_state_contract.State {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const path = try backup_restore.groupDbPathFromReplicaRoot(alloc, self.replica_root_dir, group_id);
        defer alloc.free(path);
        var state = (try db_mod.DB.readRestoreStateForPath(alloc, path)) orelse return null;
        defer state.deinit(alloc);
        return try (restore_state_contract.State{
            .backup_id = state.backup_id,
            .location = state.location,
            .artifact_sha256 = state.artifact_sha256,
            .native_manifest_size_bytes = state.native_manifest_size_bytes,
            .native_manifest_sha256 = state.native_manifest_sha256,
            .snapshot_path = state.snapshot_path,
            .group_id = state.group_id,
            .phase = state.phase,
            .primary_restored = state.primary_restored,
            .runtime_repair_complete = state.runtime_repair_complete,
            .last_error = state.last_error,
        }).cloneAlloc(alloc);
    }
};

const UnavailableFallbackLocalShardDbAdapter = struct {
    replica_root_dir: []const u8,
    backend_runtime: ?*backend_runtime_mod.BackendRuntime = null,

    pub fn adapter(self: *@This()) ShardDbAdapter {
        return .{
            .ptr = self,
            .vtable = &.{
                .fetch_median_key = fetchMedianKey,
                .schema_index_ready = schemaIndexReady,
                .restore_state = restoreState,
            },
        };
    }

    fn fetchMedianKey(_: *anyopaque, _: std.mem.Allocator, _: u64) !?[]u8 {
        return error.StorageKernelOwnerUnavailable;
    }

    fn schemaIndexReady(
        _: *anyopaque,
        _: std.mem.Allocator,
        _: []const u8,
        _: u64,
        _: u32,
        _: u32,
    ) !bool {
        return error.StorageKernelOwnerUnavailable;
    }

    fn restoreState(
        _: *anyopaque,
        _: std.mem.Allocator,
        _: []const u8,
        _: u64,
    ) !?restore_state_contract.State {
        return error.StorageKernelOwnerUnavailable;
    }
};

/// A control compilation unit may use injected shard operations, but it must
/// never recover by opening a physical DB itself.
pub const FallbackLocalShardDbAdapter = if (storage_source_options.control_only)
    UnavailableFallbackLocalShardDbAdapter
else
    PhysicalFallbackLocalShardDbAdapter;

pub fn dbStatsSchemaIndexReady(
    alloc: std.mem.Allocator,
    stats: db_mod.types.DBStats,
    schema_version: u32,
    read_schema_version: u32,
) !bool {
    const target_name = try fullTextIndexName(alloc, schema_version);
    defer if (schema_version != 0) alloc.free(target_name);
    const target_index = findIndexStats(stats.indexes, target_name) orelse return false;
    if (!indexStatsReady(target_index)) return false;
    if (schema_version == read_schema_version) return true;

    const read_name = try fullTextIndexName(alloc, read_schema_version);
    defer if (read_schema_version != 0) alloc.free(read_name);
    const read_index = findIndexStats(stats.indexes, read_name) orelse return true;
    if (!indexStatsReady(read_index)) return false;
    return true;
}

fn fullTextIndexName(alloc: std.mem.Allocator, version: u32) ![]const u8 {
    if (version == 0) return tables_api.default_full_text_index_name;
    return try std.fmt.allocPrint(alloc, "full_text_index_v{d}", .{version});
}

fn findIndexStats(indexes: []const db_mod.types.DBIndexStats, index_name: []const u8) ?db_mod.types.DBIndexStats {
    for (indexes) |index| {
        if (std.mem.eql(u8, index.name, index_name)) return index;
    }
    return null;
}

fn indexStatsReady(index: db_mod.types.DBIndexStats) bool {
    if (index.kind != .full_text) return false;
    if (!index.repair_summary_ready or index.repair_degraded) return false;
    if (index.backfill_active) return false;
    if (index.replay_catch_up_required) return false;
    if (index.replay_applied_sequence < index.replay_target_sequence) return false;
    return true;
}
