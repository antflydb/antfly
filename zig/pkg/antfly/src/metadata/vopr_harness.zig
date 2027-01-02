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
const vopr = @import("vopr");
const metadata_api = @import("api.zig");
const metadata_control_loop = @import("control_loop.zig");
const metadata_http_client = @import("http_client.zig");
const metadata_http_server = @import("http_server.zig");
const metadata_http_test_runtime = @import("http_test_runtime.zig");
const metadata_node_operations = @import("node_operations.zig");
const metadata_mod = @import("mod.zig");
const metadata_reconcile_lease = @import("reconcile_lease.zig");
const metadata_reconciler = @import("reconciler.zig");
const metadata_service = @import("service.zig");
const metadata_store_observer = @import("store_observer.zig");
const metadata_storage = @import("storage/mod.zig");
const metadata_table_manager = @import("table_manager.zig");
const metadata_table_topology_mutations = @import("table_topology_mutations.zig");
const metadata_table_workflow = @import("table_workflow.zig");
const api_http_client = @import("../api/http_client.zig");
const api_http_test_runtime = @import("../api/http_test_runtime.zig");
const api_http_routes = @import("../api/http_routes.zig");
const api_http_server = @import("antfly_source_root").antfly_sources.http_server;
const api_distributed_graph = @import("../api/distributed_graph.zig");
const api_operation = @import("antfly_local_sources").api_operation;
const backups_api = @import("../api/backups.zig");
const api_table_catalog = @import("../api/table_catalog.zig");
const api_table_reads = @import("antfly_source_root").antfly_sources.table_reads;
const api_table_router = @import("../api/table_router.zig");
const test_contract_helpers = @import("../api/test_contract_helpers.zig");
const api_table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const api_tables = @import("../api/tables.zig");
const metadata_openapi = @import("antfly_metadata_openapi");
const raft_catalog = @import("../raft/storage/catalog.zig");
const raft_host = @import("../raft/host.zig");
const raft_metadata_apply = @import("../raft/metadata_apply.zig");
const raft_metadata_view = @import("../raft/metadata_view.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const read_gate = @import("../raft/read_gate.zig");
const raft_shard_ops = @import("../raft/shard_ops.zig");
const raft_state_machine = @import("../raft/state_machine/mod.zig");
const peer_resolver = @import("../replication/peer_resolver.zig");
const raft_vopr = @import("../raft/vopr_harness.zig");
const raft_transport = @import("../raft/transport/mod.zig");
const transition_runtime = @import("../raft/transition_runtime.zig");
const transition_state = @import("transition_state.zig");
const raft_engine = @import("raft_engine");
const data_mod = @import("../data/mod.zig");
const http_common = @import("../raft/transport/http_common.zig");
const io_http_executor = @import("../common/http/io_http_executor.zig");
const std_http_executor = @import("../raft/transport/std_http_executor.zig");
const common_config = @import("antfly_local_sources").common_config;
const docstore_mod = @import("antfly_local_sources").storage_docstore;
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const control_only_storage_sources = @import("storage_source_options").control_only;
const db_root_identity = @import("antfly_local_sources").storage_db_root_identity;
const internal_keys = @import("antfly_local_sources").storage_internal_keys;
const storage_sim = @import("antfly_local_sources").storage_sim_runtime;
const resource_manager_mod = @import("antfly_local_sources").storage_resource_manager;
const raft_trace_logger = @import("../tracing/raft_trace_logger.zig");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const usermgr = @import("../usermgr/mod.zig");
const casbin = @import("antfly_casbin");

const LeanVoprAllocator = std.heap.SafeAllocator;
// Cold hosted index opens must fit the same request stack as production.
const lean_vopr_thread_stack_size = @import("antfly_local_sources").common_http_std_http_listener.default_request_stack_size;
fn leanVoprHttpAllocator() std.mem.Allocator {
    return std.heap.smp_allocator;
}

pub const VoprSplitRuntime = struct {
    const Entry = struct {
        transition_id: u64,
        attempt_epoch: u64,
        source_group_id: u64,
        destination_group_id: u64,
        coord: ?*data_mod.SplitSyncCoordinator = null,
        status: data_mod.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
    };

    entries: [16]Entry = undefined,
    len: usize = 0,
    replica_root_dir: ?[]const u8 = null,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime = null,

    pub fn deinit(self: *@This()) void {
        for (self.entries[0..self.len]) |*entry| self.releaseCoordinator(entry);
        self.len = 0;
    }

    pub fn iface(self: *@This()) transition_runtime.SplitRuntime {
        return .{
            .ptr = self,
            .vtable = &.{
                .observe_status = observeStatus,
                .prepare_source = prepareSource,
                .start_source = startSource,
                .bootstrap_destination = bootstrapDestination,
                .catch_up_destination = catchUpDestination,
                .finalize_source = finalizeSource,
                .rollback_source = rollbackSource,
            },
        };
    }

    fn entryFor(self: *@This(), transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) *Entry {
        for (self.entries[0..self.len]) |*entry| {
            if (entry.transition_id == transition_id and entry.attempt_epoch == attempt_epoch and
                entry.source_group_id == source_group_id and entry.destination_group_id == destination_group_id) return entry;
        }
        std.debug.assert(self.len < self.entries.len);
        self.entries[self.len] = .{
            .transition_id = transition_id,
            .attempt_epoch = attempt_epoch,
            .source_group_id = source_group_id,
            .destination_group_id = destination_group_id,
        };
        self.len += 1;
        return &self.entries[self.len - 1];
    }

    fn releaseCoordinator(self: *@This(), entry: *Entry) void {
        _ = self;
        if (entry.coord) |coord| {
            coord.deinit();
            std.heap.page_allocator.destroy(coord);
            entry.coord = null;
        }
    }

    fn observeStatus(ptr: *anyopaque, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) !data_mod.SplitTransitionStatus {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            // The active coordinator owns the source apply store and the
            // destination writer. Observe through those owners rather than
            // reopening storage or reseeding its projection during a split.
            for (self.entries[0..self.len]) |*entry| {
                if (entry.transition_id != transition_id or entry.attempt_epoch != attempt_epoch or
                    entry.source_group_id != source_group_id or entry.destination_group_id != destination_group_id) continue;
                if (entry.coord) |coord| return fromStorageStatus(try coord.status());
                break;
            }
            const alloc = std.heap.page_allocator;
            const replica_root_dir = self.replica_root_dir.?;
            const source_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, source_group_id);
            defer alloc.free(source_root_dir);
            const destination_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, destination_group_id);
            defer alloc.free(destination_root_dir);

            // Terminal progress survives coordinator/runtime reconstruction.
            // Read it without reseeding a possibly retired source primary.
            {
                var source = try data_mod.RaftApplyStore.init(alloc, .{ .root_dir = source_root_dir });
                defer source.deinit();
                const terminal = try source.currentSplitTerminal(alloc, source_group_id);
                defer if (terminal) |record| data_mod.storage.shard_state_store.freeSplitTerminal(alloc, record);
                if (terminal) |record| {
                    if (attempt_epoch <= record.attempt_epoch) {
                        return fromStorageStatus(try data_mod.storage.observeSplitStatus(alloc, .{
                            .transition_id = transition_id,
                            .attempt_epoch = attempt_epoch,
                            .source_root_dir = source_root_dir,
                            .dest_root_dir = destination_root_dir,
                            .source_group_id = source_group_id,
                            .dest_group_id = destination_group_id,
                            .source_store = &source,
                            .dest = .{
                                .root_dir = destination_root_dir,
                                .db = self.dbOptions(.{}),
                            },
                        }));
                    }
                }
            }
            // Observation may initialize missing fixture stores, but a
            // follower that only observes must not retain the destination
            // writer after the split is retired from the catalog. Only
            // mutating workflow steps retain a coordinator across calls.
            defer self.releaseCoordinator(self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id));
            const status = try (try self.withCoordinator(transition_id, attempt_epoch, source_group_id, destination_group_id, struct {
                fn call(coord: *data_mod.SplitSyncCoordinator) !data_mod.storage.db_split_handoff.SplitSyncStatus {
                    return try coord.status();
                }
            }.call, .{}));
            return fromStorageStatus(status);
        }
        return self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id).status;
    }

    fn fromStorageStatus(status: data_mod.storage.db_split_handoff.SplitSyncStatus) data_mod.SplitTransitionStatus {
        return .{
            .phase = status.phase,
            .source_split_phase = status.source_split_phase,
            .bootstrapped = status.bootstrapped,
            .replay_required = status.replay_required,
            .replay_caught_up = status.replay_caught_up,
            .cutover_ready = status.cutover_ready,
            .destination_ready_for_reads = status.destination_ready_for_reads,
            .source_delta_sequence = status.source_delta_sequence,
            .dest_delta_sequence = status.dest_delta_sequence,
        };
    }

    fn prepareSource(ptr: *anyopaque, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64, split_key: []const u8, source_range_end: ?[]const u8) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(transition_id, attempt_epoch, source_group_id, destination_group_id, struct {
                fn call(coord: *data_mod.SplitSyncCoordinator, key: []const u8, range_end: ?[]const u8) !bool {
                    return try coord.prepareSourceSplit(key, range_end);
                }
            }.call, .{ split_key, source_range_end });
        }
        const entry = self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id);
        entry.status.phase = .prepare;
        entry.status.source_split_phase = .prepare;
        return true;
    }

    fn startSource(ptr: *anyopaque, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(transition_id, attempt_epoch, source_group_id, destination_group_id, struct {
                fn call(coord: *data_mod.SplitSyncCoordinator) !bool {
                    return try coord.startSourceSplit();
                }
            }.call, .{});
        }
        const entry = self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id);
        entry.status.phase = .bootstrap_peer;
        entry.status.source_split_phase = .splitting;
        entry.status.replay_required = true;
        entry.status.source_delta_sequence = 1;
        return true;
    }

    fn bootstrapDestination(ptr: *anyopaque, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(transition_id, attempt_epoch, source_group_id, destination_group_id, struct {
                fn call(coord: *data_mod.SplitSyncCoordinator) !bool {
                    return try coord.ensureBootstrapped();
                }
            }.call, .{});
        }
        const entry = self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id);
        entry.status.phase = .replay_deltas;
        entry.status.bootstrapped = true;
        entry.status.dest_delta_sequence = entry.status.source_delta_sequence;
        return true;
    }

    fn catchUpDestination(ptr: *anyopaque, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) !usize {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(transition_id, attempt_epoch, source_group_id, destination_group_id, struct {
                fn call(coord: *data_mod.SplitSyncCoordinator) !usize {
                    return try coord.catchUp();
                }
            }.call, .{});
        }
        const entry = self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id);
        entry.status.phase = .cutover_ready;
        entry.status.replay_caught_up = true;
        entry.status.cutover_ready = true;
        entry.status.destination_ready_for_reads = true;
        entry.status.dest_delta_sequence = entry.status.source_delta_sequence;
        return 1;
    }

    fn finalizeSource(ptr: *anyopaque, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            const finalized = try (try self.withCoordinator(transition_id, attempt_epoch, source_group_id, destination_group_id, struct {
                fn call(coord: *data_mod.SplitSyncCoordinator) !bool {
                    return try coord.finalizeSource();
                }
            }.call, .{}));
            if (finalized) self.releaseCoordinator(self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id));
            return finalized;
        }
        const entry = self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id);
        entry.status.phase = .finalized;
        entry.status.source_split_phase = .none;
        entry.status.replay_required = false;
        return true;
    }

    fn rollbackSource(ptr: *anyopaque, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            const rolled_back = try (try self.withCoordinator(transition_id, attempt_epoch, source_group_id, destination_group_id, struct {
                fn call(coord: *data_mod.SplitSyncCoordinator) !bool {
                    return try coord.rollbackSource();
                }
            }.call, .{}));
            if (rolled_back) self.releaseCoordinator(self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id));
            return rolled_back;
        }
        const entry = self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id);
        entry.status.phase = .rolled_back;
        entry.status.source_split_phase = .none;
        entry.status.replay_required = false;
        return true;
    }

    fn withCoordinator(
        self: *@This(),
        transition_id: u64,
        attempt_epoch: u64,
        source_group_id: u64,
        destination_group_id: u64,
        comptime Func: anytype,
        args: anytype,
    ) !@typeInfo(@TypeOf(Func)).@"fn".return_type.? {
        const entry = self.entryFor(transition_id, attempt_epoch, source_group_id, destination_group_id);
        if (entry.coord == null) {
            const alloc = std.heap.page_allocator;
            const replica_root_dir = self.replica_root_dir orelse return error.UnsupportedOperation;
            const source_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, source_group_id);
            defer alloc.free(source_root_dir);
            const destination_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, destination_group_id);
            defer alloc.free(destination_root_dir);

            try self.ensureSourceApplyStoreSeeded(alloc, source_root_dir, source_group_id);

            const coord = try alloc.create(data_mod.SplitSyncCoordinator);
            errdefer alloc.destroy(coord);
            var dest_db_options = db_mod.OpenOptions{};
            if (try self.splitDestinationIdentityNamespaceFromSource(alloc, source_root_dir, destination_group_id)) |namespace| {
                dest_db_options.identity_namespace = namespace;
            }
            dest_db_options.backend_runtime = self.backend_runtime;
            coord.* = try data_mod.SplitSyncCoordinator.init(alloc, .{
                .transition_id = transition_id,
                .attempt_epoch = attempt_epoch,
                .source_root_dir = source_root_dir,
                .dest_root_dir = destination_root_dir,
                .source_group_id = source_group_id,
                .dest_group_id = destination_group_id,
                .dest = .{ .root_dir = destination_root_dir, .db = dest_db_options },
            });
            entry.coord = coord;
        }
        return @call(.auto, Func, .{entry.coord.?} ++ args);
    }

    fn splitDestinationIdentityNamespaceFromSource(
        self: *@This(),
        alloc: std.mem.Allocator,
        source_root_dir: []const u8,
        destination_group_id: u64,
    ) !?db_mod.DocIdentityNamespace {
        _ = destination_group_id;
        const options = self.dbOptions(.{
            .open_mode = .status_only,
            .start_index_workers = false,
        });
        var db = db_mod.DB.open(alloc, source_root_dir, options) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer db.close();

        const stats = try db.runtimeStatusStatsConsistent(alloc);
        if (stats.doc_identity.namespace_table_id == 0) return null;
        return .{
            .table_id = stats.doc_identity.namespace_table_id,
            .shard_id = stats.doc_identity.namespace_shard_id,
            .range_id = stats.doc_identity.namespace_range_id,
        };
    }

    fn ensureSourceApplyStoreSeeded(
        self: *@This(),
        alloc: std.mem.Allocator,
        source_root_dir: []const u8,
        source_group_id: u64,
    ) !void {
        // Seeding reads the authoritative documents; it does not own their
        // writer. Public traffic may keep that writer open concurrently.
        var db = db_mod.DB.open(alloc, source_root_dir, self.dbOptions(.{
            .open_mode = .status_only,
            .start_index_workers = false,
        })) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer db.close();

        try self.ensureSourceApplyStoreSeededFromDb(alloc, source_root_dir, source_group_id, &db);
    }

    fn ensureSourceApplyStoreSeededFromDb(
        self: *@This(),
        alloc: std.mem.Allocator,
        source_root_dir: []const u8,
        source_group_id: u64,
        db: *db_mod.DB,
    ) !void {
        _ = self;
        var source_store = try data_mod.RaftApplyStore.init(alloc, .{ .root_dir = source_root_dir });
        defer source_store.deinit();

        // Read-only DB views do not cache the filesystem root identity.
        // This fixture owns a stable source path; load its existing,
        // validated checkpoint without creating an identity or a writer.
        const root_incarnation = db.durableRootIncarnation() catch |err| switch (err) {
            error.DurableRootIncarnationUnavailable => identity: {
                if (db.physical_root_mode != .filesystem_managed) return err;
                break :identity (try db_root_identity.load(
                    alloc,
                    db.backend_runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable,
                    source_root_dir,
                )).incarnation;
            },
        };
        if (try source_store.latestBatchForTransition(source_group_id)) |watermark| {
            if (!try source_store.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(
                alloc,
                source_group_id,
                watermark,
                root_incarnation,
                db.getRange(),
                db.core.store,
                256,
                2 * 1024 * 1024,
            )) return error.SplitSourceProjectionAdvanced;
            return;
        }

        // Seed the typed snapshot directly. The legacy delimiter-based test
        // operations cannot represent arbitrary document keys or open-ended
        // ranges such as ["doc:m", "") without changing their meaning.
        if (!try source_store.seedGroupSnapshotFromAuthoritativeStoreIfAbsent(
            alloc,
            source_group_id,
            root_incarnation,
            db.getRange(),
            db.core.store,
            256,
            2 * 1024 * 1024,
        )) return error.SplitSourceProjectionAdvanced;
    }

    fn dbOptions(self: *const @This(), base: db_mod.OpenOptions) db_mod.OpenOptions {
        var options = base;
        options.backend_runtime = self.backend_runtime;
        return options;
    }
};

fn backendRuntimeForReplicaRoot(
    cluster: *MetadataHttpClusterVopr,
    replica_root_dir: []const u8,
) ?*db_mod.background_runtime.BackendRuntime {
    for (cluster.cluster.configs, 0..) |config, index| {
        const configured_root = config.host.http.host.replica_root_dir orelse continue;
        if (!std.mem.eql(u8, configured_root, replica_root_dir)) continue;
        const runtime = cluster.backendRuntime(index);
        return if (runtime.hasDbOpenConfigurator()) runtime else null;
    }
    return null;
}

test "metadata VOPR source seeding preserves arbitrary keys and open range bounds" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/vopr-source-seed", .{tmp.sub_path});
    defer alloc.free(root);
    var db = try db_mod.DB.open(alloc, root, .{ .start_index_workers = false });
    defer db.close();
    try db.updateRange(.{ .start = "doc:m", .end = "" });
    const key = "doc:z=1";
    const value = "{\"value\":\"a=b:c\"}";
    try db.batch(.{ .writes = &.{.{ .key = key, .value = value }} });
    var runtime = VoprSplitRuntime{};
    try runtime.ensureSourceApplyStoreSeededFromDb(alloc, root, 42, &db);
    {
        var store = try data_mod.RaftApplyStore.init(alloc, .{ .root_dir = root });
        defer store.deinit();
        const range = try store.currentRange(alloc, 42);
        defer alloc.free(range.start);
        defer alloc.free(range.end);
        try std.testing.expectEqualStrings("doc:m", range.start);
        try std.testing.expectEqualStrings("", range.end);
        const entries = try store.groupState(alloc, 42);
        defer data_mod.storage.shard_state_store.freeGroupStateEntries(alloc, entries);
        try std.testing.expectEqual(@as(usize, 1), entries.len);
        try std.testing.expectEqualStrings(key, entries[0].key);
        try std.testing.expectEqualStrings(value, entries[0].value);
    }
    // A second observation refreshes the same baseline instead of inventing
    // another Raft entry or falling back to delimiter-based serialization.
    try db.batch(.{ .writes = &.{.{ .key = "doc:y", .value = "{}" }} });
    try runtime.ensureSourceApplyStoreSeededFromDb(alloc, root, 42, &db);
    var store = try data_mod.RaftApplyStore.init(alloc, .{ .root_dir = root });
    defer store.deinit();
    try std.testing.expectEqual(@as(u64, 0), (try store.latestBatchForTransition(42)).?.commit_index);
    const entries = try store.groupState(alloc, 42);
    defer data_mod.storage.shard_state_store.freeGroupStateEntries(alloc, entries);
    try std.testing.expectEqual(@as(usize, 2), entries.len);
}

test "metadata VOPR split runtime preserves source identity namespace" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-vopr-split-identity", .{tmp.sub_path});
    defer alloc.free(replica_root_dir);
    const source_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, 701);
    defer alloc.free(source_root_dir);
    const destination_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, 702);
    defer alloc.free(destination_root_dir);

    const source_namespace = db_mod.DocIdentityNamespace{
        .table_id = 70,
        .shard_id = 701,
        .range_id = 9001,
    };

    {
        var db = try db_mod.DB.open(alloc, source_root_dir, .{
            .identity_namespace = source_namespace,
            .start_index_workers = false,
        });
        defer db.close();
        try db.updateRange(.{ .start = "doc:a", .end = "doc:z" });
        try db.batch(.{
            .writes = &.{.{ .key = "doc:t", .value = "{\"v\":\"right\"}" }},
        });
        // Public traffic may retain the source writer while the harness
        // snapshots committed documents into its split apply-store fixture.
        var seed_runtime = VoprSplitRuntime{};
        try seed_runtime.ensureSourceApplyStoreSeeded(alloc, source_root_dir, 701);
    }

    var runtime = VoprSplitRuntime{ .replica_root_dir = replica_root_dir };
    defer runtime.deinit();
    var split = runtime.iface();

    const source_identity_path = try db_root_identity.checkpointPathAlloc(alloc, source_root_dir);
    defer alloc.free(source_identity_path);
    const retained_identity_path = try std.fmt.allocPrint(alloc, "{s}.retained", .{source_identity_path});
    defer alloc.free(retained_identity_path);
    try std.Io.Dir.rename(std.Io.Dir.cwd(), source_identity_path, std.Io.Dir.cwd(), retained_identity_path, std.testing.io);
    try std.testing.expectError(error.FileNotFound, split.observeStatus(7001, 1, 701, 702));
    try std.Io.Dir.rename(std.Io.Dir.cwd(), retained_identity_path, std.Io.Dir.cwd(), source_identity_path, std.testing.io);
    // A failed initialization leaves a retryable entry, not a terminal one.
    const initial = try split.observeStatus(7001, 1, 701, 702);
    try std.testing.expect(!initial.bootstrapped);
    // An observer must release its temporary writer before public traffic
    // acquires the destination, even if it never executes a split step.
    {
        var destination = try db_mod.DB.open(alloc, destination_root_dir, .{
            .identity_namespace = source_namespace,
            .start_index_workers = false,
        });
        destination.close();
    }
    try std.testing.expect(try split.prepareSource(7001, 1, 701, 702, "doc:m", "doc:z"));
    const prepared = try split.observeStatus(7001, 1, 701, 702);
    try std.testing.expect(!prepared.bootstrapped);
    try std.testing.expect(try split.startSource(7001, 1, 701, 702));
    try std.testing.expect(try split.bootstrapDestination(7001, 1, 701, 702));
    _ = try split.catchUpDestination(7001, 1, 701, 702);
    const caught_up = try split.observeStatus(7001, 1, 701, 702);
    try std.testing.expect(caught_up.bootstrapped);
    try std.testing.expect(caught_up.cutover_ready);
    try std.testing.expect(try split.finalizeSource(7001, 1, 701, 702));

    // Terminal progress belongs to the apply/progress stores, not to the
    // former source primary's identity checkpoint. Observation must not
    // reopen or reseed that primary after the coordinator releases it.
    try std.Io.Dir.cwd().deleteFile(std.testing.io, source_identity_path);
    const finalized = try split.observeStatus(7001, 1, 701, 702);
    try std.testing.expectEqual(.finalized, finalized.phase);
    var reconstructed = VoprSplitRuntime{ .replica_root_dir = replica_root_dir };
    defer reconstructed.deinit();
    const recovered = try reconstructed.iface().observeStatus(7001, 1, 701, 702);
    try std.testing.expectEqual(.finalized, recovered.phase);
    try std.testing.expectEqual(@as(usize, 0), reconstructed.len);

    var dest = try db_mod.DB.open(alloc, destination_root_dir, .{
        .open_mode = .query_readonly,
        .identity_namespace = source_namespace,
        .start_index_workers = false,
    });
    defer dest.close();
    const value = (try dest.get(alloc, "doc:t")) orelse return error.TestUnexpectedResult;
    defer alloc.free(value);
    try std.testing.expectEqualStrings("{\"v\":\"right\"}", value);

    const stats = try dest.runtimeStatusStatsConsistent(alloc);
    try std.testing.expectEqual(source_namespace.table_id, stats.doc_identity.namespace_table_id);
    try std.testing.expectEqual(source_namespace.shard_id, stats.doc_identity.namespace_shard_id);
    try std.testing.expectEqual(source_namespace.range_id, stats.doc_identity.namespace_range_id);
    try std.testing.expectEqual(@as(u64, 1), stats.doc_identity.allocated_ordinals);
    try std.testing.expect(!stats.doc_identity.rebuild_required);
}

const EnsureGroupTextIndexProgressContext = struct {
    replica_root_dir: []const u8,
    group_id: u64,
    index_name: []const u8,
};

const EnsureGroupGraphIndexProgressContext = struct {
    replica_root_dir: []const u8,
    group_id: u64,
    index_name: []const u8,
};

fn projectedIdentityNamespaceForGroup(
    cluster: *MetadataHttpClusterVopr,
    group_id: u64,
) !?db_mod.DocIdentityNamespace {
    const preferred_index = currentMetadataLeaderIndex(cluster);
    for (0..cluster.cluster.nodes.len) |offset| {
        const index = if (offset == 0 and preferred_index != null)
            preferred_index.?
        else if (preferred_index != null and offset <= preferred_index.?)
            offset - 1
        else
            offset;
        if (index >= cluster.cluster.nodes.len) continue;
        const ranges = try cluster.node(index).listProjectedRanges(cluster.alloc);
        defer cluster.node(index).freeProjectedRanges(cluster.alloc, ranges);
        for (ranges) |range| {
            if (range.group_id != group_id) continue;
            return .{
                .table_id = range.table_id,
                .shard_id = metadata_table_manager.rangeDocIdentityShardId(range),
                .range_id = metadata_table_manager.rangeDocIdentityRangeId(range),
            };
        }
    }
    return null;
}

fn ensureGroupTextIndexProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *EnsureGroupTextIndexProgressContext = @ptrCast(@alignCast(ptr));
    const path = try metadata_mod.groupDbPathFromReplicaRoot(cluster.alloc, ctx.replica_root_dir, ctx.group_id);
    defer cluster.alloc.free(path);
    const identity_namespace = try projectedIdentityNamespaceForGroup(cluster, ctx.group_id);

    var read_db = db_mod.DB.open(cluster.alloc, path, .{
        .open_mode = .query_readonly,
        .identity_namespace = identity_namespace,
        .backend_runtime = backendRuntimeForReplicaRoot(cluster, ctx.replica_root_dir),
    }) catch |err| switch (err) {
        error.PathAlreadyExists, error.FileNotFound => return false,
        else => return err,
    };
    defer read_db.close();

    if (read_db.core.index_manager.textIndex(ctx.index_name) != null)
        return !read_db.core.index_manager.repairUnavailable(ctx.index_name);

    var db = db_mod.DB.open(cluster.alloc, path, .{
        .identity_namespace = identity_namespace,
        .backend_runtime = backendRuntimeForReplicaRoot(cluster, ctx.replica_root_dir),
    }) catch |err| switch (err) {
        error.PathAlreadyExists, error.FileNotFound => return false,
        error.LsmRootWriterAlreadyOpen => return true,
        else => return err,
    };
    defer db.close();

    if (db.core.index_manager.textIndex(ctx.index_name) == null) {
        try db.addIndex(.{
            .name = ctx.index_name,
            .kind = .full_text,
            .config_json = "{}",
        });
    }
    return true;
}

fn ensureGroupTextIndex(
    cluster: *MetadataHttpClusterVopr,
    replica_root_dir: []const u8,
    group_id: u64,
    index_name: []const u8,
    max_rounds: usize,
) !void {
    var ctx = EnsureGroupTextIndexProgressContext{
        .replica_root_dir = replica_root_dir,
        .group_id = group_id,
        .index_name = index_name,
    };
    if (try cluster.runUntil(max_rounds, &ctx, ensureGroupTextIndexProgressPredicate)) return;
    return error.FileNotFound;
}

fn ensureGroupTextIndexOnActiveReplicas(
    cluster: *MetadataHttpClusterVopr,
    replica_root_dirs: []const []const u8,
    group_id: u64,
    index_name: []const u8,
    max_rounds: usize,
) !void {
    var ensured: usize = 0;
    for (0..cluster.cluster.nodes.len) |i| {
        if (cluster.node(i).status(group_id) != .active) continue;
        try ensureGroupTextIndex(cluster, replica_root_dirs[i], group_id, index_name, max_rounds);
        ensured += 1;
    }
    if (ensured == 0) return error.TestExpectedEqual;
}

fn ensureGroupGraphIndexProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *EnsureGroupGraphIndexProgressContext = @ptrCast(@alignCast(ptr));
    const path = try metadata_mod.groupDbPathFromReplicaRoot(cluster.alloc, ctx.replica_root_dir, ctx.group_id);
    defer cluster.alloc.free(path);
    const identity_namespace = try projectedIdentityNamespaceForGroup(cluster, ctx.group_id);

    var read_db = db_mod.DB.open(cluster.alloc, path, .{
        .open_mode = .query_readonly,
        .start_index_workers = false,
        .identity_namespace = identity_namespace,
        .backend_runtime = backendRuntimeForReplicaRoot(cluster, ctx.replica_root_dir),
    }) catch |err| switch (err) {
        error.PathAlreadyExists, error.FileNotFound => return false,
        else => return err,
    };
    defer read_db.close();

    if (read_db.core.index_manager.graphIndex(ctx.index_name) != null) return true;

    var db = db_mod.DB.open(cluster.alloc, path, .{
        .start_index_workers = false,
        .identity_namespace = identity_namespace,
        .backend_runtime = backendRuntimeForReplicaRoot(cluster, ctx.replica_root_dir),
    }) catch |err| switch (err) {
        error.PathAlreadyExists, error.FileNotFound => return false,
        error.LsmRootWriterAlreadyOpen => return true,
        else => return err,
    };
    defer db.close();

    if (db.core.index_manager.graphIndex(ctx.index_name) == null) {
        try db.addIndex(.{
            .name = ctx.index_name,
            .kind = .graph,
            .config_json = "{}",
        });
    }
    return true;
}

fn ensureGroupGraphIndex(
    cluster: *MetadataHttpClusterVopr,
    replica_root_dir: []const u8,
    group_id: u64,
    index_name: []const u8,
    max_rounds: usize,
) !void {
    var ctx = EnsureGroupGraphIndexProgressContext{
        .replica_root_dir = replica_root_dir,
        .group_id = group_id,
        .index_name = index_name,
    };
    if (try cluster.runUntil(max_rounds, &ctx, ensureGroupGraphIndexProgressPredicate)) return;
    return error.FileNotFound;
}

fn ensureGroupGraphIndexOnActiveReplicas(
    cluster: *MetadataHttpClusterVopr,
    replica_root_dirs: []const []const u8,
    group_id: u64,
    index_name: []const u8,
    max_rounds: usize,
) !void {
    var ensured: usize = 0;
    for (0..cluster.cluster.nodes.len) |i| {
        if (cluster.node(i).status(group_id) != .active) continue;
        try ensureGroupGraphIndex(cluster, replica_root_dirs[i], group_id, index_name, max_rounds);
        ensured += 1;
    }
    if (ensured == 0) return error.TestExpectedEqual;
}

fn runtimeDocIdentityStatusReportFromStats(
    stats: db_mod.types.DocIdentityStats,
) metadata_table_manager.RuntimeDocIdentityStatusReport {
    return .{
        .namespace_table_id = stats.namespace_table_id,
        .namespace_shard_id = stats.namespace_shard_id,
        .namespace_range_id = stats.namespace_range_id,
        .next_ordinal = stats.next_ordinal,
        .allocated_ordinals = stats.allocated_ordinals,
        .ordinal_capacity_remaining = stats.ordinal_capacity_remaining,
        .ordinal_capacity_exhausted = stats.ordinal_capacity_exhausted,
        .rebuild_required = stats.rebuild_required,
        .state_rows = stats.state_rows,
        .live_ordinals = stats.live_ordinals,
        .tombstone_ordinals = stats.tombstone_ordinals,
        .min_created_generation = stats.min_created_generation,
        .max_created_generation = stats.max_created_generation,
        .min_deleted_generation = stats.min_deleted_generation,
        .max_deleted_generation = stats.max_deleted_generation,
        .scanned_primary_docs = stats.scanned_primary_docs,
        .primary_docs_missing_ordinals = stats.primary_docs_missing_ordinals,
        .primary_docs_missing_identity_state = stats.primary_docs_missing_identity_state,
        .primary_docs_with_tombstone_ordinals = stats.primary_docs_with_tombstone_ordinals,
        .complete = stats.complete,
    };
}

pub const RuntimeGroupMetricsOverride = struct {
    doc_count: u64,
    disk_bytes: u64,
};

pub fn reportRuntimeDocIdentityForActiveReplicas(
    cluster: *MetadataHttpClusterVopr,
    node: anytype,
    replica_root_dirs: []const []const u8,
    table_name: []const u8,
    group_ids: []const u64,
    metrics_override: ?RuntimeGroupMetricsOverride,
) !void {
    const alloc = cluster.alloc;
    var reports = std.ArrayListUnmanaged(metadata_table_manager.StoreStatusReport).empty;
    defer {
        for (reports.items) |report| {
            metadata_table_manager.freeGroupStatuses(alloc, report.group_statuses);
            metadata_table_manager.freeRuntimeGroupStatusReports(alloc, report.runtime_statuses);
        }
        reports.deinit(alloc);
    }

    for (0..cluster.cluster.nodes.len) |i| {
        var group_statuses = std.ArrayListUnmanaged(metadata_table_manager.GroupStatusReport).empty;
        defer group_statuses.deinit(alloc);
        var runtime_statuses = std.ArrayListUnmanaged(metadata_table_manager.RuntimeGroupStatusReport).empty;
        defer {
            for (runtime_statuses.items) |status| metadata_table_manager.freeRuntimeGroupStatusReport(alloc, status);
            runtime_statuses.deinit(alloc);
        }

        for (group_ids) |group_id| {
            if (cluster.node(i).status(group_id) != .active) continue;
            const path = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dirs[i], group_id);
            defer alloc.free(path);
            var db = db_mod.DB.open(alloc, path, .{
                .open_mode = .status_only,
                .start_index_workers = false,
                .backend_runtime = backendRuntimeForReplicaRoot(cluster, replica_root_dirs[i]),
            }) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            defer db.close();
            const stats = try db.runtimeStatusStatsConsistent(alloc);
            defer db_mod.types.freeDBStats(alloc, stats);
            const now_ms = cluster.manual_clock.clock().nowRealtimeMs();
            const reported_doc_count = if (metrics_override) |metrics| metrics.doc_count else stats.doc_count;
            const reported_disk_bytes = if (metrics_override) |metrics| metrics.disk_bytes else 1;
            const raft_status = cluster.cluster.node(i).raftStatus(group_id) orelse continue;
            const local_node_id = cluster.cluster.configs[i].host.http.host.local_node_id;
            const local_voter = std.mem.indexOfScalar(u64, raft_status.conf_state.voters, local_node_id) != null;
            try group_statuses.append(alloc, .{
                .group_id = group_id,
                .raft_applied_index = raft_status.applied_index,
                .raft_term = raft_status.hard.current_term,
                .raft_membership_index = raft_status.applied_index,
                .doc_count = reported_doc_count,
                .disk_bytes = reported_disk_bytes,
                .disk_bytes_known = true,
                .empty = reported_doc_count == 0,
                .updated_at_millis = now_ms,
                .local_leader = raft_status.soft.role == .leader,
                .local_voter = local_voter,
                .voter_count = @intCast(raft_status.conf_state.voters.len),
                .voter_set_known = true,
                .voter_set_fingerprint = metadata_table_manager.voterSetFingerprint(raft_status.conf_state.voters, null),
                .joint_consensus = raft_status.conf_state.voters_outgoing.len > 0,
            });
            const runtime_report = try metadata_table_manager.cloneRuntimeGroupStatusReport(alloc, .{
                .table_id = stats.doc_identity.namespace_table_id,
                .table_name = table_name,
                .group_id = group_id,
                .store_id = @intCast(i + 1),
                .node_id = @intCast(i + 1),
                .updated_at_ns = now_ms * std.time.ns_per_ms,
                .source = "metadata-vopr",
                .freshness = "fresh",
                .doc_count = reported_doc_count,
                .disk_bytes = reported_disk_bytes,
                .disk_bytes_known = true,
                .created_at_millis = now_ms,
                .index_count = stats.index_count,
                .enrichment = .{
                    .projection_checkpoint_status = "clean",
                },
                .doc_identity = runtimeDocIdentityStatusReportFromStats(stats.doc_identity),
            });
            runtime_statuses.append(alloc, runtime_report) catch |err| {
                metadata_table_manager.freeRuntimeGroupStatusReport(alloc, runtime_report);
                return err;
            };
        }

        if (runtime_statuses.items.len == 0 and group_statuses.items.len == 0) continue;
        const owned_group_statuses = try group_statuses.toOwnedSlice(alloc);
        errdefer metadata_table_manager.freeGroupStatuses(alloc, owned_group_statuses);
        const owned_runtime_statuses = try runtime_statuses.toOwnedSlice(alloc);
        errdefer metadata_table_manager.freeRuntimeGroupStatusReports(alloc, owned_runtime_statuses);
        try reports.append(alloc, .{
            .store_id = @intCast(i + 1),
            .live = true,
            .health_class = "healthy",
            .capacity_bytes = 1024,
            .available_bytes = 900,
            .group_statuses = owned_group_statuses,
            .runtime_statuses = owned_runtime_statuses,
        });
    }

    if (reports.items.len == 0) return error.TestExpectedEqual;
    try std.testing.expectEqual(reports.items.len, try node.reportStoreStatuses(reports.items));
}

fn seedGroupDocsAcrossReplicaRoots(
    cluster: *MetadataHttpClusterVopr,
    replica_root_dirs: []const []const u8,
    group_id: u64,
    writes: []const db_mod.types.BatchWrite,
) !void {
    const identity_namespace = try projectedIdentityNamespaceForGroup(cluster, group_id);
    for (replica_root_dirs) |replica_root_dir| {
        const path = try metadata_mod.groupDbPathFromReplicaRoot(cluster.alloc, replica_root_dir, group_id);
        defer cluster.alloc.free(path);

        var db = db_mod.DB.open(cluster.alloc, path, .{
            .open_mode = .writer_no_replay,
            .start_index_workers = false,
            .ttl_cleanup = .{ .enabled = false },
            .backend_runtime = backendRuntimeForReplicaRoot(cluster, replica_root_dir),
            .identity_namespace = identity_namespace,
            .prefer_existing_identity_namespace = identity_namespace != null,
        }) catch |err| switch (err) {
            error.PathAlreadyExists, error.FileNotFound => continue,
            else => return err,
        };
        defer db.close();

        try db.batch(.{ .writes = writes });
    }
}

fn seedDefaultSplitCandidateDocs(
    cluster: *MetadataHttpClusterVopr,
    node: MetadataHttpNodeVopr,
    replica_root_dirs: []const []const u8,
    group_id: u64,
    max_rounds: usize,
) !void {
    try seedGroupDocsAcrossReplicaRoots(cluster, replica_root_dirs, group_id, &.{
        .{ .key = "doc:a", .value = "{\"title\":\"alpha\",\"body\":\"left\"}" },
        .{ .key = "doc:m", .value = "{\"title\":\"mid\",\"body\":\"middle\"}" },
        .{ .key = "doc:z", .value = "{\"title\":\"zeta\",\"body\":\"right\"}" },
    });
    try std.testing.expect(try waitForMedianKeyEquals(cluster, node, group_id, "doc:m", max_rounds));
}

fn expectDeletedDocument(client: *api_http_client.ApiHttpClient, client_base: []const u8, key: []const u8) !void {
    var response = try client.fetchLookupResponse(client_base, "docs", key, null);
    defer response.deinit(client.alloc);
    try std.testing.expectEqual(@as(u16, 404), response.status);
}

const PublicReadEndpoint = enum { lookup, query };

// Only the observation loops may wait on these responses. A status by
// itself cannot distinguish a topology change from a policy conflict.
pub fn publicReadPending(alloc: std.mem.Allocator, endpoint: PublicReadEndpoint, status: u16, body: []const u8) !bool {
    if (endpoint == .lookup) {
        if (status == 404) return std.mem.eql(u8, body, "not found");
        if (status == 409) return std.mem.eql(u8, body, "read topology changed");
        if (status == 503 and (std.mem.eql(u8, body, "group leader unavailable") or
            std.mem.eql(u8, body, "standby read unavailable"))) return true;
    } else if (status == 409 and std.mem.eql(u8, body, "identity read generation changed")) return true;

    if (status != 503 and status != 409) return false;
    // Reject unknown fields, including a partial success mixed into an error.
    const Receipt = struct {
        code: ?@import("../api/public_table_http.zig").QueryTemporarilyUnavailableReason = null,
        status: ?u16 = null,
        @"error": ?[]const u8 = null,
        action: ?[]const u8 = null,
        message: []const u8,
        retryable: bool,
    };
    var parsed = std.json.parseFromSlice(Receipt, alloc, body, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer parsed.deinit();
    const receipt = parsed.value;
    if (!receipt.retryable) return false;
    if (status == 409) return receipt.status == 409 and receipt.code == null and
        std.mem.eql(u8, receipt.@"error" orelse "", "topology_changed") and
        std.mem.eql(u8, receipt.action orelse "", "retry_query");
    if (receipt.status != null or receipt.@"error" != null or receipt.action != null) return false;
    return switch (receipt.code orelse return false) {
        .storage_read_temporarily_unavailable => true,
        .decision_provider_unavailable, .distributed_query_unavailable, .doc_identity_unavailable, .index_rebuilding, .standby_read_unavailable => endpoint == .query,
        else => false,
    };
}

fn requirePublicRead(alloc: std.mem.Allocator, endpoint: PublicReadEndpoint, status: u16, body: []const u8) !void {
    if (status == 200) return;
    if (try publicReadPending(alloc, endpoint, status, body)) return error.PublicReadPending;
    std.debug.print("public VOPR {s} status={d} body={s}\n", .{ @tagName(endpoint), status, body[0..@min(body.len, 256)] });
    return error.UnexpectedHttpStatus;
}

test "metadata VOPR public read convergence distinguishes lookup and query errors" {
    const a = std.testing.allocator;
    const public_http = @import("../api/public_table_http.zig");
    const conflict = try public_http.topologyChangedBody(a);
    defer a.free(conflict);
    var unavailable = try public_http.queryTemporarilyUnavailableOwnedResponse(a, .distributed_query_unavailable);
    defer unavailable.deinit(a);
    var storage = try public_http.storageReadTemporarilyUnavailableOwnedResponse(a);
    defer storage.deinit(a);
    try std.testing.expect(try publicReadPending(a, .lookup, 404, "not found"));
    try std.testing.expect(try publicReadPending(a, .lookup, 409, "read topology changed"));
    try std.testing.expect(try publicReadPending(a, .lookup, 503, "group leader unavailable"));
    try std.testing.expect(try publicReadPending(a, .query, 409, conflict));
    try std.testing.expect(try publicReadPending(a, .query, 503, unavailable.body));
    try std.testing.expect(!try publicReadPending(a, .lookup, 503, unavailable.body));
    try std.testing.expect(!try publicReadPending(a, .query, 404, "not found"));
    for ([_]PublicReadEndpoint{ .lookup, .query }) |endpoint| {
        try std.testing.expect(try publicReadPending(a, endpoint, 503, storage.body));
        try std.testing.expect(!try publicReadPending(a, endpoint, 409, "row policy publication changed"));
        try std.testing.expect(!try publicReadPending(a, endpoint, 503, "unclassified"));
        try std.testing.expect(!try publicReadPending(a, endpoint, 503,
            \\{"code":"storage_read_temporarily_unavailable","message":"failed","retryable":false}
        ));
        for ([_]u16{ 401, 403, 500, 504 }) |status| try std.testing.expect(!try publicReadPending(a, endpoint, status, storage.body));
    }
}

fn expectCountProfile(
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    query_text: []const u8,
    expected_total_hits: u64,
    expected_shards: i64,
    expected_merged: bool,
) !void {
    const query_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"full_text_search":{{"match":{{"field":"body","text":"{s}"}}}},"count":true,"profile":true,"limit":10}}
    , .{query_text});
    defer std.testing.allocator.free(query_json);

    var count_profile_query = try client.fetchQueryRaw(
        client_base,
        table_name,
        query_json,
    );
    defer count_profile_query.deinit(client.alloc);
    try requirePublicRead(client.alloc, .query, count_profile_query.status, count_profile_query.body);
    var count_profile_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, std.heap.page_allocator, count_profile_query.body, .{});
    defer count_profile_responses.deinit();
    const count_profile_result = count_profile_responses.value.responses.?[0];
    try std.testing.expectEqual(expected_total_hits, count_profile_result.hits.?.total.?.value);
    try std.testing.expectEqual(@as(usize, 0), count_profile_result.hits.?.hits.?.len);
    try std.testing.expect(count_profile_result.profile != null);
    try std.testing.expectEqual(expected_shards, count_profile_result.profile.?.object.get("shards").?.object.get("total").?.integer);
    try std.testing.expectEqual(expected_merged, count_profile_result.profile.?.object.get("merge") != null);
}

fn expectHelloCountProfile(
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    expected_total_hits: u64,
    expected_shards: i64,
    expected_merged: bool,
) !void {
    try expectCountProfile(client, client_base, table_name, "hello", expected_total_hits, expected_shards, expected_merged);
}

const CountProfileProgressContext = struct {
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    query_text: []const u8,
    expected_total_hits: u64,
    expected_shards: i64,
    expected_merged: bool,
};

fn countProfileProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    _ = cluster;
    const ctx: *CountProfileProgressContext = @ptrCast(@alignCast(ptr));
    expectCountProfile(ctx.client, ctx.client_base, ctx.table_name, ctx.query_text, ctx.expected_total_hits, ctx.expected_shards, ctx.expected_merged) catch |err| switch (err) {
        error.TestExpectedEqual, error.TestUnexpectedResult, error.PublicReadPending => return false,
        else => return err,
    };
    return true;
}

fn waitForCountProfile(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    query_text: []const u8,
    expected_total_hits: u64,
    expected_shards: i64,
    expected_merged: bool,
    max_rounds: usize,
) !bool {
    var ctx = CountProfileProgressContext{
        .client = client,
        .client_base = client_base,
        .table_name = table_name,
        .query_text = query_text,
        .expected_total_hits = expected_total_hits,
        .expected_shards = expected_shards,
        .expected_merged = expected_merged,
    };
    return try cluster.runUntil(max_rounds, &ctx, countProfileProgressPredicate);
}

fn waitForHelloCountProfile(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    expected_total_hits: u64,
    expected_shards: i64,
    expected_merged: bool,
    max_rounds: usize,
) !bool {
    return try waitForCountProfile(cluster, client, client_base, table_name, "hello", expected_total_hits, expected_shards, expected_merged, max_rounds);
}

const LookupContainsProgressContext = struct {
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    key: []const u8,
    needle: []const u8,
};

fn lookupContainsProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    _ = cluster;
    const ctx: *LookupContainsProgressContext = @ptrCast(@alignCast(ptr));
    var lookup = try ctx.client.fetchLookupResponse(ctx.client_base, ctx.table_name, ctx.key, null);
    defer lookup.deinit(ctx.client.alloc);
    requirePublicRead(ctx.client.alloc, .lookup, lookup.status, lookup.body) catch |err| switch (err) {
        error.PublicReadPending => return false,
        else => return err,
    };
    // These keys have one immutable value. A miss can converge, but the
    // wrong successful row must fail immediately even during replacement.
    if (std.mem.indexOf(u8, lookup.body, ctx.needle) == null) return error.UnexpectedLookupValue;
    return true;
}

fn waitForLookupContains(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    key: []const u8,
    needle: []const u8,
    max_rounds: usize,
) !bool {
    var ctx = LookupContainsProgressContext{
        .client = client,
        .client_base = client_base,
        .table_name = table_name,
        .key = key,
        .needle = needle,
    };
    return try cluster.runUntil(max_rounds, &ctx, lookupContainsProgressPredicate);
}

const QueryContainsAllProgressContext = struct {
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    body: []const u8,
    needles: []const []const u8,
};

fn queryContainsAllProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    _ = cluster;
    const ctx: *QueryContainsAllProgressContext = @ptrCast(@alignCast(ptr));
    var query = try ctx.client.fetchQueryRaw(ctx.client_base, ctx.table_name, ctx.body);
    defer query.deinit(ctx.client.alloc);
    requirePublicRead(ctx.client.alloc, .query, query.status, query.body) catch |err| switch (err) {
        error.PublicReadPending => return false,
        else => return err,
    };
    expectBodyContainsAll(query.body, ctx.needles) catch |err| switch (err) {
        error.TestUnexpectedResult => return false,
    };
    return true;
}

fn waitForQueryContainsAll(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    client_base: []const u8,
    table_name: []const u8,
    body: []const u8,
    needles: []const []const u8,
    max_rounds: usize,
) !bool {
    var ctx = QueryContainsAllProgressContext{
        .client = client,
        .client_base = client_base,
        .table_name = table_name,
        .body = body,
        .needles = needles,
    };
    return try cluster.runUntil(max_rounds, &ctx, queryContainsAllProgressPredicate);
}

const MedianKeyEqualsProgressContext = struct {
    node: MetadataHttpNodeVopr,
    group_id: u64,
    expected_key: []const u8,
};

fn medianKeyEqualsProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    _ = cluster;
    const ctx: *MedianKeyEqualsProgressContext = @ptrCast(@alignCast(ptr));
    const lookup = ctx.node.medianKeyLookup() orelse return false;
    const actual = lookup.fetchMedianKey(std.testing.allocator, ctx.group_id) catch |err| switch (err) {
        error.UnknownGroup, error.UnsupportedOperation => null,
        else => return err,
    };
    if (actual) |owned_key| {
        defer std.testing.allocator.free(owned_key);
        return std.mem.eql(u8, owned_key, ctx.expected_key);
    }
    return false;
}

fn waitForMedianKeyEquals(
    cluster: *MetadataHttpClusterVopr,
    node: MetadataHttpNodeVopr,
    group_id: u64,
    expected_key: []const u8,
    max_rounds: usize,
) !bool {
    var ctx = MedianKeyEqualsProgressContext{
        .node = node,
        .group_id = group_id,
        .expected_key = expected_key,
    };
    return try cluster.runUntil(max_rounds, &ctx, medianKeyEqualsProgressPredicate);
}

pub fn mirrorGroupBatchToActiveReplicas(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    api_base_uris: []const []const u8,
    group_id: u64,
    table_name: []const u8,
    body: []const u8,
) !void {
    for (api_base_uris, 0..) |base_uri, i| {
        if (cluster.node(i).status(group_id) != .active) continue;
        var response = try client.fetchGroupBatch(base_uri, group_id, table_name, body);
        defer response.deinit(client.alloc);
        try finishHostedIndexRepair(cluster, client, base_uri, group_id, table_name, api_tables.default_full_text_index_name);
    }
}

fn finishHostedIndexRepair(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    base_uri: []const u8,
    group_id: u64,
    table_name: []const u8,
    index_name: []const u8,
) !void {
    // A forced first call creates an operator rebuild even for a healthy
    // index. Ask for outstanding work first. Only override scheduler backoff
    // when a preceding pass reported debt and this fixture owns the retry.
    for (0..40) |attempt| {
        const request = try std.json.Stringify.valueAlloc(client.alloc, .{
            .target = "index",
            .index_name = index_name,
            .limit = 16,
            .force = attempt != 0,
        }, .{});
        defer client.alloc.free(request);
        var response = try client.fetchGroupArtifactRepairRun(base_uri, group_id, table_name, request);
        defer response.deinit(client.alloc);
        var result = try std.json.parseFromSlice(struct { debt_remaining: bool, has_more: bool }, client.alloc, response.body, .{ .ignore_unknown_fields = true });
        defer result.deinit();
        if (!result.value.debt_remaining and !result.value.has_more) return;
        try cluster.stepAll();
    }
    return error.VoprIndexMaterializationIncomplete;
}

const split_seed_batch_body =
    \\{"inserts":{"doc:a":{"title":"alpha","body":"hello left side","status":"published"},"doc:m":{"title":"mid","body":"hello middle side","status":"published"},"doc:z":{"title":"zeta","body":"hello right side","status":"published"}}}
;
const split_left_cutover_body =
    \\{"deletes":["doc:m","doc:z"],"sync_level":"full_index"}
;
const split_right_cutover_body =
    \\{"inserts":{"doc:m":{"title":"mid","body":"hello middle side","status":"published"},"doc:z":{"title":"zeta","body":"hello right side","status":"published"}},"sync_level":"full_index"}
;
// These scenarios assert that the just-written text is searchable. The
// VOPR manual executor only queues work at write durability. Ask the actual
// transaction coordinator for text visibility before testing its readers.
const split_post_batch_body =
    \\{"inserts":{"doc:b":{"title":"beta","body":"hello left beta","status":"published"},"doc:y":{"title":"gamma","body":"hello right gamma","status":"published"}},"sync_level":"full_text"}
;
const split_left_post_batch_body =
    \\{"inserts":{"doc:b":{"title":"beta","body":"hello left beta","status":"published"}},"sync_level":"full_index"}
;
const split_right_post_batch_body =
    \\{"inserts":{"doc:y":{"title":"gamma","body":"hello right gamma","status":"published"}},"sync_level":"full_index"}
;
const merge_seed_batch_body =
    \\{"inserts":{"doc:a":{"title":"alpha","body":"hello left side","status":"published"},"doc:z":{"title":"zeta","body":"hello right side","status":"published"}},"sync_level":"full_text"}
;
const merge_post_batch_body =
    \\{"inserts":{"doc:y":{"title":"gamma","body":"hello merged gamma","status":"published"}},"sync_level":"full_text"}
;
const shared_hello_query_body =
    \\{"full_text_search":{"match":{"field":"body","text":"hello"}},"fields":["title","body"],"limit":10}
;

const split_query_needles = [_][]const u8{
    "\"_id\":\"doc:a\"",
    "\"_id\":\"doc:m\"",
    "\"_id\":\"doc:z\"",
    "\"_id\":\"doc:b\"",
    "\"_id\":\"doc:y\"",
};
const split_query_needles_without_mid = [_][]const u8{
    "\"_id\":\"doc:a\"",
    "\"_id\":\"doc:z\"",
    "\"_id\":\"doc:b\"",
    "\"_id\":\"doc:y\"",
};

const AcknowledgedPublicDataModel = struct {
    const Entry = struct {
        key: []const u8,
        value_needle: []const u8,
        query_needle: []const u8,
    };

    entries: [5]Entry = undefined,
    len: usize = 0,

    fn acknowledge(self: *@This(), entry: Entry) !void {
        if (self.len == self.entries.len) return error.ReferenceModelCapacityExceeded;
        self.entries[self.len] = entry;
        self.len += 1;
    }

    fn verify(
        self: *const @This(),
        cluster: *MetadataHttpClusterVopr,
        client: *api_http_client.ApiHttpClient,
        client_base: []const u8,
        table_name: []const u8,
        max_rounds: usize,
    ) !void {
        var query_needles: [5][]const u8 = undefined;
        for (self.entries[0..self.len], 0..) |entry, index| {
            const visible = try waitForLookupContains(
                cluster,
                client,
                client_base,
                table_name,
                entry.key,
                entry.value_needle,
                max_rounds,
            );
            if (!visible) std.debug.print("acknowledged data missing after transition key={s}\n", .{entry.key});
            try std.testing.expect(visible);
            query_needles[index] = entry.query_needle;
        }
        try std.testing.expect(try waitForQueryContainsAll(
            cluster,
            client,
            client_base,
            table_name,
            shared_hello_query_body,
            query_needles[0..self.len],
            max_rounds,
        ));
    }
};
const merge_query_needles = [_][]const u8{
    "\"_id\":\"doc:a\"",
    "\"_id\":\"doc:z\"",
    "\"_id\":\"doc:y\"",
};

const SplitResolvedGroups = struct {
    left_group: u64,
    right_group: u64,
};

const SplitPublicVerificationConfig = struct {
    route_rounds: usize,
    active_rounds: usize,
    leader_rounds: usize,
    lookup_rounds: usize,
    count_profile_rounds: ?usize = null,
    left_active_count: usize = 3,
    right_active_count: usize = 3,
    expect_mid_doc: bool = true,
};

const MergePublicVerificationConfig = struct {
    active_rounds: usize,
    absent_rounds: usize,
    route_rounds: usize,
    leader_rounds: usize,
    lookup_rounds: usize,
    merged_active_count: usize = 3,
    removed_absent_count: usize = 3,
    expect_profile: bool = false,
};

const AutomaticSplitPublicTrafficFailureMode = enum {
    none,
    restart_metadata_leader,
    restart_source_group_leader,
    partition_metadata_leader,
    partition_then_restart_source_with_storage_crash,
};

const AutomaticSplitPublicTrafficScenario = struct {
    table_id: u64,
    path_prefix: []const u8,
    description: []const u8,
    delayed_transport: bool,
    bootstrap_rounds: usize,
    range_create_rounds: usize,
    projected_index_rounds: usize,
    finalize_rounds: usize,
    post_failure_leader_wait_rounds: usize = 0,
    ensure_source_group_text_index_before_transition: bool = false,
    modeled_storage: bool = false,
    failure_mode: AutomaticSplitPublicTrafficFailureMode = .none,
    storage_crash_after_split: bool = false,
    verify: SplitPublicVerificationConfig,
    compose_merge: ?ComposedMergePublicTrafficConfig = null,
};

const AutomaticMergePublicTrafficFailureMode = enum {
    none,
    restart_metadata_leader,
    restart_donor_group_leader,
    partition_metadata_leader,
};

const AutomaticMergePublicTrafficScenario = struct {
    table_id: u64,
    description: []const u8,
    delayed_transport: bool = false,
    projected_index_rounds: usize = 96,
    finalize_rounds: usize = 160,
    post_failure_leader_wait_rounds: usize = 96,
    failure_mode: enum {
        none,
        restart_metadata_leader,
        restart_donor_group_leader,
        restart_receiver_group_leader,
        partition_metadata_leader,
        replace_after_lost_reply,
    } = .none,
    verify: MergePublicVerificationConfig = .{
        .active_rounds = 96,
        .absent_rounds = 96,
        .route_rounds = 96,
        .leader_rounds = 160,
        .lookup_rounds = 160,
    },
};

const ComposedMergePublicTrafficConfig = struct {
    transition_id: u64,
    finalize_rounds: usize,
    post_failure_leader_wait_rounds: usize = 0,
    failure_mode: AutomaticMergePublicTrafficFailureMode = .none,
    verify: MergePublicVerificationConfig,
};

pub const DistributedDataVoprCampaignConfig = struct {
    seed: u64,
    table_id: u64 = 4553,

    pub fn validate(self: @This()) !void {
        if (self.table_id == 0 or self.table_id > std.math.maxInt(i64) / 10_000) return error.InvalidDistributedDataVoprTableId;
    }

    pub fn fromTrace(artifact: *const vopr.trace.Trace) !@This() {
        if (!std.mem.eql(u8, artifact.header.system, "antfly") or
            !std.mem.eql(u8, artifact.header.scenario, DistributedDataVoprScenario.name) or
            artifact.header.scenario_version != DistributedDataVoprScenario.version)
            return error.IncompatibleDistributedDataVoprTrace;
        const table_parameter_id = vopr.id.stable("parameter", "distributed_data.table_id");
        const table_id = for (artifact.config.scenario_parameters) |parameter| {
            if (parameter.id != table_parameter_id) continue;
            if (parameter.value <= 0) return error.InvalidDistributedDataVoprTableId;
            break @as(u64, @intCast(parameter.value));
        } else return error.DistributedDataVoprParameterMissing;
        const config: @This() = .{
            .seed = artifact.config.seed orelse return error.DistributedDataVoprSeedMissing,
            .table_id = table_id,
        };
        try config.validate();
        return config;
    }
};

const DistributedDataVoprContext = struct {
    config: DistributedDataVoprCampaignConfig,
};

pub const DistributedDataVoprScenario = struct {
    pub const name: []const u8 = "distributed-data-vopr";
    pub const version: u32 = 2;

    const completed_property = vopr.id.stable("property", "distributed_data.split_merge_completed");
    const acknowledged_property = vopr.id.stable("property", "distributed_data.acknowledged_data_survives");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = completed_property, .name = "distributed_data.split_merge_completed", .kind = .reachable },
        .{ .id = acknowledged_property, .name = "distributed_data.acknowledged_data_survives", .kind = .always },
    };

    const Stage = enum { transport, split_fault, merge_fault, execute, done };
    const delayed_off_id = vopr.id.stable("transition", "distributed_data.transport.immediate");
    const delayed_on_id = vopr.id.stable("transition", "distributed_data.transport.delayed");
    const split_restart_metadata_id = vopr.id.stable("transition", "distributed_data.split.restart_metadata_leader");
    const split_restart_source_id = vopr.id.stable("transition", "distributed_data.split.restart_source_leader");
    const split_partition_metadata_id = vopr.id.stable("transition", "distributed_data.split.partition_metadata_leader");
    const merge_none_id = vopr.id.stable("transition", "distributed_data.merge.no_additional_fault");
    const merge_restart_metadata_id = vopr.id.stable("transition", "distributed_data.merge.restart_metadata_leader");
    const merge_restart_donor_id = vopr.id.stable("transition", "distributed_data.merge.restart_donor_leader");
    const merge_partition_metadata_id = vopr.id.stable("transition", "distributed_data.merge.partition_metadata_leader");
    const execute_id = vopr.id.stable("transition", "distributed_data.execute_split_merge_history");

    pub const World = struct {
        context: *DistributedDataVoprContext,
        stage: Stage = .transport,
        delayed_transport: bool = false,
        split_failure: AutomaticSplitPublicTrafficFailureMode = .partition_metadata_leader,
        merge_failure: AutomaticMergePublicTrafficFailureMode = .none,
        completed: bool = false,
    };

    pub fn init(_: std.mem.Allocator) !World {
        return error.DistributedDataVoprContextRequired;
    }

    pub fn initWithContext(_: std.mem.Allocator, context_ptr: ?*anyopaque) !World {
        const context: *DistributedDataVoprContext = @ptrCast(@alignCast(context_ptr orelse return error.DistributedDataVoprContextRequired));
        try context.config.validate();
        return .{ .context = context };
    }

    pub fn deinit(_: *World, _: std.mem.Allocator) void {}

    pub fn enumerate(world: *World, list: *vopr.transition.List, alloc: std.mem.Allocator) !void {
        switch (world.stage) {
            .transport => {
                try list.append(alloc, .{ .id = delayed_off_id, .name = "distributed_data.transport.immediate", .kind = .scheduler });
                try list.append(alloc, .{ .id = delayed_on_id, .name = "distributed_data.transport.delayed", .kind = .scheduler, .weight = 3 });
            },
            .split_fault => {
                try list.append(alloc, .{ .id = split_restart_metadata_id, .name = "distributed_data.split.restart_metadata_leader", .kind = .fault });
                try list.append(alloc, .{ .id = split_restart_source_id, .name = "distributed_data.split.restart_source_leader", .kind = .fault });
                try list.append(alloc, .{ .id = split_partition_metadata_id, .name = "distributed_data.split.partition_metadata_leader", .kind = .fault, .weight = 2 });
            },
            .merge_fault => {
                try list.append(alloc, .{ .id = merge_none_id, .name = "distributed_data.merge.no_additional_fault", .kind = .fault, .weight = 3 });
                try list.append(alloc, .{ .id = merge_restart_metadata_id, .name = "distributed_data.merge.restart_metadata_leader", .kind = .fault });
                try list.append(alloc, .{ .id = merge_restart_donor_id, .name = "distributed_data.merge.restart_donor_leader", .kind = .fault });
                try list.append(alloc, .{ .id = merge_partition_metadata_id, .name = "distributed_data.merge.partition_metadata_leader", .kind = .fault });
            },
            .execute => try list.append(alloc, .{ .id = execute_id, .name = "distributed_data.execute_split_merge_history", .kind = .workload }),
            .done => {},
        }
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, alloc: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        switch (world.stage) {
            .transport => {
                world.delayed_transport = selected.id == delayed_on_id;
                if (!world.delayed_transport and selected.id != delayed_off_id) return error.InvalidDistributedDataTransportChoice;
                world.stage = .split_fault;
            },
            .split_fault => {
                world.split_failure = if (selected.id == split_restart_metadata_id)
                    .restart_metadata_leader
                else if (selected.id == split_restart_source_id)
                    .restart_source_group_leader
                else if (selected.id == split_partition_metadata_id)
                    .partition_metadata_leader
                else
                    return error.InvalidDistributedDataSplitFaultChoice;
                world.stage = .merge_fault;
            },
            .merge_fault => {
                world.merge_failure = if (selected.id == merge_none_id)
                    .none
                else if (selected.id == merge_restart_metadata_id)
                    .restart_metadata_leader
                else if (selected.id == merge_restart_donor_id)
                    .restart_donor_group_leader
                else if (selected.id == merge_partition_metadata_id)
                    .partition_metadata_leader
                else
                    return error.InvalidDistributedDataMergeFaultChoice;
                world.stage = .execute;
            },
            .execute => {
                if (selected.id != execute_id) return error.InvalidDistributedDataExecuteChoice;
                const table_id = world.context.config.table_id;
                try runAutomaticSplitPublicTrafficScenario(.{
                    .table_id = table_id,
                    .path_prefix = "metadata-vopr-distributed-generated",
                    .description = "generated VOPR distributed data durability docs",
                    .delayed_transport = world.delayed_transport,
                    .bootstrap_rounds = 48,
                    .range_create_rounds = 64,
                    .projected_index_rounds = 96,
                    .finalize_rounds = 160,
                    .post_failure_leader_wait_rounds = 96,
                    .ensure_source_group_text_index_before_transition = true,
                    .modeled_storage = true,
                    .failure_mode = world.split_failure,
                    .storage_crash_after_split = true,
                    .verify = .{
                        .route_rounds = 96,
                        .active_rounds = 96,
                        .leader_rounds = 192,
                        .lookup_rounds = 192,
                        .count_profile_rounds = 192,
                    },
                    .compose_merge = .{
                        .transition_id = table_id * 10_000 + 2,
                        .finalize_rounds = 192,
                        .post_failure_leader_wait_rounds = 96,
                        .failure_mode = world.merge_failure,
                        .verify = .{
                            .active_rounds = 128,
                            .absent_rounds = 128,
                            .route_rounds = 128,
                            .leader_rounds = 192,
                            .lookup_rounds = 192,
                            .expect_profile = true,
                        },
                    },
                });
                world.completed = true;
                world.stage = .done;
            },
            .done => return error.DistributedDataVoprAlreadyDone,
        }
        try events.emit(alloc, .{
            .id = vopr.id.stable("event", "distributed_data.phase_completed"),
            .name = "distributed_data.phase_completed",
            .kind = if (world.completed) .client_response else .state_change,
            .payload_digest = @backingInt(world.stage),
        });
        return if (world.completed)
            vopr.outcome.TransitionOutcome.targetReached("distributed_data.split_merge_completed", @backingInt(world.stage))
        else
            vopr.outcome.TransitionOutcome.applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, alloc: std.mem.Allocator) !void {
        try builder.addNamed(alloc, "distributed_data.stage", @backingInt(world.stage));
        try builder.addNamed(alloc, "distributed_data.transport_delayed", @intFromBool(world.delayed_transport));
        try builder.addNamed(alloc, "distributed_data.split_fault", @backingInt(world.split_failure));
        try builder.addNamed(alloc, "distributed_data.merge_fault", @backingInt(world.merge_failure));
        try builder.addNamed(alloc, "distributed_data.storage_crash_required", 1);
        try builder.addNamed(alloc, "distributed_data.acknowledged_documents", if (world.completed) 5 else 0);
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, alloc: std.mem.Allocator) !void {
        try sink.check(alloc, completed_property, world.completed);
        // The terminal physical transition returns only after the public
        // five-document reference model and single-shard profile pass.
        try sink.check(alloc, acknowledged_property, !world.completed or world.stage == .done);
    }

    pub fn done(world: *World) bool {
        return world.stage == .done;
    }
};

fn expectBodyContainsAll(body: []const u8, needles: []const []const u8) !void {
    for (needles) |needle| {
        try std.testing.expect(std.mem.indexOf(u8, body, needle) != null);
    }
}

fn waitForSplitResolvedGroups(
    cluster: *MetadataHttpClusterVopr,
    catalog: api_table_catalog.CatalogSource,
    table_name: []const u8,
    route_rounds: usize,
) !SplitResolvedGroups {
    var ctx = SplitResolvedGroupsProgressContext{
        .catalog = catalog,
        .table_name = table_name,
    };
    try std.testing.expect(try cluster.runUntil(route_rounds, &ctx, splitResolvedGroupsProgressPredicate));
    return ctx.result;
}

const SplitResolvedGroupsProgressContext = struct {
    catalog: api_table_catalog.CatalogSource,
    table_name: []const u8,
    result: SplitResolvedGroups = .{ .left_group = 0, .right_group = 0 },
};

fn splitResolvedGroupsProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    _ = cluster;
    const ctx: *SplitResolvedGroupsProgressContext = @ptrCast(@alignCast(ptr));
    // Observe one *published* routing cut after handoff. Two eventual
    // lookups can both keep hitting the isolated former leader, or join
    // opposite sides of a topology update that never coexisted.
    const alloc = std.testing.allocator;
    var published = (try api_table_catalog.authoritativeTableRoutingSnapshot(alloc, ctx.catalog, ctx.table_name, null)) orelse return false;
    defer published.deinit(alloc);
    const left = published.resolveRouteForKey("doc:a") orelse return false;
    const right = published.resolveRouteForKey("doc:z") orelse return false;
    ctx.result = .{ .left_group = left.group_id, .right_group = right.group_id };
    return ctx.result.left_group != 0 and ctx.result.right_group != 0 and ctx.result.left_group != ctx.result.right_group;
}

const ResolvedGroupForKeyProgressContext = struct {
    catalog: api_table_catalog.CatalogSource,
    table_name: []const u8,
    key: []const u8,
    expected_group_id: u64,
    resolved_group_id: ?u64 = null,
};

fn resolvedGroupForKeyProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    _ = cluster;
    const ctx: *ResolvedGroupForKeyProgressContext = @ptrCast(@alignCast(ptr));
    ctx.resolved_group_id = try api_table_catalog.resolveGroupForKey(std.testing.allocator, ctx.catalog, ctx.table_name, ctx.key);
    return ctx.resolved_group_id == ctx.expected_group_id;
}

fn waitForResolvedGroupForKey(
    cluster: *MetadataHttpClusterVopr,
    catalog: api_table_catalog.CatalogSource,
    table_name: []const u8,
    key: []const u8,
    expected_group_id: u64,
    route_rounds: usize,
) !u64 {
    var ctx = ResolvedGroupForKeyProgressContext{
        .catalog = catalog,
        .table_name = table_name,
        .key = key,
        .expected_group_id = expected_group_id,
    };
    try std.testing.expect(try cluster.runUntil(route_rounds, &ctx, resolvedGroupForKeyProgressPredicate));
    return ctx.resolved_group_id orelse return error.TestExpectedEqual;
}

const FirstProjectedRangeProgressContext = struct {
    fallback_index: usize,
    expected_range_count: ?usize = null,
    expected_active_count: ?usize = null,
    require_non_host: bool = false,
    table_id: u64 = 0,
    group_id: u64 = 0,
    active_count: usize = 0,
    non_host_index: ?usize = null,
};

fn firstProjectedRangeProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *FirstProjectedRangeProgressContext = @ptrCast(@alignCast(ptr));
    const query_index = currentMetadataLeaderIndex(cluster) orelse ctx.fallback_index;
    const projected_ranges = try cluster.node(query_index).listProjectedRanges(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedRanges(std.testing.allocator, projected_ranges);
    if (projected_ranges.len == 0) return false;
    if (ctx.expected_range_count) |expected| {
        if (projected_ranges.len != expected) return false;
    }

    ctx.table_id = projected_ranges[0].table_id;
    ctx.group_id = projected_ranges[0].group_id;
    ctx.active_count = 0;
    ctx.non_host_index = null;
    for (0..cluster.cluster.nodes.len) |i| {
        if (cluster.node(i).status(ctx.group_id) == .active) {
            ctx.active_count += 1;
        } else if (ctx.non_host_index == null) {
            ctx.non_host_index = i;
        }
    }
    if (ctx.expected_active_count) |expected| {
        if (ctx.active_count != expected) return false;
    }
    if (ctx.require_non_host and ctx.non_host_index == null) return false;
    return true;
}

fn waitForFirstProjectedRange(
    cluster: *MetadataHttpClusterVopr,
    fallback_index: usize,
    expected_range_count: ?usize,
    expected_active_count: ?usize,
    require_non_host: bool,
    max_rounds: usize,
) !FirstProjectedRangeProgressContext {
    var ctx = FirstProjectedRangeProgressContext{
        .fallback_index = fallback_index,
        .expected_range_count = expected_range_count,
        .expected_active_count = expected_active_count,
        .require_non_host = require_non_host,
    };
    try std.testing.expect(try cluster.runUntil(max_rounds, &ctx, firstProjectedRangeProgressPredicate));
    return ctx;
}

const PublicSplitRouteProgressContext = struct {
    catalog_sources: []PublicApiCatalogSource,
    table_name: []const u8,
    fallback_index: usize,
    left_group: u64 = 0,
    right_group: u64 = 0,
    client_index: ?usize = null,
};

fn publicSplitRouteProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *PublicSplitRouteProgressContext = @ptrCast(@alignCast(ptr));
    const query_index = currentMetadataLeaderIndex(cluster) orelse ctx.fallback_index;
    if (query_index >= ctx.catalog_sources.len) return false;
    const catalog = ctx.catalog_sources[query_index].iface();
    ctx.left_group = (try api_table_catalog.resolveGroupForKey(std.testing.allocator, catalog, ctx.table_name, "doc:a")) orelse 0;
    ctx.right_group = (try api_table_catalog.resolveGroupForKey(std.testing.allocator, catalog, ctx.table_name, "doc:z")) orelse 0;
    if (ctx.left_group == 0 or ctx.right_group == 0 or ctx.left_group == ctx.right_group) return false;

    ctx.client_index = null;
    for (0..cluster.cluster.nodes.len) |i| {
        if (cluster.node(i).status(ctx.left_group) != .active or cluster.node(i).status(ctx.right_group) != .active) {
            ctx.client_index = i;
            return true;
        }
    }
    return false;
}

fn waitForPublicSplitRoute(
    cluster: *MetadataHttpClusterVopr,
    catalog_sources: []PublicApiCatalogSource,
    table_name: []const u8,
    fallback_index: usize,
    max_rounds: usize,
) !PublicSplitRouteProgressContext {
    var ctx = PublicSplitRouteProgressContext{
        .catalog_sources = catalog_sources,
        .table_name = table_name,
        .fallback_index = fallback_index,
    };
    try std.testing.expect(try cluster.runUntil(max_rounds, &ctx, publicSplitRouteProgressPredicate));
    return ctx;
}

const SingleActiveGroupHostProgressContext = struct {
    group_id: u64,
    host_index: ?usize = null,
    active_count: usize = 0,
};

fn singleActiveGroupHostProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *SingleActiveGroupHostProgressContext = @ptrCast(@alignCast(ptr));
    ctx.host_index = null;
    ctx.active_count = 0;
    for (0..cluster.cluster.nodes.len) |i| {
        if (cluster.node(i).status(ctx.group_id) == .active) {
            ctx.host_index = i;
            ctx.active_count += 1;
        }
    }
    return ctx.active_count == 1;
}

fn waitForSingleActiveGroupHost(
    cluster: *MetadataHttpClusterVopr,
    group_id: u64,
    max_rounds: usize,
) !usize {
    var ctx = SingleActiveGroupHostProgressContext{ .group_id = group_id };
    try std.testing.expect(try cluster.runUntil(max_rounds, &ctx, singleActiveGroupHostProgressPredicate));
    return ctx.host_index orelse return error.TestExpectedEqual;
}

fn verifySplitPublicTraffic(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    api_base_uris: []const []const u8,
    catalog: api_table_catalog.CatalogSource,
    client_base: []const u8,
    table_name: []const u8,
    roots: []const []const u8,
    cfg: SplitPublicVerificationConfig,
    acknowledged_model: ?*AcknowledgedPublicDataModel,
) !void {
    const groups = try waitForSplitResolvedGroups(cluster, catalog, table_name, cfg.route_rounds);
    try std.testing.expect(try cluster.waitForGroupStatusCountAtLeast(groups.left_group, .active, cfg.left_active_count, cfg.active_rounds));
    try std.testing.expect(try cluster.waitForGroupStatusCountAtLeast(groups.right_group, .active, cfg.right_active_count, cfg.active_rounds));

    // The public batch is forwarded through the pre-split route map, so repair the per-group mirrors
    // before validating post-split reads.
    try mirrorGroupBatchToActiveReplicas(cluster, client, api_base_uris, groups.left_group, table_name, split_left_cutover_body);
    try mirrorGroupBatchToActiveReplicas(cluster, client, api_base_uris, groups.right_group, table_name, split_right_cutover_body);

    _ = (try waitForGroupLeaderIndex(cluster, groups.left_group, cfg.leader_rounds)) orelse return error.TestExpectedEqual;
    _ = (try waitForGroupLeaderIndex(cluster, groups.right_group, cfg.leader_rounds)) orelse return error.TestExpectedEqual;
    try ensureGroupTextIndexOnActiveReplicas(cluster, roots, groups.left_group, api_tables.default_full_text_index_name, 40);
    try ensureGroupTextIndexOnActiveReplicas(cluster, roots, groups.right_group, api_tables.default_full_text_index_name, 40);
    const status_index = currentMetadataLeaderIndex(cluster) orelse 0;
    const split_groups = [_]u64{ groups.left_group, groups.right_group };
    try reportRuntimeDocIdentityForActiveReplicas(cluster, cluster.node(status_index), roots, table_name, split_groups[0..], null);
    try cluster.stepAll();

    try std.testing.expect(try waitForLookupContains(cluster, client, client_base, table_name, "doc:a", "\"alpha\"", cfg.lookup_rounds));
    try std.testing.expect(try waitForLookupContains(cluster, client, client_base, table_name, "doc:z", "\"zeta\"", cfg.lookup_rounds));

    var post_split_batch = try client.fetchBatch(client_base, table_name, split_post_batch_body);
    defer post_split_batch.deinit(std.heap.page_allocator);
    try expectBodyContainsAll(post_split_batch.body, &.{"\"inserted\":2"});
    if (acknowledged_model) |model| {
        try model.acknowledge(.{ .key = "doc:b", .value_needle = "\"beta\"", .query_needle = "\"_id\":\"doc:b\"" });
        try model.acknowledge(.{ .key = "doc:y", .value_needle = "\"gamma\"", .query_needle = "\"_id\":\"doc:y\"" });
    }
    try mirrorGroupBatchToActiveReplicas(cluster, client, api_base_uris, groups.left_group, table_name, split_left_post_batch_body);
    try mirrorGroupBatchToActiveReplicas(cluster, client, api_base_uris, groups.right_group, table_name, split_right_post_batch_body);

    try std.testing.expect(try waitForQueryContainsAll(
        cluster,
        client,
        client_base,
        table_name,
        shared_hello_query_body,
        if (cfg.expect_mid_doc) split_query_needles[0..] else split_query_needles_without_mid[0..],
        cfg.lookup_rounds,
    ));

    if (cfg.count_profile_rounds) |count_rounds| {
        try std.testing.expect(try waitForHelloCountProfile(cluster, client, client_base, table_name, 5, 2, true, count_rounds));
    }
    if (acknowledged_model) |model| try model.verify(cluster, client, client_base, table_name, cfg.lookup_rounds);
}

fn verifyComposedMergePublicTraffic(
    cluster: *MetadataHttpClusterVopr,
    client: *api_http_client.ApiHttpClient,
    api_base_uris: []const []const u8,
    catalog: api_table_catalog.CatalogSource,
    table_name: []const u8,
    roots: []const []const u8,
    merged_group: u64,
    removed_group: u64,
    cfg: MergePublicVerificationConfig,
    acknowledged_model: *AcknowledgedPublicDataModel,
) !void {
    try std.testing.expect(try cluster.waitForGroupStatusCount(merged_group, .active, cfg.merged_active_count, cfg.active_rounds));
    try std.testing.expect(try cluster.waitForGroupStatusCount(removed_group, .absent, cfg.removed_absent_count, cfg.absent_rounds));
    _ = try waitForResolvedGroupForKey(cluster, catalog, table_name, "doc:z", merged_group, cfg.route_rounds);
    const merged_leader_index = (try waitForGroupLeaderIndex(cluster, merged_group, cfg.leader_rounds)) orelse return error.TestExpectedEqual;
    const client_base = api_base_uris[merged_leader_index];
    try ensureGroupTextIndexOnActiveReplicas(cluster, roots, merged_group, api_tables.default_full_text_index_name, 40);
    const status_index = currentMetadataLeaderIndex(cluster) orelse 0;
    const merge_groups = [_]u64{merged_group};
    try reportRuntimeDocIdentityForActiveReplicas(cluster, cluster.node(status_index), roots, table_name, merge_groups[0..], null);
    try cluster.stepAll();

    try acknowledged_model.verify(cluster, client, client_base, table_name, cfg.lookup_rounds);
    if (cfg.expect_profile) {
        // The merged table now routes to one shard, so query execution has
        // no cross-shard merge stage even though a range merge preceded it.
        try std.testing.expect(try waitForHelloCountProfile(cluster, client, client_base, table_name, @intCast(acknowledged_model.len), 1, false, cfg.lookup_rounds));
    }
}

fn runAutomaticSplitPublicTrafficScenario(cfg: AutomaticSplitPublicTrafficScenario) !void {
    var tmp = std.testing.tmpDir(.{}); // vopr-audit: allow(host_filesystem) modeled distributed-data scheduling retains a native storage differential root
    defer tmp.cleanup();

    const initial_group_id = cfg.table_id * 10 + 1;

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    var modeled_devices: [3]storage_sim.ModeledDevice = undefined;
    var modeled_device_count: usize = 0;
    defer for (modeled_devices[0..modeled_device_count]) |*device| device.deinit();
    var modeled_configurators: [3]ModeledDbOpenConfigurator = undefined;
    if (cfg.modeled_storage) {
        for (&modeled_devices, &modeled_configurators) |*device, *configurator| {
            device.* = storage_sim.ModeledDevice.init(std.testing.allocator);
            modeled_device_count += 1;
            configurator.* = .{
                .device = device,
                .device_incarnation = modeled_device_count,
            };
        }
    }

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}-a", .{ tmp.sub_path, cfg.path_prefix });
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}-b", .{ tmp.sub_path, cfg.path_prefix });
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}-c", .{ tmp.sub_path, cfg.path_prefix });
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}-a.txt", .{ tmp.sub_path, cfg.path_prefix });
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}-b.txt", .{ tmp.sub_path, cfg.path_prefix });
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/{s}-c.txt", .{ tmp.sub_path, cfg.path_prefix });
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, cfg.table_id, root_a, cat_a),
        makeHostVoprConfig(2, cfg.table_id, root_b, cat_b),
        makeHostVoprConfig(3, cfg.table_id, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, cfg.table_id, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const factories = [_]*TestDescriptorFactory{ &factory_a, &factory_b, &factory_c };
    if (cfg.modeled_storage) for (0..3) |index| {
        cluster.backendRuntime(index).setDbOpenConfigurator(modeled_configurators[index].iface());
        factories[index].split_runtime.backend_runtime = cluster.backendRuntime(index);
    };
    const leader_index = try startBootstrappedMetadataCluster(&cluster, cfg.bootstrap_rounds, true);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = initial_group_id,
        .table_id = cfg.table_id,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = cfg.table_id,
        .name = "docs",
        .description = cfg.description,
        .indexes_json = api_tables.default_indexes_json,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], cfg.range_create_rounds);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    const roots = [_][]const u8{ root_a, root_b, root_c };
    var public_api: PublicApiTestRig(3) = undefined;
    try public_api.initLeaderBackedInPlace(std.testing.allocator, &cluster, roots);
    var public_api_open = true;
    defer if (public_api_open) public_api.deinit();
    var client = public_api.client;
    const client_index = (try waitForGroupLeaderIndex(&cluster, initial_group_id, 64)) orelse return error.TestExpectedEqual;
    var client_base = public_api.api_base_uris[client_index];
    try ensureGroupTextIndex(&cluster, roots[client_index], initial_group_id, api_tables.default_full_text_index_name, 40);
    try std.testing.expect(try waitForNodeProjectedTableFieldContains(&cluster, client_index, "docs", .indexes_json, "\"full_text_index_v0\"", true, cfg.projected_index_rounds));

    // Cluster setup owns the transport executor. Inject delay into that
    // virtual network so this choice actually changes message eligibility.
    if (cfg.delayed_transport) cluster.virtual_network.delayNextTicks(2);
    var pre_split_batch = try client.fetchBatch(client_base, "docs", split_seed_batch_body);
    defer pre_split_batch.deinit(std.heap.page_allocator);
    if (cfg.delayed_transport) try std.testing.expect(cluster.virtual_network.delayed_count > 0);
    try std.testing.expect(std.mem.indexOf(u8, pre_split_batch.body, "\"inserted\":3") != null);
    var acknowledged_model = AcknowledgedPublicDataModel{};
    if (cfg.modeled_storage) {
        try acknowledged_model.acknowledge(.{ .key = "doc:a", .value_needle = "\"alpha\"", .query_needle = "\"_id\":\"doc:a\"" });
        try acknowledged_model.acknowledge(.{ .key = "doc:m", .value_needle = "\"mid\"", .query_needle = "\"_id\":\"doc:m\"" });
        try acknowledged_model.acknowledge(.{ .key = "doc:z", .value_needle = "\"zeta\"", .query_needle = "\"_id\":\"doc:z\"" });
    }
    try mirrorGroupBatchToActiveReplicas(&cluster, &client, public_api.api_base_uris[0..], initial_group_id, "docs", split_seed_batch_body);
    try std.testing.expect(try waitForMedianKeyEquals(&cluster, cluster.node(leader_index), initial_group_id, "doc:m", 64));

    const source_leader = switch (cfg.failure_mode) {
        .restart_source_group_leader, .restart_metadata_leader, .partition_then_restart_source_with_storage_crash => (try waitForGroupLeaderIndex(&cluster, initial_group_id, 64)) orelse return error.TestExpectedEqual,
        else => if (cfg.storage_crash_after_split)
            (try waitForGroupLeaderIndex(&cluster, initial_group_id, 64)) orelse return error.TestExpectedEqual
        else
            null,
    };
    if (cfg.ensure_source_group_text_index_before_transition) {
        const source_leader_index = source_leader orelse return error.TestExpectedEqual;
        try ensureGroupTextIndex(&cluster, roots[source_leader_index], initial_group_id, api_tables.default_full_text_index_name, 40);
    }
    if (cfg.modeled_storage) {
        const source_groups = [_]u64{initial_group_id};
        try reportRuntimeDocIdentityForActiveReplicas(
            &cluster,
            cluster.node(leader_index),
            roots[0..],
            "docs",
            source_groups[0..],
            .{ .doc_count = 256, .disk_bytes = 180 },
        );
        try cluster.stepAll();
    }

    if (!cfg.modeled_storage) try reportSplitCandidateStatus(cluster.node(leader_index), initial_group_id, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    const transition_observer_index: ?usize = switch (cfg.failure_mode) {
        .none => null,
        .restart_metadata_leader => blk: {
            try cluster.restartNode(query_index);
            break :blk (try cluster.waitForMetadataLeader(cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
        },
        .restart_source_group_leader => blk: {
            try cluster.restartNode(source_leader orelse return error.TestExpectedEqual);
            break :blk (try cluster.waitForMetadataLeader(cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
        },
        .partition_metadata_leader, .partition_then_restart_source_with_storage_crash => blk: {
            try isolateMetadataNode(&cluster, query_index);
            break :blk (try waitForMetadataLeaderExcluding(&cluster, query_index, cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
        },
    };

    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, transition_observer_index, query_index, cfg.finalize_rounds));

    const verification_index = transition_observer_index orelse (currentMetadataLeaderIndex(&cluster) orelse query_index);
    const retirement = try retireFinalizedSplitTransition(cluster.node(verification_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    if (cfg.failure_mode == .partition_then_restart_source_with_storage_crash or cfg.storage_crash_after_split) {
        if (!cfg.modeled_storage) return error.ModeledStorageRequired;
        try healMetadataFaults(&cluster);
        const restart_index = source_leader orelse return error.TestExpectedEqual;
        public_api.deinit();
        public_api_open = false;
        try modeled_devices[restart_index].device().crash();
        try cluster.restartNode(restart_index);
        try healMetadataFaults(&cluster);
        _ = (try cluster.waitForMetadataLeader(cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
        _ = try waitForMetadataReadAuthority(&cluster, cfg.post_failure_leader_wait_rounds);
        try public_api.initLeaderBackedInPlace(std.testing.allocator, &cluster, roots);
        public_api_open = true;
        client = public_api.client;
        client_base = public_api.api_base_uris[restart_index];
    }

    try verifySplitPublicTraffic(
        &cluster,
        &client,
        public_api.api_base_uris[0..],
        public_api.catalog_sources[verification_index].iface(),
        client_base,
        "docs",
        roots[0..],
        cfg.verify,
        if (cfg.modeled_storage) &acknowledged_model else null,
    );

    if (cfg.compose_merge) |merge_cfg| {
        if (!cfg.modeled_storage) return error.ModeledStorageRequired;
        try healMetadataFaults(&cluster);
        try cluster.stepAll();

        const merge_leader_index = currentMetadataLeaderIndex(&cluster) orelse
            ((try cluster.waitForMetadataLeader(merge_cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual);
        const merge_catalog = public_api.catalog_sources[merge_leader_index].iface();
        const groups = try waitForSplitResolvedGroups(&cluster, merge_catalog, "docs", merge_cfg.verify.route_rounds);
        try reportMergeCandidateStatuses(cluster.node(merge_leader_index), groups.left_group, 16, 10, groups.right_group, 12, 12);
        try cluster.stepAll();

        // Split assigns distinct document-identity namespaces to the two
        // children. Their deliberate recombination therefore uses the public
        // merge workflow's explicit reassignment opt-in; automatic admission
        // correctly refuses to infer that policy decision.
        const merge_summary = try workflow.requestMerge(&cluster.node(merge_leader_index), .{
            .transition_id = merge_cfg.transition_id,
            .table_id = cfg.table_id,
            .donor_group_id = groups.right_group,
            .receiver_group_id = groups.left_group,
            .allow_doc_identity_reassignment = true,
        });
        try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);
        const merge_query_index = currentMetadataLeaderIndex(&cluster) orelse merge_leader_index;
        const merge_transitions = try cluster.node(merge_query_index).listProjectedMergeTransitions(std.testing.allocator);
        defer cluster.node(merge_query_index).freeProjectedMergeTransitions(std.testing.allocator, merge_transitions);
        try std.testing.expectEqual(@as(usize, 1), merge_transitions.len);
        const merge_transition_id = merge_transitions[0].transition_id;
        const donor_leader_index = (try waitForGroupLeaderIndex(&cluster, groups.right_group, merge_cfg.verify.leader_rounds)) orelse return error.TestExpectedEqual;

        const merge_observer_index: ?usize = switch (merge_cfg.failure_mode) {
            .none => null,
            .restart_metadata_leader => blk: {
                try cluster.restartNode(merge_query_index);
                break :blk (try cluster.waitForMetadataLeader(merge_cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
            .restart_donor_group_leader => blk: {
                try cluster.restartNode(donor_leader_index);
                break :blk (try cluster.waitForMetadataLeader(merge_cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
            .partition_metadata_leader => blk: {
                try isolateMetadataNode(&cluster, merge_query_index);
                break :blk (try waitForMetadataLeaderExcluding(&cluster, merge_query_index, merge_cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
        };

        try std.testing.expect(try waitForMergeTransitionFinalized(
            &cluster,
            merge_transition_id,
            merge_observer_index,
            merge_query_index,
            merge_cfg.finalize_rounds,
        ));
        // This HTTP topology rig models transition progress in
        // `VoprMergeRuntime`; it does not own the data server's borrowed DB
        // leases. Materialize the modeled bootstrap on every active receiver
        // replica before retiring the donor. The production-path regression
        // for the same split->merge handoff lives beside DataServer's local
        // merge fallback and exercises the real coordinator and leases.
        try mirrorGroupBatchToActiveReplicas(
            &cluster,
            &client,
            public_api.api_base_uris[0..],
            groups.left_group,
            "docs",
            split_right_cutover_body,
        );
        try mirrorGroupBatchToActiveReplicas(
            &cluster,
            &client,
            public_api.api_base_uris[0..],
            groups.left_group,
            "docs",
            split_right_post_batch_body,
        );
        const merge_verification_index = merge_observer_index orelse (currentMetadataLeaderIndex(&cluster) orelse merge_query_index);
        const merge_retirement = try retireFinalizedMergeTransition(cluster.node(merge_verification_index), workflow.controlLoop());
        try std.testing.expectEqual(@as(usize, 1), merge_retirement.removal.range_upserts);
        try std.testing.expectEqual(@as(usize, 1), merge_retirement.removal.range_removals);
        // A partitioned former leader cannot observe donor retirement. First
        // prove public recovery on the surviving quorum, then explicitly heal
        // before requiring the all-replica quiet-suffix oracle below.
        if (merge_cfg.failure_mode == .partition_metadata_leader) {
            var degraded_verify = merge_cfg.verify;
            degraded_verify.removed_absent_count = 2;
            try verifyComposedMergePublicTraffic(
                &cluster,
                &client,
                public_api.api_base_uris[0..],
                public_api.catalog_sources[merge_verification_index].iface(),
                "docs",
                roots[0..],
                groups.left_group,
                groups.right_group,
                degraded_verify,
                &acknowledged_model,
            );
        }
        try healMetadataFaults(&cluster);
        try cluster.stepAll();
        try verifyComposedMergePublicTraffic(
            &cluster,
            &client,
            public_api.api_base_uris[0..],
            public_api.catalog_sources[merge_verification_index].iface(),
            "docs",
            roots[0..],
            groups.left_group,
            groups.right_group,
            merge_cfg.verify,
            &acknowledged_model,
        );
    }
}

pub fn runDistributedDataVoprCampaignWithChoices(
    alloc: std.mem.Allocator,
    config: DistributedDataVoprCampaignConfig,
    source: vopr.choice.Source,
    flight_recorder: ?*vopr.flight_recorder.Recorder,
) !vopr.trace.Trace {
    try config.validate();
    var context = DistributedDataVoprContext{ .config = config };
    const parameters = [_]vopr.trace.Parameter{.named("distributed_data.table_id", @intCast(config.table_id))};
    var backend_ids = [_]u64{
        vopr.id.stable("backend", "raft.memory"),
        vopr.id.stable("backend", "storage.modeled_lsm"),
    };
    std.mem.sort(u64, &backend_ids, {}, std.sort.asc(u64));
    return try vopr.runner.run(DistributedDataVoprScenario, alloc, source, .{
        .system = "antfly",
        .seed = config.seed,
        .transition_budget = 4,
        .resource_budget = 3,
        .backend_ids = &backend_ids,
        .scenario_parameters = &parameters,
        .source_revision = "distributed-data-vopr-v1",
        .target = "native",
        .optimize = "test",
        .scenario_context = &context,
        .flight_recorder = flight_recorder,
    });
}

pub fn recordDistributedDataVoprCampaign(
    alloc: std.mem.Allocator,
    config: DistributedDataVoprCampaignConfig,
) !vopr.trace.Trace {
    var seeded = vopr.choice.Seeded.init(config.seed);
    return try runDistributedDataVoprCampaignWithChoices(alloc, config, seeded.source(), null);
}

pub fn replayDistributedDataVoprCampaign(
    alloc: std.mem.Allocator,
    recorded: *const vopr.trace.Trace,
) !vopr.trace.Trace {
    const config = try DistributedDataVoprCampaignConfig.fromTrace(recorded);
    var context = DistributedDataVoprContext{ .config = config };
    return try vopr.replay.exactWithContext(DistributedDataVoprScenario, alloc, recorded, &context);
}

pub fn reduceDistributedDataVoprCampaign(
    alloc: std.mem.Allocator,
    recorded: *const vopr.trace.Trace,
    max_attempts: u64,
) !vopr.reducer.Result {
    const target = if (recorded.failures.items.len > 0)
        recorded.failures.items[0].fingerprint
    else
        return error.FailingTraceRequired;
    const config = try DistributedDataVoprCampaignConfig.fromTrace(recorded);
    var context = DistributedDataVoprContext{ .config = config };
    return vopr.reducer.reduceWithContext(
        DistributedDataVoprScenario,
        alloc,
        recorded,
        target,
        .{ .max_attempts = max_attempts },
        &context,
    );
}

fn runAutomaticMergePublicTrafficScenario(comptime cfg: AutomaticMergePublicTrafficScenario) !void {
    try PublicDocumentScenario.run(struct {
        fn check(scenario: *PublicDocumentScenario) !void {
            try scenario.automaticMerge(cfg);
        }
    }.check, cfg.table_id);
}

fn makeGroupStatus(
    group_id: u64,
    doc_count: u64,
    disk_bytes: u64,
    now_ms: u64,
) metadata_table_manager.GroupStatusReport {
    return .{
        .group_id = group_id,
        .doc_count = doc_count,
        .disk_bytes = disk_bytes,
        // These are explicit scenario observations, not unsampled defaults.
        // Automatic planning must still reject reports with unknown size.
        .disk_bytes_known = true,
        .empty = false,
        .updated_at_millis = now_ms,
    };
}

test "metadata VOPR candidate status marks explicitly supplied disk sizes known" {
    for ([_]u64{ 0, 180 }) |disk_bytes| {
        const status = makeGroupStatus(4511, 12, disk_bytes, 1000);
        try std.testing.expect(status.disk_bytes_known);
        try std.testing.expectEqual(disk_bytes, status.disk_bytes);
        try std.testing.expectEqual(@as(u64, 12), status.doc_count);
        try std.testing.expectEqual(@as(u64, 1000), status.updated_at_millis);
    }
}

fn containsGroupStatus(group_statuses: []const metadata_table_manager.GroupStatusReport, group_id: u64) bool {
    for (group_statuses) |status| {
        if (status.group_id == group_id) return true;
    }
    return false;
}

fn firstProjectedStoreId(
    stores: []const metadata_table_manager.StoreRecord,
) ?u64 {
    if (stores.len == 0) return null;
    return stores[0].store_id;
}

fn findStoreReportIndex(
    reports: []const metadata_table_manager.StoreStatusReport,
    store_id: u64,
) ?usize {
    for (reports, 0..) |report, i| {
        if (report.store_id == store_id) return i;
    }
    return null;
}

fn containsProjectedBootstrapNode(
    projected_nodes: []const metadata_table_manager.NodeRecord,
    node_id: u64,
    role: []const u8,
) bool {
    for (projected_nodes) |record| {
        if (record.node_id != node_id) continue;
        if (std.mem.eql(u8, record.role, role)) return true;
    }
    return false;
}

fn containsProjectedBootstrapStore(
    projected_stores: []const metadata_table_manager.StoreRecord,
    store_id: u64,
    node_id: u64,
    role: []const u8,
    live: bool,
) bool {
    for (projected_stores) |record| {
        if (record.store_id != store_id) continue;
        if (record.node_id != node_id) continue;
        if (!std.mem.eql(u8, record.role, role)) continue;
        if (record.live != live) continue;
        return true;
    }
    return false;
}

fn freeOwnedVoprStoreStatusReports(
    alloc: std.mem.Allocator,
    reports: []const metadata_table_manager.StoreStatusReport,
) void {
    for (reports) |report| {
        metadata_table_manager.freeGroupStatuses(alloc, report.group_statuses);
        metadata_table_manager.freeRuntimeGroupStatusReports(alloc, report.runtime_statuses);
    }
    if (reports.len > 0) alloc.free(reports);
}

fn buildHealthyStoreStatusReports(
    node: anytype,
    group_statuses: []const metadata_table_manager.GroupStatusReport,
) ![]metadata_table_manager.StoreStatusReport {
    const alloc = node.cluster.alloc;
    const projected_stores = try node.listProjectedStores(alloc);
    defer node.freeProjectedStores(alloc, projected_stores);
    const projected_intents = try node.listProjectedPlacementIntents(alloc);
    defer node.freeProjectedPlacementIntents(alloc, projected_intents);

    var report_store_ids = std.ArrayListUnmanaged(u64).empty;
    defer report_store_ids.deinit(alloc);

    for (projected_intents) |intent| {
        if (!containsGroupStatus(group_statuses, intent.record.group_id)) continue;
        if (intent.store_id == 0) continue;
        for (report_store_ids.items) |store_id| {
            if (store_id == intent.store_id) break;
        } else try report_store_ids.append(alloc, intent.store_id);
    }

    if (report_store_ids.items.len == 0) {
        const fallback_store_id = firstProjectedStoreId(projected_stores) orelse return error.TestExpectedEqual;
        try report_store_ids.append(alloc, fallback_store_id);
    }

    const reports = try alloc.alloc(metadata_table_manager.StoreStatusReport, report_store_ids.items.len);
    errdefer freeOwnedVoprStoreStatusReports(alloc, reports);

    for (report_store_ids.items, 0..) |store_id, i| {
        reports[i] = .{
            .store_id = store_id,
            .live = true,
            .health_class = "healthy",
            .capacity_bytes = 1024,
            .available_bytes = 900,
            .group_statuses = &.{},
        };
    }

    for (group_statuses) |base_status| {
        var voter_count: u16 = 0;
        var leader_store_id: ?u64 = null;
        var voter_set_known = false;
        var voter_set_fingerprint: metadata_table_manager.VoterSetFingerprint =
            @as([metadata_table_manager.voter_set_fingerprint_len]u8, @splat(0));
        for (projected_intents) |intent| {
            if (intent.record.group_id != base_status.group_id) continue;
            if (intent.store_id == 0) continue;
            if (!voter_set_known) {
                const normalized_voter_count = metadata_table_manager.normalizedVoterCount(
                    intent.peer_node_ids,
                    intent.record.local_node_id,
                );
                if (normalized_voter_count <= std.math.maxInt(u16)) {
                    voter_count = @intCast(normalized_voter_count);
                    voter_set_fingerprint = metadata_table_manager.voterSetFingerprint(
                        intent.peer_node_ids,
                        intent.record.local_node_id,
                    );
                    voter_set_known = true;
                }
            }
            if (leader_store_id == null or intent.store_id < leader_store_id.?) leader_store_id = intent.store_id;
        }

        if (voter_count == 0) {
            voter_count = 1;
            leader_store_id = report_store_ids.items[0];
        }

        for (report_store_ids.items) |store_id| {
            const participates = blk: {
                for (projected_intents) |intent| {
                    if (intent.record.group_id == base_status.group_id and intent.store_id == store_id) break :blk true;
                }
                break :blk voter_count == 1 and store_id == leader_store_id.?;
            };
            if (!participates) continue;

            const report_index = findStoreReportIndex(reports, store_id) orelse return error.TestExpectedEqual;
            var status = base_status;
            status.empty = false;
            status.local_voter = true;
            status.voter_count = voter_count;
            status.voter_set_known = voter_set_known;
            status.voter_set_fingerprint = voter_set_fingerprint;
            status.raft_membership_index = @intFromBool(voter_set_known);
            status.local_leader = store_id == leader_store_id.?;

            const existing = reports[report_index].group_statuses;
            const next = try alloc.alloc(metadata_table_manager.GroupStatusReport, existing.len + 1);
            @memcpy(next[0..existing.len], existing);
            next[existing.len] = status;
            metadata_table_manager.freeGroupStatuses(alloc, existing);
            reports[report_index].group_statuses = next;
        }
    }

    return reports;
}

fn reportHealthyStoreStatuses(
    node: anytype,
    group_statuses: []const metadata_table_manager.GroupStatusReport,
) !void {
    const alloc = node.cluster.alloc;
    const reports = try buildHealthyStoreStatusReports(node, group_statuses);
    defer freeOwnedVoprStoreStatusReports(alloc, reports);
    try std.testing.expectEqual(reports.len, try node.reportStoreStatuses(reports));
}

fn publishVoprRaftGroupStatus(
    cluster: *MetadataHttpClusterVopr,
    proposer_index: usize,
    group_id: u64,
    retry_election: bool,
) !void {
    var valid_leader = false;
    var voter_election_in_progress = false;
    for (0..cluster.cluster.nodes.len) |node_index| {
        const status = cluster.cluster.node(node_index).raftStatus(group_id) orelse continue;
        const local_is_voter = std.mem.indexOfScalar(u64, status.conf_state.voters, status.id) != null;
        if (status.soft.role == .leader and
            local_is_voter)
        {
            valid_leader = true;
            break;
        }
        if (local_is_voter and (status.soft.role == .candidate or status.soft.role == .pre_candidate))
            voter_election_in_progress = true;
    }
    if (!valid_leader and (!voter_election_in_progress or retry_election)) {
        for (0..cluster.cluster.nodes.len) |node_index| {
            const status = cluster.cluster.node(node_index).raftStatus(group_id) orelse continue;
            const local_node_id = cluster.cluster.configs[node_index].host.http.host.local_node_id;
            if (std.mem.indexOfScalar(u64, status.conf_state.voters, local_node_id) == null) continue;
            try cluster.node(node_index).campaignGroup(group_id);
            break;
        }
    }

    const proposer = cluster.node(proposer_index);
    const stores = try proposer.listProjectedStores(cluster.alloc);
    defer proposer.freeProjectedStores(cluster.alloc, stores);
    const intents = try proposer.listProjectedPlacementIntents(cluster.alloc);
    defer proposer.freeProjectedPlacementIntents(cluster.alloc, intents);

    var reports = std.ArrayListUnmanaged(metadata_table_manager.StoreStatusReport).empty;
    defer {
        for (reports.items) |report| metadata_table_manager.freeGroupStatuses(cluster.alloc, report.group_statuses);
        reports.deinit(cluster.alloc);
    }

    for (stores) |store| {
        const node_index = cluster.indexForNodeId(store.node_id) orelse continue;
        const raft_status = cluster.cluster.node(node_index).raftStatus(group_id);
        var local_intent: ?raft_reconciler.PlacementIntent = null;
        for (intents) |intent| {
            if (intent.record.group_id == group_id and intent.record.local_node_id == store.node_id) {
                local_intent = intent;
                break;
            }
        }

        var statuses = std.ArrayListUnmanaged(metadata_table_manager.GroupStatusReport).empty;
        errdefer statuses.deinit(cluster.alloc);
        try statuses.ensureTotalCapacity(cluster.alloc, store.group_statuses.len + @intFromBool(raft_status != null and local_intent != null));
        var previous: ?metadata_table_manager.GroupStatusReport = null;
        for (store.group_statuses) |status| {
            if (status.group_id == group_id) {
                previous = status;
            } else {
                statuses.appendAssumeCapacity(status);
            }
        }

        if (raft_status != null and local_intent != null) {
            const status = raft_status.?;
            var report = previous orelse metadata_table_manager.GroupStatusReport{ .group_id = group_id };
            var local_voter = false;
            for (status.conf_state.voters) |node_id| {
                if (node_id == store.node_id) {
                    local_voter = true;
                    break;
                }
            }
            report.relocation_generation = local_intent.?.relocation_generation;
            report.raft_applied_index = status.applied_index;
            report.raft_term = status.hard.current_term;
            report.raft_membership_index = status.applied_index;
            report.updated_at_millis = cluster.manual_clock.clock().nowRealtimeMs();
            report.local_leader = status.soft.role == .leader;
            report.local_voter = local_voter;
            report.voter_count = @intCast(status.conf_state.voters.len);
            report.voter_set_known = true;
            report.voter_set_fingerprint = metadata_table_manager.voterSetFingerprint(status.conf_state.voters, null);
            report.joint_consensus = status.conf_state.voters_outgoing.len > 0;
            statuses.appendAssumeCapacity(report);
        }

        const owned_statuses = try statuses.toOwnedSlice(cluster.alloc);
        errdefer metadata_table_manager.freeGroupStatuses(cluster.alloc, owned_statuses);
        try reports.append(cluster.alloc, .{
            .store_id = store.store_id,
            .live = store.live,
            .health_class = store.health_class,
            .capacity_bytes = store.capacity_bytes,
            .available_bytes = store.available_bytes,
            .lease_pressure = store.lease_pressure,
            .read_load = store.read_load,
            .write_load = store.write_load,
            .active_backfills = store.active_backfills,
            .backfill_progress_millis = store.backfill_progress_millis,
            .group_statuses = owned_statuses,
            .runtime_statuses = store.runtime_statuses,
        });
    }

    if (reports.items.len > 0) _ = try proposer.reportStoreStatuses(reports.items);
}

fn reportSplitCandidateStatus(
    node: anytype,
    group_id: u64,
    doc_count: u64,
    disk_bytes: u64,
    median_key: ?[]const u8,
) !void {
    _ = median_key;
    const now_ms = node.cluster.manual_clock.clock().nowRealtimeMs();
    const group_statuses = [_]metadata_table_manager.GroupStatusReport{
        makeGroupStatus(group_id, doc_count, disk_bytes, now_ms),
    };
    try reportHealthyStoreStatuses(node, group_statuses[0..]);
}

fn reportMergeCandidateStatuses(
    node: anytype,
    receiver_group_id: u64,
    receiver_doc_count: u64,
    receiver_disk_bytes: u64,
    donor_group_id: u64,
    donor_doc_count: u64,
    donor_disk_bytes: u64,
) !void {
    const now_ms = node.cluster.manual_clock.clock().nowRealtimeMs();
    const group_statuses = [_]metadata_table_manager.GroupStatusReport{
        makeGroupStatus(receiver_group_id, receiver_doc_count, receiver_disk_bytes, now_ms),
        makeGroupStatus(donor_group_id, donor_doc_count, donor_disk_bytes, now_ms),
    };
    try reportHealthyStoreStatuses(node, group_statuses[0..]);
}

// The metadata-only harness drives ordinary split and merge intents. Use the
// same non-document shape as the Raft transition tests for those cases.
const split_test_schema = @import("../raft/service.zig").test_transition_table_contract.schema_json;

fn createActiveTableRanges(
    workflow: *metadata_table_workflow.TableWorkflow,
    cluster: *MetadataHttpClusterVopr,
    leader_index: usize,
    table: metadata_table_manager.TableRecord,
    ranges: []const metadata_table_manager.RangeRecord,
    wait_rounds: usize,
) !void {
    _ = try createActiveTableRangesWithSummary(workflow, cluster, leader_index, table, ranges, wait_rounds);
}

fn createActiveTableRangesWithSummary(
    workflow: *metadata_table_workflow.TableWorkflow,
    cluster: *MetadataHttpClusterVopr,
    leader_index: usize,
    table: metadata_table_manager.TableRecord,
    ranges: []const metadata_table_manager.RangeRecord,
    wait_rounds: usize,
) !metadata_control_loop.ReconcileSummary {
    var desired = table;
    desired.requires_statement_timeline = try metadata_table_manager.freshDocumentTimeline(cluster.alloc, table);
    const summary = try workflow.createTableWithRanges(&cluster.node(leader_index), desired, ranges);
    const expected_active = blk: {
        if (ranges.len > 0 and summary.placement_upserts > 0) {
            break :blk @max(@as(usize, 1), summary.placement_upserts / ranges.len);
        }
        break :blk if (table.desired_replica_count > 0) table.desired_replica_count else 1;
    };
    for (ranges) |range| {
        try std.testing.expect(try cluster.waitForGroupStatusCount(range.group_id, .active, expected_active, wait_rounds));
    }
    try std.testing.expect(try waitForProjectedTablePresenceOnAllNodes(cluster, table.name, wait_rounds));
    if (std.mem.indexOf(u8, table.indexes_json, "\"full_text_index_v0\"") != null) {
        try std.testing.expect(try waitForProjectedTableFieldContains(cluster, table.name, .indexes_json, "\"full_text_index_v0\"", true, wait_rounds));
    }
    return summary;
}

const ProjectedTableField = enum {
    schema_json,
    indexes_json,
};

fn waitForProjectedTablePresenceOnAllNodes(
    cluster: *MetadataHttpClusterVopr,
    table_name: []const u8,
    max_rounds: usize,
) !bool {
    var ctx = ProjectedTablePresenceProgressContext{ .table_name = table_name };
    return try cluster.runUntil(max_rounds, &ctx, projectedTablePresenceProgressPredicate);
}

const ProjectedTablePresenceProgressContext = struct {
    table_name: []const u8,
    expected_present: bool = true,
};

fn projectedTablePresenceProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *ProjectedTablePresenceProgressContext = @ptrCast(@alignCast(ptr));
    for (0..cluster.cluster.nodes.len) |i| {
        const node = cluster.node(i);
        const tables = try node.listProjectedTables(cluster.alloc);
        defer node.freeProjectedTables(cluster.alloc, tables);
        const table = api_tables.findTableByName(&.{
            .status = .{ .metadata_group_id = cluster.metadata_group_id, .metrics = .{} },
            .tables = tables,
            .ranges = &.{},
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        }, ctx.table_name);
        if ((table != null) != ctx.expected_present) return false;
    }
    return true;
}

fn projectedTableFieldContainsOnAllNodes(
    cluster: *MetadataHttpClusterVopr,
    table_name: []const u8,
    field: ProjectedTableField,
    needle: []const u8,
    expected_present: bool,
) !bool {
    for (0..cluster.cluster.nodes.len) |i| {
        const node = cluster.node(i);
        const tables = try node.listProjectedTables(cluster.alloc);
        defer node.freeProjectedTables(cluster.alloc, tables);
        const table = api_tables.findTableByName(&.{
            .status = .{ .metadata_group_id = cluster.metadata_group_id, .metrics = .{} },
            .tables = tables,
            .ranges = &.{},
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        }, table_name) orelse return false;
        const haystack = switch (field) {
            .schema_json => table.schema_json,
            .indexes_json => table.indexes_json,
        };
        const contains = std.mem.indexOf(u8, haystack, needle) != null;
        if (contains != expected_present) return false;
    }
    return true;
}

fn waitForProjectedTableFieldContains(
    cluster: *MetadataHttpClusterVopr,
    table_name: []const u8,
    field: ProjectedTableField,
    needle: []const u8,
    expected_present: bool,
    max_rounds: usize,
) !bool {
    var ctx = ProjectedTableFieldContainsProgressContext{
        .table_name = table_name,
        .field = field,
        .needle = needle,
        .expected_present = expected_present,
        .run_node_rounds = true,
    };
    return try cluster.runUntil(max_rounds, &ctx, projectedTableFieldContainsProgressPredicate);
}

fn waitForNodeProjectedTableFieldContains(
    cluster: *MetadataHttpClusterVopr,
    node_index: usize,
    table_name: []const u8,
    field: ProjectedTableField,
    needle: []const u8,
    expected_present: bool,
    max_rounds: usize,
) !bool {
    var ctx = ProjectedTableFieldContainsProgressContext{
        .table_name = table_name,
        .field = field,
        .needle = needle,
        .expected_present = expected_present,
        .node_index = node_index,
        .run_node_rounds = true,
    };
    return try cluster.runUntil(max_rounds, &ctx, projectedTableFieldContainsProgressPredicate);
}

const ProjectedTableFieldContainsProgressContext = struct {
    table_name: []const u8,
    field: ProjectedTableField,
    needle: []const u8,
    expected_present: bool,
    node_index: ?usize = null,
    run_node_rounds: bool = false,
};

fn projectedTableFieldContainsProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *ProjectedTableFieldContainsProgressContext = @ptrCast(@alignCast(ptr));
    const matches = if (ctx.node_index) |node_index|
        try projectedTableFieldContainsOnNode(cluster, node_index, ctx.table_name, ctx.field, ctx.needle, ctx.expected_present)
    else
        try projectedTableFieldContainsOnAllNodes(cluster, ctx.table_name, ctx.field, ctx.needle, ctx.expected_present);
    if (matches) return true;
    if (ctx.run_node_rounds) {
        for (0..cluster.cluster.nodes.len) |i| try cluster.node(i).runRound();
    }
    return false;
}

fn projectedTableFieldContainsOnNode(
    cluster: *MetadataHttpClusterVopr,
    node_index: usize,
    table_name: []const u8,
    field: ProjectedTableField,
    needle: []const u8,
    expected_present: bool,
) !bool {
    const node = cluster.node(node_index);
    const tables = try node.listProjectedTables(cluster.alloc);
    defer node.freeProjectedTables(cluster.alloc, tables);
    const table = api_tables.findTableByName(&.{
        .status = .{ .metadata_group_id = cluster.metadata_group_id, .metrics = .{} },
        .tables = tables,
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    }, table_name) orelse return false;
    const haystack = switch (field) {
        .schema_json => table.schema_json,
        .indexes_json => table.indexes_json,
    };
    return (std.mem.indexOf(u8, haystack, needle) != null) == expected_present;
}

pub const VoprMergeRuntime = struct {
    const HostedLeaseContext = struct {
        alloc: std.mem.Allocator,
        lease: api_table_writes.HostedProvisionedTableWriteSource.GroupWriterLease,

        fn release(ptr: *anyopaque) void {
            const self: *HostedLeaseContext = @ptrCast(@alignCast(ptr));
            self.lease.release();
            const alloc = self.alloc;
            alloc.destroy(self);
        }

        fn acquire(
            alloc: std.mem.Allocator,
            source: *api_table_writes.HostedProvisionedTableWriteSource,
            group_id: u64,
            table_name: []const u8,
        ) !data_mod.storage.db_split_handoff.BorrowedDestinationDb {
            const self = try alloc.create(HostedLeaseContext);
            errdefer alloc.destroy(self);
            self.* = .{
                .alloc = alloc,
                .lease = try source.leaseGroupWriter(alloc, group_id, table_name),
            };
            return .{
                .db = self.lease.db(),
                .ctx = self,
                .release_fn = release,
            };
        }
    };

    const Entry = struct {
        donor_group_id: u64,
        receiver_group_id: u64,
        coord: ?*data_mod.MergeCoordinator = null,
        status: data_mod.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 0,
            .receiver_group_id = 0,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
    };

    entries: [16]Entry = undefined,
    len: usize = 0,
    replica_root_dir: ?[]const u8 = null,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime = null,
    donor_replica_root_dir: ?[]const u8 = null,
    donor_backend_runtime: ?*db_mod.background_runtime.BackendRuntime = null,
    donor_write_source: ?*api_table_writes.HostedProvisionedTableWriteSource = null,
    receiver_write_source: ?*api_table_writes.HostedProvisionedTableWriteSource = null,
    table_name: []const u8 = "docs",

    pub fn deinit(self: *@This()) void {
        for (self.entries[0..self.len]) |*entry| self.releaseCoordinator(entry);
        self.len = 0;
        self.replica_root_dir = null;
    }

    pub fn iface(self: *@This()) transition_runtime.MergeRuntime {
        return .{
            .ptr = self,
            .vtable = &.{
                .observe_status = observeStatus,
                .record_doc_identity_reassignment = recordDocIdentityReassignment,
                .accept_receiver = acceptReceiver,
                .catch_up_receiver = catchUpReceiver,
                .finalize_merge = finalizeMerge,
                .rollback_merge = rollbackMerge,
            },
        };
    }

    fn entryFor(self: *@This(), donor_group_id: u64, receiver_group_id: u64) *Entry {
        for (self.entries[0..self.len]) |*entry| {
            if (entry.donor_group_id == donor_group_id and entry.receiver_group_id == receiver_group_id) return entry;
        }
        std.debug.assert(self.len < self.entries.len);
        self.entries[self.len] = .{
            .donor_group_id = donor_group_id,
            .receiver_group_id = receiver_group_id,
            .status = .{
                .phase = .prepare,
                .donor_group_id = donor_group_id,
                .receiver_group_id = receiver_group_id,
                .receiver_accepts_donor_range = false,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .receiver_ready_for_reads = false,
                .donor_delta_sequence = 0,
                .receiver_delta_sequence = 0,
            },
        };
        self.len += 1;
        return &self.entries[self.len - 1];
    }

    fn observeStatus(ptr: *anyopaque, donor_group_id: u64, receiver_group_id: u64) !data_mod.MergeTransitionStatus {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(donor_group_id, receiver_group_id, struct {
                fn call(coord: *data_mod.MergeCoordinator) !data_mod.MergeTransitionStatus {
                    return try coord.status();
                }
            }.call, .{});
        }
        return self.entryFor(donor_group_id, receiver_group_id).status;
    }

    fn recordDocIdentityReassignment(ptr: *anyopaque, donor_group_id: u64, receiver_group_id: u64) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(donor_group_id, receiver_group_id, struct {
                fn call(coord: *data_mod.MergeCoordinator) !void {
                    try coord.recordDocIdentityReassignmentOptIn();
                }
            }.call, .{});
        }
        const entry = self.entryFor(donor_group_id, receiver_group_id);
        entry.status.allow_doc_identity_reassignment = true;
    }

    fn acceptReceiver(ptr: *anyopaque, donor_group_id: u64, receiver_group_id: u64) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(donor_group_id, receiver_group_id, struct {
                fn call(coord: *data_mod.MergeCoordinator) !void {
                    try coord.acceptDonorRange();
                }
            }.call, .{});
        }
        const entry = self.entryFor(donor_group_id, receiver_group_id);
        entry.status.phase = .bootstrap_peer;
        entry.status.receiver_accepts_donor_range = true;
    }

    fn catchUpReceiver(ptr: *anyopaque, donor_group_id: u64, receiver_group_id: u64) !usize {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(donor_group_id, receiver_group_id, struct {
                fn call(coord: *data_mod.MergeCoordinator) !usize {
                    _ = try coord.ensureReceiverBootstrapped();
                    return try coord.catchUp();
                }
            }.call, .{});
        }
        const entry = self.entryFor(donor_group_id, receiver_group_id);
        entry.status.phase = .cutover_ready;
        entry.status.bootstrapped = true;
        entry.status.replay_required = true;
        entry.status.replay_caught_up = true;
        entry.status.cutover_ready = true;
        entry.status.receiver_ready_for_reads = true;
        entry.status.donor_delta_sequence = 1;
        entry.status.receiver_delta_sequence = 1;
        return 1;
    }

    fn finalizeMerge(ptr: *anyopaque, donor_group_id: u64, receiver_group_id: u64) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(donor_group_id, receiver_group_id, struct {
                fn call(coord: *data_mod.MergeCoordinator) !bool {
                    return try coord.finalizeMerge();
                }
            }.call, .{});
        }
        const entry = self.entryFor(donor_group_id, receiver_group_id);
        entry.status.phase = .finalized;
        entry.status.replay_required = false;
        return true;
    }

    fn rollbackMerge(ptr: *anyopaque, donor_group_id: u64, receiver_group_id: u64) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.replica_root_dir != null) {
            return try self.withCoordinator(donor_group_id, receiver_group_id, struct {
                fn call(coord: *data_mod.MergeCoordinator) !bool {
                    return try coord.rollbackMerge();
                }
            }.call, .{});
        }
        const entry = self.entryFor(donor_group_id, receiver_group_id);
        entry.status.phase = .rolled_back;
        entry.status.receiver_accepts_donor_range = false;
        entry.status.bootstrapped = false;
        entry.status.replay_required = false;
        entry.status.replay_caught_up = false;
        entry.status.cutover_ready = false;
        entry.status.receiver_ready_for_reads = false;
        return true;
    }

    fn releaseCoordinator(self: *@This(), entry: *Entry) void {
        _ = self;
        if (entry.coord) |coord| {
            coord.deinit();
            std.heap.page_allocator.destroy(coord);
            entry.coord = null;
        }
    }

    fn withCoordinator(
        self: *@This(),
        donor_group_id: u64,
        receiver_group_id: u64,
        comptime Func: anytype,
        args: anytype,
    ) !@typeInfo(@TypeOf(Func)).@"fn".return_type.? {
        const entry = self.entryFor(donor_group_id, receiver_group_id);
        if (entry.coord == null) {
            const alloc = std.heap.page_allocator;
            const replica_root_dir = self.replica_root_dir orelse return error.UnsupportedOperation;
            const donor_replica_root_dir = self.donor_replica_root_dir orelse replica_root_dir;
            const donor_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, donor_replica_root_dir, donor_group_id);
            defer alloc.free(donor_root_dir);
            const receiver_root_dir = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, receiver_group_id);
            defer alloc.free(receiver_root_dir);

            var donor_lease: ?data_mod.storage.db_split_handoff.BorrowedDestinationDb = if (self.donor_write_source) |source|
                try HostedLeaseContext.acquire(alloc, source, donor_group_id, self.table_name)
            else
                null;
            errdefer if (donor_lease) |lease| lease.release();
            var receiver_lease: ?data_mod.storage.db_split_handoff.BorrowedDestinationDb = if (self.receiver_write_source) |source|
                try HostedLeaseContext.acquire(alloc, source, receiver_group_id, self.table_name)
            else
                null;
            errdefer if (receiver_lease) |lease| lease.release();

            var seed_runtime = VoprSplitRuntime{
                .replica_root_dir = donor_replica_root_dir,
                .backend_runtime = self.donor_backend_runtime orelse self.backend_runtime,
            };
            if (donor_lease) |lease|
                try seed_runtime.ensureSourceApplyStoreSeededFromDb(alloc, donor_root_dir, donor_group_id, lease.db)
            else
                try seed_runtime.ensureSourceApplyStoreSeeded(alloc, donor_root_dir, donor_group_id);

            var receiver_db_options = db_mod.OpenOptions{
                .backend_runtime = self.backend_runtime,
                .prefer_existing_identity_namespace = true,
            };
            const receiver_namespace = if (receiver_lease) |lease|
                try identityNamespace(alloc, lease.db)
            else
                try self.receiverIdentityNamespace(alloc, receiver_root_dir);
            if (receiver_namespace) |namespace| receiver_db_options.identity_namespace = namespace;
            const donor_db_options = db_mod.OpenOptions{
                .backend_runtime = self.donor_backend_runtime orelse self.backend_runtime,
                .prefer_existing_identity_namespace = true,
            };

            const coord = try alloc.create(data_mod.MergeCoordinator);
            errdefer alloc.destroy(coord);
            const owned_donor_lease = donor_lease;
            const owned_receiver_lease = receiver_lease;
            donor_lease = null;
            receiver_lease = null;
            coord.* = try data_mod.MergeCoordinator.init(alloc, .{
                .donor_root_dir = donor_root_dir,
                .receiver_root_dir = receiver_root_dir,
                .donor_group_id = donor_group_id,
                .receiver_group_id = receiver_group_id,
                .donor_db = donor_db_options,
                .donor_lease = owned_donor_lease,
                .receiver = .{ .root_dir = receiver_root_dir, .db = receiver_db_options },
                .receiver_lease = owned_receiver_lease,
                .receiver_identity_reassignment_namespace = receiver_namespace,
            });
            entry.coord = coord;
        }
        return @call(.auto, Func, .{entry.coord.?} ++ args);
    }

    fn receiverIdentityNamespace(
        self: *@This(),
        alloc: std.mem.Allocator,
        receiver_root_dir: []const u8,
    ) !?db_mod.DocIdentityNamespace {
        var db = db_mod.DB.open(alloc, receiver_root_dir, .{
            .open_mode = .status_only,
            .start_index_workers = false,
            .backend_runtime = self.backend_runtime,
            .prefer_existing_identity_namespace = true,
        }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer db.close();
        return try identityNamespace(alloc, &db);
    }

    fn identityNamespace(alloc: std.mem.Allocator, db: *db_mod.DB) !?db_mod.DocIdentityNamespace {
        const stats = try db.runtimeStatusStatsConsistent(alloc);
        if (stats.doc_identity.namespace_table_id == 0) return null;
        return .{
            .table_id = stats.doc_identity.namespace_table_id,
            .shard_id = stats.doc_identity.namespace_shard_id,
            .range_id = stats.doc_identity.namespace_range_id,
        };
    }
};

test "metadata VOPR merge runtime records doc identity reassignment opt-in" {
    var sim = VoprMergeRuntime{};
    var runtime = transition_runtime.TransitionRuntime{ .merge = sim.iface() };

    try runtime.execute(.{ .accept_merge_receiver = .{
        .transition_id = 901,
        .donor_group_id = 101,
        .receiver_group_id = 102,
        .allow_doc_identity_reassignment = true,
    } });

    const observation = try runtime.observeMerge(.{
        .transition_id = 901,
        .donor_group_id = 101,
        .receiver_group_id = 102,
    });
    try std.testing.expect(observation.receiver.allow_doc_identity_reassignment);
}

const TestDescriptorFactory = struct {
    alloc: std.mem.Allocator,
    store: *raft_engine.core.MemoryStorage,
    peers: []const raft_engine.core.types.NodeId,
    // External DataServers own their transitions. The consumer module must
    // never instantiate the co-located DB runtimes, even during teardown.
    split_runtime: if (control_only_storage_sources) struct {} else VoprSplitRuntime = .{},
    merge_runtime: if (control_only_storage_sources) struct {} else VoprMergeRuntime = .{},
    group_stores: std.AutoHashMapUnmanaged(u64, *raft_engine.core.MemoryStorage) = .empty,
    primary_group_id: ?u64 = null,
    trace_group_id: ?u64 = null,
    trace_logger: ?raft_engine.core.TraceLogger = null,
    active_descriptors: usize = 0,
    retain_transition_runtimes: bool = false,

    fn deinitTransitionRuntimes(self: *@This()) void {
        if (comptime control_only_storage_sources) return;
        self.split_runtime.deinit();
        self.merge_runtime.deinit();
    }

    fn iface(self: *@This()) raft_host.ReplicaDescriptorFactory {
        return .{
            .ptr = self,
            .vtable = &.{
                .build_descriptor = buildDescriptor,
                .free_descriptor = freeDescriptor,
            },
        };
    }

    fn storageForGroup(self: *@This(), group_id: u64) !*raft_engine.core.MemoryStorage {
        if (self.group_stores.get(group_id)) |store| return store;
        if (self.primary_group_id == null) {
            self.primary_group_id = group_id;
            try self.group_stores.put(std.heap.page_allocator, group_id, self.store);
            return self.store;
        }
        const store = try std.heap.page_allocator.create(raft_engine.core.MemoryStorage);
        errdefer std.heap.page_allocator.destroy(store);
        store.* = raft_engine.core.MemoryStorage.init(std.heap.page_allocator);
        errdefer store.deinit();
        try self.group_stores.put(std.heap.page_allocator, group_id, store);
        return store;
    }

    fn buildDescriptor(ptr: *anyopaque, record: raft_catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const store = try self.storageForGroup(record.group_id);
        const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, self.peers);
        self.active_descriptors += 1;
        return .{
            .group = .{
                .group_id = record.group_id,
                .local_node_id = record.local_node_id,
                .raft_config = .{
                    .id = record.local_node_id,
                    .group_id = record.group_id,
                    .peers = peers,
                    .election_tick = 5,
                    .heartbeat_tick = 1,
                    .pre_vote = false,
                    .check_quorum = true,
                    .step_down_on_removal = true,
                    // Deterministic per-node jitter, derived the same way as
                    // the production metadata/data Raft runtimes
                    // (metadata/runtime.zig, data/runtime.zig). Without it
                    // every simulated node shares the same election_tick
                    // countdown and, once in lockstep, candidates campaign
                    // and collide on every tick under resource pressure
                    // (split vote that never resolves). Seeding from the
                    // sim's own (group_id, local_node_id) keeps exact replay
                    // reproducible -- it must never come from host entropy.
                    .random_seed = raft_host.stableRandomSeed(record.group_id, record.local_node_id),
                    .trace_logger = if (self.trace_group_id == record.group_id) self.trace_logger else null,
                },
                .storage = store.storage(),
            },
            .bootstrap = switch (record.bootstrap_mode) {
                .quepaxa_genesis => unreachable,
                .empty => .empty,
                .persisted => .persisted,
                .native_raft_return => return error.ReplicaAdmissionRejected,
                .fetch_snapshot => .persisted,
            },
        };
    }

    fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        _ = alloc;
        self.alloc.free(desc.group.raft_config.peers);
        std.debug.assert(self.active_descriptors > 0);
        self.active_descriptors -= 1;
        if (self.active_descriptors == 0 and !self.retain_transition_runtimes)
            self.deinitTransitionRuntimes();
    }
};

fn makeHostVoprConfig(
    local_node_id: u64,
    metadata_group_id: u64,
    replica_root_dir: []const u8,
    replica_catalog_path: []const u8,
) raft_vopr.ManagedHttpHostSimulationConfig {
    return .{
        .host = .{
            .http = .{
                .host = .{
                    .local_node_id = local_node_id,
                    .metadata_group_id = metadata_group_id,
                    .replica_root_dir = replica_root_dir,
                    .replica_catalog_path = replica_catalog_path,
                },
                .transport = .{
                    .snapshot = .{ .root_dir = replica_root_dir },
                },
            },
            .replica_apply_store_no_sync = true,
        },
    };
}

fn makeHostVoprDeps(factory: *TestDescriptorFactory) raft_vopr.ManagedHttpHostSimulationDeps {
    return makeHostVoprDepsWithTransportExecutor(factory, null);
}

fn makeHostVoprDepsWithBorrowedIo(
    factory: *TestDescriptorFactory,
    io: std.Io,
) raft_vopr.ManagedHttpHostSimulationDeps {
    var deps = makeHostVoprDeps(factory);
    deps.borrowed_io = io;
    return deps;
}

fn makeHostVoprDepsWithTransportExecutor(
    factory: *TestDescriptorFactory,
    request_executor: ?raft_transport.RequestExecutor,
) raft_vopr.ManagedHttpHostSimulationDeps {
    return .{
        .host = .{
            .http = .{
                .host = .{
                    .descriptor_factory = factory.iface(),
                },
                .request_executor = request_executor,
            },
        },
        .service = .{
            .transition_runtime = if (control_only_storage_sources) null else .{
                .split = factory.split_runtime.iface(),
                .merge = factory.merge_runtime.iface(),
            },
        },
    };
}

const ModeledDbOpenConfigurator = struct {
    device: *storage_sim.ModeledDevice,
    /// Stable identity of the modeled physical device. The DB path alone is
    /// only a namespace: rebinding that namespace to a different device must
    /// change the projection incarnation used by split/merge checkpoints.
    device_incarnation: u64,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,

    fn iface(self: *@This()) db_mod.background_runtime.DbOpenConfigurator {
        return .{ .ptr = self, .configure_fn = configure };
    }

    fn configure(ptr: *anyopaque, path: []const u8, opaque_options: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const options: *db_mod.OpenOptions = @ptrCast(@alignCast(opaque_options));
        options.primary_backend = .{ .lsm = .{ .flush_threshold = 1 } };
        options.storage = self.device.storage();
        options.resource_manager = self.resource_manager;
        options.physical_root_mode = .external_backend;
        const namespace_hash = std.hash.Wyhash.hash(0x6d6f6465_6c65642d, path);
        options.external_root_incarnation =
            (@as(u128, self.device_incarnation) << 64) | @as(u128, namespace_hash);
        if (options.external_root_incarnation == 0)
            options.external_root_incarnation = 1;
        options.index_backends = .{
            .text_main_backend = .lsm,
            .text_lsm_storage = self.device.storage(),
            .dense_storage_backend = .lsm,
            .dense_lsm_storage = self.device.storage(),
            .graph_reverse_backend = .lsm,
            .graph_lsm_storage = self.device.storage(),
        };
    }
};

test "modeled DB configurator supplies stable physical-root incarnations" {
    var device_a = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_a.deinit();
    var device_b = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_b.deinit();

    var configurator_a = ModeledDbOpenConfigurator{
        .device = &device_a,
        .device_incarnation = 11,
    };
    var configurator_b = ModeledDbOpenConfigurator{
        .device = &device_b,
        .device_incarnation = 12,
    };
    var first = db_mod.OpenOptions{};
    var reopened = db_mod.OpenOptions{};
    var rebound = db_mod.OpenOptions{};
    try configurator_a.iface().configure("group-7/table-db", &first);
    try configurator_a.iface().configure("group-7/table-db", &reopened);
    try configurator_b.iface().configure("group-7/table-db", &rebound);

    try std.testing.expectEqual(db_mod.OpenOptions.PhysicalRootMode.external_backend, first.physical_root_mode);
    try std.testing.expect(first.external_root_incarnation != 0);
    try std.testing.expectEqual(first.external_root_incarnation, reopened.external_root_incarnation);
    try std.testing.expect(first.external_root_incarnation != rebound.external_root_incarnation);
}

const StatementService = metadata_service.MetadataHttpService;
const StatementActivation = @import("storage/statement_activation.zig");
const StatementRoutes = @import("http_routes.zig");
const StatementRequest = api_operation.RequestContext;
const DecoderActivation = @import("topology_protocol.zig").Activation;

// DataServers run separately from the metadata-only Raft simulation. Share
// the real activation, split and grant code with production. Only the Raft
// driver, transport and simulated roster live here.
const StatementRuntime = struct {
    // Cursors, outstanding barriers and test delivery hooks belong to a
    // particular coordinator. Transport, roster and the owner lock belong
    // to the fixture and outlive authority transfers.
    const Publication = struct {
        index: usize,
        term: u64,
        table: u64,
        decision: [32]u8,
        owner: StatementActivation.Split.Installed,
    };

    const Coordinator = struct {
        rounds: StatementService.SplitRounds = .{},
        cursor: StatementService.ActivationCursor = .{},
        parent_after: u64 = 0,
        split_after: u64 = 0,
        split_installer: ?StatementService.SplitInstaller = null,
        observe_merge: ?*?Publication = null,
    };

    executor: http_common.RequestExecutor,
    io: std.Io,
    activation: DecoderActivation,
    coordinator: Coordinator = .{},
    worker: std.atomic.Value(bool) = .init(false),
    owners: std.Io.RwLock = .init,
    catalog_mutation: std.Io.Mutex = .init,
    canceled: std.atomic.Value(bool) = .init(false),

    fn roster(cluster: *MetadataHttpClusterVopr, status: raft_engine.core.Status) !@import("reallocation_request.zig").MembershipFingerprint {
        var ids: [VoprPublicClusterFixture.node_count]u64 = undefined;
        if (cluster.cluster.configs.len != ids.len) return error.TableTopologyProtocolUpgradeRequired;
        for (cluster.cluster.configs, &ids) |cfg, *id| id.* = cfg.host.http.host.local_node_id;
        return confirmRoster(ids, status.conf_state);
    }

    fn confirmRoster(configured: [VoprPublicClusterFixture.node_count]u64, conf: raft_engine.core.ConfState) !@import("reallocation_request.zig").MembershipFingerprint {
        var ids = configured;
        if (conf.voters.len != ids.len or conf.voters_outgoing.len != 0 or
            conf.learners.len != 0 or conf.learners_next.len != 0 or conf.auto_leave)
            return error.TableTopologyProtocolUpgradeRequired;
        for (ids) |id| if (id == 0 or std.mem.indexOfScalar(u64, conf.voters, id) == null)
            return error.TableTopologyProtocolUpgradeRequired;
        std.mem.sort(u64, &ids, {}, std.sort.asc(u64));
        for (ids[1..], ids[0 .. ids.len - 1]) |next, prior| if (next == prior) return error.TableTopologyProtocolUpgradeRequired;
        return @import("reallocation_request.zig").membershipFingerprint(&ids);
    }

    fn allowMerge(ptr: *anyopaque, queued: transition_state.MergeTransitionRecord) !bool {
        const driver: *PublicApiLinearizableReadDriver = @ptrCast(@alignCast(ptr));
        const cluster = driver.cluster orelse return false;
        const store = cluster.node(driver.node_index).sim().runtime.svc.host.owned_metadata_store orelse return false;
        return metadata_reconciler.allowOrdinaryMerge(cluster.alloc, store, cluster.metadata_group_id, queued);
    }

    fn allowCopy(ptr: *anyopaque, queued: transition_state.SplitTransitionRecord, copying: bool) !bool {
        if (!copying or queued.transition_id == 0) return false;
        const driver: *PublicApiLinearizableReadDriver = @ptrCast(@alignCast(ptr));
        const cluster = driver.cluster orelse return false;
        const store = cluster.node(driver.node_index).sim().runtime.svc.host.owned_metadata_store orelse return false;
        var scratch = std.heap.ArenaAllocator.init(cluster.alloc);
        defer scratch.deinit();
        const row = try store.nextActiveSplitTransition(scratch.allocator(), cluster.metadata_group_id, queued.transition_id - 1) orelse return false;
        if (row.transition_id != queued.transition_id or row.attempt_epoch != queued.attempt_epoch or
            row.source_group_id != queued.source_group_id or row.destination_group_id != queued.destination_group_id or
            row.table_contract.table_id != queued.table_contract.table_id or !std.mem.eql(u8, row.table_contract.table_name, queued.table_contract.table_name) or
            row.rollback_reason != null) return false;
        return switch (row.phase) {
            .prepare, .bootstrap_peer, .replay_deltas => true,
            else => false,
        };
    }
};

test "metadata VOPR statement activation requires the exact stable voter roster" {
    var voters = [_]u64{ 3, 1, 2 };
    const conf = raft_engine.core.ConfState{ .voters = &voters };
    const ordered = [_]u64{ 1, 2, 3 };
    try std.testing.expectEqualDeep(@import("reallocation_request.zig").membershipFingerprint(&ordered), try StatementRuntime.confirmRoster(ordered, conf));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, StatementRuntime.confirmRoster(.{ 1, 2, 2 }, conf));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, StatementRuntime.confirmRoster(.{ 1, 2, 4 }, conf));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, StatementRuntime.confirmRoster(ordered, .{ .voters = voters[0..2] }));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, StatementRuntime.confirmRoster(ordered, .{ .voters = &voters, .voters_outgoing = &voters }));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, StatementRuntime.confirmRoster(ordered, .{ .voters = &voters, .learners_next = voters[0..1] }));
}

// Hold the simulated store alive across callbacks and concurrent owner RPCs.
// No scheduler lock is held across an outbound installation.
const StatementOwner = struct {
    node: MetadataHttpNodeVopr,
    state: *StatementRuntime,
    term: u64,
    alloc: std.mem.Allocator,
    metadata_group_id: u64,
    internal_service_secret: []const u8 = vopr_internal_service_secret,
    internal_service_issuer: []const u8 = "metadata-vopr",
    catalog_request: ?StatementRequest = null,

    fn open(cluster: *MetadataHttpClusterVopr) !StatementOwner {
        const state = if (cluster.statements) |*runtime| runtime else return error.TableTopologyProtocolUpgradeRequired;
        if (!state.owners.tryLockShared(state.io)) return error.NotLeader;
        errdefer state.owners.unlockShared(state.io);
        cluster.scheduler_gate.lock();
        defer cluster.scheduler_gate.unlock();
        const index = cluster.currentMetadataLeaderIndex() orelse return error.NotLeader;
        const node = cluster.node(index);
        const status = node.sim().raftStatus(cluster.metadata_group_id) orelse return error.NotLeader;
        if (status.soft.role != .leader or status.hard.current_term == 0) return error.NotLeader;
        return .{ .node = node, .state = state, .term = status.hard.current_term, .alloc = cluster.alloc, .metadata_group_id = cluster.metadata_group_id };
    }

    fn close(self: *StatementOwner) void {
        self.state.owners.unlockShared(self.state.io);
    }

    pub fn projectedStore(self: *StatementOwner) ?*metadata_storage.ApplyStore {
        return self.node.sim().runtime.svc.host.owned_metadata_store;
    }

    pub fn observeMergeTransitionWithBudget(self: *StatementOwner, id: u64, budget: api_table_catalog.RoutingBudget) !?transition_state.MergeObservation {
        try budget.checkpoint();
        const observation = try self.node.observeMergeTransition(id);
        try budget.checkpoint();
        return observation;
    }

    pub fn statementExecutor(self: *StatementOwner) http_common.RequestExecutor {
        return self.state.executor;
    }

    pub fn statementIo(self: *StatementOwner) std.Io {
        return self.state.io;
    }

    pub fn statementRounds(self: *StatementOwner) *StatementService.SplitRounds {
        return &self.state.coordinator.rounds;
    }

    pub fn statementLeaderTerm(self: *StatementOwner, request: StatementRequest) !u64 {
        try request.ensureActive();
        const cluster = self.node.cluster;
        cluster.scheduler_gate.lock();
        defer cluster.scheduler_gate.unlock();
        if (cluster.teardown_requested or cluster.currentMetadataLeaderIndex() != self.node.index) return error.NotLeader;
        const status = self.node.sim().raftStatus(self.metadata_group_id) orelse return error.NotLeader;
        if (status.soft.role != .leader or status.hard.current_term != self.term) return error.NotLeader;
        if (!std.meta.eql(try StatementRuntime.roster(cluster, status), self.state.activation.membership_fingerprint))
            return error.TableTopologyProtocolUpgradeRequired;
        return self.term;
    }

    pub fn ensureLinearizableReadWithContext(self: *StatementOwner, request: StatementRequest) !void {
        _ = try self.statementLeaderTerm(request);
        const target = try authoritativePublicApiRoutingNode(self.node, .{
            .deadline_ns = request.deadline_ns,
            .io = request.deadline_io,
            .cancellation = request.cancellation,
        }, &self.node.cluster.linearizable_read_drivers[self.node.index]);
        if (target.index != self.node.index) return error.NotLeader;
        _ = try self.statementLeaderTerm(request);
    }

    fn requireDecoder(self: *StatementOwner, request: StatementRequest) !void {
        _ = try self.statementLeaderTerm(request);
        const store = self.projectedStore() orelse return error.MissingMetadataStore;
        const actual = (try store.topologyActivation(self.metadata_group_id)) orelse return error.TableTopologyProtocolUpgradeRequired;
        if (!actual.satisfies(self.state.activation)) return error.TableTopologyProtocolUpgradeRequired;
    }

    pub fn checkMountedSuccessorActivation(self: *StatementOwner, term: u64, request: StatementRequest) !void {
        if (term != self.term) return error.NotLeader;
        try self.ensureLinearizableReadWithContext(request);
        try self.requireDecoder(request);
    }

    pub fn prepareOnlineMergeSourceCheckpoints(
        _: *StatementOwner,
        _: std.mem.Allocator,
        _: transition_state.MergeTransitionRecord,
        _: StatementRequest,
    ) !bool {
        // The shared parent driver calls this only for a donor with an
        // external source actor. This fixture never enrolls one. Fail the
        // simulation if it would require an unmodelled checkpoint transfer.
        return error.UnexpectedSourceCheckpointActor;
    }

    pub fn ensureMountedSuccessorActivation(_: *StatementOwner, _: StatementRequest) !void {
        // This fixture has only Raft voters and never enrolls a mounted group.
        return error.TableTopologyProtocolUpgradeRequired;
    }

    pub fn submitStatement(self: *StatementOwner, term: u64, command: metadata_storage.TransitionCommand, request: StatementRequest) !void {
        if (term != self.term) return error.NotLeader;
        try self.requireDecoder(request);
        try self.node.proposeInTerm(&.{command}, self.term, request);
        _ = try self.statementLeaderTerm(request);
        // Observe only the successful proposal. The recovery worker receives
        // no cached receipt or instructions on how to find the decision.
        if (self.state.coordinator.observe_merge) |observed| {
            if (command != .publish_statement_split) return;
            var arena = std.heap.ArenaAllocator.init(self.alloc);
            defer arena.deinit();
            const publication = try StatementActivation.decode(arena.allocator(), StatementActivation.Split.Publication, command.publish_statement_split);
            const store = self.projectedStore() orelse return error.MissingMetadataStore;
            if (!try store.statementSplitPublished(self.metadata_group_id, publication.table, publication.decision, .{})) return;
            if (observed.* != null or publication.owners.len != 1) return error.UnexpectedMergePublication;
            observed.* = .{
                .index = self.node.index,
                .term = term,
                .table = publication.table,
                .decision = publication.decision,
                .owner = publication.owners[0],
            };
        }
    }

    // Public CREATE reserves index names. Ordinary writes also need a
    // complete incoming FK directory to prove that no trigger work is due.
    // Commit the controller's bounded reconciliation through the leader.
    fn preparePublicCatalog(self: *StatementOwner) !void {
        const worker = @import("relation_reconciliation_worker.zig");
        const store = self.projectedStore() orelse return error.MissingMetadataStore;
        // Occupancy commands attest their own decoder floor. A statement
        // decoder vote is valid only at the full statement version.
        const proof: DecoderActivation = .{
            .version = @import("topology_protocol.zig").constraint_occupancy_version,
            .incarnation = self.state.activation.incarnation,
            .member_count = self.state.activation.member_count,
            .membership_fingerprint = self.state.activation.membership_fingerprint,
        };
        for (0..128) |_| {
            try self.requireDecoder(.{});
            const work = try store.relationReconciliationWork(self.metadata_group_id);
            if (work.foreign_key_backfill == null and
                @import("standalone_relation_reconciliation.zig").startupPublicationReady(work)) return;
            const command = switch (try worker.plan(store, work, self.metadata_group_id, proof, false, platform_time.awakeNs(self.state.io))) {
                .idle => return error.CatalogOccupancyNotReady,
                .scanning => continue,
                .command => |value| value,
            };
            try command.validateCapabilityAdmission(self.state.activation);
            const bytes = try command.encodeAlloc(self.alloc);
            defer self.alloc.free(bytes);
            try self.submitStatement(self.term, .{ .apply_relation_reconciliation = bytes }, .{});
        }
        return error.CatalogOccupancyNotReady;
    }

    // Adapt the production catalog workflow to the simulated Raft owner.
    // The same decoder roster, term and request must hold through admission.
    const projection = @import("table_topology_projection.zig");

    pub fn ensureTableTopologyProtocolReadyWithContext(self: *StatementOwner, request: StatementRequest, version: u16) !u16 {
        try self.requireDecoder(request);
        if (self.state.activation.version < version) return error.TableTopologyProtocolUpgradeRequired;
        return version;
    }

    pub fn validateTableTopologyProtocolReadinessWithContext(self: *StatementOwner, request: StatementRequest, version: u16) !void {
        _ = try self.ensureTableTopologyProtocolReadyWithContext(request, version);
    }

    pub fn lockCatalogMutation(self: *StatementOwner) void {
        self.state.catalog_mutation.lockUncancelable(self.state.io);
    }

    pub fn unlockCatalogMutation(self: *StatementOwner) void {
        self.state.catalog_mutation.unlock(self.state.io);
    }

    pub fn captureTableCreateGeneration(self: *StatementOwner, alloc: std.mem.Allocator, id: u64) !u64 {
        return projection.captureCreateGeneration(self.projectedStore() orelse return error.MissingMetadataStore, alloc, self.metadata_group_id, id);
    }

    pub fn captureTableDropAdmission(self: *StatementOwner, alloc: std.mem.Allocator, name: []const u8) !metadata_service.TableDropAdmission {
        return projection.captureDrop(self.projectedStore() orelse return error.MissingMetadataStore, alloc, self.metadata_group_id, name);
    }

    pub fn verifyTableCreateProjection(self: *StatementOwner, alloc: std.mem.Allocator, table: metadata_table_manager.TableRecord, ranges: []const metadata_table_manager.RangeRecord) !void {
        return projection.verifyCreate(self.projectedStore() orelse return error.MissingMetadataStore, alloc, self.metadata_group_id, table, ranges);
    }

    pub fn verifyTableDropProjection(self: *StatementOwner, alloc: std.mem.Allocator, id: u64) !void {
        return projection.verifyDrop(self.projectedStore() orelse return error.MissingMetadataStore, alloc, self.metadata_group_id, id);
    }

    // proposeInTerm already waits for the exact proposed index to commit and
    // apply. Recheck the owner before the workflow verifies the command hash.
    pub fn proposeTransitionCommandWithReceipt(self: *StatementOwner, command: metadata_storage.TransitionCommand) anyerror!void {
        if (command != .apply_system_catalog) return error.UnsupportedOperation;
        return self.submitStatement(self.term, command, self.catalog_request orelse return error.UnsupportedOperation);
    }

    pub fn waitForTransitionAppliedWithContext(self: *StatementOwner, _: void, request: StatementRequest) anyerror!void {
        try self.requireDecoder(request);
    }

    fn deliver(ptr: *anyopaque, intent: StatementActivation.Intent, digest: [32]u8, route: StatementActivation.Range, request: StatementRequest) anyerror!StatementActivation.Ack {
        const self: *StatementOwner = @ptrCast(@alignCast(ptr));
        return StatementService.deliverStatementFor(self, intent, digest, route, request);
    }

    fn advance(self: *StatementOwner, record: transition_state.SplitTransitionRecord, previous: ?transition_state.TransitionPhase, phase: transition_state.TransitionPhase) !void {
        const request = StatementService.statementRound(self.state.io, api_operation.CancellationToken.fromAtomic(&self.state.canceled));
        const command = try StatementService.statementSplitCommand(self, record, previous, phase, request) orelse return error.InvalidTableTransitionFence;
        try StatementService.advanceStatementSplit(self, self.term, command.advance_statement_split, request);
    }

    fn copyProgress(self: *StatementOwner) !void {
        const store = self.projectedStore() orelse return error.MissingMetadataStore;
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        const row = try store.nextActiveSplitTransition(scratch.allocator(), self.metadata_group_id, 0) orelse return;
        if (row.phase != .prepare and row.phase != .bootstrap_peer) return;
        const observation = try self.node.observeSplitTransition(row.transition_id) orelse return;
        const phase = metadata_service.statementCopyPhase(.{
            .record = row,
            .execution = @import("transition_controller.zig").TransitionController.describeSplit(row, observation),
        }) orelse return;
        try self.advance(row, row.phase, phase);
    }

    fn step(self: *StatementOwner) !bool {
        var stage: []const u8 = "decoder";
        errdefer std.debug.print("vopr statement owner deferred stage={s} term={} node={}\n", .{ stage, self.term, self.node.index });
        const installer = StatementService.StatementInstaller{ .ptr = self, .deliver = deliver };
        try self.requireDecoder(.{});
        const cancellation = api_operation.CancellationToken.fromAtomic(&self.state.canceled);
        const parents = StatementService.resumeStatementParents(self, &self.state.coordinator.parent_after, null, installer, cancellation);
        const split = StatementService.resumeStatementSplit(self, &self.state.coordinator.split_after, self.state.coordinator.split_installer, cancellation);
        stage = "resume";
        try StatementService.resumeStatementFor(self, &self.state.coordinator.cursor, installer, cancellation);
        stage = "split";
        try split;
        stage = "parents";
        try parents;
        stage = "copy";
        try self.copyProgress();
        stage = "verify";
        const store = self.projectedStore() orelse return error.MissingMetadataStore;
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        for ([_]u64{ VoprPublicClusterFixture.table_id, VoprPublicClusterFixture.tenant_table_id }) |id| {
            const table = try store.getTable(scratch.allocator(), self.metadata_group_id, id) orelse return false;
            if (!table.requires_statement_timeline or table.statement_timeline == null) return false;
        }
        _ = try self.statementLeaderTerm(.{});
        return true;
    }
};

pub const MetadataHttpNodeVopr = struct {
    cluster: *MetadataHttpClusterVopr,
    index: usize,

    fn sim(self: MetadataHttpNodeVopr) *raft_vopr.ManagedHttpHostSimulation {
        return self.cluster.cluster.node(self.index);
    }

    pub fn backendRuntime(self: MetadataHttpNodeVopr) *db_mod.background_runtime.BackendRuntime {
        return self.cluster.backendRuntime(self.index);
    }

    pub fn runRound(self: MetadataHttpNodeVopr) !void {
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        _ = try self.sim().stepOnce();
        try self.cluster.refreshOwnedMetadataRuntimes(self.index);
    }

    pub fn serviceMetrics(self: MetadataHttpNodeVopr) @TypeOf(self.sim().serviceMetrics()) {
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        return self.sim().serviceMetrics();
    }

    pub fn replaceTransitionOps(
        self: MetadataHttpNodeVopr,
        ops: raft_shard_ops.ShardOperationAdapter,
    ) !raft_shard_ops.OwnedShardOperationAdapter.Registration {
        const registration = try self.sim().runtime.svc.replaceTransitionOps(ops);
        // Replacement seeds pending work from disk. The very first step
        // can execute it before refreshOwnedMetadataRuntimes runs.
        self.cluster.bindStatementDrivers(self.index);
        return registration;
    }

    pub fn metadataStatus(self: MetadataHttpNodeVopr) !metadata_service.MetadataStatus {
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        return try metadata_service.snapshotStatus(
            self.cluster.alloc,
            self.cluster.metadata_group_id,
            self,
            self.serviceMetrics(),
        );
    }

    pub fn metadataIncarnation(self: MetadataHttpNodeVopr) !?metadata_api.MetadataClusterIncarnation {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse
            return error.MissingMetadataStore;
        return try store.getMetadataIncarnation(self.cluster.metadata_group_id);
    }

    pub fn adminSnapshot(self: MetadataHttpNodeVopr) !metadata_api.AdminSnapshot {
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        return try metadata_api.captureSnapshot(self.cluster.alloc, self);
    }

    pub fn catalogRoutingSnapshot(
        self: MetadataHttpNodeVopr,
        deadline_ns: ?u64,
    ) !metadata_api.CatalogRoutingSnapshot {
        return self.catalogRoutingSnapshotWithClock(deadline_ns, null);
    }

    pub fn catalogRoutingSnapshotWithClock(
        self: MetadataHttpNodeVopr,
        deadline_ns: ?u64,
        deadline_io: ?@import("antfly_runtime_abi").io_abi.Borrow,
    ) !metadata_api.CatalogRoutingSnapshot {
        return self.captureRoutingSnapshot(null, .{ .deadline_ns = deadline_ns, .io = deadline_io }, true);
    }

    fn captureRoutingSnapshot(
        self: MetadataHttpNodeVopr,
        table_name: ?[]const u8,
        budget: api_table_catalog.RoutingBudget,
        comptime with_definition: bool,
    ) !metadata_api.CatalogRoutingSnapshot {
        try budget.checkpoint();
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse
            return error.MissingMetadataStore;
        const alloc = self.cluster.alloc;
        const group = self.cluster.metadata_group_id;
        const projection = if (table_name) |name|
            try store.captureCatalogTablePoint(alloc, group, name, budget, with_definition)
        else
            try store.captureCatalogProjectionWithBudget(alloc, group, budget);
        return .{
            .metadata_group_id = self.cluster.metadata_group_id,
            .metadata_incarnation = projection.metadata_incarnation,
            .catalog_revision = projection.catalog_revision,
            .change_token = .{
                .metadata_group_id = self.cluster.metadata_group_id,
                .metadata_incarnation = projection.metadata_incarnation,
                .revision = projection.catalog_revision,
            },
            .tables = projection.tables,
            .ranges = projection.ranges,
        };
    }

    pub fn freeCatalogRoutingSnapshot(
        self: MetadataHttpNodeVopr,
        snapshot: *metadata_api.CatalogRoutingSnapshot,
    ) void {
        for (snapshot.tables) |table| metadata_table_manager.freeTable(self.cluster.alloc, table);
        self.cluster.alloc.free(snapshot.tables);
        for (snapshot.ranges) |range| metadata_table_manager.freeRange(self.cluster.alloc, range);
        self.cluster.alloc.free(snapshot.ranges);
        snapshot.* = undefined;
    }

    pub fn medianKeyLookup(self: MetadataHttpNodeVopr) ?metadata_reconciler.MedianKeyLookup {
        return .{
            .ptr = self.cluster,
            .vtable = &.{
                .fetch_median_key = fetchMedianKey,
            },
        };
    }

    fn fetchMedianKey(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !?[]u8 {
        const cluster: *MetadataHttpClusterVopr = @ptrCast(@alignCast(ptr));
        if (cluster.data_plane_ownership == .external) {
            const adapter = cluster.external_shard_db_adapter orelse return error.ExternalShardDbAdapterUnavailable;
            return try adapter.fetchMedianKey(alloc, group_id);
        }
        if (comptime control_only_storage_sources) return error.ExternalShardDbAdapterUnavailable;
        const preferred_index = currentGroupLeaderIndex(cluster, group_id);
        if (preferred_index) |index| {
            if (try fetchMedianKeyFromReplica(cluster, alloc, index, group_id)) |median| return median;
        }
        for (0..cluster.cluster.nodes.len) |index| {
            if (preferred_index != null and preferred_index.? == index) continue;
            if (cluster.node(index).status(group_id) != .active) continue;
            if (try fetchMedianKeyFromReplica(cluster, alloc, index, group_id)) |median| return median;
        }
        return null;
    }

    fn fetchMedianKeyFromReplica(
        cluster: *MetadataHttpClusterVopr,
        alloc: std.mem.Allocator,
        node_index: usize,
        group_id: u64,
    ) !?[]u8 {
        const replica_root_dir = cluster.cluster.configs[node_index].host.http.host.replica_root_dir orelse return null;
        const db_path = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root_dir, group_id);
        defer alloc.free(db_path);

        var db = db_mod.DB.open(alloc, db_path, .{
            .open_mode = .status_only,
            .backend_runtime = backendRuntimeForReplicaRoot(cluster, replica_root_dir),
        }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer db.close();

        return db.findMedianKey(alloc) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
    }

    pub fn reconcileLeaseStats(self: MetadataHttpNodeVopr) metadata_reconcile_lease.Stats {
        return self.cluster.reconcile_leases[self.index].stats();
    }

    pub fn getProjectedReconcileLease(self: MetadataHttpNodeVopr) !?metadata_reconcile_lease.ReconcileLeaseRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.getReconcileLease(self.cluster.metadata_group_id);
    }

    pub fn freeAdminSnapshot(self: MetadataHttpNodeVopr, snapshot: *metadata_api.AdminSnapshot) void {
        metadata_api.freeSnapshot(self.cluster.alloc, self, snapshot);
    }

    pub fn status(self: MetadataHttpNodeVopr, group_id: u64) raft_host.HostedReplicaStatus {
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        return self.sim().status(group_id);
    }

    pub fn campaignMetadataGroup(self: MetadataHttpNodeVopr) !void {
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        if (self.sim().raftStatus(self.cluster.metadata_group_id)) |raft_status| {
            if (raft_status.soft.role == .leader) return;
        }
        try self.sim().campaignGroup(self.cluster.metadata_group_id);
    }

    pub fn campaignGroup(self: MetadataHttpNodeVopr, group_id: u64) !void {
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        try self.sim().campaignGroup(group_id);
    }

    pub fn listProjectedTables(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator) ![]metadata_table_manager.TableRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listTables(alloc, self.cluster.metadata_group_id);
    }

    pub fn freeProjectedTables(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator, records: []metadata_table_manager.TableRecord) void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return;
        store.freeTables(alloc, records);
    }

    pub fn listProjectedRanges(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator) ![]metadata_table_manager.RangeRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listRanges(alloc, self.cluster.metadata_group_id);
    }

    pub fn freeProjectedRanges(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator, records: []metadata_table_manager.RangeRecord) void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return;
        store.freeRanges(alloc, records);
    }

    pub fn listProjectedPlacementIntents(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator) ![]raft_reconciler.PlacementIntent {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listPlacementIntents(alloc, self.cluster.metadata_group_id);
    }

    pub fn listProjectedPlacementVersionFences(
        self: MetadataHttpNodeVopr,
        alloc: std.mem.Allocator,
    ) ![]metadata_reconciler.PlacementVersionFence {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listPlacementVersionFences(alloc, self.cluster.metadata_group_id);
    }

    pub fn listProjectedNodes(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator) ![]metadata_table_manager.NodeRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listNodes(alloc, self.cluster.metadata_group_id);
    }

    pub fn freeProjectedNodes(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator, records: []metadata_table_manager.NodeRecord) void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return;
        store.freeNodes(alloc, records);
    }

    pub fn listProjectedStores(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator) ![]metadata_table_manager.StoreRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listStores(alloc, self.cluster.metadata_group_id);
    }

    pub fn freeProjectedStores(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator, records: []metadata_table_manager.StoreRecord) void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return;
        store.freeStores(alloc, records);
    }

    pub fn freeProjectedPlacementIntents(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator, intents: []raft_reconciler.PlacementIntent) void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return;
        store.freePlacementIntents(alloc, intents);
    }

    pub fn listProjectedSplitTransitions(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator) ![]transition_state.SplitTransitionRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listSplitTransitions(alloc, self.cluster.metadata_group_id);
    }

    pub fn freeProjectedSplitTransitions(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator, records: []transition_state.SplitTransitionRecord) void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return;
        store.freeSplitTransitions(alloc, records);
    }

    pub fn listProjectedMergeTransitions(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator) ![]transition_state.MergeTransitionRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.listMergeTransitions(alloc, self.cluster.metadata_group_id);
    }

    pub fn freeProjectedMergeTransitions(self: MetadataHttpNodeVopr, alloc: std.mem.Allocator, records: []transition_state.MergeTransitionRecord) void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return;
        store.freeMergeTransitions(alloc, records);
    }

    pub fn observeSplitTransition(self: MetadataHttpNodeVopr, transition_id: u64) !?transition_state.SplitObservation {
        if (try self.sim().observeSplitTransition(transition_id)) |observation| return observation;
        if (self.cluster.currentMetadataLeaseHolderIndex()) |lease_holder_index| {
            if (lease_holder_index != self.index) {
                if (try self.cluster.node(lease_holder_index).sim().observeSplitTransition(transition_id)) |observation| return observation;
            }
        }
        if (self.cluster.currentMetadataLeaderIndex()) |leader_index| {
            if (leader_index != self.index) {
                return try self.cluster.node(leader_index).sim().observeSplitTransition(transition_id);
            }
        }
        return null;
    }

    pub fn observeMergeTransition(self: MetadataHttpNodeVopr, transition_id: u64) !?transition_state.MergeObservation {
        if (try self.sim().observeMergeTransition(transition_id)) |observation| return observation;
        if (self.cluster.currentMetadataLeaseHolderIndex()) |lease_holder_index| {
            if (lease_holder_index != self.index) {
                if (try self.cluster.node(lease_holder_index).sim().observeMergeTransition(transition_id)) |observation| return observation;
            }
        }
        if (self.cluster.currentMetadataLeaderIndex()) |leader_index| {
            if (leader_index != self.index) {
                return try self.cluster.node(leader_index).sim().observeMergeTransition(transition_id);
            }
        }
        return null;
    }

    pub fn proposeTransitionCommand(self: MetadataHttpNodeVopr, command: metadata_storage.TransitionCommand) anyerror!void {
        return try self.proposeTransitionCommands(&.{command});
    }

    pub fn upsertReplicaIntent(
        self: MetadataHttpNodeVopr,
        intent: raft_reconciler.PlacementIntent,
        expected_metadata_version: ?u64,
        expected_version_fence: u64,
        expected_target_drain_requested: bool,
    ) !void {
        try self.proposeTransitionCommand(.{ .upsert_replica_intent = .{
            .expected_metadata_version = expected_metadata_version,
            .expected_version_fence = expected_version_fence,
            .expected_target_drain_requested = expected_target_drain_requested,
            .replacement = intent,
        } });
    }

    pub fn upsertNode(self: MetadataHttpNodeVopr, record: metadata_table_manager.NodeRecord) !void {
        try self.proposeTransitionCommand(.{ .upsert_node = record });
    }

    pub fn registerNode(self: MetadataHttpNodeVopr, record: metadata_table_manager.NodeRecord) !void {
        try self.proposeTransitionCommand(.{ .register_node = record });
    }

    pub fn requestNodeShutdown(self: MetadataHttpNodeVopr, node_id: u64) !void {
        try self.proposeTransitionCommand(.{ .request_node_shutdown = .{ .node_id = node_id } });
    }

    pub fn cancelNodeShutdown(self: MetadataHttpNodeVopr, node_id: u64) !void {
        try self.proposeTransitionCommand(.{ .cancel_node_shutdown = .{ .node_id = node_id } });
    }

    pub fn finalizeNodeShutdown(self: MetadataHttpNodeVopr, node_id: u64) !void {
        try self.proposeTransitionCommand(.{ .finalize_node_shutdown = .{ .node_id = node_id } });
    }

    pub fn removeNode(self: MetadataHttpNodeVopr, node_id: u64) !void {
        try self.proposeTransitionCommand(.{ .remove_node = .{ .node_id = node_id } });
    }

    pub fn upsertStore(self: MetadataHttpNodeVopr, record: metadata_table_manager.StoreRecord) !void {
        try self.proposeTransitionCommand(.{ .upsert_store = record });
    }

    pub fn registerStore(self: MetadataHttpNodeVopr, record: metadata_table_manager.StoreRecord) !void {
        try self.proposeTransitionCommand(.{ .register_store = record });
    }

    pub fn reportStoreStatus(self: MetadataHttpNodeVopr, report: metadata_table_manager.StoreStatusReport) !void {
        _ = try self.reportStoreStatuses(&.{report});
    }

    pub fn upsertSchemaProgress(self: MetadataHttpNodeVopr, record: metadata_table_manager.SchemaProgressRecord) !void {
        try self.proposeTransitionCommand(.{ .upsert_schema_progress = record });
    }

    pub fn reportStoreStatuses(self: MetadataHttpNodeVopr, reports: []const metadata_table_manager.StoreStatusReport) !usize {
        const projected = try self.listProjectedStores(self.cluster.alloc);
        defer self.freeProjectedStores(self.cluster.alloc, projected);

        var changed_indices = std.ArrayListUnmanaged(usize).empty;
        defer changed_indices.deinit(self.cluster.alloc);
        for (reports) |report| {
            const index = metadata_store_observer.findStoreIndex(projected, report.store_id) orelse return error.UnknownStore;
            if (!try metadata_store_observer.observationChangesRecord(self.cluster.alloc, projected[index], report)) continue;
            try changed_indices.append(self.cluster.alloc, index);
        }

        const applied = try metadata_store_observer.applyObservationsOwned(self.cluster.alloc, projected, reports);
        for (changed_indices.items) |index| try self.upsertStore(projected[index]);
        return applied;
    }

    pub fn removeStore(self: MetadataHttpNodeVopr, store_id: u64) !void {
        try self.proposeTransitionCommand(.{ .remove_store = .{ .store_id = store_id } });
    }

    pub fn removeReplicaIntent(self: MetadataHttpNodeVopr, group_id: u64, local_node_id: u64, expected_metadata_version: u64) !void {
        try self.proposeTransitionCommand(.{ .remove_replica_intent = .{
            .group_id = group_id,
            .local_node_id = local_node_id,
            .expected_metadata_version = expected_metadata_version,
        } });
    }

    pub fn upsertTable(self: MetadataHttpNodeVopr, record: metadata_table_manager.TableRecord) !void {
        try self.proposeTransitionCommand(.{ .upsert_table = record });
    }

    /// Drive replication status through the same metadata-Raft transition
    /// command used by the production service. Deployment-shaped VOPR tests
    /// use these methods instead of maintaining a shadow status ledger.
    pub fn upsertReplicationSourceStatus(
        self: MetadataHttpNodeVopr,
        record: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        try self.proposeTransitionCommand(.{ .upsert_replication_source_status = record });
    }

    pub fn claimReplicationSourceCutoverDurable(
        self: MetadataHttpNodeVopr,
        expected_replication_sources_json: []const u8,
        expected_authority_id: u64,
        record: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        try self.proposeTransitionCommand(.{ .claim_replication_source_cutover = .{
            .expected_replication_sources_json = expected_replication_sources_json,
            .expected_authority_id = expected_authority_id,
            .record = record,
        } });
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse
            return error.MissingMetadataStore;
        const current_table = (try store.getTable(
            self.cluster.alloc,
            self.cluster.metadata_group_id,
            record.table_id,
        )) orelse return error.TableNotFound;
        defer metadata_table_manager.freeTable(self.cluster.alloc, current_table);
        if (!std.mem.eql(
            u8,
            current_table.replication_sources_json,
            expected_replication_sources_json,
        )) return error.ReplicationSourceConfigChanged;
        const current = (try store.getReplicationSourceStatus(
            self.cluster.alloc,
            self.cluster.metadata_group_id,
            record.table_id,
            record.source_ordinal,
        )) orelse return error.ReplicationCutoverAuthorityLost;
        defer metadata_table_manager.freeReplicationSourceStatus(self.cluster.alloc, current);
        if (!metadata_service.replicationCutoverIntentApplied(current, record))
            return error.ReplicationCutoverAuthorityLost;
    }

    pub fn replicationSourceAuthorityCurrent(
        self: MetadataHttpNodeVopr,
        expected_replication_sources_json: []const u8,
        expected: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse
            return error.MissingMetadataStore;
        const current_table = (try store.getTable(
            self.cluster.alloc,
            self.cluster.metadata_group_id,
            expected.table_id,
        )) orelse return error.ReplicationSourceConfigChanged;
        defer metadata_table_manager.freeTable(self.cluster.alloc, current_table);
        if (!std.mem.eql(
            u8,
            current_table.replication_sources_json,
            expected_replication_sources_json,
        )) return error.ReplicationSourceConfigChanged;
        const current = (try store.getReplicationSourceStatus(
            self.cluster.alloc,
            self.cluster.metadata_group_id,
            expected.table_id,
            expected.source_ordinal,
        )) orelse return error.ReplicationCutoverAuthorityLost;
        defer metadata_table_manager.freeReplicationSourceStatus(self.cluster.alloc, current);
        if (!metadata_service.replicationCutoverAuthorityMatches(current, expected))
            return error.ReplicationCutoverAuthorityLost;
    }

    pub fn completeReplicationSourceCutoverRetirementDurable(
        self: MetadataHttpNodeVopr,
        expected: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        try self.proposeTransitionCommand(.{
            .complete_replication_source_retirement = expected,
        });
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse
            return error.MissingMetadataStore;
        const current = (try store.getReplicationSourceStatus(
            self.cluster.alloc,
            self.cluster.metadata_group_id,
            expected.table_id,
            expected.source_ordinal,
        )) orelse return error.ReplicationCutoverAuthorityLost;
        defer metadata_table_manager.freeReplicationSourceStatus(self.cluster.alloc, current);
        if (!metadata_service.replicationCutoverAuthorityMatches(current, expected) or
            current.retired_cutover_authority_id != 0 or
            current.retired_slot_name.len != 0 or
            current.retired_publication_name.len != 0)
            return error.ReplicationCutoverAuthorityLost;
    }

    pub fn replaceTableDefinition(
        self: MetadataHttpNodeVopr,
        expected: metadata_table_manager.TableRecord,
        replacement: metadata_table_manager.TableRecord,
    ) !void {
        if (expected.table_id == 0 or
            replacement.table_id != expected.table_id or
            !std.mem.eql(u8, replacement.name, expected.name))
            return error.InvalidTableDefinitionReplacement;
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse
            return error.MissingMetadataStore;
        const baseline_fence = try store.getTableTransitionFence(
            self.cluster.metadata_group_id,
            expected.table_id,
        );
        if (baseline_fence.active()) return error.TableTransitionActive;

        try self.proposeTransitionCommand(.{ .compare_and_replace_table = .{
            .expected = expected,
            .replacement = replacement,
        } });

        // The proposal helper waits for the exact log index to apply. Keep a
        // short projection loop because the simulated durable projection can
        // be published on the following deterministic scheduler turn.
        for (0..48) |_| {
            const current = (try store.getTable(
                self.cluster.alloc,
                self.cluster.metadata_group_id,
                expected.table_id,
            )) orelse return error.TableNotFound;
            defer metadata_table_manager.freeTable(self.cluster.alloc, current);
            if (metadata_table_manager.tableDefinitionsEqual(current, replacement)) return;
            if (!metadata_table_manager.tableDefinitionsEqual(current, expected))
                return error.TableGenerationChanged;

            const fence = try store.getTableTransitionFence(
                self.cluster.metadata_group_id,
                expected.table_id,
            );
            if (fence.active() or fence.generation != baseline_fence.generation)
                return error.TableTransitionActive;
            try self.cluster.stepAll();
        }
        return error.MetadataMutationApplyTimeout;
    }

    pub fn removeTable(self: MetadataHttpNodeVopr, table_id: u64) !void {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse
            return error.MissingMetadataStore;
        const fence = try store.getTableTransitionFence(
            self.cluster.metadata_group_id,
            table_id,
        );
        if (fence.active()) return error.TableTransitionActive;
        try self.proposeTransitionCommand(.{ .remove_table = .{
            .table_id = table_id,
            .expected_transition_generation = fence.generation,
        } });
    }

    pub fn upsertRange(self: MetadataHttpNodeVopr, record: metadata_table_manager.RangeRecord) !void {
        try self.proposeTransitionCommand(.{ .upsert_range = record });
    }

    pub fn removeRange(self: MetadataHttpNodeVopr, group_id: u64) !void {
        try self.proposeTransitionCommand(.{ .remove_range = .{ .group_id = group_id } });
    }

    pub fn upsertSplitTransition(self: MetadataHttpNodeVopr, record: transition_state.SplitTransitionRecord) !void {
        try self.proposeTransitionCommand(.{ .upsert_split_transition = record });
    }

    pub fn removeSplitTransition(self: MetadataHttpNodeVopr, transition_id: u64) !void {
        try self.proposeTransitionCommand(.{ .remove_split_transition = .{ .transition_id = transition_id } });
    }

    pub fn upsertMergeTransition(self: MetadataHttpNodeVopr, record: transition_state.MergeTransitionRecord) !void {
        try self.proposeTransitionCommand(.{ .upsert_merge_transition = record });
    }

    pub fn removeMergeTransition(self: MetadataHttpNodeVopr, transition_id: u64) !void {
        try self.proposeTransitionCommand(.{ .remove_merge_transition = .{ .transition_id = transition_id } });
    }

    pub fn upsertReconcileLease(self: MetadataHttpNodeVopr, record: metadata_reconcile_lease.ReconcileLeaseRecord) anyerror!void {
        try self.proposeTransitionCommand(.{ .upsert_reconcile_lease = record });
    }

    pub fn removeReconcileLease(self: MetadataHttpNodeVopr) !void {
        try self.proposeTransitionCommand(.{ .remove_reconcile_lease = .{} });
    }

    pub fn requestReallocation(self: MetadataHttpNodeVopr, requested_at_ms: u64) !void {
        const request_id = self.cluster.next_reallocation_request_id;
        self.cluster.next_reallocation_request_id +|= 1;
        try self.proposeTransitionCommand(.{ .upsert_reallocation_request = .{
            .request_id = request_id,
            .requested_at_ms = requested_at_ms,
        } });
    }

    pub fn clearReallocationRequest(self: MetadataHttpNodeVopr, expected_request_id: u128) !void {
        try self.proposeTransitionCommand(.{ .remove_reallocation_request = .{
            .expected_request_id = expected_request_id,
        } });
    }

    pub fn applyReconciliationPlan(self: MetadataHttpNodeVopr, plan: *const metadata_reconciler.ReconciliationPlan) !void {
        const projected_intents = try self.listProjectedPlacementIntents(self.cluster.alloc);
        defer self.freeProjectedPlacementIntents(self.cluster.alloc, projected_intents);

        var commands = std.ArrayListUnmanaged(metadata_storage.TransitionCommand).empty;
        defer commands.deinit(self.cluster.alloc);

        std.debug.assert(plan.placement_upserts.len == plan.placement_upsert_preconditions.len);
        for (plan.placement_upserts, plan.placement_upsert_preconditions) |intent, precondition| {
            if (containsProjectedPlacementIntent(projected_intents, intent)) continue;
            try commands.append(self.cluster.alloc, .{ .upsert_replica_intent = .{
                .expected_metadata_version = precondition.expected_metadata_version,
                .expected_version_fence = precondition.expected_version_fence,
                .expected_target_drain_requested = precondition.expected_target_drain_requested,
                .replacement = intent,
            } });
        }
        for (plan.table_upserts) |record| try commands.append(self.cluster.alloc, .{ .upsert_table = record });
        if (self.cluster.statements != null and plan.split_admissions.len != 0) {
            try self.proposeTransitionCommands(commands.items);
            commands.clearRetainingCapacity();
            var owner = try StatementOwner.open(self.cluster);
            defer owner.close();
            for (plan.split_admissions) |admission| {
                const row = admission.record;
                if (row.phase != .prepare or row.attempt_epoch == 0 or row.attempt_epoch - 1 != admission.expected_source_epoch)
                    return error.InvalidTableTransitionFence;
                try owner.advance(row, null, .prepare);
            }
        } else {
            for (plan.split_admissions) |admission| try commands.append(self.cluster.alloc, .{ .admit_split_transition = .{
                .expected_source_epoch = admission.expected_source_epoch,
                .record = admission.record,
            } });
        }
        for (plan.range_upserts) |record| try commands.append(self.cluster.alloc, .{ .upsert_range = record });
        for (plan.split_upserts) |record| {
            if (self.cluster.statements != null) {
                if (record.rollback_reason != null) {
                    var owner = try StatementOwner.open(self.cluster);
                    defer owner.close();
                    try owner.advance(record, record.phase, .rolling_back);
                }
                continue;
            }
            try commands.append(self.cluster.alloc, .{ .upsert_split_transition = record });
        }
        for (plan.merge_upserts) |record| try commands.append(self.cluster.alloc, .{ .upsert_merge_transition = record });
        for (plan.placement_removals) |record| {
            if (!containsProjectedPlacementIntentGroup(projected_intents, record.group_id)) continue;
            try commands.append(self.cluster.alloc, .{ .remove_replica_intent = .{
                .group_id = record.group_id,
                .local_node_id = record.local_node_id,
                .expected_metadata_version = record.expected_metadata_version,
            } });
        }
        for (plan.table_removals) |table_id| {
            const store = self.sim().runtime.svc.host.owned_metadata_store orelse
                return error.MissingMetadataStore;
            const fence = try store.getTableTransitionFence(
                self.cluster.metadata_group_id,
                table_id,
            );
            if (fence.active()) return error.TableTransitionActive;
            try commands.append(self.cluster.alloc, .{ .remove_table = .{
                .table_id = table_id,
                .expected_transition_generation = fence.generation,
            } });
        }
        for (plan.range_removals) |group_id| try commands.append(self.cluster.alloc, .{ .remove_range = .{ .group_id = group_id } });
        for (plan.split_removals) |transition_id| try commands.append(self.cluster.alloc, .{ .remove_split_transition = .{ .transition_id = transition_id } });
        for (plan.merge_removals) |transition_id| try commands.append(self.cluster.alloc, .{ .remove_merge_transition = .{ .transition_id = transition_id } });
        if (plan.clear_reallocation_request) |expected| try commands.append(self.cluster.alloc, .{
            .remove_reallocation_request = .{ .expected_request_id = expected },
        });

        try self.proposeTransitionCommands(commands.items);
    }

    pub fn getProjectedReallocationRequest(self: MetadataHttpNodeVopr) !?metadata_mod.ReallocationRequestRecord {
        const store = self.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return try store.getReallocationRequest(self.cluster.metadata_group_id);
    }

    pub fn reconcileOnce(self: MetadataHttpNodeVopr, loop: *metadata_control_loop.MetadataControlLoop) !metadata_control_loop.ReconcileSummary {
        return try loop.reconcileOnce(self);
    }

    fn proposeTransitionCommands(self: MetadataHttpNodeVopr, commands: []const metadata_storage.TransitionCommand) anyerror!void {
        return self.proposeInTerm(commands, null, .{});
    }

    fn proposeInTerm(self: MetadataHttpNodeVopr, commands: []const metadata_storage.TransitionCommand, term: ?u64, request: StatementRequest) anyerror!void {
        if (commands.len == 0) return;

        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();

        self.cluster.metadata_proposal_in_flight += 1;
        defer self.cluster.metadata_proposal_in_flight -= 1;
        var operation_may_have_been_admitted = false;

        // A composed deployment can report several data-server status changes
        // at once. Concurrent proposals are valid, but concurrent attempts to
        // recover an absent leader are not useful: each forced campaign raises
        // a different term and the otherwise healthy quorum can livelock. One
        // caller owns forced campaigns while every caller continues stepping
        // the quorum and retrying its own proposal.
        const owns_leader_recovery = self.cluster.metadata_leader_recovery_in_flight.cmpxchgStrong(
            false,
            true,
            .acq_rel,
            .acquire,
        ) == null;
        defer if (owns_leader_recovery)
            self.cluster.metadata_leader_recovery_in_flight.store(false, .release);

        for (commands) |command| {
            const encoded = metadata_storage.encodeTransitionCommand(self.cluster.alloc, command) catch |err|
                return voprMutationError(err, operation_may_have_been_admitted);
            defer self.cluster.alloc.free(encoded);

            var attempts: usize = 0;
            command_retry: while (attempts < 8) : (attempts += 1) {
                request.ensureActive() catch |err| return voprMutationError(err, operation_may_have_been_admitted);
                const target_index = self.cluster.currentMetadataLeaderIndex() orelse {
                    if (term != null) return voprMutationError(error.NotLeader, operation_may_have_been_admitted);
                    // Nested/concurrent callers must not advance every
                    // election clock while the recovery owner is trying to
                    // establish one candidate. Their mutation is retryable;
                    // returning preserves the single-owner election schedule.
                    if (!owns_leader_recovery) return error.NotLeader;
                    // A single, up-to-date candidate breaks synchronized
                    // election ties without continuously advancing terms on
                    // different replicas.
                    _ = self.cluster.campaignBestMetadataCandidate() catch |err| switch (err) {
                        error.UnknownGroup => false,
                        else => return voprMutationError(err, operation_may_have_been_admitted),
                    };
                    for (0..16) |_| {
                        self.cluster.stepAll() catch |err|
                            return voprMutationError(err, operation_may_have_been_admitted);
                        if (self.cluster.currentMetadataLeaderIndex() != null) continue :command_retry;
                    }
                    continue;
                };

                const leader_status = self.cluster.cluster.node(target_index).raftStatus(self.cluster.metadata_group_id) orelse {
                    self.cluster.stepAll() catch |err|
                        return voprMutationError(err, operation_may_have_been_admitted);
                    continue;
                };
                if (term) |expected| {
                    if (target_index != self.index or leader_status.soft.role != .leader or leader_status.hard.current_term != expected)
                        return voprMutationError(error.NotLeader, operation_may_have_been_admitted);
                }
                const proposal_index = leader_status.last_index + 1;
                self.cluster.node(target_index).sim().propose(self.cluster.metadata_group_id, encoded) catch |err| switch (err) {
                    error.NotLeader => {
                        self.cluster.stepAll() catch |step_err|
                            return voprMutationError(step_err, operation_may_have_been_admitted);
                        continue;
                    },
                    else => return voprMutationError(err, operation_may_have_been_admitted),
                };
                operation_may_have_been_admitted = true;

                // `propose` only appends locally. Do not report success until
                // the exact index assigned by that leader is committed and
                // applied; otherwise a stale leader can acknowledge a command
                // that is subsequently overwritten.
                for (0..16) |_| {
                    request.ensureActive() catch |err| return voprMutationError(err, operation_may_have_been_admitted);
                    self.cluster.stepAll() catch |err|
                        return voprMutationError(err, operation_may_have_been_admitted);
                    const raft_status = self.cluster.cluster.node(target_index).raftStatus(self.cluster.metadata_group_id) orelse break;
                    if (raft_status.soft.role != .leader or raft_status.hard.current_term != leader_status.hard.current_term) break;
                    if (raft_status.hard.commit_index >= proposal_index and raft_status.applied_index >= proposal_index) {
                        if (self.cluster.metadata_proposal_post_apply_failure) |post_apply_failure| {
                            self.cluster.metadata_proposal_post_apply_failure = null;
                            return voprMutationError(post_apply_failure, operation_may_have_been_admitted);
                        }
                        break :command_retry;
                    }
                }
                if (term != null) return error.MetadataMutationOutcomeUnknown;
            } else {
                for (self.cluster.cluster.nodes, 0..) |*node, index| {
                    if (node.raftStatus(self.cluster.metadata_group_id)) |raft_status| {
                        std.debug.print(
                            "metadata proposal exhausted node={d} id={d} role={s} term={d} leader={?d} commit={d} applied={d} voters={any}\n",
                            .{ index, raft_status.id, @tagName(raft_status.soft.role), raft_status.hard.current_term, raft_status.soft.leader_id, raft_status.hard.commit_index, raft_status.applied_index, raft_status.conf_state.voters },
                        );
                    } else {
                        std.debug.print("metadata proposal exhausted node={d} status=absent\n", .{index});
                    }
                }
                return voprMutationError(error.NotLeader, operation_may_have_been_admitted);
            }
        }

        const settle_rounds = if (commandsOnlyReconcileLease(commands))
            @as(usize, 1)
        else
            @max(@as(usize, 4), @min(commands.len * 2, @as(usize, 16)));
        var rounds: usize = 0;
        while (rounds < settle_rounds) : (rounds += 1) {
            request.ensureActive() catch |err| return voprMutationError(err, operation_may_have_been_admitted);
            self.cluster.stepAll() catch |err|
                return voprMutationError(err, operation_may_have_been_admitted);
        }
    }

    fn voprMutationError(err: anyerror, operation_may_have_been_admitted: bool) anyerror {
        if (!operation_may_have_been_admitted) return err;
        std.log.warn(
            "simulated metadata mutation outcome became ambiguous after admission err={s}",
            .{@errorName(err)},
        );
        return error.MetadataMutationOutcomeUnknown;
    }

    fn commandsOnlyReconcileLease(commands: []const metadata_storage.TransitionCommand) bool {
        for (commands) |command| switch (command) {
            .upsert_reconcile_lease, .remove_reconcile_lease => {},
            else => return false,
        };
        return true;
    }

    pub fn reconcileOnceIfLeaseHeld(self: MetadataHttpNodeVopr, loop: *metadata_control_loop.MetadataControlLoop) !?metadata_control_loop.ReconcileSummary {
        if (!self.cluster.reconcile_leases[self.index].stats().held_by_local) return null;
        var rounds: usize = 0;
        while (rounds < 32) : (rounds += 1) {
            const has_reconcile_lease = try self.cluster.ensureReconcileLease(self.index);
            if (has_reconcile_lease) return try loop.reconcileOnce(self);
            try self.cluster.stepAll();
        }
        return null;
    }

    pub fn reconcileOnceEnsuringLease(self: MetadataHttpNodeVopr, loop: *metadata_control_loop.MetadataControlLoop) !metadata_control_loop.ReconcileSummary {
        const target = currentMetadataMutationNode(self);
        var rounds: usize = 0;
        while (rounds < 32) : (rounds += 1) {
            if (target.cluster.reconcile_leases[target.index].stats().held_by_local) {
                return try loop.reconcileOnce(target);
            }
            const has_reconcile_lease = try target.cluster.ensureReconcileLease(target.index);
            if (has_reconcile_lease) return try loop.reconcileOnce(target);
            try target.cluster.stepAll();
        }
        return error.ReconcileLeaseNotHeld;
    }
};

const MetadataLeaderProgressContext = struct {
    index: ?usize = null,
};

const MetadataGroupStatusProgressContext = struct {
    group_id: u64,
    desired: raft_host.HostedReplicaStatus,
};

const MetadataNodeGroupStatusProgressContext = struct {
    index: usize,
    group_id: u64,
    desired: raft_host.HostedReplicaStatus,
};

const MetadataGroupStatusCountProgressContext = struct {
    group_id: u64,
    desired: raft_host.HostedReplicaStatus,
    expected_count: usize,
};

const MetadataGroupStatusMinimumProgressContext = struct {
    group_id: u64,
    desired: raft_host.HostedReplicaStatus,
    minimum_count: usize,
};

const MetadataSplitTransitionProgressContext = struct {
    transition_id: u64,
};

const MetadataMergeTransitionProgressContext = struct {
    transition_id: u64,
};

const MetadataSplitTransitionFinalizedProgressContext = struct {
    transition_id: u64,
    observer_index: ?usize = null,
    fallback_index: usize,
};

const MetadataSplitFinalizedOrGroupReadyProgressContext = struct {
    transition_id: u64,
    group_id: u64,
    fallback_index: usize,
    group_index: ?usize = null,
    finalized: bool = false,
};

const MetadataMergeTransitionFinalizedProgressContext = struct {
    transition_id: u64,
    observer_index: ?usize = null,
    fallback_index: usize,
};

/// Serializes every mutation of the deterministic cluster scheduler while
/// allowing the scheduler's reconcile path to advance itself recursively on
/// the same OS thread. A plain mutex cannot be used here: `stepAll` may renew a
/// reconcile lease, whose proposal waits for another scheduler round.
const VoprSchedulerGate = struct {
    mutex: std.Io.Mutex = .init,
    owner_thread_id: std.atomic.Value(u64) = .init(0),
    owner_valid: std.atomic.Value(bool) = .init(false),
    contentions: std.atomic.Value(u64) = .init(0),
    depth: usize = 0,

    fn currentThreadId() u64 {
        return @intCast(std.Thread.getCurrentId());
    }

    fn lock(self: *@This()) void {
        const thread_id = currentThreadId();
        if (self.owner_valid.load(.acquire)) {
            if (self.owner_thread_id.load(.monotonic) == thread_id) {
                self.depth += 1;
                return;
            }
            _ = self.contentions.fetchAdd(1, .monotonic);
        }

        self.mutex.lockUncancelable(std.Options.debug_io);
        std.debug.assert(!self.owner_valid.load(.acquire));
        self.owner_thread_id.store(thread_id, .monotonic);
        self.depth = 1;
        self.owner_valid.store(true, .release);
    }

    fn unlock(self: *@This()) void {
        const thread_id = currentThreadId();
        std.debug.assert(self.owner_valid.load(.acquire));
        std.debug.assert(self.owner_thread_id.load(.monotonic) == thread_id);
        std.debug.assert(self.depth > 0);
        self.depth -= 1;
        if (self.depth != 0) return;

        self.owner_valid.store(false, .release);
        self.mutex.unlock(std.Options.debug_io);
    }
};

pub const MetadataHttpClusterVopr = struct {
    pub const DataPlaneOwnership = enum {
        /// Metadata and data replicas are co-located in the managed-host
        /// simulation. This remains the default for focused metadata tests.
        co_located,
        /// Only the metadata group is materialized by this harness. Projected
        /// data placements remain authoritative metadata, but production
        /// DataServer owners consume and report them instead of creating
        /// shadow replicas in the metadata processes.
        external,
    };

    alloc: std.mem.Allocator,
    metadata_group_id: u64,
    cluster: raft_vopr.ManagedHttpClusterSimulation,
    virtual_network: *raft_vopr.VirtualHttpNetwork,
    reconcile_leases: []metadata_reconcile_lease.State,
    pending_reconcile_leases: []?metadata_reconcile_lease.ReconcileLeaseRecord,
    pending_reconcile_lease_retry_at_ms: []u64,
    pending_cluster_nodes: []bool,
    pending_cluster_node_retry_at_ms: []u64,
    pending_cluster_stores: []bool,
    pending_cluster_store_retry_at_ms: []u64,
    placement_intent_hashes: []u64,
    placement_intent_hash_valid: []bool,
    backend_runtimes: []db_mod.background_runtime.BackendRuntimeHandle,
    linearizable_read_drivers: []PublicApiLinearizableReadDriver,
    restart_in_progress: []bool,
    teardown_requested: bool = false,
    manual_clock: *platform_clock.ManualClock,
    scheduler_gate: VoprSchedulerGate = .{},
    reconcile_lease_update_in_flight: bool = false,
    metadata_proposal_in_flight: usize = 0,
    metadata_leader_recovery_in_flight: std.atomic.Value(bool) = .init(false),
    metadata_proposal_post_apply_failure: ?anyerror = null,
    next_reallocation_request_id: u128 = 1,
    statements: ?StatementRuntime = null,
    data_plane_ownership: DataPlaneOwnership = .co_located,
    /// Borrowed production RPC adapter when data groups live in external owners.
    external_shard_db_adapter: ?metadata_mod.ShardDbAdapter = null,

    pub const ProgressPredicate = *const fn (*MetadataHttpClusterVopr, *anyopaque) anyerror!bool;
    const min_pending_reconcile_lease_retry_ms: u64 = 250;
    const pending_cluster_publish_retry_ms: u64 = 250;

    pub fn init(
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        configs: []const raft_vopr.ManagedHttpHostSimulationConfig,
        deps: []const raft_vopr.ManagedHttpHostSimulationDeps,
    ) !MetadataHttpClusterVopr {
        return initWithFilesystemIo(alloc, metadata_group_id, configs, deps, std.testing.io);
    }

    pub fn initWithFilesystemIo(
        alloc: std.mem.Allocator,
        metadata_group_id: u64,
        configs: []const raft_vopr.ManagedHttpHostSimulationConfig,
        deps: []const raft_vopr.ManagedHttpHostSimulationDeps,
        filesystem_io: std.Io,
    ) !MetadataHttpClusterVopr {
        const manual_clock = try alloc.create(platform_clock.ManualClock);
        errdefer alloc.destroy(manual_clock);
        manual_clock.* = .{};
        manual_clock.setRealtimeNs(1_000 * std.time.ns_per_ms);

        const reconcile_leases = try alloc.alloc(metadata_reconcile_lease.State, configs.len);
        errdefer {
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        const pending_reconcile_leases = try alloc.alloc(?metadata_reconcile_lease.ReconcileLeaseRecord, configs.len);
        errdefer {
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(pending_reconcile_leases, null);
        const pending_reconcile_lease_retry_at_ms = try alloc.alloc(u64, configs.len);
        errdefer {
            alloc.free(pending_reconcile_lease_retry_at_ms);
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(pending_reconcile_lease_retry_at_ms, 0);
        const pending_cluster_nodes = try alloc.alloc(bool, configs.len);
        errdefer {
            alloc.free(pending_cluster_nodes);
            alloc.free(pending_reconcile_lease_retry_at_ms);
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(pending_cluster_nodes, false);
        const pending_cluster_node_retry_at_ms = try alloc.alloc(u64, configs.len);
        errdefer {
            alloc.free(pending_cluster_node_retry_at_ms);
            alloc.free(pending_cluster_nodes);
            alloc.free(pending_reconcile_lease_retry_at_ms);
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(pending_cluster_node_retry_at_ms, 0);
        const pending_cluster_stores = try alloc.alloc(bool, configs.len);
        errdefer {
            alloc.free(pending_cluster_stores);
            alloc.free(pending_cluster_node_retry_at_ms);
            alloc.free(pending_cluster_nodes);
            alloc.free(pending_reconcile_lease_retry_at_ms);
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(pending_cluster_stores, false);
        const pending_cluster_store_retry_at_ms = try alloc.alloc(u64, configs.len);
        errdefer {
            alloc.free(pending_cluster_store_retry_at_ms);
            alloc.free(pending_cluster_stores);
            alloc.free(pending_cluster_node_retry_at_ms);
            alloc.free(pending_cluster_nodes);
            alloc.free(pending_reconcile_lease_retry_at_ms);
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(pending_cluster_store_retry_at_ms, 0);
        const placement_intent_hashes = try alloc.alloc(u64, configs.len);
        errdefer {
            alloc.free(placement_intent_hashes);
            alloc.free(pending_cluster_store_retry_at_ms);
            alloc.free(pending_cluster_stores);
            alloc.free(pending_cluster_node_retry_at_ms);
            alloc.free(pending_cluster_nodes);
            alloc.free(pending_reconcile_lease_retry_at_ms);
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(placement_intent_hashes, 0);
        const placement_intent_hash_valid = try alloc.alloc(bool, configs.len);
        errdefer {
            alloc.free(placement_intent_hash_valid);
            alloc.free(placement_intent_hashes);
            alloc.free(pending_cluster_store_retry_at_ms);
            alloc.free(pending_cluster_stores);
            alloc.free(pending_cluster_node_retry_at_ms);
            alloc.free(pending_cluster_nodes);
            alloc.free(pending_reconcile_lease_retry_at_ms);
            alloc.free(pending_reconcile_leases);
            alloc.free(reconcile_leases);
            alloc.destroy(manual_clock);
        }
        @memset(placement_intent_hash_valid, false);
        const backend_runtimes = try alloc.alloc(db_mod.background_runtime.BackendRuntimeHandle, configs.len);
        var backend_runtime_count: usize = 0;
        errdefer {
            for (backend_runtimes[0..backend_runtime_count]) |*runtime| runtime.deinit();
            alloc.free(backend_runtimes);
        }
        for (backend_runtimes, deps) |*runtime, dep| {
            runtime.* = try db_mod.background_runtime.BackendRuntimeHandle.init(alloc, .{
                .backend = .manual,
                .borrowed_io = if (dep.borrowed_io) |io| .{ .general = io } else null,
                .filesystem_io = filesystem_io,
            });
            backend_runtime_count += 1;
        }
        for (configs, 0..) |cfg, i| {
            reconcile_leases[i] = metadata_reconcile_lease.State.init(cfg.host.http.host.local_node_id, .{
                .lease_ttl_ms = 2_000,
                .clock = manual_clock.clock(),
            });
        }
        const linearizable_read_drivers = try alloc.alloc(PublicApiLinearizableReadDriver, configs.len);
        errdefer alloc.free(linearizable_read_drivers);
        const vopr_deps = try alloc.dupe(raft_vopr.ManagedHttpHostSimulationDeps, deps);
        defer alloc.free(vopr_deps);
        for (vopr_deps, linearizable_read_drivers, 0..) |*dep, *driver, index| {
            driver.* = .{
                .node_index = index,
                .downstream = dep.host.read_state_observer,
            };
            dep.host.read_state_observer = driver.observer();
        }
        var raft_cluster = try raft_vopr.ManagedHttpClusterSimulation.init(alloc, configs, vopr_deps);
        errdefer raft_cluster.deinit();
        const restart_in_progress = try alloc.alloc(bool, configs.len);
        errdefer alloc.free(restart_in_progress);
        @memset(restart_in_progress, false);
        var cluster = MetadataHttpClusterVopr{
            .alloc = alloc,
            .metadata_group_id = metadata_group_id,
            .virtual_network = raft_cluster.network,
            .cluster = raft_cluster,
            .reconcile_leases = reconcile_leases,
            .pending_reconcile_leases = pending_reconcile_leases,
            .pending_reconcile_lease_retry_at_ms = pending_reconcile_lease_retry_at_ms,
            .pending_cluster_nodes = pending_cluster_nodes,
            .pending_cluster_node_retry_at_ms = pending_cluster_node_retry_at_ms,
            .pending_cluster_stores = pending_cluster_stores,
            .pending_cluster_store_retry_at_ms = pending_cluster_store_retry_at_ms,
            .placement_intent_hashes = placement_intent_hashes,
            .placement_intent_hash_valid = placement_intent_hash_valid,
            .backend_runtimes = backend_runtimes,
            .linearizable_read_drivers = linearizable_read_drivers,
            .restart_in_progress = restart_in_progress,
            .manual_clock = manual_clock,
            .reconcile_lease_update_in_flight = false,
            .metadata_proposal_in_flight = 0,
            .metadata_leader_recovery_in_flight = .init(false),
        };
        try cluster.registerVirtualNodes();
        return cluster;
    }

    pub fn deinit(self: *MetadataHttpClusterVopr) void {
        self.cluster.deinit();
        self.alloc.free(self.restart_in_progress);
        self.alloc.free(self.reconcile_leases);
        self.alloc.free(self.pending_reconcile_leases);
        self.alloc.free(self.pending_reconcile_lease_retry_at_ms);
        self.alloc.free(self.pending_cluster_nodes);
        self.alloc.free(self.pending_cluster_node_retry_at_ms);
        self.alloc.free(self.pending_cluster_stores);
        self.alloc.free(self.pending_cluster_store_retry_at_ms);
        self.alloc.free(self.placement_intent_hashes);
        self.alloc.free(self.placement_intent_hash_valid);
        self.alloc.free(self.linearizable_read_drivers);
        for (self.backend_runtimes) |*runtime| runtime.deinit();
        self.alloc.free(self.backend_runtimes);
        self.alloc.destroy(self.manual_clock);
        self.* = undefined;
    }

    pub fn startAll(self: *MetadataHttpClusterVopr) !void {
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        for (self.linearizable_read_drivers) |*driver| driver.cluster = self;
        try self.registerVirtualNodes();
    }

    /// Selects who owns projected data replicas. Call this before publishing
    /// any data placement when composing production DataServers with the real
    /// metadata quorum.
    pub fn setDataPlaneOwnership(
        self: *MetadataHttpClusterVopr,
        ownership: DataPlaneOwnership,
    ) void {
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        if (ownership == .external and self.data_plane_ownership != .external) {
            for (0..self.cluster.nodes.len) |index| {
                if (!self.cluster.node_live[index]) continue;
                self.cluster.node(index).disableTransitionOps();
            }
        }
        self.data_plane_ownership = ownership;
        @memset(self.placement_intent_hash_valid, false);
    }

    pub fn stopAll(self: *MetadataHttpClusterVopr) void {
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        self.cluster.stopAll();
    }

    /// Close every current transport while preserving the restart owner's
    /// right to finish constructing its replacement. A restart that was
    /// already in flight closes that replacement before it returns.
    pub fn beginTeardown(self: *MetadataHttpClusterVopr) void {
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        if (self.teardown_requested) return;
        self.teardown_requested = true;
        if (self.statements) |*state| state.canceled.store(true, .release);
        for (self.cluster.nodes, 0..) |*host, index| {
            if (self.cluster.node_live[index] and !self.restart_in_progress[index]) host.runtime.svc.beginTransportShutdown();
        }
    }

    pub fn node(self: *MetadataHttpClusterVopr, index: usize) MetadataHttpNodeVopr {
        return .{ .cluster = self, .index = index };
    }

    /// Break deterministic election lockstep without inventing authority.
    /// Campaign the freshest follower with a quorum path, then let the Raft
    /// driver deliver its vote responses. Leave an ongoing reachable vote
    /// alone; Raft's election timer owns any retry it needs.
    pub fn campaignBestMetadataCandidate(self: *MetadataHttpClusterVopr) !bool {
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        if (self.currentMetadataLeaderIndex() != null) return false;
        var skipped = std.ArrayListUnmanaged(usize).empty;
        defer skipped.deinit(self.alloc);
        while (skipped.items.len < self.cluster.nodes.len) {
            const candidate_index = bestMetadataElectionCandidateIndexLocked(self, skipped.items) orelse {
                if (skipped.items.len == 0 and self.firstMetadataReplicaIndex() == null) return error.UnknownGroup;
                return false;
            };
            const status = self.cluster.node(candidate_index).raftStatus(self.metadata_group_id) orelse
                return error.UnknownGroup;
            switch (status.soft.role) {
                // Restarting a vote discards the candidate's pending replies.
                .pre_candidate, .candidate => return false,
                .leader => {
                    // This local leader lacks quorum support; try another replica.
                    try skipped.append(self.alloc, candidate_index);
                    continue;
                },
                .follower => {},
            }
            self.cluster.node(candidate_index).campaignGroup(self.metadata_group_id) catch |err| switch (err) {
                // A committed membership change may make an applied voter
                // ineligible. Try the next freshest follower instead.
                error.NotPromotable => {
                    try skipped.append(self.alloc, candidate_index);
                    continue;
                },
                else => return err,
            };
            return true;
        }
        return false;
    }

    pub fn backendRuntime(self: *MetadataHttpClusterVopr, index: usize) *db_mod.background_runtime.BackendRuntime {
        return self.backend_runtimes[index].ptr();
    }

    /// Give a suspended wire delivery time to complete before advancing
    /// elections. Skip the round if a nested call would wait on itself.
    fn waitForSerializedDrain(self: *MetadataHttpClusterVopr) !bool {
        if (!self.virtual_network.serializedDrainBusy()) return true;
        const io = self.backendRuntime(0).io() orelse return false;
        for (0..4096) |_| {
            try io.sleep(.fromMilliseconds(1), .awake);
            if (!self.virtual_network.serializedDrainBusy()) return true;
        }
        return false;
    }

    // The caller holds the scheduler gate and the ReadIndex mutex. External
    // split actions request a fresh source grant through this same driver.
    // Let the independent scheduler own those actions and all Raft ticks.
    fn stepReadIndexLocked(self: *MetadataHttpClusterVopr) !void {
        if (self.data_plane_ownership != .external) return self.stepAll();
        if (!try self.waitForSerializedDrain()) return;
        for (self.cluster.node_live) |live| if (!live) return error.SimulationNodeUnavailable;
        _ = try self.virtual_network.drainDue(null);
        for (0..self.cluster.nodes.len) |i| {
            try self.cluster.node(i).runtime.svc.runRaftProgressOnly();
            _ = try self.virtual_network.drainDue(null);
        }
        _ = try self.virtual_network.advanceTicks(1);
    }

    pub fn stepAll(self: *MetadataHttpClusterVopr) anyerror!void {
        if (!try self.waitForSerializedDrain()) return;
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        for (self.cluster.node_live) |live| if (!live) return error.SimulationNodeUnavailable;
        self.manual_clock.advanceMs(100);
        _ = try self.virtual_network.drainDue(null);
        for (0..self.cluster.nodes.len) |i| {
            try self.refreshOwnedMetadataRuntimes(i);
        }
        for (0..self.cluster.nodes.len) |i| {
            _ = try self.cluster.node(i).stepOnce();
            _ = try self.virtual_network.drainDue(null);
            try self.refreshOwnedMetadataRuntimes(i);
        }
        _ = try self.virtual_network.advanceTicks(1);
        for (0..self.cluster.nodes.len) |i| {
            try self.refreshOwnedMetadataRuntimes(i);
        }
    }

    /// One atomic node round for the VOPR scheduler. Network delivery and time
    /// advancement are intentionally separate transitions.
    pub fn stepNode(self: *MetadataHttpClusterVopr, index: usize) anyerror!void {
        if (index >= self.cluster.nodes.len) return error.InvalidNodeIndex;
        if (!self.cluster.node_live[index]) return error.SimulationNodeUnavailable;
        try self.refreshOwnedMetadataRuntimes(index);
        _ = try self.cluster.node(index).stepOnce();
        try self.refreshOwnedMetadataRuntimes(index);
    }

    pub fn advanceVoprTime(self: *MetadataHttpClusterVopr, ticks: u64) void {
        self.manual_clock.advanceMs(ticks *| 100);
        self.virtual_network.advanceClockTicks(ticks);
    }

    pub fn stepAllExcept(self: *MetadataHttpClusterVopr, stalled_index: usize) anyerror!void {
        if (!try self.waitForSerializedDrain()) return;
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        std.debug.assert(stalled_index < self.cluster.nodes.len);
        for (self.cluster.node_live, 0..) |live, index| if (index != stalled_index and !live) return error.SimulationNodeUnavailable;
        self.manual_clock.advanceMs(100);
        _ = try self.virtual_network.drainDue(null);
        for (0..self.cluster.nodes.len) |i| {
            if (i == stalled_index) continue;
            try self.refreshOwnedMetadataRuntimes(i);
        }
        for (0..self.cluster.nodes.len) |i| {
            if (i == stalled_index) continue;
            _ = try self.cluster.node(i).stepOnce();
            _ = try self.virtual_network.drainDue(null);
            try self.refreshOwnedMetadataRuntimes(i);
        }
        _ = try self.virtual_network.advanceTicks(1);
        for (0..self.cluster.nodes.len) |i| {
            if (i == stalled_index) continue;
            try self.refreshOwnedMetadataRuntimes(i);
        }
    }

    pub fn runUntil(
        self: *MetadataHttpClusterVopr,
        max_rounds: usize,
        context: *anyopaque,
        predicate: ProgressPredicate,
    ) !bool {
        var rounds: usize = 0;
        while (rounds < max_rounds) : (rounds += 1) {
            // Predicates may inspect every node before stepAll has a chance
            // to reject a slot left empty by a failed replacement.
            for (self.cluster.node_live) |live| if (!live) return error.SimulationNodeUnavailable;
            if (try predicate(self, context)) return true;
            try self.stepAll();
        }
        for (self.cluster.node_live) |live| if (!live) return error.SimulationNodeUnavailable;
        return try predicate(self, context);
    }

    pub fn assertProgress(
        self: *MetadataHttpClusterVopr,
        label: []const u8,
        max_rounds: usize,
        context: *anyopaque,
        predicate: ProgressPredicate,
    ) !void {
        if (try self.runUntil(max_rounds, context, predicate)) return;
        std.debug.print("metadata cluster VOPR progress timeout label={s} rounds={d}\n", .{ label, max_rounds });
        return error.VoprProgressTimeout;
    }

    pub fn restartNode(self: *MetadataHttpClusterVopr, index: usize) !void {
        if (self.statements) |*state| state.owners.lockUncancelable(state.io);
        defer if (self.statements) |*state| state.owners.unlock(state.io);
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        if (index >= self.cluster.nodes.len) return error.InvalidNodeIndex;
        if (self.teardown_requested) return error.Canceled;
        self.restart_in_progress[index] = true;
        defer self.restart_in_progress[index] = false;
        try self.cluster.restartNode(index);
        if (self.teardown_requested) {
            self.cluster.nodes[index].runtime.svc.beginTransportShutdown();
            return error.Canceled;
        }
        if (self.data_plane_ownership == .external) self.cluster.node(index).disableTransitionOps();
        self.reconcile_leases[index] = metadata_reconcile_lease.State.init(self.cluster.configs[index].host.http.host.local_node_id, .{
            .lease_ttl_ms = 2_000,
            .clock = self.manual_clock.clock(),
        });
        self.pending_reconcile_leases[index] = null;
        self.pending_reconcile_lease_retry_at_ms[index] = 0;
        self.pending_cluster_nodes[index] = false;
        self.pending_cluster_node_retry_at_ms[index] = 0;
        self.pending_cluster_stores[index] = false;
        self.pending_cluster_store_retry_at_ms[index] = 0;
        self.placement_intent_hash_valid[index] = false;
    }

    pub fn waitForMetadataLeader(self: *MetadataHttpClusterVopr, max_rounds: usize) !?usize {
        var ctx = MetadataLeaderProgressContext{};
        if (try self.runUntil(max_rounds, &ctx, metadataLeaderProgressPredicate)) return ctx.index;
        return null;
    }

    pub fn currentMetadataLeaderIndex(self: *MetadataHttpClusterVopr) ?usize {
        return bestMetadataLeaderIndex(self);
    }

    fn currentMetadataLeaseHolderIndex(self: *MetadataHttpClusterVopr) ?usize {
        for (self.reconcile_leases, 0..) |lease, index| {
            if (lease.stats().held_by_local) return index;
        }
        return null;
    }

    fn firstMetadataReplicaIndex(self: *MetadataHttpClusterVopr) ?usize {
        for (self.cluster.nodes, 0..) |*sim, index| {
            if (!self.cluster.node_live[index]) continue;
            if (sim.raftStatus(self.metadata_group_id) != null) return index;
        }
        return null;
    }

    pub fn waitForGroupStatus(self: *MetadataHttpClusterVopr, group_id: u64, desired: raft_host.HostedReplicaStatus, max_rounds: usize) !bool {
        var ctx = MetadataGroupStatusProgressContext{
            .group_id = group_id,
            .desired = desired,
        };
        return try self.runUntil(max_rounds, &ctx, metadataGroupStatusProgressPredicate);
    }

    pub fn waitForNodeGroupStatus(
        self: *MetadataHttpClusterVopr,
        index: usize,
        group_id: u64,
        desired: raft_host.HostedReplicaStatus,
        max_rounds: usize,
    ) !bool {
        if (index >= self.cluster.nodes.len) return error.InvalidNodeIndex;
        var ctx = MetadataNodeGroupStatusProgressContext{
            .index = index,
            .group_id = group_id,
            .desired = desired,
        };
        return try self.runUntil(max_rounds, &ctx, metadataNodeGroupStatusProgressPredicate);
    }

    pub fn countGroupStatus(self: *MetadataHttpClusterVopr, group_id: u64, desired: raft_host.HostedReplicaStatus) usize {
        var count: usize = 0;
        for (self.cluster.nodes, self.cluster.node_live) |*sim, live| {
            if (!live) continue;
            if (sim.status(group_id) == desired) count += 1;
        }
        return count;
    }

    pub fn waitForGroupStatusCount(
        self: *MetadataHttpClusterVopr,
        group_id: u64,
        desired: raft_host.HostedReplicaStatus,
        expected_count: usize,
        max_rounds: usize,
    ) !bool {
        var ctx = MetadataGroupStatusCountProgressContext{
            .group_id = group_id,
            .desired = desired,
            .expected_count = expected_count,
        };
        return try self.runUntil(max_rounds, &ctx, metadataGroupStatusCountProgressPredicate);
    }

    pub fn waitForGroupStatusCountAtLeast(
        self: *MetadataHttpClusterVopr,
        group_id: u64,
        desired: raft_host.HostedReplicaStatus,
        minimum_count: usize,
        max_rounds: usize,
    ) !bool {
        var ctx = MetadataGroupStatusMinimumProgressContext{
            .group_id = group_id,
            .desired = desired,
            .minimum_count = minimum_count,
        };
        return try self.runUntil(max_rounds, &ctx, metadataGroupStatusMinimumProgressPredicate);
    }

    pub fn bootstrapMetadataReplicas(self: *MetadataHttpClusterVopr) !void {
        const node_count = self.cluster.nodes.len;
        const base_uris = try self.alloc.alloc([]u8, node_count);
        defer {
            for (base_uris) |uri| self.alloc.free(uri);
            self.alloc.free(base_uris);
        }
        for (0..self.cluster.nodes.len) |i| base_uris[i] = try self.nodeBaseUri(self.alloc, i);

        for (self.cluster.nodes, 0..) |*sim, i| {
            var updates = std.ArrayListUnmanaged(raft_metadata_apply.AppliedMetadataChange).empty;
            defer updates.deinit(self.alloc);

            const peer_node_ids = try self.alloc.alloc(u64, node_count - 1);
            var peer_index: usize = 0;
            errdefer self.alloc.free(peer_node_ids);
            for (0..node_count) |j| {
                if (j == i) continue;
                peer_node_ids[peer_index] = self.cluster.configs[j].host.http.host.local_node_id;
                peer_index += 1;
            }

            try updates.append(self.alloc, .{
                .upsert_replica_intent = .{
                    .record = .{
                        .group_id = self.metadata_group_id,
                        .replica_id = @as(u64, @intCast(i + 1)),
                        .local_node_id = self.cluster.configs[i].host.http.host.local_node_id,
                        .bootstrap_mode = .empty,
                    },
                    .peer_node_ids = peer_node_ids,
                },
            });
            defer if (updates.items.len > 0 and updates.items[0] == .upsert_replica_intent) self.alloc.free(updates.items[0].upsert_replica_intent.peer_node_ids);

            for (0..node_count) |j| {
                if (j == i) continue;
                try updates.append(self.alloc, .{
                    .upsert_peer_route = .{
                        .group_id = self.metadata_group_id,
                        .node_id = self.cluster.configs[j].host.http.host.local_node_id,
                        .endpoints = &.{.{
                            .protocol = .http,
                            .address = base_uris[j],
                            .metadata = "",
                        }},
                    },
                });
            }

            try sim.applyBatch(updates.items);
        }

        var rounds: usize = 0;
        while (rounds < 8 and self.firstMetadataReplicaIndex() == null) : (rounds += 1) try self.stepAll();
    }

    pub fn publishClusterNodes(self: *MetadataHttpClusterVopr, proposer_index: usize) !void {
        const proposer = self.node(proposer_index);
        const projected_nodes = try proposer.listProjectedNodes(self.alloc);
        defer proposer.freeProjectedNodes(self.alloc, projected_nodes);
        const now_ms = self.manual_clock.clock().nowRealtimeMs();

        var changed = false;
        for (self.cluster.configs, 0..) |cfg, i| {
            const present = containsProjectedBootstrapNode(
                projected_nodes,
                cfg.host.http.host.local_node_id,
                "data",
            );
            if (present) {
                self.pending_cluster_nodes[i] = false;
                self.pending_cluster_node_retry_at_ms[i] = 0;
                continue;
            }
            if (self.pending_cluster_nodes[i] and self.pending_cluster_node_retry_at_ms[i] > now_ms) continue;
            try proposer.upsertNode(.{
                .node_id = cfg.host.http.host.local_node_id,
                .role = "data",
            });
            self.pending_cluster_nodes[i] = true;
            self.pending_cluster_node_retry_at_ms[i] = now_ms + pending_cluster_publish_retry_ms;
            changed = true;
        }
        if (changed) try self.stepAll();
    }

    pub fn publishClusterStores(self: *MetadataHttpClusterVopr, proposer_index: usize) !void {
        const proposer = self.node(proposer_index);
        const projected_stores = try proposer.listProjectedStores(self.alloc);
        defer proposer.freeProjectedStores(self.alloc, projected_stores);
        const now_ms = self.manual_clock.clock().nowRealtimeMs();

        var changed = false;
        for (self.cluster.configs, 0..) |cfg, i| {
            const store_id = @as(u64, @intCast(i + 1));
            const present = containsProjectedBootstrapStore(
                projected_stores,
                store_id,
                cfg.host.http.host.local_node_id,
                "data",
                true,
            );
            if (present) {
                self.pending_cluster_stores[i] = false;
                self.pending_cluster_store_retry_at_ms[i] = 0;
                continue;
            }
            if (self.pending_cluster_stores[i] and self.pending_cluster_store_retry_at_ms[i] > now_ms) continue;
            try proposer.upsertStore(.{
                .store_id = store_id,
                .node_id = cfg.host.http.host.local_node_id,
                .role = "data",
                .live = true,
            });
            self.pending_cluster_stores[i] = true;
            self.pending_cluster_store_retry_at_ms[i] = now_ms + pending_cluster_publish_retry_ms;
            changed = true;
        }
        if (changed) try self.stepAll();
    }

    fn refreshOwnedMetadataRuntimes(self: *MetadataHttpClusterVopr, index: usize) anyerror!void {
        try self.refreshLocalPlacementIntents(index);
        if (self.metadata_proposal_in_flight == 0) {
            _ = try self.ensureReconcileLease(index);
        }
        try self.refreshLocalTransitions(index);
    }

    fn ensureReconcileLease(self: *MetadataHttpClusterVopr, index: usize) anyerror!bool {
        self.scheduler_gate.lock();
        defer self.scheduler_gate.unlock();
        const sim = self.cluster.node(index);
        const store = sim.runtime.svc.host.owned_metadata_store orelse return false;
        const now_ms = self.reconcile_leases[index].nowMs();
        const projected = try store.getReconcileLease(self.metadata_group_id);
        const is_local_leader = sim.runtime.svc.host.http_host.host.isLocalLeader(self.metadata_group_id);
        const has_lease = self.reconcile_leases[index].observe(is_local_leader, projected, now_ms);
        const local_node_id = self.cluster.configs[index].host.http.host.local_node_id;
        const should_claim_stale_leader_lease =
            is_local_leader and
            projected != null and
            projected.?.owner_node_id != 0 and
            projected.?.owner_node_id != local_node_id;
        if (self.pending_reconcile_leases[index]) |pending| {
            if (projected) |current| {
                if (current.owner_node_id == pending.owner_node_id and current.expires_at_ms >= pending.expires_at_ms) {
                    self.pending_reconcile_leases[index] = null;
                    self.pending_reconcile_lease_retry_at_ms[index] = 0;
                }
            } else if (pending.expires_at_ms <= now_ms) {
                self.pending_reconcile_leases[index] = null;
                self.pending_reconcile_lease_retry_at_ms[index] = 0;
            }
        }
        const desired = self.reconcile_leases[index].desiredRecord(now_ms);
        const pending_covers_desired = if (self.pending_reconcile_leases[index]) |pending|
            pending.owner_node_id == local_node_id and self.pending_reconcile_lease_retry_at_ms[index] > now_ms
        else
            false;
        if (!self.reconcile_lease_update_in_flight and
            !pending_covers_desired and
            (should_claim_stale_leader_lease or self.reconcile_leases[index].shouldRenew(is_local_leader, projected, now_ms)))
        {
            self.reconcile_lease_update_in_flight = true;
            defer self.reconcile_lease_update_in_flight = false;
            self.node(index).upsertReconcileLease(desired) catch |err| {
                // A transferring leader can still report itself as leader,
                // but no log index was assigned. Re-observe next round.
                if (err == error.UnknownGroup or @import("authority.zig").isMutationNotAdmittedError(err)) return false;
                // An uncertain acknowledgement stays pending and grants no
                // new authority until the lease is observed in the projection.
                if (err != error.MetadataMutationOutcomeUnknown) return err;
            };
            self.pending_reconcile_leases[index] = desired;
            self.pending_reconcile_lease_retry_at_ms[index] = now_ms + pendingReconcileLeaseRetryMs(self.reconcile_leases[index].config.lease_ttl_ms);
        }
        return has_lease;
    }

    fn refreshLocalPlacementIntents(self: *MetadataHttpClusterVopr, index: usize) !void {
        if (self.data_plane_ownership == .external)
            return try self.refreshMetadataPlacementIntent(index);

        const sim = self.cluster.node(index);
        const store = sim.runtime.svc.host.owned_metadata_store orelse return;
        const local_node_id = self.cluster.configs[index].host.http.host.local_node_id;
        var local = try store.listLocalPlacementIntents(self.alloc, self.metadata_group_id, local_node_id);
        defer store.freePlacementIntents(self.alloc, local);

        if (!containsLocalIntent(local, self.metadata_group_id)) {
            if (sim.runtime.svc.host.http_host.host.raftStatus(self.metadata_group_id)) |status| {
                const peers = try allocPeerNodeIdsExcludingSelf(self.alloc, status.conf_state.voters, local_node_id);
                errdefer self.alloc.free(peers);
                const expanded = try self.alloc.alloc(raft_reconciler.PlacementIntent, local.len + 1);
                @memcpy(expanded[0..local.len], local);
                self.alloc.free(local);
                local = expanded;
                local[local.len - 1] = .{
                    .record = .{
                        .group_id = self.metadata_group_id,
                        .replica_id = local_node_id,
                        .local_node_id = local_node_id,
                        .bootstrap_mode = .persisted,
                    },
                    .peer_node_ids = peers,
                };
            }
        }

        try self.installPlacementIntents(index, local);
    }

    fn installPlacementIntents(self: *MetadataHttpClusterVopr, index: usize, local: []const raft_reconciler.PlacementIntent) !void {
        const sim = self.cluster.node(index);
        const local_node_id = self.cluster.configs[index].host.http.host.local_node_id;
        const local_hash = hashPlacementIntentSlice(local);
        if (self.placement_intent_hash_valid[index] and
            self.placement_intent_hashes[index] == local_hash)
        {
            // Membership proposals are retryable runtime state, not metadata
            // projection state. A dropped proposal or an in-progress joint
            // configuration must be retried even when the intent hash is
            // unchanged.
            _ = try sim.runtime.svc.host.reconcileOnce();
            return;
        }

        const base_uris = try self.alloc.alloc([]u8, self.cluster.nodes.len);
        var initialized: usize = 0;
        defer {
            for (base_uris[0..initialized]) |uri| self.alloc.free(uri);
            self.alloc.free(base_uris);
        }
        for (base_uris, 0..) |*uri, i| {
            uri.* = try self.nodeBaseUri(self.alloc, i);
            initialized += 1;
        }

        for (local) |intent| {
            for ([_][]const u64{ intent.peer_node_ids, intent.learner_node_ids }) |members| {
                for (members) |node_id| {
                    if (node_id == local_node_id) continue;
                    const peer_index = self.indexForNodeId(node_id) orelse continue;
                    try sim.runtime.svc.host.apply(.{
                        .peer_route = .{
                            .upsert = .{
                                .group_id = intent.record.group_id,
                                .node_id = node_id,
                                .endpoints = &.{.{
                                    .protocol = .http,
                                    .address = base_uris[peer_index],
                                    .metadata = "",
                                }},
                            },
                        },
                    });
                }
            }
        }

        try sim.runtime.svc.host.replacePlacementIntents(local);
        _ = try sim.runtime.svc.host.reconcileOnce();
        self.placement_intent_hashes[index] = local_hash;
        self.placement_intent_hash_valid[index] = true;
    }

    /// Reconciles only the metadata replica into a metadata process. Data
    /// placements stay in the replicated metadata store for external
    /// DataServers to consume, but cannot accidentally instantiate a second,
    /// test-owned data plane with the same node and group identities.
    fn refreshMetadataPlacementIntent(self: *MetadataHttpClusterVopr, index: usize) !void {
        const sim = self.cluster.node(index);
        const store = sim.runtime.svc.host.owned_metadata_store orelse return;
        const local_node_id = self.cluster.configs[index].host.http.host.local_node_id;
        const projected = try store.listLocalPlacementIntents(
            self.alloc,
            self.metadata_group_id,
            local_node_id,
        );
        defer store.freePlacementIntents(self.alloc, projected);

        var selected: []const raft_reconciler.PlacementIntent = &.{};
        for (projected, 0..) |intent, intent_index| {
            if (intent.record.group_id != self.metadata_group_id) continue;
            selected = projected[intent_index .. intent_index + 1];
            break;
        }

        var synthesized: [1]raft_reconciler.PlacementIntent = undefined;
        var synthesized_peers: ?[]u64 = null;
        defer if (synthesized_peers) |peers| self.alloc.free(peers);
        if (selected.len == 0) {
            if (sim.runtime.svc.host.http_host.host.raftStatus(self.metadata_group_id)) |status| {
                synthesized_peers = try allocPeerNodeIdsExcludingSelf(
                    self.alloc,
                    status.conf_state.voters,
                    local_node_id,
                );
                synthesized[0] = .{
                    .record = .{
                        .group_id = self.metadata_group_id,
                        .replica_id = local_node_id,
                        .local_node_id = local_node_id,
                        .bootstrap_mode = .persisted,
                    },
                    .peer_node_ids = synthesized_peers.?,
                };
                selected = synthesized[0..];
            }
        }

        try self.installPlacementIntents(index, selected);
    }

    fn bindStatementDrivers(self: *MetadataHttpClusterVopr, index: usize) void {
        if (self.statements == null) return;
        const transitions = if (self.cluster.node(index).runtime.svc.transition_svc) |*svc| svc else return;
        const driver = &self.linearizable_read_drivers[index];
        transitions.split_driver_guard = .{ .ptr = driver, .allow = StatementRuntime.allowCopy };
        transitions.merge_driver_guard = .{ .ptr = driver, .allow = StatementRuntime.allowMerge };
    }

    fn refreshLocalTransitions(self: *MetadataHttpClusterVopr, index: usize) !void {
        const sim = self.cluster.node(index);
        const transition_svc = if (sim.runtime.svc.transition_svc) |*svc| svc else return;
        self.bindStatementDrivers(index);
        const store = sim.runtime.svc.host.owned_metadata_store orelse return;

        const split_records = try store.listSplitTransitions(self.alloc, self.metadata_group_id);
        defer store.freeSplitTransitions(self.alloc, split_records);
        const merge_records = try store.listMergeTransitions(self.alloc, self.metadata_group_id);
        defer store.freeMergeTransitions(self.alloc, merge_records);

        var split_index: usize = 0;
        while (split_index < transition_svc.pending_split.items.len) {
            const transition_id = transition_svc.pending_split.items[split_index].transition_id;
            if (findSplitTransition(split_records, transition_id) == null) {
                _ = transition_svc.removeSplit(transition_id);
                continue;
            }
            split_index += 1;
        }
        for (split_records) |record| {
            if (findSplitTransition(transition_svc.pending_split.items, record.transition_id) == null) {
                try transition_svc.submitSplit(record);
            }
        }

        var merge_index: usize = 0;
        while (merge_index < transition_svc.pending_merge.items.len) {
            const transition_id = transition_svc.pending_merge.items[merge_index].transition_id;
            if (findMergeTransition(merge_records, transition_id) == null) {
                _ = transition_svc.removeMerge(transition_id);
                continue;
            }
            merge_index += 1;
        }
        for (merge_records) |record| {
            if (findMergeTransition(transition_svc.pending_merge.items, record.transition_id) == null) {
                try transition_svc.submitMerge(record);
            }
        }

        sim.runtime.svc.metrics.queued_split_transitions = transition_svc.metrics.queued_split_transitions;
        sim.runtime.svc.metrics.queued_merge_transitions = transition_svc.metrics.queued_merge_transitions;
    }

    fn indexForNodeId(self: *const MetadataHttpClusterVopr, node_id: u64) ?usize {
        for (self.cluster.configs, 0..) |cfg, i| {
            if (cfg.host.http.host.local_node_id == node_id) return i;
        }
        return null;
    }

    fn nodeBaseUri(self: *MetadataHttpClusterVopr, alloc: std.mem.Allocator, index: usize) ![]u8 {
        return try raft_vopr.VirtualHttpNetwork.baseUri(alloc, self.cluster.configs[index].host.http.host.local_node_id);
    }

    fn registerVirtualNodes(self: *MetadataHttpClusterVopr) !void {
        // Do not publish a partial route set when an earlier replacement
        // failed and left its slot empty.
        for (self.cluster.node_live) |live| if (!live) return error.SimulationNodeUnavailable;
        for (0..self.cluster.nodes.len) |i| try self.registerVirtualNode(i);
    }

    fn registerVirtualNode(self: *MetadataHttpClusterVopr, index: usize) !void {
        const node_id = self.cluster.configs[index].host.http.host.local_node_id;
        try self.virtual_network.registerNode(node_id, self.cluster.node(index).runtime.svc.host.http_host.server.executor());
    }
};

test "failed node replacement leaves a drainable empty slot" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(root);
    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{.{
        .host = .{ .http = .{
            .host = .{ .local_node_id = 1 },
            .transport = .{ .snapshot = .{ .root_dir = root } },
        } },
    }};
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{.{}};
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var cluster = try raft_vopr.ManagedHttpClusterSimulation.init(failing.allocator(), &configs, &deps);
    defer cluster.deinit();

    failing.fail_index = failing.alloc_index;
    try std.testing.expectError(error.OutOfMemory, cluster.restartNode(0));
    try std.testing.expect(!cluster.node_live[0]);
    try std.testing.expectEqual(@as(usize, 0), cluster.network.routes.count());
    try std.testing.expectError(error.SimulationNodeUnavailable, cluster.stepAll());
    failing.fail_index = std.math.maxInt(usize);
    try cluster.restartNode(0);
    try std.testing.expect(cluster.node_live[0]);
    try std.testing.expectEqual(@as(usize, 1), cluster.network.routes.count());
    cluster.stopAll();
}

test "metadata wrapper rejects empty node startup and restores external ownership after retry" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(root);
    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{.{
        .host = .{ .http = .{
            .host = .{ .local_node_id = 1 },
            .transport = .{ .snapshot = .{ .root_dir = root } },
        } },
    }};
    var split_runtime = VoprSplitRuntime{};
    defer split_runtime.deinit();
    var merge_runtime = VoprMergeRuntime{};
    defer merge_runtime.deinit();
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{.{ .service = .{
        .transition_runtime = .{
            .split = split_runtime.iface(),
            .merge = merge_runtime.iface(),
        },
    } }};
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var cluster = try MetadataHttpClusterVopr.init(failing.allocator(), 1, &configs, &deps);
    defer cluster.deinit();
    try std.testing.expect(cluster.cluster.node(0).runtime.svc.transition_svc != null);
    cluster.setDataPlaneOwnership(.external);
    try std.testing.expect(cluster.cluster.node(0).runtime.svc.transition_svc == null);
    try cluster.startAll();

    try std.testing.expectError(error.InvalidNodeIndex, cluster.restartNode(1));
    failing.fail_index = failing.alloc_index;
    try std.testing.expectError(error.OutOfMemory, cluster.restartNode(0));
    try std.testing.expect(!cluster.cluster.node_live[0]);
    try std.testing.expectEqual(@as(usize, 0), cluster.virtual_network.routes.count());
    try std.testing.expectError(error.SimulationNodeUnavailable, cluster.startAll());
    try std.testing.expectError(error.SimulationNodeUnavailable, cluster.waitForGroupStatus(1, .active, 1));
    try std.testing.expectError(error.SimulationNodeUnavailable, cluster.waitForNodeGroupStatus(0, 1, .active, 0));
    try std.testing.expectError(error.InvalidNodeIndex, cluster.waitForNodeGroupStatus(1, 1, .active, 0));
    cluster.setDataPlaneOwnership(.external);

    failing.fail_index = std.math.maxInt(usize);
    try cluster.restartNode(0);
    try cluster.startAll();
    try std.testing.expect(cluster.cluster.node_live[0]);
    try std.testing.expectEqual(@as(usize, 1), cluster.virtual_network.routes.count());
    try std.testing.expect(cluster.cluster.node(0).runtime.svc.transition_svc == null);
    cluster.stopAll();
}

fn metadataLeaderProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataLeaderProgressContext = @ptrCast(@alignCast(ptr));
    ctx.index = cluster.currentMetadataLeaderIndex();
    return ctx.index != null;
}

fn metadataGroupStatusProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataGroupStatusProgressContext = @ptrCast(@alignCast(ptr));
    for (cluster.cluster.nodes) |*sim| {
        if (sim.status(ctx.group_id) != ctx.desired) return false;
    }
    return true;
}

fn metadataNodeGroupStatusProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataNodeGroupStatusProgressContext = @ptrCast(@alignCast(ptr));
    return cluster.cluster.node(ctx.index).status(ctx.group_id) == ctx.desired;
}

fn metadataGroupStatusCountProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataGroupStatusCountProgressContext = @ptrCast(@alignCast(ptr));
    return cluster.countGroupStatus(ctx.group_id, ctx.desired) == ctx.expected_count;
}

fn metadataGroupStatusMinimumProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataGroupStatusMinimumProgressContext = @ptrCast(@alignCast(ptr));
    return cluster.countGroupStatus(ctx.group_id, ctx.desired) >= ctx.minimum_count;
}

fn metadataSplitTransitionProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataSplitTransitionProgressContext = @ptrCast(@alignCast(ptr));
    if (anyNodeSteppedSplitTransitions(cluster)) return true;
    const leader_index = currentMetadataLeaderIndex(cluster) orelse return false;
    const observation = (try cluster.node(leader_index).observeSplitTransition(ctx.transition_id)) orelse return false;
    return observation.status.phase != .prepare or observation.status.source_split_phase != .prepare;
}

fn metadataMergeTransitionProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataMergeTransitionProgressContext = @ptrCast(@alignCast(ptr));
    if (anyNodeSteppedMergeTransitions(cluster)) return true;
    const leader_index = currentMetadataLeaderIndex(cluster) orelse return false;
    const observation = (try cluster.node(leader_index).observeMergeTransition(ctx.transition_id)) orelse return false;
    return observation.donor.phase != .prepare or observation.receiver.phase != .prepare;
}

fn metadataSplitTransitionFinalizedProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataSplitTransitionFinalizedProgressContext = @ptrCast(@alignCast(ptr));
    const observer_index = ctx.observer_index orelse (currentMetadataLeaderIndex(cluster) orelse ctx.fallback_index);
    const observation = (try cluster.node(observer_index).observeSplitTransition(ctx.transition_id)) orelse return false;
    return observation.status.phase == .finalized;
}

fn metadataSplitFinalizedOrGroupReadyProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataSplitFinalizedOrGroupReadyProgressContext = @ptrCast(@alignCast(ptr));
    if (currentGroupLeaderIndex(cluster, ctx.group_id)) |index| {
        ctx.group_index = index;
        return true;
    }
    for (0..cluster.cluster.nodes.len) |i| {
        if (cluster.node(i).status(ctx.group_id) == .active) {
            ctx.group_index = i;
            return true;
        }
    }
    const observer_index = currentMetadataLeaderIndex(cluster) orelse ctx.fallback_index;
    if (try cluster.node(observer_index).observeSplitTransition(ctx.transition_id)) |observation| {
        ctx.finalized = observation.status.phase == .finalized;
        return ctx.finalized;
    }
    return false;
}

fn metadataMergeTransitionFinalizedProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataMergeTransitionFinalizedProgressContext = @ptrCast(@alignCast(ptr));
    const observer_index = ctx.observer_index orelse (currentMetadataLeaderIndex(cluster) orelse ctx.fallback_index);
    const observation = (try cluster.node(observer_index).observeMergeTransition(ctx.transition_id)) orelse return false;
    return observation.receiver.phase == .finalized;
}

pub fn waitForSplitTransitionFinalized(
    cluster: *MetadataHttpClusterVopr,
    transition_id: u64,
    observer_index: ?usize,
    fallback_index: usize,
    max_rounds: usize,
) !bool {
    var ctx = MetadataSplitTransitionFinalizedProgressContext{
        .transition_id = transition_id,
        .observer_index = observer_index,
        .fallback_index = fallback_index,
    };
    const completed = try cluster.runUntil(max_rounds, &ctx, metadataSplitTransitionFinalizedProgressPredicate);
    if (!completed) {
        for (0..cluster.cluster.nodes.len) |index| {
            const metrics = cluster.node(index).serviceMetrics();
            const local = try cluster.node(index).sim().observeSplitTransition(transition_id);
            std.debug.print(
                "split timeout node={d} queued={d} stepped={d} completed={d} local_phase={s}\n",
                .{
                    index,
                    metrics.queued_split_transitions,
                    metrics.stepped_split_transitions,
                    metrics.completed_split_transitions,
                    if (local) |observation| @tagName(observation.status.phase) else "none",
                },
            );
        }
    }
    return completed;
}

fn waitForMergeTransitionFinalized(
    cluster: *MetadataHttpClusterVopr,
    transition_id: u64,
    observer_index: ?usize,
    fallback_index: usize,
    max_rounds: usize,
) !bool {
    var ctx = MetadataMergeTransitionFinalizedProgressContext{
        .transition_id = transition_id,
        .observer_index = observer_index,
        .fallback_index = fallback_index,
    };
    const completed = try cluster.runUntil(max_rounds, &ctx, metadataMergeTransitionFinalizedProgressPredicate);
    if (!completed) {
        for (0..cluster.cluster.nodes.len) |index| {
            const metrics = cluster.node(index).serviceMetrics();
            const local = try cluster.node(index).sim().observeMergeTransition(transition_id);
            std.debug.print(
                "merge timeout node={d} queued={d} stepped={d} completed={d} local_phase={s}\n",
                .{
                    index,
                    metrics.queued_merge_transitions,
                    metrics.stepped_merge_transitions,
                    metrics.completed_merge_transitions,
                    if (local) |observation| @tagName(observation.receiver.phase) else "none",
                },
            );
        }
    }
    return completed;
}

fn findProjectedStore(records: []const metadata_table_manager.StoreRecord, store_id: u64) ?metadata_table_manager.StoreRecord {
    for (records) |record| {
        if (record.store_id == store_id) return record;
    }
    return null;
}

fn findSplitTransition(records: []const transition_state.SplitTransitionRecord, transition_id: u64) ?usize {
    for (records, 0..) |record, i| {
        if (record.transition_id == transition_id) return i;
    }
    return null;
}

fn findMergeTransition(records: []const transition_state.MergeTransitionRecord, transition_id: u64) ?usize {
    for (records, 0..) |record, i| {
        if (record.transition_id == transition_id) return i;
    }
    return null;
}

fn containsLocalIntent(intents: []const raft_reconciler.PlacementIntent, group_id: u64) bool {
    for (intents) |intent| {
        if (intent.record.group_id == group_id) return true;
    }
    return false;
}

fn allocPeerNodeIdsExcludingSelf(alloc: std.mem.Allocator, voters: []const u64, local_node_id: u64) ![]u64 {
    var count: usize = 0;
    for (voters) |node_id| {
        if (node_id == local_node_id) continue;
        count += 1;
    }
    if (count == 0) return &.{};

    const peer_node_ids = try alloc.alloc(u64, count);
    var index: usize = 0;
    errdefer alloc.free(peer_node_ids);
    for (voters) |node_id| {
        if (node_id == local_node_id) continue;
        peer_node_ids[index] = node_id;
        index += 1;
    }
    return peer_node_ids;
}

fn pendingReconcileLeaseRetryMs(lease_ttl_ms: u64) u64 {
    const half_ttl = if (lease_ttl_ms > 1) lease_ttl_ms / 2 else lease_ttl_ms;
    return @max(@as(u64, 250), half_ttl);
}

fn hashPlacementIntentSlice(intents: []const raft_reconciler.PlacementIntent) u64 {
    var hasher = std.hash.Wyhash.init(0);
    for (intents) |intent| hashPlacementIntent(&hasher, intent);
    return hasher.final();
}

fn hashPlacementIntent(hasher: *std.hash.Wyhash, intent: raft_reconciler.PlacementIntent) void {
    hashPlacementU64(hasher, intent.record.group_id);
    hashPlacementU64(hasher, intent.record.replica_id);
    hashPlacementU64(hasher, intent.record.local_node_id);
    hashPlacementU64(hasher, @backingInt(intent.record.bootstrap_mode));
    hashPlacementU64(hasher, intent.record.metadata_version);
    hashPlacementU64(hasher, intent.store_id);
    hashPlacementU64(hasher, @backingInt(intent.serving_state));
    hashPlacementU64(hasher, intent.relocation_generation);
    hashPlacementU64(hasher, intent.relocation_source_node_id);
    hashPlacementU64(hasher, intent.relocation_source_store_id);
    hashPlacementU64(hasher, intent.relocation_doc_count_watermark);
    hashPlacementU64(hasher, intent.relocation_disk_bytes_watermark);
    hashPlacementU64(hasher, intent.relocation_target_sequence);
    hashPlacementU64(hasher, intent.relocation_applied_sequence);
    hashPlacementU64(hasher, intent.peer_node_ids.len);
    for (intent.peer_node_ids) |node_id| hashPlacementU64(hasher, node_id);
    if (intent.learner_node_ids.len != 0) {
        hashPlacementU64(hasher, intent.learner_node_ids.len);
        for (intent.learner_node_ids) |node_id| hashPlacementU64(hasher, node_id);
    }

    if (intent.record.snapshot_bootstrap) |snapshot| {
        hashPlacementU64(hasher, 1);
        hashPlacementU64(hasher, snapshot.from_node_id);
        hashPlacementU64(hasher, snapshot.term);
        // Preserve the historical hash for pre-versioned records so rolling
        // upgrades do not perturb otherwise unchanged placement intents.
        if (snapshot.format != .unknown) {
            hashPlacementU64(hasher, @backingInt(snapshot.format));
        }
        hasher.update(snapshot.snapshot_id);
        hasher.update(snapshot.uri);
    } else {
        hashPlacementU64(hasher, 0);
    }

    if (intent.record.backup_restore_bootstrap) |backup| {
        hashPlacementU64(hasher, 1);
        std.hash.autoHashStrat(hasher, backup, .Deep);
    } else {
        hashPlacementU64(hasher, 0);
    }
}

fn hashPlacementU64(hasher: *std.hash.Wyhash, value: u64) void {
    var numeric = value;
    hasher.update(std.mem.asBytes(&numeric));
}

fn containsProjectedPlacementIntent(
    projected_intents: []const raft_reconciler.PlacementIntent,
    expected: raft_reconciler.PlacementIntent,
) bool {
    for (projected_intents) |intent| {
        if (intent.record.group_id != expected.record.group_id) continue;
        if (metadata_reconciler.placementIntentsEqual(intent, expected)) return true;
    }
    return false;
}

fn containsProjectedPlacementIntentGroup(
    projected_intents: []const raft_reconciler.PlacementIntent,
    group_id: u64,
) bool {
    for (projected_intents) |intent| {
        if (intent.record.group_id == group_id) return true;
    }
    return false;
}

fn anyNodeSteppedSplitTransitions(cluster: *MetadataHttpClusterVopr) bool {
    for (cluster.cluster.nodes, 0..) |_, index| {
        if (cluster.node(index).serviceMetrics().stepped_split_transitions > 0) return true;
    }
    return false;
}

fn anyNodeSteppedMergeTransitions(cluster: *MetadataHttpClusterVopr) bool {
    for (cluster.cluster.nodes, 0..) |_, index| {
        if (cluster.node(index).serviceMetrics().stepped_merge_transitions > 0) return true;
    }
    return false;
}

fn currentMetadataLeaderIndex(cluster: *MetadataHttpClusterVopr) ?usize {
    return bestMetadataLeaderIndex(cluster);
}

fn bestMetadataLeaderIndex(cluster: *MetadataHttpClusterVopr) ?usize {
    cluster.scheduler_gate.lock();
    defer cluster.scheduler_gate.unlock();
    var best_index: ?usize = null;
    var best_support: usize = 0;
    var best_term: u64 = 0;
    var best_commit: u64 = 0;
    var best_applied: u64 = 0;
    for (cluster.cluster.nodes, 0..) |*sim, index| {
        if (!cluster.cluster.node_live[index]) continue;
        const status = sim.raftStatus(cluster.metadata_group_id) orelse continue;
        if (status.soft.role != .leader) continue;
        var support: usize = 0;
        for (cluster.cluster.nodes, cluster.cluster.node_live) |*peer, live| {
            if (!live) continue;
            const peer_status = peer.raftStatus(cluster.metadata_group_id) orelse continue;
            if (peer_status.hard.current_term == status.hard.current_term and peer_status.soft.leader_id == status.id) support += 1;
        }
        // A local leader role is not sufficient authority for mutations. A
        // former leader can retain that soft state while a quorum has moved to
        // a higher term; routing proposals to it suppresses the recovery path
        // and guarantees that the proposed index cannot commit.
        const quorum = cluster.cluster.nodes.len / 2 + 1;
        if (support < quorum) continue;
        if (best_index == null or
            support > best_support or
            (support == best_support and status.hard.current_term > best_term) or
            (support == best_support and status.hard.current_term == best_term and status.hard.commit_index > best_commit) or
            (support == best_support and status.hard.current_term == best_term and status.hard.commit_index == best_commit and status.applied_index > best_applied))
        {
            best_index = index;
            best_support = support;
            best_term = status.hard.current_term;
            best_commit = status.hard.commit_index;
            best_applied = status.applied_index;
        }
    }
    return best_index;
}

// The caller holds scheduler_gate through candidate selection and campaign.
fn bestMetadataElectionCandidateIndexLocked(cluster: *MetadataHttpClusterVopr, skipped: []const usize) ?usize {
    var best_index: ?usize = null;
    var best_last_term: u64 = 0;
    var best_last_index: u64 = 0;
    var best_commit: u64 = 0;
    var best_applied: u64 = 0;
    var best_term: u64 = 0;
    for (cluster.cluster.nodes, 0..) |*sim, index| {
        if (!cluster.cluster.node_live[index]) continue;
        if (std.mem.indexOfScalar(usize, skipped, index) != null) continue;
        const status = sim.raftStatus(cluster.metadata_group_id) orelse continue;
        if (std.mem.indexOfScalar(u64, status.conf_state.voters, status.id) == null and
            std.mem.indexOfScalar(u64, status.conf_state.voters_outgoing, status.id) == null) continue;
        if (!metadataCandidateHasQuorumPath(cluster, status)) continue;
        if (best_index == null or
            status.last_term > best_last_term or
            (status.last_term == best_last_term and status.last_index > best_last_index) or
            (status.last_term == best_last_term and status.last_index == best_last_index and status.hard.commit_index > best_commit) or
            (status.last_term == best_last_term and status.last_index == best_last_index and status.hard.commit_index == best_commit and status.applied_index > best_applied) or
            (status.last_term == best_last_term and status.last_index == best_last_index and status.hard.commit_index == best_commit and status.applied_index == best_applied and status.hard.current_term > best_term))
        {
            best_index = index;
            best_last_term = status.last_term;
            best_last_index = status.last_index;
            best_commit = status.hard.commit_index;
            best_applied = status.applied_index;
            best_term = status.hard.current_term;
        }
    }
    return best_index;
}

fn metadataCandidateHasQuorumPath(cluster: *MetadataHttpClusterVopr, status: raft_engine.core.Status) bool {
    // In the healthy fixture all configured voters can exchange messages.
    // Keep ordinary election recovery on its existing selection path.
    if (!cluster.virtual_network.hasConnectivityFaults()) {
        var all_live = true;
        for (cluster.cluster.node_live) |live| all_live = all_live and live;
        if (all_live) return true;
    }
    return metadataCandidateCanReachMajority(cluster, status.id, status.conf_state.voters) and
        (status.conf_state.voters_outgoing.len == 0 or
            metadataCandidateCanReachMajority(cluster, status.id, status.conf_state.voters_outgoing));
}

fn metadataCandidateCanReachMajority(cluster: *MetadataHttpClusterVopr, candidate_id: u64, voters: []const u64) bool {
    var reachable: usize = 0;
    for (voters) |voter_id| {
        for (cluster.cluster.configs, cluster.cluster.node_live) |config, live| {
            if (!live or config.host.http.host.local_node_id != voter_id) continue;
            if (voter_id == candidate_id or metadataNodesCanExchangeVotes(cluster.virtual_network, candidate_id, voter_id))
                reachable += 1;
            break;
        }
    }
    return reachable > voters.len / 2;
}

fn metadataNodesCanExchangeVotes(network: *const raft_vopr.VirtualHttpNetwork, candidate_id: u64, voter_id: u64) bool {
    if (network.isPartitioned(candidate_id) or network.isPartitioned(voter_id) or
        network.isRouteUnavailable(candidate_id) or network.isRouteUnavailable(voter_id)) return false;
    return !network.isLinkPartitioned(.{ .source_id = candidate_id, .target_id = voter_id }) and
        !network.isLinkPartitioned(.{ .source_id = voter_id, .target_id = candidate_id });
}

fn currentGroupLeaderIndex(cluster: *MetadataHttpClusterVopr, group_id: u64) ?usize {
    cluster.scheduler_gate.lock();
    defer cluster.scheduler_gate.unlock();
    for (cluster.cluster.nodes, 0..) |*sim, index| {
        if (!cluster.cluster.node_live[index]) continue;
        if (sim.raftStatus(group_id)) |status| {
            if (status.soft.role == .leader) return index;
        }
        if (sim.leaderId(group_id)) |leader_id| {
            if (leader_id == cluster.cluster.configs[index].host.http.host.local_node_id) return index;
        }
    }
    return null;
}

fn waitForGroupLeaderIndex(
    cluster: *MetadataHttpClusterVopr,
    group_id: u64,
    max_rounds: usize,
) !?usize {
    var ctx = GroupLeaderProgressContext{ .group_id = group_id };
    if (try cluster.runUntil(max_rounds, &ctx, groupLeaderProgressPredicate)) return ctx.index;
    for (0..cluster.cluster.nodes.len) |i| {
        if (cluster.node(i).status(group_id) == .active) return i;
    }
    return null;
}

fn waitForGroupElectedLeaderIndex(
    cluster: *MetadataHttpClusterVopr,
    group_id: u64,
    max_rounds: usize,
) !?usize {
    var ctx = GroupLeaderProgressContext{ .group_id = group_id };
    if (try cluster.runUntil(max_rounds, &ctx, groupLeaderProgressPredicate)) return ctx.index;
    return null;
}

const GroupLeaderProgressContext = struct {
    group_id: u64,
    index: ?usize = null,
};

fn groupLeaderProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *GroupLeaderProgressContext = @ptrCast(@alignCast(ptr));
    ctx.index = currentGroupLeaderIndex(cluster, ctx.group_id);
    return ctx.index != null;
}

fn requireLeasedReconcile(
    node: MetadataHttpNodeVopr,
    loop: *metadata_control_loop.MetadataControlLoop,
) !metadata_control_loop.ReconcileSummary {
    var rounds: usize = 0;
    while (rounds < 32) : (rounds += 1) {
        const cluster = @constCast(node.cluster);
        const leader_index = currentMetadataLeaderIndex(cluster) orelse node.index;
        const leader_node = node.cluster.node(leader_index);
        if (try leader_node.reconcileOnceIfLeaseHeld(loop)) |summary| return summary;
        _ = try cluster.ensureReconcileLease(leader_index);
        try leader_node.cluster.stepAll();
    }
    return error.ReconcileLeaseNotHeld;
}

fn reconcileUntilNodeGroupStatus(
    cluster: *MetadataHttpClusterVopr,
    loop: *metadata_control_loop.MetadataControlLoop,
    node_index: usize,
    group_id: u64,
    desired: raft_host.HostedReplicaStatus,
    max_rounds: usize,
) !bool {
    for (0..max_rounds) |round| {
        if (cluster.node(node_index).status(group_id) == desired) return true;
        const leader_index = currentMetadataLeaderIndex(cluster) orelse {
            try cluster.stepAll();
            continue;
        };
        try publishVoprRaftGroupStatus(cluster, leader_index, group_id, round > 0 and round % 8 == 0);
        try cluster.stepAll();
        _ = requireLeasedReconcile(cluster.node(leader_index), loop) catch |err| switch (err) {
            error.NotLeader, error.ReconcileLeaseNotHeld => {
                try cluster.stepAll();
                continue;
            },
            else => return err,
        };
        try cluster.stepAll();
    }
    if (cluster.node(node_index).status(group_id) == desired) return true;
    std.debug.print("metadata reconcile status timeout group={d} node={d} desired={s}", .{ group_id, node_index, @tagName(desired) });
    for (0..cluster.cluster.nodes.len) |index| {
        std.debug.print(" node{d}={s}", .{ index, @tagName(cluster.node(index).status(group_id)) });
    }
    std.debug.print("\n", .{});
    for (0..cluster.cluster.nodes.len) |index| {
        const status = cluster.cluster.node(index).raftStatus(group_id) orelse continue;
        std.debug.print("  raft node={d} id={d} role={s} term={d} leader={?d} voters={any} outgoing={any} commit={d} applied={d}\n", .{
            index,
            status.id,
            @tagName(status.soft.role),
            status.hard.current_term,
            status.soft.leader_id,
            status.conf_state.voters,
            status.conf_state.voters_outgoing,
            status.hard.commit_index,
            status.applied_index,
        });
    }
    if (currentMetadataLeaderIndex(cluster)) |leader_index| {
        const intents = try cluster.node(leader_index).listProjectedPlacementIntents(cluster.alloc);
        defer cluster.node(leader_index).freeProjectedPlacementIntents(cluster.alloc, intents);
        for (intents) |intent| {
            if (intent.record.group_id != group_id) continue;
            std.debug.print("  placement node={d} state={s} peers={any} relocation={d} source={d} docs={d} bytes={d}\n", .{
                intent.record.local_node_id,
                @tagName(intent.serving_state),
                intent.peer_node_ids,
                intent.relocation_generation,
                intent.relocation_source_node_id,
                intent.relocation_doc_count_watermark,
                intent.relocation_disk_bytes_watermark,
            });
        }
        const stores = try cluster.node(leader_index).listProjectedStores(cluster.alloc);
        defer cluster.node(leader_index).freeProjectedStores(cluster.alloc, stores);
        for (stores) |store| {
            for (store.group_statuses) |status| {
                if (status.group_id != group_id) continue;
                std.debug.print("  status node={d} live={} health={s} leader={} voter={} count={d} known={} joint={} pending={} replay_required={} caught_up={} docs={d} bytes={d}\n", .{
                    store.node_id,
                    store.live,
                    store.health_class,
                    status.local_leader,
                    status.local_voter,
                    status.voter_count,
                    status.voter_set_known,
                    status.joint_consensus,
                    status.transition_pending,
                    status.replay_required,
                    status.replay_caught_up,
                    status.doc_count,
                    status.disk_bytes,
                });
            }
        }
    }
    return false;
}

pub const SplitRetirementSummary = struct {
    terminal: metadata_control_loop.ReconcileSummary,
    removal: metadata_control_loop.ReconcileSummary,
};

pub fn retireFinalizedSplitTransition(
    node: MetadataHttpNodeVopr,
    loop: *metadata_control_loop.MetadataControlLoop,
) !SplitRetirementSummary {
    const terminal = try requireLeasedReconcile(node, loop);
    try std.testing.expectEqual(@as(usize, 1), terminal.split_upserts);
    try std.testing.expectEqual(@as(usize, 0), terminal.split_removals);
    // The terminal transition is the write-ahead publication boundary.
    // Topology must remain fenced until that marker is durably projected.
    try std.testing.expectEqual(@as(usize, 0), terminal.range_upserts);
    try std.testing.expectEqual(@as(usize, 0), terminal.range_removals);
    try node.cluster.stepAll();

    const removal = try requireLeasedReconcile(node, loop);
    try std.testing.expectEqual(@as(usize, 1), removal.split_removals);
    try node.cluster.stepAll();
    return .{ .terminal = terminal, .removal = removal };
}

pub const MergeRetirementSummary = struct {
    terminal: metadata_control_loop.ReconcileSummary,
    removal: metadata_control_loop.ReconcileSummary,
};

pub fn retireFinalizedMergeTransition(
    node: MetadataHttpNodeVopr,
    loop: *metadata_control_loop.MetadataControlLoop,
) !MergeRetirementSummary {
    const terminal = try requireLeasedReconcile(node, loop);
    try std.testing.expectEqual(@as(usize, 1), terminal.merge_upserts);
    try std.testing.expectEqual(@as(usize, 0), terminal.merge_removals);
    try std.testing.expectEqual(@as(usize, 0), terminal.range_upserts);
    try std.testing.expectEqual(@as(usize, 0), terminal.range_removals);
    try node.cluster.stepAll();

    const removal = try requireLeasedReconcile(node, loop);
    try std.testing.expectEqual(@as(usize, 1), removal.merge_removals);
    try node.cluster.stepAll();
    return .{ .terminal = terminal, .removal = removal };
}

fn bootstrapDesiredLoop(
    node: MetadataHttpNodeVopr,
    loop: *metadata_control_loop.MetadataControlLoop,
) !void {
    loop.setClock(node.cluster.manual_clock.clock());
    try loop.stateRef().syncProjected(node);
    try loop.stateRef().seedDesiredFromProjected();
}

fn metadataBlackholeEndpoints() []const peer_resolver.PeerEndpoint {
    return (&[_]peer_resolver.PeerEndpoint{
        .{ .protocol = .http, .address = "http://127.0.0.1:1", .metadata = "" },
    })[0..];
}

fn isolateMetadataNode(cluster: *MetadataHttpClusterVopr, isolated_index: usize) !void {
    const isolated_node_id = cluster.cluster.configs[isolated_index].host.http.host.local_node_id;
    for (cluster.cluster.configs, 0..) |cfg, index| {
        if (index == isolated_index) continue;
        const peer_node_id = cfg.host.http.host.local_node_id;
        _ = try cluster.node(isolated_index).sim().upsertPeerRoute(cluster.metadata_group_id, peer_node_id, metadataBlackholeEndpoints());
        _ = try cluster.node(index).sim().upsertPeerRoute(cluster.metadata_group_id, isolated_node_id, metadataBlackholeEndpoints());
    }
}

fn healMetadataFaults(cluster: *MetadataHttpClusterVopr) !void {
    cluster.cluster.healAll();
    // Metadata-only isolation replaces group routes with blackhole endpoints.
    // Clearing virtual-network partitions alone does not restore those routes.
    // Restore the actual registered endpoints before the next fault or suffix.
    for (cluster.cluster.configs, 0..) |peer, peer_index| {
        const base_uri = try cluster.nodeBaseUri(cluster.alloc, peer_index);
        defer cluster.alloc.free(base_uri);
        for (0..cluster.cluster.configs.len) |source_index| {
            if (source_index == peer_index) continue;
            _ = try cluster.node(source_index).sim().upsertPeerRoute(
                cluster.metadata_group_id,
                peer.host.http.host.local_node_id,
                &.{.{ .protocol = .http, .address = base_uri, .metadata = "" }},
            );
        }
    }
}

fn waitForMetadataReadAuthority(cluster: *MetadataHttpClusterVopr, max_rounds: usize) !PublicApiLinearizableReadProof {
    for (0..max_rounds) |_| {
        try cluster.stepAll();
        const leader_index = cluster.currentMetadataLeaderIndex() orelse continue;
        const proof = cluster.linearizable_read_drivers[leader_index].ensure() catch |err| switch (err) {
            error.NotLeader, error.MetadataLinearizableReadTimeout => continue,
            else => return err,
        };
        _ = proof.authoritativeNode(cluster) catch |err| switch (err) {
            error.NotLeader, error.MetadataLinearizableReadTimeout => continue,
        };
        return proof;
    }
    return error.MetadataLinearizableReadTimeout;
}

fn waitForMetadataLeaderExcluding(
    cluster: *MetadataHttpClusterVopr,
    excluded_index: usize,
    max_rounds: usize,
) !?usize {
    var ctx = MetadataLeaderExcludingProgressContext{ .excluded_index = excluded_index };
    if (try cluster.runUntil(max_rounds, &ctx, metadataLeaderExcludingProgressPredicate)) return ctx.index;
    return null;
}

const MetadataLeaderExcludingProgressContext = struct {
    excluded_index: usize,
    rounds: usize = 0,
    index: ?usize = null,
};

fn metadataLeaderExcludingProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *MetadataLeaderExcludingProgressContext = @ptrCast(@alignCast(ptr));
    if (currentMetadataLeaderIndex(cluster)) |index| {
        if (index != ctx.excluded_index) {
            ctx.index = index;
            return true;
        }
    }
    if (ctx.rounds > 0 and ctx.rounds % 8 == 0) {
        for (0..cluster.cluster.nodes.len) |index| {
            if (index == ctx.excluded_index) continue;
            try cluster.node(index).campaignMetadataGroup();
            break;
        }
    }
    ctx.rounds += 1;
    return false;
}

fn findAdminTableByName(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) ?*const metadata_table_manager.TableRecord {
    for (snapshot.tables) |*table| {
        if (std.mem.eql(u8, table.name, table_name)) return table;
    }
    return null;
}

fn findRangeForKey(records: []const metadata_table_manager.RangeRecord, table_id: u64, key: []const u8) ?u64 {
    for (records) |record| {
        if (record.table_id != table_id) continue;
        if (key.len > 0 and record.start_key.len > 0 and std.mem.order(u8, key, record.start_key) == .lt) continue;
        if (record.end_key) |end_key| {
            if (std.mem.order(u8, key, end_key) != .lt) continue;
        }
        return record.group_id;
    }
    return null;
}

fn deriveTransitionId(table_name: []const u8, key: []const u8, seed: u64) u64 {
    var hasher = std.hash.Wyhash.init(seed);
    hasher.update(table_name);
    hasher.update(&[_]u8{0});
    hasher.update(key);
    const id = hasher.final();
    return if (id == 0) 1 else id;
}

fn deriveGroupId(table_name: []const u8, key: []const u8, seed: u64, reserved: u64) u64 {
    var hasher = std.hash.Wyhash.init(seed);
    hasher.update(table_name);
    hasher.update(&[_]u8{0});
    hasher.update(key);
    var id = hasher.final();
    if (id == 0 or id == reserved) id +%= 1;
    if (id == 0) return reserved +% 1;
    return id;
}

fn currentMetadataMutationNode(node: MetadataHttpNodeVopr) MetadataHttpNodeVopr {
    if (node.cluster.currentMetadataLeaderIndex()) |index| return node.cluster.node(index);
    return node;
}

fn applyCreateTableMutation(
    node: MetadataHttpNodeVopr,
    table_name: []const u8,
    req: api_tables.CreateTableRequest,
) !void {
    const target = currentMetadataMutationNode(node);
    var workflow = metadata_table_workflow.TableWorkflow.init(node.cluster.alloc);
    defer workflow.deinit();
    var table = api_tables.deriveTableRecord(table_name, req);
    table.requires_statement_timeline = try metadata_table_manager.freshDocumentTimeline(node.cluster.alloc, table);
    _ = try workflow.createTable(&target, table, api_tables.deriveInitialRange(table));
    try target.runRound();
}

fn applyDropTableMutation(
    node: MetadataHttpNodeVopr,
    alloc: std.mem.Allocator,
    binding: @import("topology_protocol.zig").DropTarget,
) !metadata_table_topology_mutations.DropResult {
    const table_name = binding.name;
    const target = currentMetadataMutationNode(node);
    const store = target.sim().runtime.svc.host.owned_metadata_store orelse
        return error.MissingMetadataStore;
    var attempt: u8 = 0;
    while (attempt < 2) : (attempt += 1) {
        if (attempt == 0) {
            try store.ensureDerivedCatalogIndexes(target.cluster.metadata_group_id);
        } else {
            try store.rebuildDerivedCatalogIndexes(target.cluster.metadata_group_id);
        }
        var projection = (store.captureTableDropProjection(
            alloc,
            target.cluster.metadata_group_id,
            table_name,
        ) catch |err| switch (err) {
            error.InvalidDerivedCatalogIndex => continue,
            else => return err,
        }) orelse return if (binding.expected_table_id != null) error.TableDropBindingChanged else error.TableNotFound;
        defer projection.deinit(alloc);
        binding.check(projection.table.table_id) catch return error.TableDropBindingChanged;
        const revision = if (binding.creation_fence != null and binding.creation_fence.? == .catalog)
            (try store.systemCatalogMeta(alloc, target.cluster.metadata_group_id)).revision
        else
            null;
        try binding.checkCreation(projection.fence.generation, revision);
        if (projection.fence.active()) return error.TableTransitionActive;
        if (projection.extension_owned) return error.ExtensionOwnedObject;

        try target.proposeTransitionCommand(.{ .apply_table_topology = .{ .drop = .{
            .table_id = projection.table.table_id,
            .expected_name = projection.table.name,
            .expected_transition_generation = projection.fence.generation,
            .range_contract = .{
                .membership = projection.fence.membership(projection.table.table_id),
            },
        } } });
        const verification_index = target.cluster.currentMetadataLeaderIndex() orelse
            return error.MetadataMutationOutcomeUnknown;
        const verification_store = target.cluster.node(verification_index).sim().runtime.svc.host.owned_metadata_store orelse
            return error.MetadataMutationOutcomeUnknown;
        if (try verification_store.getTable(
            alloc,
            target.cluster.metadata_group_id,
            projection.table.table_id,
        )) |current| {
            metadata_table_manager.freeTable(alloc, current);
            return error.TableTransitionActive;
        }

        const result: metadata_table_topology_mutations.DropResult = .{
            .table_id = projection.table.table_id,
            .expected_transition_generation = projection.fence.generation,
            .group_ids = projection.range_group_ids,
        };
        projection.range_group_ids = &.{};
        return result;
    }
    return error.InvalidDerivedCatalogIndex;
}

fn applyUpdateSchemaMutation(
    node: MetadataHttpNodeVopr,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    schema_json: []const u8,
) !void {
    const target = currentMetadataMutationNode(node);
    var snapshot = try target.adminSnapshot();
    defer target.freeAdminSnapshot(&snapshot);
    const table = api_tables.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;

    const updated = try api_tables.applySchemaUpdateRecord(alloc, table, schema_json);
    defer metadata_table_manager.freeTable(alloc, updated);
    try target.upsertTable(updated);
    try target.runRound();
}

fn applyCreateIndexMutation(
    node: MetadataHttpNodeVopr,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    index_json: []const u8,
) !void {
    const target = currentMetadataMutationNode(node);
    var snapshot = try target.adminSnapshot();
    defer target.freeAdminSnapshot(&snapshot);
    const table = api_tables.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;

    var updated = table.*;
    updated.indexes_json = try @import("../api/indexes.zig").addIndexToTableIndexesJson(alloc, table.indexes_json, index_name, index_json);
    defer alloc.free(updated.indexes_json);
    try target.upsertTable(updated);
    try target.runRound();
}

fn applyDropIndexMutation(
    node: MetadataHttpNodeVopr,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
) !void {
    const target = currentMetadataMutationNode(node);
    var snapshot = try target.adminSnapshot();
    defer target.freeAdminSnapshot(&snapshot);
    const table = api_tables.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;

    const next = (try @import("../api/indexes.zig").removeIndexFromTableIndexesJson(alloc, table.indexes_json, index_name)) orelse return error.IndexNotFound;
    defer alloc.free(next);
    var updated = table.*;
    updated.indexes_json = next;
    try target.upsertTable(updated);
    try target.runRound();
}

fn applyReplaceTableDefinitionMutation(
    node: MetadataHttpNodeVopr,
    expected: metadata_table_manager.TableRecord,
    replacement: metadata_table_manager.TableRecord,
) !void {
    const target = currentMetadataMutationNode(node);
    try target.replaceTableDefinition(expected, replacement);
}

const PublicApiLinearizableReadProof = struct {
    cluster: *MetadataHttpClusterVopr,
    node_index: usize,
    group_id: u64,
    term: u64,
    read_index: u64,
    request_sequence: u64,

    fn authoritativeNode(
        self: @This(),
        expected_cluster: *MetadataHttpClusterVopr,
    ) !MetadataHttpNodeVopr {
        if (self.cluster != expected_cluster)
            return error.MetadataLinearizableReadTimeout;
        self.cluster.scheduler_gate.lock();
        defer self.cluster.scheduler_gate.unlock();
        if (self.node_index >= self.cluster.cluster.nodes.len or
            self.group_id != self.cluster.metadata_group_id)
            return error.MetadataLinearizableReadTimeout;
        const leader_index = self.cluster.currentMetadataLeaderIndex() orelse
            return error.MetadataLinearizableReadTimeout;
        if (leader_index != self.node_index) return error.NotLeader;

        const target = self.cluster.node(self.node_index);
        const status = target.sim().raftStatus(self.group_id) orelse
            return error.MetadataLinearizableReadTimeout;
        if (status.soft.role != .leader or status.hard.current_term != self.term)
            return error.NotLeader;
        if (status.applied_index < self.read_index)
            return error.MetadataLinearizableReadTimeout;
        return target;
    }
};

const PublicApiLinearizableReadDriver = struct {
    cluster: ?*MetadataHttpClusterVopr = null,
    node_index: usize,
    downstream: ?raft_state_machine.ReadStateObserver = null,
    // A logical namespace, stable across replay. Additional drivers sharing
    // a node use distinct scopes; process addresses never enter Raft frames.
    request_scope: u64 = 0,
    ensure_mutex: std.Io.Mutex = .init,
    completion_mutex: std.Io.Mutex = .init,
    max_rounds: usize = 48,
    request_sequence: u64 = 0,
    active_group_id: u64 = 0,
    active_request_sequence: u64 = 0,
    completed_request_sequence: u64 = 0,
    completed_read_index: u64 = 0,

    fn io(self: *const @This()) std.Io {
        const cluster = self.cluster orelse return std.Options.debug_io;
        return cluster.backendRuntime(self.node_index).io() orelse std.Options.debug_io;
    }

    fn requestContext(self: *const @This(), buf: []u8, sequence: u64) ![]u8 {
        return try std.fmt.bufPrint(
            buf,
            "public-api-linearizable-read/{x}/{d}/{d}",
            .{ self.request_scope, self.node_index, sequence },
        );
    }

    fn observer(self: *@This()) raft_state_machine.ReadStateObserver {
        return .{
            .ptr = self,
            .vtable = &.{ .on_read_states = onReadStates },
        };
    }

    fn onReadStates(ptr: *anyopaque, group_id: u64, read_states: []const raft_engine.core.ReadState) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.completion_mutex.lockUncancelable(self.io());
        {
            defer self.completion_mutex.unlock(self.io());
            if (group_id == self.active_group_id) {
                const request_sequence = self.active_request_sequence;
                var request_context_buf: [96]u8 = undefined;
                const request_context = try self.requestContext(
                    &request_context_buf,
                    request_sequence,
                );
                for (read_states) |read_state| {
                    if (std.mem.eql(u8, read_state.request_ctx, request_context)) {
                        // The mutex publishes the generation and read index as
                        // one completion record. A delayed older callback
                        // cannot overwrite a newer generation after activation.
                        self.completed_request_sequence = request_sequence;
                        self.completed_read_index = read_state.index;
                        break;
                    }
                }
            }
        }
        if (self.downstream) |downstream| try downstream.onReadStates(group_id, read_states);
    }

    fn activateRequest(self: *@This(), group_id: u64) !u64 {
        self.completion_mutex.lockUncancelable(self.io());
        defer self.completion_mutex.unlock(self.io());
        // Never recycle a generation: doing so could make an extremely old
        // delayed response indistinguishable from the active request.
        if (self.request_sequence == std.math.maxInt(u64))
            return error.MetadataLinearizableReadTimeout;
        self.request_sequence += 1;
        self.active_group_id = group_id;
        // Activation and callback matching share `completion_mutex`, so an
        // observer can see either the complete old generation or the complete
        // new one, never a torn pair.
        self.active_request_sequence = self.request_sequence;
        return self.request_sequence;
    }

    fn completedReadIndex(self: *@This(), sequence: u64) ?u64 {
        self.completion_mutex.lockUncancelable(self.io());
        defer self.completion_mutex.unlock(self.io());
        if (self.completed_request_sequence != sequence) return null;
        return self.completed_read_index;
    }

    fn ensure(self: *@This()) !PublicApiLinearizableReadProof {
        return try self.ensureUntil(.init(null));
    }

    fn ensureUntil(self: *@This(), budget: api_table_catalog.RoutingBudget) !PublicApiLinearizableReadProof {
        try budget.checkpoint();
        self.ensure_mutex.lockUncancelable(self.io());
        defer self.ensure_mutex.unlock(self.io());
        const cluster = self.cluster orelse return error.MetadataLinearizableReadTimeout;
        cluster.scheduler_gate.lock();
        defer cluster.scheduler_gate.unlock();
        try budget.checkpoint();
        const status_before = cluster.cluster.node(self.node_index).raftStatus(cluster.metadata_group_id) orelse
            return error.MetadataLinearizableReadTimeout;
        if (status_before.soft.role != .leader) return error.NotLeader;
        const request_term = status_before.hard.current_term;
        const sequence = try self.activateRequest(cluster.metadata_group_id);
        var request_context_buf: [96]u8 = undefined;
        const request_context = try self.requestContext(&request_context_buf, sequence);
        cluster.cluster.node(self.node_index).runtime.svc.requestReadIndex(
            cluster.metadata_group_id,
            request_context,
        ) catch |err| switch (err) {
            error.NotLeader => return error.NotLeader,
            else => return err,
        };

        var rounds: usize = 0;
        while (rounds < self.max_rounds) : (rounds += 1) {
            try cluster.stepReadIndexLocked();
            try budget.checkpoint();
            const read_index = self.completedReadIndex(sequence) orelse continue;
            const status_after = cluster.cluster.node(self.node_index).raftStatus(cluster.metadata_group_id) orelse
                return error.MetadataLinearizableReadTimeout;
            if (status_after.soft.role != .leader or status_after.hard.current_term != request_term)
                return error.NotLeader;
            if (status_after.applied_index < read_index)
                return error.MetadataLinearizableReadTimeout;
            return .{
                .cluster = cluster,
                .node_index = self.node_index,
                .group_id = cluster.metadata_group_id,
                .term = request_term,
                .read_index = read_index,
                .request_sequence = sequence,
            };
        }
        return error.MetadataLinearizableReadTimeout;
    }
};

test "metadata VOPR canceled statement read stops before entering Raft" {
    var driver = PublicApiLinearizableReadDriver{ .node_index = 0 };
    const canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, driver.ensureUntil(.{ .cancellation = .fromAtomic(&canceled) }));
    try std.testing.expectEqual(@as(u64, 0), driver.request_sequence);
}

test "public api linearizable read driver ignores a delayed earlier generation" {
    var driver = PublicApiLinearizableReadDriver{ .node_index = 2 };
    var peer_driver = PublicApiLinearizableReadDriver{ .node_index = 2, .request_scope = 1 };
    const group_id: u64 = 91;

    const earlier_sequence = try driver.activateRequest(group_id);
    var earlier_context_buf: [96]u8 = undefined;
    const earlier_context = try driver.requestContext(&earlier_context_buf, earlier_sequence);
    var replay_driver = PublicApiLinearizableReadDriver{ .node_index = 2 };
    const replay_sequence = try replay_driver.activateRequest(group_id);
    var replay_context_buf: [96]u8 = undefined;
    try std.testing.expectEqualStrings(earlier_context, try replay_driver.requestContext(&replay_context_buf, replay_sequence));
    const peer_sequence = try peer_driver.activateRequest(group_id);
    var peer_context_buf: [96]u8 = undefined;
    const peer_context = try peer_driver.requestContext(&peer_context_buf, peer_sequence);
    try std.testing.expect(!std.mem.eql(u8, earlier_context, peer_context));
    try driver.observer().onReadStates(group_id, &.{.{
        .index = 7,
        .request_ctx = earlier_context,
    }});
    try std.testing.expectEqual(@as(?u64, 7), driver.completedReadIndex(earlier_sequence));

    const current_sequence = try driver.activateRequest(group_id);
    try std.testing.expect(current_sequence != earlier_sequence);
    // A response delayed past activation of the next request must retain the
    // old completed generation rather than satisfying the current barrier.
    try driver.observer().onReadStates(group_id, &.{.{
        .index = 8,
        .request_ctx = earlier_context,
    }});
    try std.testing.expectEqual(@as(?u64, null), driver.completedReadIndex(current_sequence));
    try std.testing.expectEqual(@as(?u64, 7), driver.completedReadIndex(earlier_sequence));

    var current_context_buf: [96]u8 = undefined;
    const current_context = try driver.requestContext(&current_context_buf, current_sequence);
    try driver.observer().onReadStates(group_id, &.{.{
        .index = 9,
        .request_ctx = current_context,
    }});
    try std.testing.expectEqual(@as(?u64, 9), driver.completedReadIndex(current_sequence));
}

fn authoritativePublicApiRoutingNode(
    node: MetadataHttpNodeVopr,
    budget: api_table_catalog.RoutingBudget,
    external_driver: ?*PublicApiLinearizableReadDriver,
) !MetadataHttpNodeVopr {
    if (budget.deadline_ns) |deadline| {
        if (budget.nowNs() >= deadline)
            return error.CatalogRoutingSnapshotTimeout;
    }
    const proof = if (external_driver) |driver|
        driver.ensureUntil(budget) catch |err| switch (err) {
            error.MetadataLinearizableReadTimeout, error.DeadlineExceeded => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        }
    else blk: {
        const leader_index = node.cluster.currentMetadataLeaderIndex() orelse
            return error.CatalogRoutingSnapshotTimeout;
        break :blk node.cluster.linearizable_read_drivers[leader_index].ensureUntil(budget) catch |err| switch (err) {
            error.MetadataLinearizableReadTimeout, error.DeadlineExceeded => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        };
    };

    return proof.authoritativeNode(node.cluster) catch |err| switch (err) {
        error.MetadataLinearizableReadTimeout => error.CatalogRoutingSnapshotTimeout,
        else => err,
    };
}

const PublicApiStatusSource = struct {
    const MetadataSnapshotMode = enum {
        local,
        leader_backed,
    };

    node: MetadataHttpNodeVopr,
    metadata_snapshot_mode: MetadataSnapshotMode = .local,
    linearizable_read_driver: ?*PublicApiLinearizableReadDriver = null,

    fn metadataNode(self: @This()) MetadataHttpNodeVopr {
        return switch (self.metadata_snapshot_mode) {
            .local => self.node,
            .leader_backed => currentMetadataMutationNode(self.node),
        };
    }

    fn iface(self: *@This()) api_http_server.StatusSource {
        return .{
            .ptr = self,
            .vtable = &.{
                .status = status,
                .admin_snapshot = adminSnapshot,
                .cached_admin_snapshot = cachedAdminSnapshot,
                .linearizable_snapshot = linearizableSnapshot,
                .free_admin_snapshot = freeAdminSnapshot,
                .routing_snapshot = routingSnapshot,
                .linearizable_routing_snapshot = linearizableRoutingSnapshot,
                .free_routing_snapshot = freeRoutingSnapshot,
                .create_table = createTable,
                .replace_table_definition = replaceTableDefinition,
                .drop_table = dropTable,
                .drop_table_exact = dropTableExact,
                .update_schema = updateSchema,
                .mutate_schema = mutateSchema,
                .create_index = createIndex,
                .drop_index = dropIndex,
            },
        };
    }

    fn status(ptr: *anyopaque) !metadata_api.MetadataStatus {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.metadataNode().metadataStatus();
    }

    fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.metadataNode().adminSnapshot();
    }

    fn cachedAdminSnapshot(ptr: *anyopaque) !?metadata_api.AdminSnapshot {
        return try adminSnapshot(ptr);
    }

    fn linearizableSnapshot(ptr: *anyopaque, request: api_operation.RequestContext) !?metadata_api.AdminSnapshot {
        try request.ensureActive();
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = authoritativePublicApiRoutingNode(
            self.node,
            .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation },
            self.linearizable_read_driver,
        ) catch |err| switch (err) {
            error.CatalogRoutingSnapshotTimeout => return error.MetadataLinearizableReadTimeout,
            else => return err,
        };
        return try target.adminSnapshot();
    }

    fn freeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.metadataNode().freeAdminSnapshot(snapshot);
    }

    fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.metadataNode().catalogRoutingSnapshot(deadline_ns);
    }

    fn linearizableRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = try authoritativePublicApiRoutingNode(
            self.node,
            .init(deadline_ns),
            self.linearizable_read_driver,
        );
        return try target.catalogRoutingSnapshot(deadline_ns);
    }

    fn freeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.node.freeCatalogRoutingSnapshot(snapshot);
    }

    pub fn createTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: api_tables.CreateTableRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        _ = alloc;
        try applyCreateTableMutation(self.node, table_name, req);
    }

    fn replaceTableDefinition(
        ptr: *anyopaque,
        expected: metadata_table_manager.TableRecord,
        replacement: metadata_table_manager.TableRecord,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyReplaceTableDefinitionMutation(self.node, expected, replacement);
    }

    pub fn dropTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8) !void {
        var result = try dropTableExact(ptr, alloc, .{ .name = table_name });
        defer result.deinit(alloc);
    }

    fn dropTableExact(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        binding: @import("topology_protocol.zig").DropTarget,
    ) !metadata_table_topology_mutations.DropResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try applyDropTableMutation(self.node, alloc, binding);
    }

    fn mutateSchema(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        mode: api_tables.SchemaMutationMode,
        body: []const u8,
        expected_version: ?u32,
    ) !api_tables.SchemaMutationResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        var snapshot = try target.adminSnapshot();
        defer target.freeAdminSnapshot(&snapshot);
        const table = api_tables.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
        if (expected_version) |version| if (try api_tables.schemaVersion(table.schema_json) != version)
            return error.SchemaVersionChanged;
        const updated = try api_tables.applySchemaMutationRecord(alloc, table, mode, body);
        defer metadata_table_manager.freeTable(alloc, updated);
        const version = try api_tables.schemaVersion(updated.schema_json);
        const response_schema = try alloc.dupe(u8, updated.schema_json);
        errdefer alloc.free(response_schema);
        try target.replaceTableDefinition(table.*, updated);
        return .{ .version = version, .schema_json = response_schema };
    }

    pub fn updateSchema(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyUpdateSchemaMutation(self.node, alloc, table_name, schema_json);
    }

    pub fn createIndex(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyCreateIndexMutation(self.node, alloc, table_name, index_name, index_json);
    }

    pub fn dropIndex(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyDropIndexMutation(self.node, alloc, table_name, index_name);
    }
};

pub const MetadataAdminVoprSource = struct {
    node: MetadataHttpNodeVopr,

    pub fn iface(self: *@This()) metadata_http_server.AdminSource {
        return .{
            .ptr = self,
            // statementGrant builds function pointers. Keep the table in
            // static storage for the entire listener lifetime.
            .vtable = &comptime metadata_http_server.AdminSource.VTable{
                .system_catalog = systemCatalog,
                .ensure_store_root_readiness = decoderReadiness,
                .ensure_store_root_signing_readiness = decoderReadiness,
                .ensure_schema_reader_readiness = decoderReadiness,
                .statement_preparation = statementPreparation,
                .statement_barrier = statementGrant(StatementRoutes.StatementBarrierGrant, metadata_http_server.AdminSource.readStatementBarrier),
                .statement_source = statementGrant(StatementRoutes.StatementSourceGrant, metadata_http_server.AdminSource.readStatementSource),
                .statement_parent = statementGrant(StatementRoutes.StatementParentReply, metadata_http_server.AdminSource.readStatementParent),
                .statement_split_delivery = statementGrant(StatementRoutes.StatementSplitReply, metadata_http_server.AdminSource.readStatementSplitDelivery),
                .catalog_identity = catalogIdentity,
                .head = head,
                .linearizable_head = linearizableHead,
                .linearizable_snapshot = linearizableSnapshot,
                .status = status,
                // As in the QuePaxa adapter, both views come from the same
                // owner. Control transfers must nevertheless use their own
                // production admission budget, including during root refresh.
                .control_snapshot = adminSnapshot,
                .admin_snapshot = adminSnapshot,
                .routing_snapshot = routingSnapshot,
                .table_routing_snapshot = tableRoutingSnapshot,
                .linearizable_routing_snapshot = linearizableRoutingSnapshot,
                .linearizable_table_routing_snapshot = linearizableTableRoutingSnapshot,
                .linearizable_table_projection = linearizableTableProjection,
                .linearizable_routing_token = linearizableRoutingToken,
                .owner_readiness = ownerReadiness,
                .decision_admission = decisionAdmission,
                .raft_snapshot_policy = raftSnapshotPolicy,
                .free_routing_snapshot = freeRoutingSnapshot,
                .privacy_policy_binding = privacyPolicyBinding,
                .validate_publication = validatePublication,
                .validate_table_publication = validateTablePublication,
                .free_admin_snapshot = freeAdminSnapshot,
                .create_table = createTable,
                .drop_table = dropTable,
                .drop_table_exact_with_context = dropTableExact,
                .mutate_schema = mutateSchema,
                .update_schema = updateSchema,
                .replace_table_definition = replaceTableDefinition,
                .create_index = createIndex,
                .drop_index = dropIndex,
                .upsert_node = upsertNode,
                .request_node_shutdown = requestNodeShutdown,
                .cancel_node_shutdown = cancelNodeShutdown,
                .finalize_node_shutdown = finalizeNodeShutdown,
                .upsert_store = upsertStore,
                .report_store_status = reportStoreStatus,
                .upsert_schema_progress = upsertSchemaProgress,
                .trigger_reallocate = triggerReallocate,
                .request_split = requestSplit,
                .request_merge = requestMerge,
            },
        };
    }

    fn statementOwner(ptr: *anyopaque, request: api_operation.RequestContext) !StatementOwner {
        try request.ensureActive();
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var owner = try StatementOwner.open(self.node.cluster);
        errdefer owner.close();
        if (owner.node.index != self.node.index) return error.NotLeader;
        try owner.requireDecoder(request);
        return owner;
    }

    fn decoderReadiness(ptr: *anyopaque, request: StatementRequest) !metadata_api.StoreDecoderReadiness {
        var owner = try statementOwner(ptr, request);
        defer owner.close();
        try owner.ensureLinearizableReadWithContext(request);
        try owner.requireDecoder(request);
        return .{ .activated_version = owner.state.activation.version };
    }

    fn statementPreparation(ptr: *anyopaque, alloc: std.mem.Allocator, request: StatementRequest, input: StatementRoutes.StatementPreparationRequest) !StatementRoutes.StatementPreparationReply {
        var owner = try statementOwner(ptr, request);
        defer owner.close();
        try owner.ensureLinearizableReadWithContext(request);
        const store = owner.projectedStore() orelse return error.MissingMetadataStore;
        const plan = try metadata_http_server.AdminSource.readStatementPreparation(store, owner.metadata_group_id, alloc, request, input);
        _ = try owner.statementLeaderTerm(request);
        return plan;
    }

    fn statementGrant(comptime Result: type, comptime read: anytype) *const fn (*anyopaque, std.mem.Allocator, StatementRequest, StatementRoutes.StatementPreparationRequest) anyerror!Result {
        return struct {
            fn call(ptr: *anyopaque, alloc: std.mem.Allocator, request: StatementRequest, input: StatementRoutes.StatementPreparationRequest) !Result {
                var owner = try statementOwner(ptr, request);
                defer owner.close();
                return read(&owner, alloc, request, input) catch |err| {
                    if (err != error.NotLeader and err != error.TransitionOperationBusy)
                        std.log.warn("simulated grant failure type={s} err={s}", .{ @typeName(Result), @errorName(err) });
                    return err;
                };
            }
        }.call;
    }

    /// Model the production read protocol against the actual replicated
    /// store. A missing capability is an upgrade failure, not a legacy read.
    fn catalogIdentity(ptr: *anyopaque) !metadata_api.CatalogIdentity {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return .{
            .metadata_group_id = self.node.cluster.metadata_group_id,
            .metadata_incarnation = (try self.node.metadataIncarnation()) orelse return error.MetadataIncarnationUnavailable,
        };
    }

    fn routingBudget(request: api_operation.RequestContext) api_table_catalog.RoutingBudget {
        return .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation };
    }

    fn ownerReadiness(ptr: *anyopaque, input: metadata_api.OwnerReadinessRequest, request: api_operation.RequestContext) !metadata_api.OwnerReadiness {
        var owner = try statementOwner(ptr, request);
        defer owner.close();
        try owner.ensureLinearizableReadWithContext(request);
        const store = owner.projectedStore() orelse return error.MissingMetadataStore;
        const budget = routingBudget(request);
        const allowed = try metadata_service.selectedOwnersAllowIdentityRead(&owner, input, budget);
        var result = try store.ownerReadiness(owner.alloc, owner.metadata_group_id, input, budget);
        if (result.status == .ready and !allowed) result.status = .identity_unavailable;
        _ = try owner.statementLeaderTerm(request);
        return result;
    }

    fn decisionAdmission(ptr: *anyopaque, input: metadata_api.DecisionAdmissionRequest, request: api_operation.RequestContext) !metadata_api.DecisionAdmission {
        var owner = try statementOwner(ptr, request);
        defer owner.close();
        try owner.ensureLinearizableReadWithContext(request);
        const store = owner.projectedStore() orelse return error.MissingMetadataStore;
        const result = try store.decisionAdmission(owner.alloc, owner.metadata_group_id, input, routingBudget(request));
        _ = try owner.statementLeaderTerm(request);
        return result;
    }

    fn raftSnapshotPolicy(ptr: *anyopaque, group: u64, request: api_operation.RequestContext) !metadata_api.RaftSnapshotPolicy {
        var owner = try statementOwner(ptr, request);
        defer owner.close();
        try owner.ensureLinearizableReadWithContext(request);
        const store = owner.projectedStore() orelse return error.MissingMetadataStore;
        return store.raftSnapshotPolicy(owner.alloc, owner.metadata_group_id, group);
    }

    fn privacyPolicyBinding(ptr: *anyopaque, table_name: []const u8, request: api_operation.RequestContext) !metadata_api.PrivacyPolicyBinding {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var cut = try linearizableTableRoutingSnapshot(ptr, table_name, request);
        defer self.node.freeCatalogRoutingSnapshot(&cut);
        const version = if (cut.tables.len == 0) @as([64]u8, @splat(0)) else @import("antfly_local_sources").privacy_catalog.policyBinding(self.node.cluster.alloc, cut.tables[0].indexes_json) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidPrivacyCatalog,
        };
        try request.ensureActive();
        return .{
            .metadata_group_id = cut.metadata_group_id,
            .metadata_incarnation = cut.metadata_incarnation,
            .catalog_revision = cut.catalog_revision,
            .policy_version = version,
        };
    }

    fn systemCatalog(ptr: *anyopaque, alloc: std.mem.Allocator, context: api_operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
        try context.ensureActive();
        if (input == .mutate) {
            const mutation = input.mutate.mutation;
            if (mutation.kind != .table or (mutation.action != .create and mutation.action != .drop) or
                mutation.sql_owner != null or mutation.sql_temporary_owner != null or mutation.native_service != null)
                return error.UnsupportedOperation;
            var owner = try statementOwner(ptr, context);
            defer owner.close();
            owner.catalog_request = context;
            return @import("../system_catalog/operations.zig").mutate(&owner, alloc, context, input.mutate);
        }
        // Gateway index lists and detail reads include catalog annotations
        // even when no descriptions have been installed.
        if (input == .sql_index_annotations)
            try @import("../system_catalog/replicated_reads.zig").authorize(context, input);
        const target = try readAuthority(ptr, context);
        const store = target.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        const group_id = target.cluster.metadata_group_id;
        const result = switch (input) {
            .setting_snapshot => |scope| try store.sqlSettingSnapshotJson(alloc, group_id, scope),
            .sql_index_annotations => |request| try store.getSqlIndexAnnotations(alloc, group_id, request),
            .shuffle_join_lease_read => |job| blk: {
                if (job == 0) return error.InvalidRequest;
                break :blk try std.json.Stringify.valueAlloc(alloc, try store.getShuffleJoinLease(group_id, job), .{});
            },
            .policy_definition_read => |request| try store.policyDefinitionRead(alloc, group_id, request),
            .policy_snapshot => |request| try store.sqlPolicySnapshotJson(alloc, group_id, request.table_id, request.principal, request.database, request.roles),
            // Public lookups use this stamp for the row-policy proof.
            .policy_publication_status => |table_id| blk: {
                if (!context.row_policy_install_authority or table_id == 0) return error.Forbidden;
                break :blk try store.sqlPolicyPublicationStatusJson(alloc, group_id, table_id);
            },
            .setting_mutate, .shuffle_join_lease_upsert, .shuffle_join_lease_remove => return error.Forbidden,
            // VOPR's public catalog façade does not own the private
            // publication/coordination protocols. Keep these explicit so a
            // newly added Call remains visible to exhaustive compilation.
            .managed_table_file,
            .advance_managed_table,
            .reserve_managed_cohort_files,
            .managed_file_offer_assignment,
            .assemble_managed_replica_cohort,
            .managed_cohort_attestation_scope,
            .native_primary_preparation_cut,
            .native_primary_writer_cut,
            .native_primary_writer_resume_cut,
            .native_primary_reclaim_cut,
            .native_primary_canceled_restore_reclaim_cut,
            .prepare_native_primary_mounts,
            .publish_native_primary_routes,
            .advance_native_canceled_restore_range,
            .confirm_native_canceled_restore_drained_voter,
            .confirm_native_restore_range,
            .publish_native_restore_table,
            .observe_native_restore_publication,
            .native_primary_point_route,
            .native_primary_backup_route,
            .native_primary_backup_plan,
            .native_primary_restore_route,
            .native_primary_drop_target,
            .begin_native_primary_retirement,
            .native_primary_retirement_route,
            .native_primary_canceled_restore_range,
            .native_primary_canceled_restore_mount,
            .native_primary_drain_scope,
            .verify_native_primary_retirement_support,
            .fence_native_primary_range,
            .advance_native_primary_retirement,
            .drain_native_primary_table,
            .release_native_primary_name,
            .drop_native_primary_table,
            .prepare_native_primary_create,
            .managed_file_provision_ticket,
            .managed_file_work_page,
            .managed_table_readiness,
            .managed_table_enrollment_status,
            .managed_table_point_route,
            .managed_table_range_plan,
            .seal_managed_table,
            .publish_managed_table,
            .advance_managed_table_grants,
            .reserve_managed_table,
            .admit_managed_replica_cohort,
            .managed_raft_bootstrap_ticket,
            .resolver_authority_mutate,
            .transaction_session_read,
            .transaction_session_compare,
            .restore_coordinator_read,
            .restore_coordinator_progress,
            .restore_coordinator_receipt,
            .restore_coordinator_apply,
            .restore_coordinator_ack,
            .restore_worker_apply,
            .backup_cohort_read,
            .backup_cohort_first,
            .backup_cohort_write,
            .lake_source_owner_read,
            .lake_index_lifecycle_read,
            .sql_population_lineage,
            .sql_snapshot_cohort,
            .scope_retirement_prepare,
            .store_report_basis,
            .quepaxa_replica_admission,
            .native_raft_return_cutover,
            .reserve_quepaxa_successor,
            .quepaxa_successor_plan,
            .record_quepaxa_successor_readiness,
            .quepaxa_successor_ready_cut,
            .quepaxa_replacement_candidate,
            .activate_quepaxa_successor,
            .sql_relation_boot_read,
            .sql_relation_lifetime_page,
            .sql_relation_boot_submit,
            .scope_retirement_work,
            .scope_retirement_manifest,
            .scope_retirement_submit,
            .scope_retirement_observation,
            .table_retirement_prepare,
            .table_retirement_submit,
            .table_retirement_receipt,
            .table_retirement_queue,
            .table_retirement_effects,
            .table_retirement_owner_work,
            .relational_index_status,
            .relational_index_prepare,
            .relational_index_begin,
            .relational_index_admission_status,
            .relational_index_publish_decide,
            .relational_index_publish_status,
            .relational_index_cancel,
            .relational_index_cancel_status,
            .sql_catalog_prepare,
            .sql_catalog_mutate,
            .sql_catalog_outcome,
            .sql_native_index_prepare,
            .sql_native_index_mutate,
            .sql_native_index_outcome,
            .relation_description_mutate,
            .native_memory_create,
            .native_memory_drop,
            .schema_validation_discover,
            .schema_validation_work,
            .schema_validation_prepare,
            .schema_validation_status,
            .sql_view_mutate,
            .sql_lock_read,
            .sql_lock_mutate,
            .sql_lock_outcome,
            .sql_prepared_read,
            .sql_prepared_mutate,
            .sql_prepared_outcome,
            .sql_restore_progress,
            .sql_restore_reserve,
            .sql_collation_snapshot,
            .sql_publication_capture_work,
            .sql_publication_advance,
            .sql_publication_slot_control,
            .sql_publication_collection_ack,
            .sql_authorization_read,
            .sql_authorization_mutate,
            .sql_authorization_outcome,
            .sql_type_mutate,
            .sql_type_snapshot,
            .sql_type_bindings,
            .sql_type_outcome,
            .sql_cast_mutate,
            .sql_cast_snapshot,
            .sql_cast_outcome,
            .sql_extension_snapshot,
            .sql_extension_mutate,
            .sql_extension_outcome,
            .sql_routine_mutate,
            .sql_graph_preparation_read,
            .sql_graph_preparation_admit,
            .sql_graph_preparation_outcome,
            .sql_trigger_snapshot,
            .sql_routine_snapshot,
            .sql_routine_outcome,
            .sql_sequence_admission_head,
            .sql_sequence_snapshot,
            .sql_column_sequence_handoffs,
            .sql_sequence_mutate,
            .sql_sequence_outcome,
            .sql_sequence_counter_mutate,
            .sql_sequence_prepare,
            .sql_sequence_counter_outcome,
            .lake_index_lifecycle_work,
            .lake_index_lifecycle_mutate,
            .relation_replace,
            .relation_schema_mutate,
            .policy_install_snapshot,
            .policy_publication_work,
            .policy_publication_begin,
            .policy_definition_mutate,
            .policy_publication_mutate,
            .fk_generation_publication_begin,
            .fk_generation_publication_mutate,
            .sql_completion_ready,
            .sql_completion_reference,
            .sql_completion_reference_mutate,
            .fk_publication_completion,
            .fk_generation_publication_status,
            .fk_generation_publication_work,
            .fk_generation_publication_decision,
            .fk_generation_publication_source_decision,
            .relational_index_owner_decision,
            .schema_validation_owner_read,
            .schema_validation_receipt_read,
            .schema_validation_submit,
            .relational_index_owner_ack,
            .relational_index_owner_ack_status,
            .relational_index_source_accept,
            .relational_index_source_complete,
            .relational_index_source_accept_status,
            .fk_initial_create_prepare,
            .query_population_prepare,
            .query_population_job,
            .constraint_name_prepare,
            .constraint_name_check,
            .fk_initial_child_decision,
            .fk_initial_create_begin,
            .fk_initial_create_mutate,
            .fk_initial_create_status,
            .fk_generation_table_locked,
            .fk_initial_create_work,
            .fk_initial_retirement_page,
            .store_root_enroll,
            .store_root_enrollment_status,
            .store_root_pq_pins,
            .managed_checkpoint_authority,
            .start_managed_checkpoint_policy,
            .activate_managed_checkpoint_policy,
            .change_managed_checkpoint,
            .fk_initial_retirement_signed_page,
            .fk_initial_retirement_ack,
            .fk_initial_parent_decision,
            => return error.UnsupportedOperation,
            .write_validation_revision => try std.json.Stringify.valueAlloc(alloc, metadata_api.MetadataHead{
                .metadata_group_id = group_id,
                .metadata_incarnation = try target.metadataIncarnation(),
                .metadata_epoch = try store.writeValidationRevision(group_id),
            }, .{}),
            .write_validation => |name| try store.tableWriteValidation(alloc, group_id, name),
            .table_record_read => |name| blk: {
                const table = try store.tableByName(alloc, group_id, name);
                defer if (table) |value| metadata_table_manager.freeTable(alloc, value);
                break :blk try std.json.Stringify.valueAlloc(alloc, table, .{});
            },
            .query_definition => |name| blk: {
                const definition = try store.queryTableDefinition(alloc, group_id, name);
                defer if (definition) |value| value.deinit(alloc);
                break :blk try std.json.Stringify.valueAlloc(alloc, definition, .{});
            },
            .resolve => |name| blk: {
                const value = try store.resolveSystemCatalogIdentity(alloc, group_id, name);
                defer if (value) |record| record.deinit(alloc);
                break :blk try std.json.Stringify.valueAlloc(alloc, value, .{});
            },
            .resolve_many => |request| blk: {
                const value = try store.resolveSystemCatalogIdentities(alloc, group_id, request);
                defer value.deinit(alloc);
                break :blk try std.json.Stringify.valueAlloc(alloc, value, .{});
            },
            .snapshot => blk: {
                var value = try store.systemCatalogSnapshot(alloc, group_id);
                defer value.deinit();
                break :blk try std.json.Stringify.valueAlloc(alloc, value.value, .{});
            },
            .export_snapshot => try store.exportSystemCatalog(alloc, group_id),
            .graph_authority => |request| try std.json.Stringify.valueAlloc(alloc, try store.graphAuthority(alloc, group_id, request), .{}),
            .read => |request| try store.systemCatalogRead(alloc, group_id, request),
            .list_tables => |request| try store.listSystemCatalogTables(alloc, group_id, request),
            .published_table_listing => |request| try store.listPublishedSystemCatalogTables(alloc, group_id, request),
            .table_status => |request| try store.listSystemCatalogTables(alloc, group_id, request.listing()),
            .resolver_catalog_read => |request| try store.resolverCatalogRead(alloc, group_id, request),
            .mutate => unreachable,
        };
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }

    fn head(ptr: *anyopaque) !metadata_api.MetadataHead {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const current = try self.node.metadataStatus();
        return .{
            .metadata_group_id = current.metadata_group_id,
            .metadata_incarnation = current.metadata_incarnation,
            .metadata_epoch = current.metadata_epoch,
        };
    }

    fn linearizableHead(ptr: *anyopaque, request: api_operation.RequestContext) !metadata_api.MetadataHead {
        _ = try readAuthority(ptr, request);
        try request.ensureActive();
        return head(ptr);
    }

    fn linearizableSnapshot(ptr: *anyopaque, request: api_operation.RequestContext) !metadata_api.AdminSnapshot {
        const target = try readAuthority(ptr, request);
        try request.ensureActive();
        return target.adminSnapshot();
    }

    fn status(ptr: *anyopaque) !metadata_api.MetadataStatus {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.node.metadataStatus();
    }

    fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.node.adminSnapshot();
    }

    fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.node.catalogRoutingSnapshot(deadline_ns);
    }

    fn tableRoutingSnapshot(ptr: *anyopaque, name: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.node.captureRoutingSnapshot(name, .{ .deadline_ns = deadline_ns }, true);
    }

    fn readAuthority(ptr: *anyopaque, request: api_operation.RequestContext) !MetadataHttpNodeVopr {
        try request.ensureActive();
        const self: *@This() = @ptrCast(@alignCast(ptr));
        // The remote catalog remembers the responding URI for later applied
        // reads. A partitioned replica cannot serve another node's ReadIndex
        // and then return its own pre-transition cover on that same URI.
        const cluster = self.node.cluster;
        if (cluster.currentMetadataLeaderIndex() != self.node.index) return error.NotLeader;
        return authoritativePublicApiRoutingNode(self.node, routingBudget(request), &cluster.linearizable_read_drivers[self.node.index]);
    }

    fn linearizableRoutingSnapshot(ptr: *anyopaque, request: api_operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const target = try readAuthority(ptr, request);
        return target.captureRoutingSnapshot(null, routingBudget(request), true);
    }

    fn linearizableTableRoutingSnapshot(ptr: *anyopaque, name: []const u8, request: api_operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const target = try readAuthority(ptr, request);
        return target.captureRoutingSnapshot(name, routingBudget(request), true);
    }

    fn linearizableTableProjection(ptr: *anyopaque, name: []const u8, request: api_operation.RequestContext) !metadata_api.CatalogRoutingSnapshot {
        const target = try readAuthority(ptr, request);
        return target.captureRoutingSnapshot(name, routingBudget(request), false);
    }

    fn linearizableRoutingToken(ptr: *anyopaque, request: api_operation.RequestContext) !metadata_api.CatalogRoutingChangeToken {
        const target = try readAuthority(ptr, request);
        target.cluster.scheduler_gate.lock();
        defer target.cluster.scheduler_gate.unlock();
        const store = target.sim().runtime.svc.host.owned_metadata_store orelse return error.MissingMetadataStore;
        return @import("catalog_watch.zig").routingToken(target.cluster.metadata_group_id, store);
    }

    fn freeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.node.freeCatalogRoutingSnapshot(snapshot);
    }

    fn validatePublication(
        ptr: *anyopaque,
        contract: metadata_api.CatalogPublicationContract,
    ) !bool {
        const target = try readAuthority(ptr, .{});
        var snapshot = try target.adminSnapshot();
        defer target.freeAdminSnapshot(&snapshot);
        return contract.matches(&snapshot);
    }

    fn validateTablePublication(
        ptr: *anyopaque,
        contract: metadata_api.CatalogTablePublicationContract,
    ) !bool {
        const target = try readAuthority(ptr, .{});
        var snapshot = try target.adminSnapshot();
        defer target.freeAdminSnapshot(&snapshot);
        return contract.matches(&snapshot);
    }

    fn freeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.node.freeAdminSnapshot(snapshot);
    }

    pub fn createTable(
        ptr: *anyopaque,
        _: std.mem.Allocator,
        table_name: []const u8,
        req: api_tables.CreateTableRequest,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyCreateTableMutation(self.node, table_name, req);
    }

    pub fn dropTable(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var result = try applyDropTableMutation(self.node, alloc, .{ .name = table_name });
        defer result.deinit(alloc);
    }

    fn dropTableExact(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        request: api_operation.RequestContext,
        binding: @import("topology_protocol.zig").DropTarget,
    ) !metadata_table_topology_mutations.DropResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try request.ensureActive();
        return applyDropTableMutation(self.node, alloc, binding);
    }

    fn mutateSchema(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        mode: api_tables.SchemaMutationMode,
        body: []const u8,
        expected_version: ?u32,
    ) !api_tables.SchemaMutationResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var source = PublicApiStatusSource{ .node = self.node };
        return PublicApiStatusSource.mutateSchema(&source, alloc, table_name, mode, body, expected_version);
    }

    pub fn updateSchema(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        schema_json: []const u8,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyUpdateSchemaMutation(self.node, alloc, table_name, schema_json);
    }

    fn replaceTableDefinition(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return applyReplaceTableDefinitionMutation(self.node, expected, replacement);
    }

    pub fn createIndex(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
        index_json: []const u8,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyCreateIndexMutation(self.node, alloc, table_name, index_name, index_json);
    }

    pub fn dropIndex(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try applyDropIndexMutation(self.node, alloc, table_name, index_name);
    }

    fn upsertNode(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        defer metadata_table_manager.freeNode(alloc, record);
        const target = currentMetadataMutationNode(self.node);
        try target.registerNode(record);
    }

    fn requestNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        try target.requestNodeShutdown(node_id);
    }

    fn cancelNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        try target.cancelNodeShutdown(node_id);
    }

    fn finalizeNodeShutdown(ptr: *anyopaque, node_id: u64) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        try target.finalizeNodeShutdown(node_id);
    }

    fn upsertStore(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        defer metadata_table_manager.freeStore(alloc, record);
        const target = currentMetadataMutationNode(self.node);
        try target.registerStore(record);
    }

    fn reportStoreStatus(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        report: metadata_table_manager.StoreStatusReport,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        defer metadata_node_operations.freeStoreStatusReport(alloc, report);
        const target = currentMetadataMutationNode(self.node);
        try target.reportStoreStatus(report);
    }

    fn upsertSchemaProgress(
        ptr: *anyopaque,
        _: std.mem.Allocator,
        record: metadata_table_manager.SchemaProgressRecord,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        try target.upsertSchemaProgress(record);
    }

    fn triggerReallocate(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        try target.requestReallocation(1);
    }

    fn requestSplit(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: metadata_http_server.SplitRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        var snapshot = try target.adminSnapshot();
        defer target.freeAdminSnapshot(&snapshot);
        const table = findAdminTableByName(&snapshot, table_name) orelse return error.TableNotFound;
        const source_group_id = req.source_group_id orelse findRangeForKey(snapshot.ranges, table.table_id, req.split_key) orelse return error.RangeNotFound;

        var workflow = metadata_table_workflow.TableWorkflow.init(alloc);
        defer workflow.deinit();
        try workflow.bootstrapDesiredFromCommitted(&target);
        _ = try workflow.requestSplit(&target, .{
            .transition_id = req.transition_id orelse deriveTransitionId(table_name, req.split_key, 0x53504c54),
            .table_id = table.table_id,
            .source_group_id = source_group_id,
            .destination_group_id = req.destination_group_id orelse deriveGroupId(table_name, req.split_key, 0x53504c47, source_group_id),
            .split_key = req.split_key,
        });
    }

    fn requestMerge(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: metadata_http_server.MergeRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = currentMetadataMutationNode(self.node);
        var snapshot = try target.adminSnapshot();
        defer target.freeAdminSnapshot(&snapshot);
        const table = findAdminTableByName(&snapshot, table_name) orelse return error.TableNotFound;

        var workflow = metadata_table_workflow.TableWorkflow.init(alloc);
        defer workflow.deinit();
        try workflow.bootstrapDesiredFromCommitted(&target);
        _ = try workflow.requestMerge(&target, .{
            .transition_id = req.transition_id orelse deriveTransitionId(table_name, table_name, 0x4d524754),
            .table_id = table.table_id,
            .donor_group_id = req.donor_group_id,
            .receiver_group_id = req.receiver_group_id,
            .allow_doc_identity_reassignment = req.allow_doc_identity_reassignment,
        });
    }
};

const PublicApiCatalogSource = struct {
    node: MetadataHttpNodeVopr,
    metadata_snapshot_mode: PublicApiStatusSource.MetadataSnapshotMode = .local,

    fn metadataNode(self: @This()) MetadataHttpNodeVopr {
        return switch (self.metadata_snapshot_mode) {
            .local => self.node,
            .leader_backed => currentMetadataMutationNode(self.node),
        };
    }

    fn iface(self: *@This()) api_table_catalog.CatalogSource {
        return .{
            .ptr = self,
            .io = @import("antfly_runtime_abi").io_abi.Borrow.init(&(self.node.cluster.backendRuntime(self.node.index).io() orelse std.Options.debug_io)),
            .vtable = &.{
                .admin_snapshot = adminSnapshot,
                .free_admin_snapshot = freeAdminSnapshot,
                .routing_snapshot = routingSnapshot,
                .linearizable_routing_snapshot = linearizableRoutingSnapshot,
                .free_routing_snapshot = freeRoutingSnapshot,
            },
        };
    }

    fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.metadataNode().adminSnapshot();
    }

    fn freeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.metadataNode().freeAdminSnapshot(snapshot);
    }

    fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try self.metadataNode().catalogRoutingSnapshotWithClock(deadline_ns, self.iface().io);
    }

    fn linearizableRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target = try authoritativePublicApiRoutingNode(self.node, self.iface().budget(deadline_ns), null);
        return try target.catalogRoutingSnapshotWithClock(deadline_ns, self.iface().io);
    }

    fn freeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.node.freeCatalogRoutingSnapshot(snapshot);
    }
};

fn PublicApiRouter(comptime N: usize) type {
    return struct {
        node: MetadataHttpNodeVopr,
        cluster: *MetadataHttpClusterVopr,
        api_base_uris: *const [N][]const u8,

        fn iface(self: *@This()) api_table_router.HostedGroupRouter {
            return .{
                .ptr = self,
                .vtable = &.{
                    .local_node_id = localNodeId,
                    .local_status = localStatus,
                    .group_leader_node_id = groupLeaderNodeId,
                    .node_status = nodeStatus,
                    .node_base_uri = nodeBaseUri,
                },
            };
        }

        fn localNodeId(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return @as(u64, @intCast(self.node.index + 1));
        }

        fn localStatus(ptr: *anyopaque, group_id: u64) raft_host.HostedReplicaStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.node.status(group_id);
        }

        fn groupLeaderNodeId(ptr: *anyopaque, group_id: u64, _: api_table_router.RouteBudget) ?u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const leader_index = currentGroupLeaderIndex(self.cluster, group_id) orelse return null;
            return self.cluster.cluster.configs[leader_index].host.http.host.local_node_id;
        }

        fn nodeStatus(ptr: *anyopaque, node_id: u64, group_id: u64, _: api_table_router.RouteBudget) raft_host.HostedReplicaStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (node_id == 0 or node_id > self.cluster.cluster.nodes.len) return .absent;
            return self.cluster.node(@intCast(node_id - 1)).status(group_id);
        }

        fn nodeBaseUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, _: api_table_router.RouteBudget) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (node_id == 0 or node_id > self.api_base_uris.len) return null;
            return try alloc.dupe(u8, self.api_base_uris[node_id - 1]);
        }
    };
}

const VoprAuthManager = struct {
    store: usermgr.MemoryStore,
    policy_store: casbin.MemoryAdapter,
    manager: usermgr.UserManager,

    fn init(alloc: std.mem.Allocator) !VoprAuthManager {
        var self = VoprAuthManager{
            .store = usermgr.MemoryStore.init(alloc),
            .policy_store = casbin.MemoryAdapter.init(alloc),
            .manager = undefined,
        };
        errdefer self.store.deinit();
        errdefer self.policy_store.deinit();

        self.manager = try usermgr.UserManager.init(
            alloc,
            self.store.iface(),
            try usermgr.initDefaultEnforcer(alloc, self.policy_store.iface()),
        );
        errdefer self.manager.deinit();

        try usermgr.ensureDefaultAdminUser(&self.manager, "vopr-bootstrap-password");
        return self;
    }

    pub fn deinit(self: *VoprAuthManager) void {
        self.manager.deinit();
        self.policy_store.deinit();
        self.store.deinit();
        self.* = undefined;
    }
};

const vopr_internal_service_secret = "metadata-vopr-internal-service-secret";

fn encodeBasicAuthorization(alloc: std.mem.Allocator, username: []const u8, password: []const u8) ![]u8 {
    const raw = try std.fmt.allocPrint(alloc, "{s}:{s}", .{ username, password });
    defer alloc.free(raw);
    const size = std.base64.standard.Encoder.calcSize(raw.len);
    const encoded = try alloc.alloc(u8, size);
    defer alloc.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, raw);
    return try std.fmt.allocPrint(alloc, "Basic {s}", .{encoded});
}

fn PublicApiServerOptions(comptime N: usize) type {
    return struct {
        auth_managers: ?*[N]VoprAuthManager = null,
        resource_managers: ?*[N]resource_manager_mod.ResourceManager = null,
    };
}

fn startPublicApiServers(
    comptime N: usize,
    alloc: std.mem.Allocator,
    cluster: *MetadataHttpClusterVopr,
    shared_io: std.Io,
    async_limit: std.Io.Limit,
    roots: *const [N][]const u8,
    metadata_snapshot_mode: PublicApiStatusSource.MetadataSnapshotMode,
    forward_executor: http_common.RequestExecutor,
    listeners: *[N]api_http_test_runtime.Runtime,
    servers: *[N]api_http_server.ApiHttpServer,
    status_sources: *[N]PublicApiStatusSource,
    catalog_sources: *[N]PublicApiCatalogSource,
    routers: *[N]PublicApiRouter(N),
    read_sources: *[N]api_table_reads.HostedProvisionedTableReadSource,
    write_sources: *[N]api_table_writes.HostedProvisionedTableWriteSource,
    options: PublicApiServerOptions(N),
    api_base_uris: *[N][]const u8,
) !void {
    const http_alloc = leanVoprHttpAllocator();
    var started: usize = 0;
    errdefer {
        for (0..started) |i| listeners[i].deinit();
        for (0..started) |i| servers[i].deinit();
    }

    for (0..N) |i| {
        status_sources[i] = .{ .node = cluster.node(i), .metadata_snapshot_mode = metadata_snapshot_mode };
        catalog_sources[i] = .{ .node = cluster.node(i), .metadata_snapshot_mode = metadata_snapshot_mode };
        routers[i] = .{ .node = cluster.node(i), .cluster = cluster, .api_base_uris = api_base_uris };
        read_sources[i] = api_table_reads.HostedProvisionedTableReadSource.init(
            roots[i],
            catalog_sources[i].iface(),
            read_gate.alreadyReadSafeBarrier(),
            routers[i].iface(),
            forward_executor,
        );
        _ = read_sources[i].withIoInterface(shared_io, async_limit);
        _ = read_sources[i].withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
        write_sources[i] = api_table_writes.HostedProvisionedTableWriteSource.init(
            roots[i],
            catalog_sources[i].iface(),
            routers[i].iface(),
            forward_executor,
        );
        _ = write_sources[i].withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
        attachHostedSourcesBackendRuntimeForVopr(&read_sources[i], &write_sources[i], cluster.backendRuntime(i));
        var server_config: api_http_server.ApiHttpServerConfig = .{
            .backend_runtime = cluster.backendRuntime(i),
            .internal_service_secret = vopr_internal_service_secret,
            .internal_service_issuer = "metadata-vopr",
        };
        if (options.auth_managers) |auth_managers| {
            server_config.auth_enabled = true;
            server_config.user_manager = &auth_managers[i].manager;
        }
        if (options.resource_managers) |resource_managers|
            server_config.resource_manager = &resource_managers[i];
        servers[i] = api_http_server.ApiHttpServer.initForTestingWithRequestAllocator(
            alloc,
            http_alloc,
            server_config,
            status_sources[i].iface(),
            read_sources[i].source(),
            write_sources[i].source(),
        );
        listeners[i] = try api_http_test_runtime.Runtime.startShared(http_alloc, shared_io, &servers[i]);
        started += 1;
    }

    var uri_count: usize = 0;
    errdefer for (0..uri_count) |i| alloc.free(api_base_uris[i]);
    for (0..N) |i| {
        api_base_uris[i] = try listeners[i].baseUri(alloc);
        uri_count += 1;
    }
}

fn attachHostedSourcesBackendRuntimeForVopr(
    read_source: *api_table_reads.HostedProvisionedTableReadSource,
    write_source: *api_table_writes.HostedProvisionedTableWriteSource,
    backend_runtime: *db_mod.background_runtime.BackendRuntime,
) void {
    _ = read_source.withBackendRuntime(backend_runtime);
    _ = write_source.withBackendRuntime(backend_runtime);
    _ = write_source.withForegroundDerivedProgress();
}

fn closeHostedPublicApiCaches(comptime N: usize, write_sources: *[N]api_table_writes.HostedProvisionedTableWriteSource) void {
    for (write_sources) |*source| {
        api_table_writes.closeHostedManagedDbCacheForRoot(source.replica_root_dir);
    }
}

fn deinitPublicApiServers(comptime N: usize, servers: *[N]api_http_server.ApiHttpServer) void {
    for (servers) |*server| server.deinit();
}

fn deinitPublicApiStack(
    comptime N: usize,
    listeners: *[N]api_http_test_runtime.Runtime,
    servers: *[N]api_http_server.ApiHttpServer,
    write_sources: *[N]api_table_writes.HostedProvisionedTableWriteSource,
) void {
    for (listeners) |*listener| listener.deinit();
    closeHostedPublicApiCaches(N, write_sources);
    deinitPublicApiServers(N, servers);
}

fn PublicApiTestRig(comptime N: usize) type {
    return struct {
        alloc: std.mem.Allocator,
        http_io: std.Io.Threaded,
        listeners: [N]api_http_test_runtime.Runtime = undefined,
        servers: [N]api_http_server.ApiHttpServer = undefined,
        status_sources: [N]PublicApiStatusSource = undefined,
        catalog_sources: [N]PublicApiCatalogSource = undefined,
        routers: [N]PublicApiRouter(N) = undefined,
        read_sources: [N]api_table_reads.HostedProvisionedTableReadSource = undefined,
        write_sources: [N]api_table_writes.HostedProvisionedTableWriteSource = undefined,
        api_base_uris: [N][]const u8 = undefined,
        forward_executor: std_http_executor.StdHttpExecutor = undefined,
        client_executor: std_http_executor.StdHttpExecutor = undefined,
        client: api_http_client.ApiHttpClient = undefined,
        metadata_client: metadata_http_client.MetadataHttpClient = undefined,

        pub fn initInPlace(
            self: *@This(),
            alloc: std.mem.Allocator,
            cluster: *MetadataHttpClusterVopr,
            roots: [N][]const u8,
        ) !void {
            try self.initWithMetadataMode(alloc, cluster, roots, .local);
        }

        fn initLeaderBackedInPlace(
            self: *@This(),
            alloc: std.mem.Allocator,
            cluster: *MetadataHttpClusterVopr,
            roots: [N][]const u8,
        ) !void {
            try self.initWithMetadataMode(alloc, cluster, roots, .leader_backed);
        }

        fn initLeaderBackedWithAuthInPlace(
            self: *@This(),
            alloc: std.mem.Allocator,
            cluster: *MetadataHttpClusterVopr,
            roots: [N][]const u8,
            auth_managers: *[N]VoprAuthManager,
        ) !void {
            try self.initWithMetadataModeAndOptions(alloc, cluster, roots, .leader_backed, .{ .auth_managers = auth_managers });
        }

        fn initWithMetadataMode(
            self: *@This(),
            alloc: std.mem.Allocator,
            cluster: *MetadataHttpClusterVopr,
            roots: [N][]const u8,
            metadata_snapshot_mode: PublicApiStatusSource.MetadataSnapshotMode,
        ) !void {
            try self.initWithMetadataModeAndOptions(alloc, cluster, roots, metadata_snapshot_mode, .{});
        }

        fn initWithMetadataModeAndOptions(
            self: *@This(),
            alloc: std.mem.Allocator,
            cluster: *MetadataHttpClusterVopr,
            roots: [N][]const u8,
            metadata_snapshot_mode: PublicApiStatusSource.MetadataSnapshotMode,
            options: PublicApiServerOptions(N),
        ) !void {
            self.* = .{
                .alloc = alloc,
                .http_io = std.Io.Threaded.init(leanVoprHttpAllocator(), .{ .stack_size = lean_vopr_thread_stack_size }),
            };
            self.forward_executor.initSharedInPlace(std.heap.page_allocator, .{}, &self.http_io);
            errdefer self.forward_executor.deinit();

            try startPublicApiServers(
                N,
                alloc,
                cluster,
                self.http_io.io(),
                self.http_io.async_limit,
                &roots,
                metadata_snapshot_mode,
                self.forward_executor.executor(),
                &self.listeners,
                &self.servers,
                &self.status_sources,
                &self.catalog_sources,
                &self.routers,
                &self.read_sources,
                &self.write_sources,
                options,
                &self.api_base_uris,
            );
            errdefer {
                deinitPublicApiStack(N, &self.listeners, &self.servers, &self.write_sources);
                for (self.api_base_uris) |uri| alloc.free(uri);
            }

            self.client_executor.initSharedInPlace(std.heap.page_allocator, .{}, &self.http_io);
            errdefer self.client_executor.deinit();

            self.client = api_http_client.ApiHttpClient.init(std.heap.page_allocator, self.client_executor.executor());
            _ = self.client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
            self.metadata_client = metadata_http_client.MetadataHttpClient.init(std.heap.page_allocator, self.client_executor.executor());

            for (0..N) |i| try cluster.node(i).runRound();
        }

        fn init(
            alloc: std.mem.Allocator,
            cluster: *MetadataHttpClusterVopr,
            roots: [N][]const u8,
        ) !@This() {
            var self: @This() = undefined;
            try self.initInPlace(alloc, cluster, roots);
            return self;
        }

        pub fn deinit(self: *@This()) void {
            self.client_executor.deinit();
            deinitPublicApiStack(N, &self.listeners, &self.servers, &self.write_sources);
            for (self.api_base_uris) |uri| self.alloc.free(uri);
            self.forward_executor.deinit();
            self.http_io.deinit();
            self.* = undefined;
        }
    };
}

/// Deployment-shaped metadata/data/public-HTTP owner graph for the composed
/// full-cluster VOPR scenario. Metadata and Raft retain their deterministic
/// explicit-step transport while every public listener, forwarding request,
/// client, timeout, and shutdown task borrows the caller's single VoprIo.
pub const VoprPublicClusterFixture = struct {
    pub const BootstrapPhase = enum(u8) {
        created,
        local_resources_ready,
        metadata_runtime_ready,
        raft_wire_ready,
        metadata_quorum_ready,
        projected_tables_ready,
        hosted_data_ready,
        public_stack_ready,
    };

    pub const FaultMode = enum { clean, metadata_partition, node_restart, graph_inflight_restart, graph_topology_churn, graph_transport_failure, partial_http_write, resource_pressure };
    pub const node_count = 3;
    pub const metadata_group_id: u64 = 6840;
    pub const table_id: u64 = 6841;
    pub const data_group_id: u64 = 6842;
    pub const tenant_table_id: u64 = 6843;
    pub const tenant_data_group_id: u64 = 6844;
    pub const graph_data_group_id: u64 = 6845;
    const graph_index_name = "graph_idx";
    const graph_indexes_json =
        "{\"full_text_index_v0\":{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"},\"graph_idx\":{\"type\":\"graph\"}}";

    alloc: std.mem.Allocator,
    sim: *vopr.vopr_io.VoprIo,
    tmp: std.testing.TmpDir,
    roots: [node_count][]u8 = undefined,
    root_count: usize = 0,
    catalogs: [node_count][]u8 = undefined,
    catalog_count: usize = 0,
    stores: [node_count]raft_engine.core.MemoryStorage = undefined,
    store_count: usize = 0,
    factories: [node_count]TestDescriptorFactory = undefined,
    factory_count: usize = 0,
    modeled_devices: [node_count]storage_sim.ModeledDevice = undefined,
    modeled_device_count: usize = 0,
    modeled_configurators: [node_count]ModeledDbOpenConfigurator = undefined,
    resource_managers: [node_count]resource_manager_mod.ResourceManager = undefined,
    resource_manager_count: usize = 0,
    resource_reservations: [node_count]?resource_manager_mod.BatchReservation = @splat(null),
    cluster: MetadataHttpClusterVopr = undefined,
    cluster_live: bool = false,
    cluster_started: bool = false,
    raft_wire_executor: io_http_executor.IoHttpExecutor = undefined,
    raft_wire_executor_live: bool = false,
    raft_wire_runtimes: [node_count]raft_transport.HttpxRuntime = undefined,
    raft_wire_runtime_count: usize = 0,
    raft_wire_targets: [node_count]raft_transport.AbsoluteHttpExecutor = undefined,
    raft_wire_requests: u64 = 0,
    listeners: [node_count]api_http_test_runtime.Runtime = undefined,
    servers: [node_count]api_http_server.ApiHttpServer = undefined,
    status_sources: [node_count]PublicApiStatusSource = undefined,
    catalog_sources: [node_count]PublicApiCatalogSource = undefined,
    routers: [node_count]PublicApiRouter(node_count) = undefined,
    read_sources: [node_count]api_table_reads.HostedProvisionedTableReadSource = undefined,
    write_sources: [node_count]api_table_writes.HostedProvisionedTableWriteSource = undefined,
    api_base_uris: [node_count][]const u8 = undefined,
    uri_count: usize = 0,
    forward_http_executor: io_http_executor.IoHttpExecutor = undefined,
    client_http_executor: io_http_executor.IoHttpExecutor = undefined,
    forward_executor_live: bool = false,
    client_executor_live: bool = false,
    stack_live: bool = false,
    client: api_http_client.ApiHttpClient = undefined,
    metadata_leader_index: usize = 0,
    client_index: usize = 0,
    graph_remote_client_index: usize = 0,
    graph_restart_node_index: usize = 0,
    actual_host_count: usize = 0,
    write_done: std.Io.Event = .unset,
    tenant_write_done: std.Io.Event = .unset,
    resource_recovered: std.Io.Event = .unset,
    graph_round_paused: std.Io.Event = .unset,
    graph_fault_recovered: std.Io.Event = .unset,
    graph_fault_workload_ready: std.Io.Event = .unset,
    fault_mode: FaultMode = .clean,
    write_finished: bool = false,
    read_finished: bool = false,
    tenant_write_finished: bool = false,
    tenant_read_finished: bool = false,
    graph_read_finished: bool = false,
    fault_finished: bool = false,
    write_sound: bool = false,
    read_sound: bool = false,
    tenant_write_sound: bool = false,
    tenant_read_sound: bool = false,
    table_isolation_sound: bool = false,
    graph_query_sound: bool = false,
    graph_inflight_restart_observed: bool = false,
    graph_inflight_restart_recovered: bool = false,
    graph_topology_churn_observed: bool = false,
    graph_topology_churn_finalized: bool = false,
    graph_topology_churn_error_code: u64 = 0,
    graph_topology_partial_rejected_sound: bool = false,
    graph_transport_failure_injected: bool = false,
    graph_transport_failure_observed: bool = false,
    graph_transport_failure_error_code: u64 = 0,
    graph_partial_rejected_sound: bool = false,
    topology_sound: bool = false,
    resource_denial_sound: bool = false,
    resource_recovery_sound: bool = false,
    resource_pressure_observed: bool = false,
    resource_denial_error_code: u64 = 0,
    cleanup_sound: bool = false,
    request_errors: u64 = 0,
    last_request_error_code: u64 = 0,
    complete: bool = false,
    bootstrap_phase: BootstrapPhase = .created,
    teardown_started: bool = false,

    pub fn init(alloc: std.mem.Allocator, sim: *vopr.vopr_io.VoprIo) !*VoprPublicClusterFixture {
        return initWithDataPlaneOwnership(alloc, sim, .co_located);
    }

    /// Construct the metadata quorum with projected data placements owned by
    /// external production DataServers from the first reconciliation round.
    /// This avoids materializing a shadow hosted data plane merely to tear it
    /// down again before the production owners start.
    pub fn initExternalDataPlane(
        alloc: std.mem.Allocator,
        sim: *vopr.vopr_io.VoprIo,
    ) !*VoprPublicClusterFixture {
        return initWithDataPlaneOwnership(alloc, sim, .external);
    }

    fn initWithDataPlaneOwnership(
        alloc: std.mem.Allocator,
        sim: *vopr.vopr_io.VoprIo,
        comptime data_plane_ownership: MetadataHttpClusterVopr.DataPlaneOwnership,
    ) !*VoprPublicClusterFixture {
        const self = try create(alloc, sim);
        errdefer self.deinit();
        try self.bootstrapWithDataPlaneOwnership(data_plane_ownership);
        return self;
    }

    pub fn create(
        alloc: std.mem.Allocator,
        sim: *vopr.vopr_io.VoprIo,
    ) !*VoprPublicClusterFixture {
        const self = try alloc.create(VoprPublicClusterFixture);
        self.* = .{
            .alloc = alloc,
            .sim = sim,
            .tmp = std.testing.tmpDir(.{}), // vopr-audit: allow(host_filesystem) unique process-local namespace; all modeled I/O still uses VoprIo
        };
        return self;
    }

    pub fn bootstrap(self: *VoprPublicClusterFixture) !void {
        return self.bootstrapWithDataPlaneOwnership(.co_located);
    }

    pub fn bootstrapExternalDataPlane(self: *VoprPublicClusterFixture) !void {
        return self.bootstrapWithDataPlaneOwnership(.external);
    }

    pub fn bootstrapExternalQuorum(self: *VoprPublicClusterFixture) !void {
        try self.bootstrapQuorum(.external);
    }

    fn bootstrapQuorum(
        self: *VoprPublicClusterFixture,
        comptime data_plane_ownership: MetadataHttpClusterVopr.DataPlaneOwnership,
    ) !void {
        if (self.bootstrap_phase != .created) return error.PublicClusterFixtureAlreadyBootstrapped;
        const alloc = self.alloc;
        const sim = self.sim;

        for (0..node_count) |index| {
            self.stores[index] = raft_engine.core.MemoryStorage.init(alloc);
            self.store_count += 1;
            self.modeled_devices[index] = storage_sim.ModeledDevice.init(alloc);
            self.modeled_device_count += 1;
            var budgets = resource_manager_mod.Options.defaultBudgets();
            budgets[@backingInt(resource_manager_mod.Slice.relational_preparation_working_set)].hard_limit_bytes = 16 * 1024 * 1024;
            self.resource_managers[index] = resource_manager_mod.ResourceManager.init(.{
                .budgets = budgets,
                .memory_budget = .{
                    .soft_limit_bytes = 384 * 1024 * 1024,
                    .hard_limit_bytes = 512 * 1024 * 1024,
                },
                .query_embedding_cache_bytes = 4 * 1024 * 1024,
                .identity_allocator = alloc,
            });
            self.resource_manager_count += 1;
            self.modeled_configurators[index] = .{
                .device = &self.modeled_devices[index],
                .device_incarnation = index + 1,
                .resource_manager = &self.resource_managers[index],
            };
            self.roots[index] = try std.fmt.allocPrint(
                alloc,
                ".zig-cache/tmp/{s}/full-cluster-node-{d}",
                .{ self.tmp.sub_path, index + 1 },
            );
            self.root_count += 1;
            self.catalogs[index] = try std.fmt.allocPrint(
                alloc,
                ".zig-cache/tmp/{s}/full-cluster-node-{d}.catalog",
                .{ self.tmp.sub_path, index + 1 },
            );
            self.catalog_count += 1;
        }
        // The host tmpDir above is only a unique namespace. The composed
        // fixture's storage roots belong to VoprIo's modeled filesystem.
        try std.Io.Dir.cwd().createDirPath(sim.io(), std.fs.path.dirname(self.roots[0]).?);
        for (0..node_count) |index| {
            self.factories[index] = .{
                .alloc = alloc,
                .store = &self.stores[index],
                .peers = &.{ 1, 2, 3 },
                // This composed fixture owns structural transitions across
                // replica descriptor retirement. Individual descriptor churn
                // must not discard a coordinator between workflow steps.
                .retain_transition_runtimes = true,
            };
            self.factory_count += 1;
            if (data_plane_ownership == .co_located) {
                self.factories[index].split_runtime.replica_root_dir = self.roots[index];
                self.factories[index].merge_runtime.replica_root_dir = self.roots[index];
            }
        }
        self.bootstrap_phase = .local_resources_ready;

        var configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
            makeHostVoprConfig(1, metadata_group_id, self.roots[0], self.catalogs[0]),
            makeHostVoprConfig(2, metadata_group_id, self.roots[1], self.catalogs[1]),
            makeHostVoprConfig(3, metadata_group_id, self.roots[2], self.catalogs[2]),
        };
        // Raft rounds are deliberately bounded and synchronous in this
        // fixture. The send still crosses the virtual fault router and a real
        // httpx/VoprIo socket; it simply completes before the next round.
        for (&configs) |*config| config.host.http.transport.driver.async_send_worker_count = 0;
        const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
            makeHostVoprDepsWithBorrowedIo(&self.factories[0], sim.io()),
            makeHostVoprDepsWithBorrowedIo(&self.factories[1], sim.io()),
            makeHostVoprDepsWithBorrowedIo(&self.factories[2], sim.io()),
        };
        // The composed exact-replay fixture keeps its data storage in the
        // same modeled world as Raft and HTTP. Focused metadata differential
        // fixtures continue to exercise the native test filesystem.
        self.cluster = try MetadataHttpClusterVopr.initWithFilesystemIo(alloc, metadata_group_id, &configs, &deps, sim.io());
        self.cluster_live = true;
        self.cluster.setDataPlaneOwnership(data_plane_ownership);
        for (0..node_count) |index| self.catalog_sources[index] = .{
            .node = self.cluster.node(index),
            .metadata_snapshot_mode = .leader_backed,
        };
        // startAll publishes the harness's default in-process routes. Do that
        // before replacing them with concrete httpx listener targets so the
        // wire routes remain authoritative throughout bootstrap.
        // Teardown owns partially started hosts too; quorum formation may
        // be canceled after their maintenance tasks have already parked.
        self.cluster_started = true;
        try self.cluster.startAll();
        self.cluster.virtual_network.useSerializedDrains();
        self.bootstrap_phase = .metadata_runtime_ready;
        self.raft_wire_executor = io_http_executor.IoHttpExecutor.init(alloc, sim.io(), .{
            // The metadata harness drains one serialized Raft delivery at a
            // time. Use a fresh real HTTP/1 connection for each frame so a
            // scheduler-controlled keep-alive expiry cannot turn the next
            // non-idempotent POST into an ambiguous stale-socket reuse. The
            // production data-Raft composition separately exercises pooled
            // async delivery and retry ownership.
            .keep_alive = false,
            .connect_timeout_ms = 0,
            .read_timeout_ms = 0,
            .write_timeout_ms = 0,
            .pool_max_connections = 24,
            .pool_max_per_host = 8,
        });
        self.raft_wire_executor_live = true;
        for (0..node_count) |index| {
            self.raft_wire_runtimes[index] = try raft_transport.HttpxRuntime.start(
                alloc,
                sim.io(),
                self.cluster.cluster.node(index).serverRequestExecutor(),
            );
            self.raft_wire_runtime_count += 1;
            self.raft_wire_targets[index] = .{
                .alloc = alloc,
                .base_uri = self.raft_wire_runtimes[index].base_uri,
                .inner = self.raft_wire_executor.executor(),
            };
            const node_id = self.cluster.cluster.configs[index].host.http.host.local_node_id;
            try self.cluster.virtual_network.registerNode(
                node_id,
                self.raft_wire_targets[index].executor(),
            );
        }
        self.bootstrap_phase = .raft_wire_ready;
        if (data_plane_ownership == .co_located) {
            for (0..node_count) |index| {
                self.cluster.backendRuntime(index).setDbOpenConfigurator(self.modeled_configurators[index].iface());
                self.factories[index].split_runtime.backend_runtime = self.cluster.backendRuntime(index);
                self.factories[index].merge_runtime.backend_runtime = self.cluster.backendRuntime(index);
            }
        }
        self.metadata_leader_index = try finishBootstrappedMetadataCluster(&self.cluster, 48, true);
        self.bootstrap_phase = .metadata_quorum_ready;
    }

    fn bootstrapWithDataPlaneOwnership(
        self: *VoprPublicClusterFixture,
        comptime data_plane_ownership: MetadataHttpClusterVopr.DataPlaneOwnership,
    ) !void {
        if (comptime control_only_storage_sources and data_plane_ownership == .co_located)
            return error.CoLocatedDataPlaneRequiresPhysicalStorage;
        try self.bootstrapQuorum(data_plane_ownership);
        const alloc = self.alloc;
        const sim = self.sim;
        var workflow = metadata_table_workflow.TableWorkflow.init(alloc);
        defer workflow.deinit();
        const ranges = [_]metadata_table_manager.RangeRecord{
            .{
                .group_id = data_group_id,
                .table_id = table_id,
                .start_key = if (data_plane_ownership == .external) "" else "doc:a",
                .end_key = "doc:m",
            },
            .{
                .group_id = graph_data_group_id,
                .table_id = table_id,
                .start_key = "doc:m",
                .end_key = null,
            },
        };
        if (data_plane_ownership == .external) {
            try self.initializeExternalProjectedTables(&workflow, &ranges);
            self.bootstrap_phase = .projected_tables_ready;
            return;
        }

        try createActiveTableRanges(&workflow, &self.cluster, self.metadata_leader_index, .{
            .table_id = table_id,
            .name = "docs",
            .description = "full cluster VOPR documents",
            .indexes_json = graph_indexes_json,
            .desired_replica_count = 2,
            .min_ranges = 1,
        }, &ranges, 192);
        const placement = try waitForFirstProjectedRange(
            &self.cluster,
            self.metadata_leader_index,
            2,
            2,
            true,
            192,
        );
        self.actual_host_count = placement.active_count;
        self.client_index = placement.non_host_index orelse return error.FullClusterNonHostMissing;
        try std.testing.expect(try self.cluster.waitForGroupStatusCount(graph_data_group_id, .active, 2, 192));
        self.graph_restart_node_index = currentGroupLeaderIndex(&self.cluster, graph_data_group_id) orelse
            return error.FullClusterGraphLeaderMissing;
        const receiver_leader_index = currentGroupLeaderIndex(&self.cluster, data_group_id) orelse
            return error.FullClusterDataLeaderMissing;
        // Metadata transition actions execute on the metadata leader, while
        // adjacent data ranges need not be colocated with it. Point that
        // runtime at the actual donor and receiver leaders so the VOPR mode
        // crosses a real node-local storage boundary instead of silently
        // falling back to an empty metadata-leader directory.
        for (&self.factories) |*factory| {
            factory.merge_runtime.replica_root_dir = null;
            factory.merge_runtime.backend_runtime = null;
            factory.merge_runtime.donor_replica_root_dir = null;
            factory.merge_runtime.donor_backend_runtime = null;
            factory.merge_runtime.donor_write_source = null;
            factory.merge_runtime.receiver_write_source = null;
        }
        const merge_runtime = &self.factories[self.metadata_leader_index].merge_runtime;
        merge_runtime.replica_root_dir = self.roots[receiver_leader_index];
        merge_runtime.backend_runtime = self.cluster.backendRuntime(receiver_leader_index);
        merge_runtime.donor_replica_root_dir = self.roots[self.graph_restart_node_index];
        merge_runtime.donor_backend_runtime = self.cluster.backendRuntime(self.graph_restart_node_index);
        var graph_remote_client_found = false;
        for (0..node_count) |index| {
            if (self.cluster.node(index).status(graph_data_group_id) == .active) continue;
            self.graph_remote_client_index = index;
            graph_remote_client_found = true;
            break;
        }
        if (!graph_remote_client_found) return error.FullClusterGraphRemoteClientMissing;
        try ensureGroupGraphIndexOnActiveReplicas(
            &self.cluster,
            self.roots[0..],
            data_group_id,
            graph_index_name,
            192,
        );
        try ensureGroupGraphIndexOnActiveReplicas(
            &self.cluster,
            self.roots[0..],
            graph_data_group_id,
            graph_index_name,
            192,
        );
        try seedGroupDocsAcrossReplicaRoots(&self.cluster, self.roots[0..], data_group_id, &.{
            .{ .key = "doc:b", .value = "{\"title\":\"identity bootstrap left\"}" },
        });
        try seedGroupDocsAcrossReplicaRoots(&self.cluster, self.roots[0..], graph_data_group_id, &.{
            .{ .key = "doc:x", .value = "{\"title\":\"identity bootstrap right\"}" },
        });
        const graph_groups = [_]u64{ data_group_id, graph_data_group_id };
        const status_node = currentMetadataMutationNode(self.cluster.node(self.metadata_leader_index));
        try reportRuntimeDocIdentityForActiveReplicas(
            &self.cluster,
            status_node,
            self.roots[0..],
            "docs",
            &graph_groups,
            null,
        );
        try self.cluster.stepAll();

        const tenant_ranges = [_]metadata_table_manager.RangeRecord{.{
            .group_id = tenant_data_group_id,
            .table_id = tenant_table_id,
            .start_key = "tenant:a",
            .end_key = null,
        }};
        try createActiveTableRanges(&workflow, &self.cluster, self.metadata_leader_index, .{
            .table_id = tenant_table_id,
            .name = "tenant_b_docs",
            .description = "full cluster VOPR tenant-isolation documents",
            .indexes_json = api_tables.default_indexes_json,
            .desired_replica_count = 2,
            .min_ranges = 1,
        }, &tenant_ranges, 192);
        _ = try waitForFirstProjectedRange(
            &self.cluster,
            self.metadata_leader_index,
            3,
            2,
            true,
            192,
        );
        try ensureGroupTextIndexOnActiveReplicas(
            &self.cluster,
            self.roots[0..],
            tenant_data_group_id,
            api_tables.default_full_text_index_name,
            192,
        );
        self.bootstrap_phase = .hosted_data_ready;

        const deterministic_http_config: io_http_executor.IoHttpExecutorConfig = .{
            .keep_alive = true,
            .connect_timeout_ms = 0,
            .read_timeout_ms = 0,
            .write_timeout_ms = 0,
            .pool_max_connections = 24,
            .pool_max_per_host = 8,
        };
        self.forward_http_executor = io_http_executor.IoHttpExecutor.init(alloc, sim.io(), deterministic_http_config);
        self.forward_executor_live = true;
        self.client_http_executor = io_http_executor.IoHttpExecutor.init(alloc, sim.io(), deterministic_http_config);
        self.client_executor_live = true;
        const borrowed_roots = [_][]const u8{ self.roots[0], self.roots[1], self.roots[2] };
        try startPublicApiServers(
            node_count,
            alloc,
            &self.cluster,
            sim.io(),
            .limited(16),
            &borrowed_roots,
            .leader_backed,
            self.forward_http_executor.executor(),
            &self.listeners,
            &self.servers,
            &self.status_sources,
            &self.catalog_sources,
            &self.routers,
            &self.read_sources,
            &self.write_sources,
            .{ .resource_managers = &self.resource_managers },
            &self.api_base_uris,
        );
        // Publish listener and cache ownership before range bootstrap can
        // suspend while opening writers. A cutoff must be able to stop the
        // public stack even when those writes have not finished initializing.
        self.uri_count = node_count;
        self.stack_live = true;
        // The hosted public stack owns the resident group writers. Retain
        // those exact writers for the real merge coordinator instead of
        // reopening live LSM roots through a parallel test-only path.
        merge_runtime.donor_write_source = &self.write_sources[self.graph_restart_node_index];
        merge_runtime.receiver_write_source = &self.write_sources[receiver_leader_index];
        // Hosted writers do not run DataServer's range-apply bootstrap. Install
        // the projected bounds before any workload or structural coordinator
        // opens them; an unbounded donor would erase the receiver during copy.
        for (ranges) |range| {
            for (0..node_count) |index| {
                if (self.cluster.node(index).status(range.group_id) != .active) continue;
                var lease = try self.write_sources[index].leaseGroupWriter(alloc, range.group_id, "docs");
                defer lease.release();
                try lease.db().updateRange(.{ .start = range.start_key, .end = range.end_key orelse "" });
            }
        }
        const graph_hook = api_distributed_graph.LifecycleHook{
            .ptr = self,
            .reach_fn = reachDistributedGraphLifecycle,
        };
        for (&self.read_sources) |*source| _ = source.withDistributedGraphLifecycleHook(graph_hook);
        self.client = api_http_client.ApiHttpClient.init(alloc, self.client_http_executor.executor());
        for (0..node_count) |index| try self.cluster.node(index).runRound();
        self.bootstrap_phase = .public_stack_ready;
    }

    pub fn bootstrapPhaseOrdinal(self: *const VoprPublicClusterFixture) u8 {
        return @backingInt(self.bootstrap_phase);
    }

    pub fn externalCatalogSource(
        self: *VoprPublicClusterFixture,
        index: usize,
    ) !api_table_catalog.CatalogSource {
        if (index >= node_count) return error.InvalidNodeIndex;
        return self.catalog_sources[index].iface();
    }

    pub fn replaceExternalTransitionOps(
        self: *VoprPublicClusterFixture,
        index: usize,
        ops: raft_shard_ops.ShardOperationAdapter,
    ) !raft_shard_ops.OwnedShardOperationAdapter.Registration {
        if (index >= node_count) return error.InvalidNodeIndex;
        return try self.cluster.node(index).replaceTransitionOps(ops);
    }

    /// Replace the source catalog through metadata Raft and wait until every
    /// projected replica observes the exact bytes. Exact-cutover authority is
    /// fenced against these bytes, so returning early would weaken the
    /// topology-change history into a local callback race.
    pub fn replaceReplicationSources(
        self: *VoprPublicClusterFixture,
        replication_sources_json: []const u8,
    ) !void {
        const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse
            return error.MetadataLeaderUnavailable;
        const leader = self.cluster.node(leader_index);
        const tables = try leader.listProjectedTables(self.alloc);
        defer leader.freeProjectedTables(self.alloc, tables);
        const current = for (tables) |record| {
            if (record.table_id == table_id) break record;
        } else return error.TableNotFound;
        var replacement = current;
        replacement.replication_sources_json = replication_sources_json;
        try leader.upsertTable(replacement);

        for (0..64) |_| {
            var all_current = true;
            for (0..node_count) |index| {
                const node = self.cluster.node(index);
                const projected = try node.listProjectedTables(self.alloc);
                defer node.freeProjectedTables(self.alloc, projected);
                const matches = for (projected) |record| {
                    if (record.table_id != table_id) continue;
                    break std.mem.eql(
                        u8,
                        record.replication_sources_json,
                        replication_sources_json,
                    );
                } else false;
                if (!matches) {
                    all_current = false;
                    break;
                }
            }
            if (all_current) return;
            try self.cluster.stepAll();
        }
        return error.ReplicationSourceProjectionTimeout;
    }

    pub fn upsertReplicationSourceStatus(
        self: *VoprPublicClusterFixture,
        record: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse
            return error.MetadataLeaderUnavailable;
        try self.cluster.node(leader_index).upsertReplicationSourceStatus(record);
    }

    pub fn claimReplicationSourceCutoverDurable(
        self: *VoprPublicClusterFixture,
        expected_replication_sources_json: []const u8,
        expected_authority_id: u64,
        record: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse
            return error.MetadataLeaderUnavailable;
        try self.cluster.node(leader_index).claimReplicationSourceCutoverDurable(
            expected_replication_sources_json,
            expected_authority_id,
            record,
        );
    }

    pub fn replicationSourceAuthorityCurrent(
        self: *VoprPublicClusterFixture,
        expected_replication_sources_json: []const u8,
        expected: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse
            return error.MetadataLeaderUnavailable;
        try self.cluster.node(leader_index).replicationSourceAuthorityCurrent(
            expected_replication_sources_json,
            expected,
        );
    }

    pub fn completeReplicationSourceCutoverRetirementDurable(
        self: *VoprPublicClusterFixture,
        expected: metadata_table_manager.ReplicationSourceStatusRecord,
    ) !void {
        const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse
            return error.MetadataLeaderUnavailable;
        try self.cluster.node(leader_index).completeReplicationSourceCutoverRetirementDurable(expected);
    }

    // All metadata voters here are concrete instances of the same linked
    // decoder. Check every live replica's applied incarnation and actual
    // stable Raft configuration before reserving that proof for this roster.
    pub fn configureStatementTransport(self: *VoprPublicClusterFixture, executor: http_common.RequestExecutor) !void {
        const cluster = &self.cluster;
        if (cluster.data_plane_ownership != .external or cluster.statements != null) return error.InvalidArgument;
        const proof = try waitForMetadataReadAuthority(cluster, 48);
        const node = cluster.node(proof.node_index);
        const identity = try node.metadataIncarnation() orelse return error.MetadataIncarnationUnavailable;
        const status = node.sim().raftStatus(metadata_group_id) orelse return error.NotLeader;
        if (status.soft.role != .leader or status.hard.current_term != proof.term) return error.NotLeader;
        const fingerprint = try StatementRuntime.roster(cluster, status);
        for (cluster.cluster.node_live, 0..) |live, index| {
            if (!live or cluster.restart_in_progress[index]) return error.SimulationNodeUnavailable;
            const peer = cluster.node(index);
            const observed = peer.sim().raftStatus(metadata_group_id) orelse return error.TableTopologyProtocolUpgradeRequired;
            if (!std.meta.eql(try StatementRuntime.roster(cluster, observed), fingerprint) or
                !std.meta.eql((try peer.metadataIncarnation()) orelse return error.MetadataIncarnationUnavailable, identity))
                return error.TableTopologyProtocolUpgradeRequired;
        }
        const activation = DecoderActivation{
            .incarnation = identity,
            .member_count = node_count,
            .membership_fingerprint = fingerprint,
            .version = @import("topology_protocol.zig").current_version,
            .statement_decoder_v1 = true,
        };
        const encoded = try std.json.Stringify.valueAlloc(self.alloc, activation, .{});
        defer self.alloc.free(encoded);
        try node.proposeInTerm(&.{.{ .activate_topology_protocol = encoded }}, proof.term, .{});
        cluster.statements = .{ .executor = executor, .io = self.sim.io(), .activation = activation };
        errdefer cluster.statements = null;
        var owner = try StatementOwner.open(cluster);
        defer owner.close();
        // Both deployment fixtures issue ordinary public writes. Complete
        // incoming FK coverage before either can ask for trigger bindings.
        try owner.preparePublicCatalog();
    }

    /// One control-round owner drives the same durable queue, barrier,
    /// parent decision and successor installation as the production service.
    pub fn runStatementRound(self: *VoprPublicClusterFixture) !bool {
        const state = if (self.cluster.statements) |*runtime| runtime else return error.TableTopologyProtocolUpgradeRequired;
        if (state.worker.swap(true, .acq_rel)) return false;
        defer state.worker.store(false, .release);
        var owner = StatementOwner.open(&self.cluster) catch |err| switch (err) {
            error.NotLeader => return false,
            else => return err,
        };
        defer owner.close();
        return owner.step() catch |err| switch (err) {
            // An install RPC can time out locally or return HTTP 503 when
            // the selected voter is still converging. Keep the durable
            // PREPARE for the next bounded control round.
            // A mounted owner can explicitly defer installation behind an
            // ordered apply. Keep the same durable decision and route.
            error.StorageBusy, error.GroupLeaderUnavailable, error.Timeout => false,
            error.NotLeader, error.ReadUnavailable, error.MetadataLinearizableReadTimeout, error.CatalogRoutingSnapshotTimeout, error.StatementPlacementChanged, error.InvalidTimelineOwner, error.SplitBootstrapIncomplete, error.MetadataMutationOutcomeUnknown, error.DeadlineExceeded, error.ConnectionRefused, error.ConnectionResetByPeer, error.EndOfStream => false,
            else => return err,
        };
    }

    /// Admit a structural transition into the metadata quorum while real,
    /// externally owned DataServers execute the data-plane commands. Keeping
    /// this operation on the deployment-shaped fixture avoids teaching a
    /// generic VOPR scenario about metadata's internal control-loop types.
    pub fn requestExternalDataSplit(
        self: *VoprPublicClusterFixture,
        transition_id: u64,
        source_group_id: u64,
        destination_group_id: u64,
        split_key: []const u8,
    ) !void {
        for (0..128) |round| {
            const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse {
                // Synchronous deterministic stepping can leave every healthy
                // replica in a lock-step candidacy. A campaign is a real Raft
                // input (not a fabricated leader response) and supplies the
                // same symmetry break that production election jitter does.
                if (round % 8 == 7)
                    try self.cluster.node((round / 8) % node_count).campaignMetadataGroup();
                try self.cluster.stepAll();
                continue;
            };
            var workflow = metadata_table_workflow.TableWorkflow.init(self.alloc);
            defer workflow.deinit();
            const summary = workflow.requestSplit(&self.cluster.node(leader_index), .{
                .transition_id = transition_id,
                .table_id = table_id,
                .source_group_id = source_group_id,
                .destination_group_id = destination_group_id,
                .split_key = split_key,
            }) catch |err| switch (err) {
                error.NotLeader => {
                    if (round % 8 == 7)
                        try self.cluster.node((round / 8) % node_count).campaignMetadataGroup();
                    try self.cluster.stepAll();
                    continue;
                },
                else => return err,
            };
            if (summary.split_admissions != 1)
                return error.ExternalDataSplitAdmissionMismatch;
            return;
        }
        return error.ExternalDataSplitAdmissionTimeout;
    }

    pub fn externalDataSplitFinalized(
        self: *VoprPublicClusterFixture,
        transition_id: u64,
    ) !bool {
        const phase = (try self.externalDataSplitPhase(transition_id)) orelse return false;
        return phase == .finalized;
    }

    /// Return the metadata leader's durable view of an externally executed
    /// split. Deployment-shaped VOPR histories use this to place public work
    /// inside a real nonterminal topology transition without importing the
    /// metadata control loop into the scenario.
    pub fn externalDataSplitPhase(
        self: *VoprPublicClusterFixture,
        transition_id: u64,
    ) !?data_mod.RangeTransitionPhase {
        const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse
            return null;
        const node = self.cluster.node(leader_index);
        const rows = try node.listProjectedSplitTransitions(self.alloc);
        defer node.freeProjectedSplitTransitions(self.alloc, rows);
        const row = rows[findSplitTransition(rows, transition_id) orelse return null];
        return switch (row.phase) {
            .prepare => .prepare,
            .bootstrap_peer => .bootstrap_peer,
            .replay_deltas => .replay_deltas,
            .cutover_pending, .finalizing => .cutover_ready,
            .finalized => .finalized,
            .rolling_back => .rolling_back,
            .rolled_back => .rolled_back,
        };
    }

    /// Native publication commits both routes and the terminal transition
    /// together. Only retire the marker after observing that exact cut.
    pub fn retireExternalDataSplit(self: *VoprPublicClusterFixture, transition_id: u64) !void {
        try self.retireTableSplit(table_id, transition_id);
    }

    fn retireTableSplit(self: *VoprPublicClusterFixture, expected_table: u64, transition_id: u64) !void {
        var owner = try StatementOwner.open(&self.cluster);
        defer owner.close();
        const request = StatementService.statementRound(owner.statementIo(), api_operation.CancellationToken.fromAtomic(&owner.state.canceled));
        try owner.ensureLinearizableReadWithContext(request);
        var snapshot = try owner.node.adminSnapshot();
        defer owner.node.freeAdminSnapshot(&snapshot);
        const row = snapshot.split_transitions[findSplitTransition(snapshot.split_transitions, transition_id) orelse return error.ExternalDataSplitNotFinalized];
        if (row.phase != .finalized or row.table_contract.table_id != expected_table) return error.ExternalDataSplitNotFinalized;
        const boundary = row.split_key orelse return error.ExternalDataSplitTopologyPublicationMismatch;
        var left = false;
        var right = false;
        for (snapshot.ranges) |range| {
            if (range.table_id != expected_table) continue;
            if (range.group_id == row.source_group_id) left = std.mem.eql(u8, range.end_key orelse "", boundary);
            if (range.group_id == row.destination_group_id) right = std.mem.eql(u8, range.start_key, boundary) and
                (range.end_key == null) == (row.source_range_end == null) and
                std.mem.eql(u8, range.end_key orelse "", row.source_range_end orelse "");
        }
        if (!left or !right) return error.ExternalDataSplitTopologyPublicationMismatch;
        try owner.submitStatement(owner.term, .{ .remove_split_transition = .{ .transition_id = transition_id } }, request);
        const remaining = try owner.node.listProjectedSplitTransitions(self.alloc);
        defer owner.node.freeProjectedSplitTransitions(self.alloc, remaining);
        if (findSplitTransition(remaining, transition_id) != null) return error.ExternalDataSplitTerminalPublicationMismatch;
    }

    fn initializeExternalProjectedTables(
        self: *VoprPublicClusterFixture,
        workflow: *metadata_table_workflow.TableWorkflow,
        ranges: []const metadata_table_manager.RangeRecord,
    ) !void {
        // This fixture bypasses the public create API. Supply its canonical
        // default schema before any owner creates postings, so later split
        // admission does not install a different projection provenance.
        const docs_summary = try workflow.createTableWithRanges(&self.cluster.node(self.metadata_leader_index), .{
            .table_id = table_id,
            .requires_statement_timeline = true,
            .name = "docs",
            .description = "full cluster VOPR documents",
            .schema_json = api_tables.default_schema_json,
            .indexes_json = graph_indexes_json,
            .desired_replica_count = 2,
            .min_ranges = 1,
        }, ranges);
        if (docs_summary.placement_upserts != ranges.len * 2)
            return error.ExternalDataPlanePlacementCountMismatch;
        _ = try waitForFirstProjectedRange(
            &self.cluster,
            self.metadata_leader_index,
            ranges.len,
            0,
            false,
            192,
        );
        if (!try waitForProjectedTablePresenceOnAllNodes(&self.cluster, "docs", 192))
            return error.ExternalDataPlaneProjectionTimeout;

        const tenant_ranges = [_]metadata_table_manager.RangeRecord{.{
            .group_id = tenant_data_group_id,
            .table_id = tenant_table_id,
            .start_key = "",
            .end_key = null,
        }};
        const tenant_summary = try workflow.createTableWithRanges(&self.cluster.node(self.metadata_leader_index), .{
            .table_id = tenant_table_id,
            .requires_statement_timeline = true,
            .name = "tenant_b_docs",
            .description = "full cluster VOPR tenant-isolation documents",
            .schema_json = api_tables.default_schema_json,
            .indexes_json = api_tables.default_indexes_json,
            .desired_replica_count = 2,
            .min_ranges = 1,
        }, &tenant_ranges);
        if (tenant_summary.placement_upserts != 2)
            return error.ExternalDataPlanePlacementCountMismatch;
        _ = try waitForFirstProjectedRange(
            &self.cluster,
            self.metadata_leader_index,
            ranges.len + tenant_ranges.len,
            0,
            false,
            192,
        );
        if (!try waitForProjectedTablePresenceOnAllNodes(&self.cluster, "tenant_b_docs", 192))
            return error.ExternalDataPlaneProjectionTimeout;
    }

    pub fn start(self: *VoprPublicClusterFixture, mode: FaultMode) !void {
        if (comptime control_only_storage_sources) return error.CoLocatedDataPlaneRequiresPhysicalStorage;
        self.fault_mode = mode;
        if (mode != .graph_transport_failure) self.graph_fault_workload_ready.set(self.sim.io());
        switch (mode) {
            .clean => {
                self.resource_recovered.set(self.sim.io());
                self.fault_finished = true;
            },
            .metadata_partition => {
                self.resource_recovered.set(self.sim.io());
                const leader_node_id = self.cluster.cluster.configs[self.metadata_leader_index].host.http.host.local_node_id;
                try self.cluster.virtual_network.partitionNode(leader_node_id);
                _ = self.sim.io().async(healMetadataPartition, .{ self, leader_node_id });
            },
            .node_restart => {
                self.resource_recovered.set(self.sim.io());
                _ = self.sim.io().async(restartNonHost, .{self});
            },
            .graph_inflight_restart => {
                self.resource_recovered.set(self.sim.io());
                _ = self.sim.io().async(restartGraphLeaderDuringQuery, .{self});
            },
            .graph_topology_churn => {
                self.resource_recovered.set(self.sim.io());
                _ = self.sim.io().async(mergeGraphRangesDuringQuery, .{self});
            },
            .graph_transport_failure => self.resource_recovered.set(self.sim.io()),
            .partial_http_write => {
                self.resource_recovered.set(self.sim.io());
                try self.sim.limitNextNetworkWrite(1);
                self.fault_finished = true;
            },
            .resource_pressure => {
                try self.saturateNodeMemory();
                self.resource_pressure_observed = self.allNodeMemorySaturated();
                _ = self.sim.io().async(runResourcePressure, .{self});
            },
        }
        _ = self.sim.io().async(runWriter, .{self});
        _ = self.sim.io().async(runReader, .{self});
        _ = self.sim.io().async(runTenantWriter, .{self});
        _ = self.sim.io().async(runTenantReader, .{self});
        _ = self.sim.io().async(runGraphReader, .{self});
        _ = self.sim.io().async(shutdownWhenComplete, .{self});
    }

    /// Retire the hosted public/data rig while preserving the live metadata
    /// quorum, its concrete HTTP/Raft wire, projected catalog, node-local
    /// resource owners, and roots. A deployment-shaped VOPR composition uses
    /// this handoff before installing production DataServers so there can be
    /// only one owner for each projected data replica identity.
    pub fn detachHostedDataPlane(self: *VoprPublicClusterFixture) !void {
        if (!self.cluster_live or !self.cluster_started) return error.MetadataClusterUnavailable;
        if (!self.stack_live) return error.HostedDataPlaneAlreadyDetached;

        deinitPublicApiStack(node_count, &self.listeners, &self.servers, &self.write_sources);
        self.stack_live = false;
        for (self.api_base_uris[0..self.uri_count]) |uri| self.alloc.free(uri);
        self.uri_count = 0;
        if (self.client_executor_live) {
            self.client_http_executor.deinit();
            self.client_executor_live = false;
        }
        if (self.forward_executor_live) {
            self.forward_http_executor.deinit();
            self.forward_executor_live = false;
        }

        self.cluster.setDataPlaneOwnership(.external);
        for (0..64) |_| {
            try self.cluster.stepAll();
            var retired = true;
            for (0..node_count) |index| {
                if (self.cluster.node(index).status(data_group_id) != .absent or
                    self.cluster.node(index).status(graph_data_group_id) != .absent or
                    self.cluster.node(index).status(tenant_data_group_id) != .absent)
                {
                    retired = false;
                    break;
                }
            }
            if (retired) return;
        }
        return error.HostedDataPlaneRetirementTimeout;
    }

    fn fetchAvailableBatch(
        self: *VoprPublicClusterFixture,
        route_index: usize,
        table_name: []const u8,
        body: []const u8,
    ) !api_http_client.BatchResponse {
        // Metadata partitions may reject routing before mutation admission.
        // Retry only the public contract's proven-unavailable classification;
        // ambiguous transaction or Raft outcomes must remain visible failures.
        for (0..16) |_| {
            return self.client.fetchBatch(self.api_base_uris[route_index], table_name, body) catch |err| switch (err) {
                error.PreDecisionReadUnavailable, error.ConstraintActivationPending, error.TransactionPrepareAbortedUnavailable => {
                    try self.sim.io().sleep(.fromMilliseconds(1), .awake);
                    continue;
                },
                else => return err,
            };
        }
        return error.LeaderUnavailable;
    }

    fn runWriter(self: *VoprPublicClusterFixture) void {
        self.resource_recovered.waitUncancelable(self.sim.io());
        defer {
            self.write_finished = true;
            self.write_done.set(self.sim.io());
        }
        var response = self.fetchAvailableBatch(self.client_index, "docs",
            \\{"inserts":{"doc:a":{"title":"alpha","body":"graph source","_edges":{"graph_idx":{"links":[{"target":"doc:z"}]}}},"doc:z":{"title":"zeta","body":"hello distributed world","_edges":{"graph_idx":{"links":[{"target":"doc:y"}]}}},"doc:y":{"title":"gamma","body":"hello cluster"}},"sync_level":"full_index"}
        ) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer response.deinit(self.alloc);
        self.write_sound = response.status >= 200 and response.status < 300 and
            std.mem.indexOf(u8, response.body, "\"inserted\":3") != null;
        if (self.write_sound) self.replicateHostedDocuments() catch |err| {
            self.write_sound = false;
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
        };
    }

    fn replicateHostedDocuments(self: *VoprPublicClusterFixture) !void {
        // Hosted fixtures own metadata Raft but do not install DataServer's
        // data apply loop. Mirror these fixed-ID upserts through the internal
        // batch endpoint before releasing failover, just as the split/merge
        // public-data fixtures do. Production DataServer histories exercise
        // replicated admission and acknowledgements themselves.
        var replica_client = self.client;
        _ = replica_client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
        try mirrorGroupBatchToActiveReplicas(&self.cluster, &replica_client, self.api_base_uris[0..self.uri_count], data_group_id, "docs",
            \\{"inserts":{"doc:a":{"title":"alpha","body":"graph source","_edges":{"graph_idx":{"links":[{"target":"doc:z"}]}}}},"sync_level":"full_index"}
        );
        try mirrorGroupBatchToActiveReplicas(&self.cluster, &replica_client, self.api_base_uris[0..self.uri_count], graph_data_group_id, "docs",
            \\{"inserts":{"doc:z":{"title":"zeta","body":"hello distributed world","_edges":{"graph_idx":{"links":[{"target":"doc:y"}]}}},"doc:y":{"title":"gamma","body":"hello cluster"}},"sync_level":"full_index"}
        );
        try self.materializeHostedIndexes();
    }

    fn materializeHostedIndexes(self: *VoprPublicClusterFixture) !void {
        // This hosted fixture has no DataServer maintenance scheduler. After
        // identity bootstrap and writes, drive the production repair endpoint
        // for both graph traversal and its full-text anchor query before reads.
        var repair_client = self.client;
        _ = repair_client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
        for ([_]u64{ data_group_id, graph_data_group_id }) |group_id| {
            for (self.api_base_uris[0..self.uri_count], 0..) |base_uri, node_index| {
                if (self.cluster.node(node_index).status(group_id) != .active) continue;
                for ([_][]const u8{ graph_index_name, api_tables.default_full_text_index_name }) |index_name| {
                    try finishHostedIndexRepair(&self.cluster, &repair_client, base_uri, group_id, "docs", index_name);
                }
            }
        }
    }

    fn runReader(self: *VoprPublicClusterFixture) void {
        self.write_done.waitUncancelable(self.sim.io());
        defer self.read_finished = true;
        if (!self.write_sound) return;
        var lookup = self.client.fetchLookup(
            self.api_base_uris[self.client_index],
            "docs",
            "doc:z",
            null,
        ) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer lookup.deinit(self.alloc);
        self.read_sound = std.mem.indexOf(u8, lookup.body, "\"zeta\"") != null;
    }

    fn runTenantWriter(self: *VoprPublicClusterFixture) void {
        self.resource_recovered.waitUncancelable(self.sim.io());
        defer {
            self.tenant_write_finished = true;
            self.tenant_write_done.set(self.sim.io());
        }
        const route_index = (self.client_index + 1) % node_count;
        var response = self.fetchAvailableBatch(route_index, "tenant_b_docs",
            \\{"inserts":{"tenant:z":{"title":"private","body":"tenant-isolation-sentinel"}}}
        ) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer response.deinit(self.alloc);
        self.tenant_write_sound = response.status >= 200 and response.status < 300 and
            std.mem.indexOf(u8, response.body, "\"inserted\":1") != null;
        if (self.tenant_write_sound) {
            var replica_client = self.client;
            _ = replica_client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
            mirrorGroupBatchToActiveReplicas(&self.cluster, &replica_client, self.api_base_uris[0..self.uri_count], tenant_data_group_id, "tenant_b_docs",
                \\{"inserts":{"tenant:z":{"title":"private","body":"tenant-isolation-sentinel"}}}
            ) catch |err| {
                self.tenant_write_sound = false;
                self.request_errors +|= 1;
                self.last_request_error_code = @intFromError(err);
            };
        }
    }

    fn runTenantReader(self: *VoprPublicClusterFixture) void {
        self.tenant_write_done.waitUncancelable(self.sim.io());
        defer self.tenant_read_finished = true;
        if (!self.tenant_write_sound) return;
        const route_index = (self.client_index + 2) % node_count;
        var tenant_query = self.client.fetchQuery(self.api_base_uris[route_index], "tenant_b_docs",
            \\{"full_text_search":{"match":{"field":"body","text":"tenant-isolation-sentinel"}},"fields":["title","body"],"limit":10}
        ) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer tenant_query.deinit(self.alloc);
        self.tenant_read_sound = std.mem.indexOf(u8, tenant_query.body, "\"_id\":\"tenant:z\"") != null;
        var absence = self.client.fetchLookupResponse(
            self.api_base_uris[self.client_index],
            "docs",
            "tenant:z",
            null,
        ) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer absence.deinit(self.alloc);
        self.table_isolation_sound = self.tenant_read_sound and absence.status == 404;
    }

    fn runGraphReader(self: *VoprPublicClusterFixture) void {
        self.write_done.waitUncancelable(self.sim.io());
        defer self.graph_read_finished = true;
        if (!self.write_sound) return;

        self.graph_fault_workload_ready.waitUncancelable(self.sim.io());
        if (self.fault_mode == .graph_transport_failure) {
            while (!self.read_finished or !self.tenant_read_finished) self.sim.io().sleep(.fromMilliseconds(1), .awake) catch return;
        } else if (self.fault_mode != .graph_inflight_restart and self.fault_mode != .graph_topology_churn) {
            while (!self.fault_finished) self.sim.io().sleep(.fromMilliseconds(1), .awake) catch return;
        }
        const query_body = test_contract_helpers.encodeGraphTraverseQueryRequest(
            self.alloc,
            "walk",
            graph_index_name,
            &.{"doc:a"},
            &.{"links"},
            2,
            10,
        ) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer self.alloc.free(query_body);
        if (self.fault_mode == .graph_transport_failure or self.fault_mode == .graph_topology_churn) {
            var failed = self.client.fetchQueryRaw(
                self.api_base_uris[if (self.fault_mode == .graph_transport_failure) self.graph_remote_client_index else self.client_index],
                "docs",
                query_body,
            ) catch |err| {
                self.sim.setNetworkOutage(false);
                self.fault_finished = true;
                self.request_errors +|= 1;
                self.last_request_error_code = @intFromError(err);
                return;
            };
            defer failed.deinit(self.alloc);
            const fail_closed = failed.status == 503 and
                std.mem.indexOf(u8, failed.body, "\"code\":\"distributed_query_unavailable\"") != null and
                std.mem.indexOf(u8, failed.body, "\"retryable\":true") != null and
                std.mem.indexOf(u8, failed.body, "graph_results") == null and
                std.mem.indexOf(u8, failed.body, "doc:z") == null and
                std.mem.indexOf(u8, failed.body, "doc:y") == null;
            if (self.fault_mode == .graph_transport_failure) {
                self.graph_partial_rejected_sound = self.graph_transport_failure_injected and
                    self.graph_transport_failure_observed and fail_closed;
            } else {
                self.graph_topology_partial_rejected_sound = self.graph_topology_churn_observed and
                    self.graph_topology_churn_finalized and self.graph_topology_churn_error_code != 0 and fail_closed;
            }
            if (!fail_closed) {
                self.sim.setNetworkOutage(false);
                self.fault_finished = true;
                return;
            }
        }
        const query_route_index = if (self.fault_mode == .graph_transport_failure)
            self.graph_remote_client_index
        else
            self.client_index;
        var query = self.client.fetchQuery(
            self.api_base_uris[query_route_index],
            "docs",
            query_body,
        ) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer query.deinit(self.alloc);
        var parsed = std.json.parseFromSlice(metadata_openapi.QueryResponses, self.alloc, query.body, .{}) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            return;
        };
        defer parsed.deinit();
        const responses = parsed.value.responses orelse return;
        if (responses.len != 1) return;
        const graph_results = responses[0].graph_results orelse return;
        const walk = graph_results.map.get("walk") orelse return;
        const node_result = switch (walk) {
            .graph_nodes_result => |result| result,
            else => return,
        };
        const nodes = node_result.nodes;
        var found_z = false;
        var found_y = false;
        for (nodes) |node| {
            found_z = found_z or std.mem.eql(u8, node.key, "doc:z");
            found_y = found_y or std.mem.eql(u8, node.key, "doc:y");
        }
        self.graph_query_sound = node_result.stats.returned_items == 2 and
            !node_result.stats.truncated and nodes.len == 2 and found_z and found_y;
        if (!self.graph_query_sound) std.debug.print(
            "full cluster graph recovery returned incomplete result after mode={s}: {s}\n",
            .{ @tagName(self.fault_mode), query.body },
        );
    }

    fn reachDistributedGraphLifecycle(ptr: *anyopaque, event: api_distributed_graph.LifecycleEvent) void {
        const self: *VoprPublicClusterFixture = @ptrCast(@alignCast(ptr));
        switch (self.fault_mode) {
            .graph_inflight_restart => {
                if (event.phase != .expand_round_completed or event.depth != 1 or
                    self.graph_inflight_restart_observed)
                    return;
                self.graph_inflight_restart_observed = true;
                self.graph_round_paused.set(self.sim.io());
                self.graph_fault_recovered.waitUncancelable(self.sim.io());
            },
            .graph_topology_churn => switch (event.phase) {
                .expand_round_completed => {
                    if (event.depth != 1 or self.graph_topology_churn_observed) return;
                    self.graph_topology_churn_observed = true;
                    self.graph_round_paused.set(self.sim.io());
                    self.graph_fault_recovered.waitUncancelable(self.sim.io());
                },
                .attempt_failed => {
                    if (!self.graph_topology_churn_observed or self.graph_topology_churn_error_code != 0) return;
                    self.graph_topology_churn_error_code = event.error_code;
                },
                else => {},
            },
            .graph_transport_failure => switch (event.phase) {
                .expand_round_completed => {
                    if (event.depth != 1 or self.graph_transport_failure_injected) return;
                    self.graph_transport_failure_injected = true;
                    self.sim.setNetworkOutage(true);
                },
                .attempt_failed => {
                    if (!self.graph_transport_failure_injected or self.graph_transport_failure_observed) return;
                    self.graph_transport_failure_observed = true;
                    self.graph_transport_failure_error_code = event.error_code;
                    self.sim.setNetworkOutage(false);
                    self.fault_finished = true;
                },
                else => {},
            },
            else => {},
        }
    }

    pub fn allowGraphFaultWorkload(self: *VoprPublicClusterFixture) void {
        self.graph_fault_workload_ready.set(self.sim.io());
    }

    fn healMetadataPartition(self: *VoprPublicClusterFixture, node_id: u64) void {
        self.sim.io().sleep(.fromNanoseconds(10), .awake) catch {
            self.request_errors +|= 1;
            self.fault_finished = true;
            return;
        };
        self.cluster.virtual_network.healNode(node_id);
        var rounds: usize = 0;
        while (rounds < 16) : (rounds += 1) self.cluster.stepAll() catch {
            self.request_errors +|= 1;
            self.fault_finished = true;
            return;
        };
        self.topology_sound = currentMetadataLeaderIndex(&self.cluster) != null;
        self.fault_finished = true;
    }

    fn restartNonHost(self: *VoprPublicClusterFixture) void {
        self.write_done.waitUncancelable(self.sim.io());
        while (!self.read_finished) self.sim.io().sleep(.fromMilliseconds(1), .awake) catch {
            self.request_errors +|= 1;
            self.fault_finished = true;
            return;
        };
        const recovered = self.restartNodeAndWait(self.client_index) catch {
            self.request_errors +|= 1;
            self.fault_finished = true;
            return;
        };
        self.topology_sound = recovered;
        self.fault_finished = true;
    }

    fn restartGraphLeaderDuringQuery(self: *VoprPublicClusterFixture) void {
        self.graph_round_paused.waitUncancelable(self.sim.io());
        while (!self.read_finished or !self.tenant_read_finished) self.sim.io().sleep(.fromMilliseconds(1), .awake) catch {
            self.request_errors +|= 1;
            self.fault_finished = true;
            self.graph_fault_recovered.set(self.sim.io());
            return;
        };
        const leader_index = currentGroupLeaderIndex(&self.cluster, graph_data_group_id) orelse {
            self.request_errors +|= 1;
            self.fault_finished = true;
            self.graph_fault_recovered.set(self.sim.io());
            return;
        };
        const recovered = self.restartNodeAndWait(leader_index) catch {
            self.request_errors +|= 1;
            self.fault_finished = true;
            self.graph_fault_recovered.set(self.sim.io());
            return;
        };
        self.graph_inflight_restart_recovered = recovered;
        self.topology_sound = recovered;
        self.fault_finished = true;
        self.graph_fault_recovered.set(self.sim.io());
    }

    fn mergeGraphRangesDuringQuery(self: *VoprPublicClusterFixture) void {
        self.graph_round_paused.waitUncancelable(self.sim.io());
        while (!self.read_finished or !self.tenant_read_finished) self.sim.io().sleep(.fromMilliseconds(1), .awake) catch {
            self.request_errors +|= 1;
            self.fault_finished = true;
            self.graph_fault_recovered.set(self.sim.io());
            return;
        };

        const leader_index = currentMetadataLeaderIndex(&self.cluster) orelse {
            self.request_errors +|= 1;
            self.fault_finished = true;
            self.graph_fault_recovered.set(self.sim.io());
            return;
        };
        const transition_id: u64 = 6_845_001;
        var workflow = metadata_table_workflow.TableWorkflow.init(self.alloc);
        defer workflow.deinit();
        _ = workflow.requestMerge(&self.cluster.node(leader_index), .{
            .transition_id = transition_id,
            .table_id = table_id,
            .donor_group_id = graph_data_group_id,
            .receiver_group_id = data_group_id,
            // These independently bootstrapped ranges own distinct document
            // identity namespaces. The operator-visible merge contract must
            // explicitly authorize the receiver namespace to win.
            .allow_doc_identity_reassignment = true,
        }) catch |err| {
            self.request_errors +|= 1;
            self.last_request_error_code = @intFromError(err);
            self.fault_finished = true;
            self.graph_fault_recovered.set(self.sim.io());
            return;
        };
        const finalized = waitForMergeTransitionFinalized(
            &self.cluster,
            transition_id,
            null,
            leader_index,
            192,
        ) catch false;
        if (finalized) {
            const reconcile_index = currentMetadataLeaderIndex(&self.cluster) orelse leader_index;
            workflow.bootstrapDesiredFromCommitted(&self.cluster.node(reconcile_index)) catch |err| {
                self.request_errors +|= 1;
                self.last_request_error_code = @intFromError(err);
                self.fault_finished = true;
                self.graph_fault_recovered.set(self.sim.io());
                return;
            };
            _ = retireFinalizedMergeTransition(self.cluster.node(reconcile_index), workflow.controlLoop()) catch |err| {
                self.request_errors +|= 1;
                self.last_request_error_code = @intFromError(err);
                self.fault_finished = true;
                self.graph_fault_recovered.set(self.sim.io());
                return;
            };
            const receiver_ready = self.cluster.waitForGroupStatusCount(data_group_id, .active, 2, 192) catch false;
            const donor_retired = self.cluster.waitForGroupStatus(graph_data_group_id, .absent, 192) catch false;
            if (!receiver_ready or !donor_retired) {
                self.request_errors +|= 1;
                self.last_request_error_code = @intFromError(error.FullClusterGraphMergeNotReady);
                self.fault_finished = true;
                self.graph_fault_recovered.set(self.sim.io());
                return;
            }
            ensureGroupGraphIndexOnActiveReplicas(
                &self.cluster,
                self.roots[0..],
                data_group_id,
                graph_index_name,
                192,
            ) catch |err| {
                self.request_errors +|= 1;
                self.last_request_error_code = @intFromError(err);
                self.fault_finished = true;
                self.graph_fault_recovered.set(self.sim.io());
                return;
            };
        }
        self.graph_topology_churn_finalized = finalized;
        self.topology_sound = finalized;
        self.fault_finished = true;
        self.graph_fault_recovered.set(self.sim.io());
    }

    // Both bootstrap modes replace the metadata simulation's default
    // in-process routes with HTTP listeners. A replacement process must
    // rebind those listeners before the next delivery can run.
    pub fn restartWireNode(self: *VoprPublicClusterFixture, node_index: usize) !void {
        try self.cluster.restartNode(node_index);
        self.raft_wire_runtimes[node_index].setTarget(
            self.cluster.cluster.node(node_index).serverRequestExecutor(),
        );
        const restarted_node_id = self.cluster.cluster.configs[node_index].host.http.host.local_node_id;
        try self.cluster.virtual_network.registerNode(
            restarted_node_id,
            self.raft_wire_targets[node_index].executor(),
        );
    }

    fn restartNodeAndWait(self: *VoprPublicClusterFixture, node_index: usize) !bool {
        try self.restartWireNode(node_index);
        self.read_sources[node_index].read_safety_barrier =
            read_gate.alreadyReadSafeBarrier();
        var recovered = false;
        var rounds: usize = 0;
        while (rounds < 192) : (rounds += 1) {
            try self.cluster.stepAll();
            if (currentMetadataLeaderIndex(&self.cluster) == null or
                currentGroupLeaderIndex(&self.cluster, data_group_id) == null or
                currentGroupLeaderIndex(&self.cluster, graph_data_group_id) == null)
                continue;

            const ranges = self.cluster.node(node_index).listProjectedRanges(self.alloc) catch continue;
            defer self.cluster.node(node_index).freeProjectedRanges(self.alloc, ranges);
            var docs_ranges: usize = 0;
            for (ranges) |range| if (range.table_id == table_id) {
                docs_ranges += 1;
            };
            if (docs_ranges == 2) {
                recovered = true;
                break;
            }
        }
        return recovered;
    }

    /// Model a node-local background owner (for example, resident inference
    /// state) consuming every remaining byte in each production process
    /// envelope. The reservation does not allocate host memory; it exercises
    /// the same exactly-once accounting and admission contract as production
    /// owners while public traffic continues over the real HTTP stack.
    fn saturateNodeMemory(self: *VoprPublicClusterFixture) !void {
        errdefer self.releaseNodeMemory();
        for (self.resource_managers[0..self.resource_manager_count], 0..) |*manager, index| {
            // A host at its aggregate limit can still evict idle caches.
            // Hold the foreground preparation budget too, so admission
            // remains blocked even if a background owner releases memory.
            const memory = manager.snapshot().memory;
            const planning = manager.sliceStats(.relational_preparation_working_set);
            const available = memory.hard_limit_bytes -| memory.used_bytes;
            const plans = planning.hard_limit_bytes -| planning.used_bytes;
            if (plans == 0 or available <= plans) return error.InvalidFullClusterResourceEnvelope;
            self.resource_reservations[index] = try manager.reserveBatchClassified(&.{
                .{ .slice = .relational_preparation_working_set, .bytes = plans },
                .{ .slice = .inference_model_residency, .bytes = available - plans },
            });
        }
    }

    fn releaseNodeMemory(self: *VoprPublicClusterFixture) void {
        for (&self.resource_reservations) |*slot| if (slot.*) |*reservation| {
            reservation.release();
            slot.* = null;
        };
    }

    fn allNodeMemorySaturated(self: *VoprPublicClusterFixture) bool {
        for (self.resource_managers[0..self.resource_manager_count]) |*manager| {
            const memory = manager.snapshot().memory;
            if (memory.hard_limit_bytes == 0 or memory.used_bytes != memory.hard_limit_bytes) return false;
        }
        return self.resource_manager_count == node_count;
    }

    fn isResourceDenial(self: *VoprPublicClusterFixture, response: api_http_client.BatchResponse) bool {
        if (response.status != 429) return false;
        const Receipt = struct {
            code: []const u8,
            message: []const u8,
            retryable: bool,
            retry_after_ms: u64,
        };
        const parsed = std.json.parseFromSlice(Receipt, self.alloc, response.body, .{}) catch return false;
        defer parsed.deinit();
        return std.mem.eql(u8, parsed.value.code, "table_backpressured") and
            parsed.value.retryable and parsed.value.retry_after_ms > 0;
    }

    fn runResourcePressure(self: *VoprPublicClusterFixture) void {
        // Background owners can release bytes after injection. Observe the
        // actual admission rejection, not exact occupancy at a later tick.
        var rejections_before: u64 = 0;
        for (self.resource_managers[0..self.resource_manager_count]) |*manager|
            rejections_before +|= manager.sliceStats(.relational_preparation_working_set).hard_limit_rejections;
        if (self.client.fetchBatchResponse(self.api_base_uris[self.client_index], "docs",
            \\{"inserts":{"pressure:probe":{"title":"pressure","body":"node-local-resource-pressure"}}}
        )) |response| {
            var denied = response;
            defer denied.deinit(self.alloc);
            var rejections_after: u64 = 0;
            for (self.resource_managers[0..self.resource_manager_count]) |*manager|
                rejections_after +|= manager.sliceStats(.relational_preparation_working_set).hard_limit_rejections;
            self.resource_denial_sound = self.resource_pressure_observed and
                self.isResourceDenial(denied) and rejections_after > rejections_before;
            if (!self.resource_denial_sound) std.debug.print("resource pressure status={d} body={s} injected={} rejections={d}->{d}\n", .{
                denied.status, denied.body, self.resource_pressure_observed, rejections_before, rejections_after,
            });
        } else |err| {
            self.resource_denial_error_code = @intFromError(err);
            std.debug.print("resource pressure transport error={s}\n", .{@errorName(err)});
        }

        self.releaseNodeMemory();
        defer self.resource_recovered.set(self.sim.io());

        // An uncertain outcome cannot authorize a replay. Verify the rejected
        // request left the key absent before retrying it after pressure lifts.
        if (!self.resource_denial_sound) {
            self.fault_finished = true;
            return;
        }
        var prior = self.client.fetchLookupResponse(self.api_base_uris[self.client_index], "docs", "pressure:probe", null) catch {
            self.fault_finished = true;
            return;
        };
        defer prior.deinit(self.alloc);
        if (prior.status != 404) {
            self.fault_finished = true;
            return;
        }
        var recovered = self.client.fetchBatch(self.api_base_uris[self.client_index], "docs",
            \\{"inserts":{"pressure:probe":{"title":"pressure","body":"node-local-resource-pressure"}}}
        ) catch {
            self.fault_finished = true;
            return;
        };
        recovered.deinit(self.alloc);
        var lookup = self.client.fetchLookup(
            self.api_base_uris[self.client_index],
            "docs",
            "pressure:probe",
            null,
        ) catch {
            self.fault_finished = true;
            return;
        };
        defer lookup.deinit(self.alloc);
        self.resource_recovery_sound = std.mem.indexOf(u8, lookup.body, "node-local-resource-pressure") != null;
        self.fault_finished = true;
    }

    fn shutdownWhenComplete(self: *VoprPublicClusterFixture) void {
        // Match the millisecond service cadence. A nanosecond poll becomes
        // the earliest virtual timer and starves real retry/transport timers.
        while (!self.write_finished or !self.read_finished or !self.tenant_write_finished or
            !self.tenant_read_finished or !self.graph_read_finished or !self.fault_finished)
        {
            self.sim.io().sleep(.fromMilliseconds(1), .awake) catch {
                self.request_errors +|= 1;
                return;
            };
        }
        for (self.factories[0..self.factory_count]) |*factory| factory.deinitTransitionRuntimes();
        if (self.stack_live) {
            deinitPublicApiStack(node_count, &self.listeners, &self.servers, &self.write_sources);
            self.stack_live = false;
        }
        for (self.api_base_uris[0..self.uri_count]) |uri| self.alloc.free(uri);
        self.uri_count = 0;
        if (self.client_executor_live) {
            self.client_http_executor.deinit();
            self.client_executor_live = false;
        }
        if (self.forward_executor_live) {
            self.forward_http_executor.deinit();
            self.forward_executor_live = false;
        }
        self.topology_sound = self.topology_sound or currentMetadataLeaderIndex(&self.cluster) != null;
        // Drivers are joined before their real wire peers and shared client
        // pool disappear. Preserve the final health facts above because the
        // cluster is intentionally no longer queryable after this point.
        if (self.cluster_started) {
            self.cluster.stopAll();
            self.cluster_started = false;
        }
        if (self.cluster_live) {
            self.cluster.deinit();
            self.cluster_live = false;
        }
        self.stopRaftWire();
        self.cleanup_sound = true;
        self.complete = true;
    }

    pub fn deinit(self: *VoprPublicClusterFixture) void {
        self.releaseNodeMemory();
        for (self.factories[0..self.factory_count]) |*factory| factory.deinitTransitionRuntimes();
        if (self.stack_live) {
            deinitPublicApiStack(node_count, &self.listeners, &self.servers, &self.write_sources);
            self.stack_live = false;
        }
        for (self.api_base_uris[0..self.uri_count]) |uri| self.alloc.free(uri);
        self.uri_count = 0;
        if (self.client_executor_live) {
            self.client_http_executor.deinit();
            self.client_executor_live = false;
        }
        if (self.forward_executor_live) {
            self.forward_http_executor.deinit();
            self.forward_executor_live = false;
        }
        // Drivers are torn down while their wire peers still exist; this lets
        // cancellation drain any committed outbound work before listeners and
        // the client pool disappear.
        if (self.cluster_started) self.cluster.stopAll();
        if (self.cluster_live) self.cluster.deinit();
        self.stopRaftWire();
        for (self.modeled_devices[0..self.modeled_device_count]) |*device| device.deinit();
        for (self.resource_managers[0..self.resource_manager_count]) |*manager| manager.deinit(self.alloc);
        for (self.stores[0..self.store_count]) |*store| store.deinit();
        for (self.roots[0..self.root_count]) |root| self.alloc.free(root);
        for (self.catalogs[0..self.catalog_count]) |catalog| self.alloc.free(catalog);
        self.tmp.cleanup();
        self.alloc.destroy(self);
    }

    /// Publish every long-lived owner stop before a shared VoprIo cleanup
    /// suffix begins. Joining and destruction remain in `deinit`, after the
    /// scheduler has allowed listener and connection fibers to unwind.
    pub fn beginTeardown(self: *VoprPublicClusterFixture) void {
        if (self.teardown_started) return;
        self.teardown_started = true;
        // Lifecycle hooks deliberately park on uncancelable barriers while a
        // fault is active. Release every owned barrier before draining tasks:
        // cancellation cannot wake an uncancelable futex, and a replay error
        // may stop the history at any point in the graph restart.
        self.write_done.set(self.sim.io());
        self.tenant_write_done.set(self.sim.io());
        self.resource_recovered.set(self.sim.io());
        self.graph_round_paused.set(self.sim.io());
        self.graph_fault_recovered.set(self.sim.io());
        self.graph_fault_workload_ready.set(self.sim.io());
        if (self.stack_live) for (&self.write_sources) |*source| source.beginTeardown();
        if (self.client_executor_live) self.client_http_executor.beginShutdown();
        if (self.forward_executor_live) self.forward_http_executor.beginShutdown();
        if (self.stack_live) for (self.listeners[0..self.uri_count]) |*listener|
            listener.requestStop();
        for (self.raft_wire_runtimes[0..self.raft_wire_runtime_count]) |*runtime|
            runtime.requestStop();
        if (self.cluster_live) self.cluster.beginTeardown();
    }

    fn stopRaftWire(self: *VoprPublicClusterFixture) void {
        if (self.raft_wire_runtime_count > 0) {
            for (self.raft_wire_runtimes[0..self.raft_wire_runtime_count]) |*runtime|
                self.raft_wire_requests +|= runtime.requestCount();
            var index = self.raft_wire_runtime_count;
            while (index > 0) {
                index -= 1;
                self.raft_wire_runtimes[index].deinit();
            }
            self.raft_wire_runtime_count = 0;
        }
        if (self.raft_wire_executor_live) {
            self.raft_wire_executor.deinit();
            self.raft_wire_executor_live = false;
        }
    }

    pub fn healthSnapshot(self: *VoprPublicClusterFixture) struct {
        hosts: usize,
        requests_ok: bool,
        topology_ok: bool,
        cleanup_ok: bool,
        raft_wire_requests: u64,
        node_resource_managers: usize,
        resource_denial_ok: bool,
        resource_recovery_ok: bool,
        resource_pressure_observed: bool,
        resource_denial_error_code: u64,
        graph_query_ok: bool,
        graph_inflight_restart_observed: bool,
        graph_inflight_restart_recovered: bool,
        graph_topology_churn_observed: bool,
        graph_topology_churn_finalized: bool,
        graph_topology_churn_error_code: u64,
        graph_topology_partial_rejected_sound: bool,
        graph_transport_failure_injected: bool,
        graph_transport_failure_observed: bool,
        graph_transport_failure_error_code: u64,
        graph_partial_rejected_sound: bool,
    } {
        return .{
            .hosts = self.actual_host_count,
            .requests_ok = self.write_sound and self.read_sound and self.tenant_write_sound and
                self.tenant_read_sound and self.table_isolation_sound and self.graph_query_sound and
                self.request_errors == 0,
            .topology_ok = self.topology_sound,
            .cleanup_ok = self.cleanup_sound,
            .raft_wire_requests = self.raft_wire_requests,
            .node_resource_managers = self.resource_manager_count,
            .resource_denial_ok = self.resource_denial_sound,
            .resource_recovery_ok = self.resource_recovery_sound,
            .resource_pressure_observed = self.resource_pressure_observed,
            .resource_denial_error_code = self.resource_denial_error_code,
            .graph_query_ok = self.graph_query_sound,
            .graph_inflight_restart_observed = self.graph_inflight_restart_observed,
            .graph_inflight_restart_recovered = self.graph_inflight_restart_recovered,
            .graph_topology_churn_observed = self.graph_topology_churn_observed,
            .graph_topology_churn_finalized = self.graph_topology_churn_finalized,
            .graph_topology_churn_error_code = self.graph_topology_churn_error_code,
            .graph_topology_partial_rejected_sound = self.graph_topology_partial_rejected_sound,
            .graph_transport_failure_injected = self.graph_transport_failure_injected,
            .graph_transport_failure_observed = self.graph_transport_failure_observed,
            .graph_transport_failure_error_code = self.graph_transport_failure_error_code,
            .graph_partial_rejected_sound = self.graph_partial_rejected_sound,
        };
    }

    pub fn deploymentResourceUsage(self: *VoprPublicClusterFixture, index: usize) !vopr.deployment.ResourceUsage {
        if (index >= self.resource_manager_count or index >= self.modeled_device_count)
            return error.InvalidFullClusterNodeIndex;
        return .{
            .memory_bytes = self.resource_managers[index].snapshot().memory.used_bytes,
            .disk_bytes = self.modeled_devices[index].usedBytes(),
            // Public listeners, forwarding clients, Raft drivers, and DB
            // background owners have all joined before `complete` publishes.
            .active_tasks = 0,
            .open_sockets = 0,
        };
    }
};

fn startBootstrappedMetadataCluster(
    cluster: *MetadataHttpClusterVopr,
    leader_wait_rounds: usize,
    publish_stores: bool,
) !usize {
    try cluster.startAll();
    return try finishBootstrappedMetadataCluster(cluster, leader_wait_rounds, publish_stores);
}

fn finishBootstrappedMetadataCluster(
    cluster: *MetadataHttpClusterVopr,
    leader_wait_rounds: usize,
    publish_stores: bool,
) !usize {
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(leader_wait_rounds)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    // Placement CAS needs the node lifecycle even for tests that register
    // only a subset of the available stores or use custom health and roles.
    try cluster.publishClusterNodes(leader_index);
    if (publish_stores) try cluster.publishClusterStores(leader_index);
    return leader_index;
}

const metadata_vopr_scenario_version: u32 = 6;

pub const MetadataVoprCampaignConfig = struct {
    seed: u64,
    operation_count: usize = 64,
    metadata_group_id: u64,
    table_id: u64,
    range_group_id: u64,
    split_group_id: u64,
    split_transition_id: u64,
    workload: MetadataVoprWorkload = .smoke,
    injected_bug: MetadataVoprInjectedBug = .none,

    pub fn fromTrace(artifact: *const vopr.trace.Trace) !MetadataVoprCampaignConfig {
        if (!std.mem.eql(u8, artifact.header.system, "antfly") or
            !std.mem.eql(u8, artifact.header.scenario, "metadata-vopr") or
            artifact.header.scenario_version != metadata_vopr_scenario_version)
            return error.IncompatibleMetadataVoprTrace;
        const workload_value = try traceParameter(artifact, "metadata.workload");
        const workload: MetadataVoprWorkload = switch (workload_value) {
            0 => .smoke,
            1 => .expanded,
            else => return error.InvalidMetadataVoprWorkload,
        };
        const injected_bug_value = try traceParameter(artifact, "metadata.injected_bug");
        const injected_bug: MetadataVoprInjectedBug = switch (injected_bug_value) {
            0 => .none,
            1 => .overlapping_link_fault_safety,
            else => return error.InvalidMetadataVoprInjectedBug,
        };
        const operation_count_value = try traceParameter(artifact, "metadata.operation_count");
        const result = MetadataVoprCampaignConfig{
            .seed = artifact.config.seed orelse return error.MetadataVoprSeedMissing,
            .operation_count = std.math.cast(usize, operation_count_value) orelse return error.InvalidMetadataVoprParameter,
            .metadata_group_id = try traceParameter(artifact, "metadata.group_id"),
            .table_id = try traceParameter(artifact, "metadata.table_id"),
            .range_group_id = try traceParameter(artifact, "metadata.range_group_id"),
            .split_group_id = try traceParameter(artifact, "metadata.split_group_id"),
            .split_transition_id = try traceParameter(artifact, "metadata.split_transition_id"),
            .workload = workload,
            .injected_bug = injected_bug,
        };
        try result.validate();
        return result;
    }

    pub fn validate(self: MetadataVoprCampaignConfig) !void {
        if (self.operation_count == 0) return error.InvalidMetadataVoprOperationBudget;
        const values = [_]u64{ self.metadata_group_id, self.table_id, self.range_group_id, self.split_group_id, self.split_transition_id };
        for (values, 0..) |value, index| {
            if (value == 0 or value > std.math.maxInt(i64)) return error.InvalidMetadataVoprId;
            for (values[0..index]) |prior| if (prior == value) return error.DuplicateMetadataVoprId;
        }
    }

    fn traceParameter(artifact: *const vopr.trace.Trace, name: []const u8) !u64 {
        const parameter_id = vopr.id.stable("parameter", name);
        for (artifact.config.scenario_parameters) |parameter| {
            if (parameter.id != parameter_id) continue;
            if (parameter.value < 0) return error.InvalidMetadataVoprParameter;
            return @intCast(parameter.value);
        }
        return error.MetadataVoprParameterMissing;
    }
};

pub const MetadataVoprWorkload = enum {
    smoke,
    expanded,
};

/// Test-only faults in the oracle, never in production behavior. These make
/// the autonomous discovery/replay/reduction/promotion pipeline itself
/// regression-testable without checking in a broken Antfly implementation.
pub const MetadataVoprInjectedBug = enum {
    none,
    overlapping_link_fault_safety,
};

/// Deterministic target-state source used only to meta-test the Antfly VOPR
/// pipeline. It discovers the injected overlap invariant by selecting two
/// distinct link-partition transitions from the actual enabled sets, then
/// lets the quiet suffix choose canonical ordinary work.
pub const MetadataOverlapDiscoveryChoice = struct {
    link_starts: u8 = 0,

    pub fn source(self: *MetadataOverlapDiscoveryChoice) vopr.choice.Source {
        return .{ .ptr = self, .choose_fn = choose, .finish_fn = finish };
    }

    fn choose(ptr: *anyopaque, request: vopr.choice.Request) !u64 {
        const self: *MetadataOverlapDiscoveryChoice = @ptrCast(@alignCast(ptr));
        if (self.link_starts < 2) {
            for (request.enabled) |candidate| {
                if (!std.mem.eql(u8, candidate.name, "metadata.network.partition_link")) continue;
                self.link_starts += 1;
                return candidate.id;
            }
            return error.InjectedOverlapTargetNotEnabled;
        }
        return request.enabled[0].id;
    }

    fn finish(ptr: *anyopaque) !void {
        const self: *MetadataOverlapDiscoveryChoice = @ptrCast(@alignCast(ptr));
        if (self.link_starts != 2) return error.InjectedOverlapTargetNotReached;
    }
};

const MetadataNodeCrashLifecycleChoice = struct {
    stage: enum { crash, restart, complete } = .crash,

    fn source(self: *@This()) vopr.choice.Source {
        return .{ .ptr = self, .choose_fn = choose, .finish_fn = finish };
    }

    fn choose(ptr: *anyopaque, request: vopr.choice.Request) !u64 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const target_name: ?[]const u8 = switch (self.stage) {
            .crash => "metadata.node.crash",
            .restart => "metadata.node.restart",
            .complete => null,
        };
        if (target_name) |name| {
            for (request.enabled) |candidate| {
                if (!std.mem.eql(u8, candidate.name, name)) continue;
                self.stage = switch (self.stage) {
                    .crash => .restart,
                    .restart => .complete,
                    .complete => unreachable,
                };
                return candidate.id;
            }
            return error.MetadataNodeLifecycleTargetNotEnabled;
        }
        return request.enabled[0].id;
    }

    fn finish(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.stage != .complete) return error.MetadataNodeLifecycleTargetNotReached;
    }
};

const MetadataVoprAction = enum {
    step,
    network_deliver,
    network_drop,
    network_duplicate,
    network_delay,
    network_release,
    time_advance,
    drop_next,
    drop_burst,
    reset_next,
    duplicate_next,
    delay_next,
    start_queue_limit,
    stop_queue_limit,
    start_route_unavailable,
    stop_route_unavailable,
    pause_node,
    resume_node,
    release_fifo,
    release_random,
    start_link_partition,
    start_node_partition,
    stop_link_partition,
    stop_node_partition,
    heal_all,
    graceful_stop_node,
    crash_node,
    restart_node,
};

fn metadataVoprActionName(action: MetadataVoprAction) []const u8 {
    return switch (action) {
        .step => "step",
        .network_deliver => "network_deliver",
        .network_drop => "network_drop",
        .network_duplicate => "network_duplicate",
        .network_delay => "network_delay",
        .network_release => "network_release",
        .time_advance => "time_advance",
        .drop_next => "drop_next",
        .drop_burst => "drop_burst",
        .reset_next => "reset_next",
        .duplicate_next => "duplicate_next",
        .delay_next => "delay_next",
        .start_queue_limit => "start_queue_limit",
        .stop_queue_limit => "stop_queue_limit",
        .start_route_unavailable => "start_route_unavailable",
        .stop_route_unavailable => "stop_route_unavailable",
        .pause_node => "pause_node",
        .resume_node => "resume_node",
        .release_fifo => "release_fifo",
        .release_random => "release_random",
        .start_link_partition => "start_link_partition",
        .start_node_partition => "start_node_partition",
        .stop_link_partition => "stop_link_partition",
        .stop_node_partition => "stop_node_partition",
        .heal_all => "heal_all",
        .graceful_stop_node => "graceful_stop_node",
        .crash_node => "crash_node",
        .restart_node => "restart_node",
    };
}

fn metadataVoprReplayCommand(cfg: MetadataVoprCampaignConfig) []const u8 {
    return switch (cfg.workload) {
        .smoke => "zig build antfly-metadata-vopr-test --summary failures",
        .expanded => "zig build antfly-metadata-vopr-chaos-test --summary failures",
    };
}

const MetadataVoprCampaignState = struct {
    active_links: [2]raft_vopr.VirtualHttpNetwork.Link = undefined,
    active_link_count: usize = 0,
    active_node_ids: [1]u64 = undefined,
    active_node_count: usize = 0,
    unavailable_node_id: ?u64 = null,
    queue_capacity: ?usize = null,
    paused_node_id: ?u64 = null,
    gracefully_stopped_node_id: ?u64 = null,
    crashed_node_id: ?u64 = null,

    fn faultCount(self: *const MetadataVoprCampaignState) usize {
        return self.active_link_count + self.active_node_count +
            @intFromBool(self.unavailable_node_id != null) +
            @intFromBool(self.queue_capacity != null) +
            @intFromBool(self.paused_node_id != null) +
            @intFromBool(self.gracefully_stopped_node_id != null) +
            @intFromBool(self.crashed_node_id != null);
    }

    fn containsLink(self: *const MetadataVoprCampaignState, link: raft_vopr.VirtualHttpNetwork.Link) bool {
        for (self.active_links[0..self.active_link_count]) |active| {
            if (active.source_id == link.source_id and active.target_id == link.target_id) return true;
        }
        return false;
    }

    fn addLink(self: *MetadataVoprCampaignState, link: raft_vopr.VirtualHttpNetwork.Link) !void {
        if (self.containsLink(link)) return error.MetadataVoprFaultAlreadyActive;
        if (self.active_link_count == self.active_links.len) return error.MetadataVoprFaultBudgetExceeded;
        self.active_links[self.active_link_count] = link;
        self.active_link_count += 1;
    }

    fn removeLink(self: *MetadataVoprCampaignState, link: raft_vopr.VirtualHttpNetwork.Link) !void {
        for (self.active_links[0..self.active_link_count], 0..) |active, index| {
            if (active.source_id != link.source_id or active.target_id != link.target_id) continue;
            _ = orderedRemove(raft_vopr.VirtualHttpNetwork.Link, self.active_links[0..self.active_link_count], index);
            self.active_link_count -= 1;
            return;
        }
        return error.MetadataVoprFaultNotActive;
    }

    fn containsNode(self: *const MetadataVoprCampaignState, node_id: u64) bool {
        for (self.active_node_ids[0..self.active_node_count]) |active| if (active == node_id) return true;
        return false;
    }

    fn addNode(self: *MetadataVoprCampaignState, node_id: u64) !void {
        if (self.containsNode(node_id)) return error.MetadataVoprFaultAlreadyActive;
        if (self.active_node_count == self.active_node_ids.len) return error.MetadataVoprFaultBudgetExceeded;
        self.active_node_ids[self.active_node_count] = node_id;
        self.active_node_count += 1;
    }

    fn removeNode(self: *MetadataVoprCampaignState, node_id: u64) !void {
        for (self.active_node_ids[0..self.active_node_count], 0..) |active, index| {
            if (active != node_id) continue;
            _ = orderedRemove(u64, self.active_node_ids[0..self.active_node_count], index);
            self.active_node_count -= 1;
            return;
        }
        return error.MetadataVoprFaultNotActive;
    }

    fn clear(self: *MetadataVoprCampaignState) void {
        self.active_link_count = 0;
        self.active_node_count = 0;
        self.unavailable_node_id = null;
        self.queue_capacity = null;
        self.paused_node_id = null;
        self.gracefully_stopped_node_id = null;
        self.crashed_node_id = null;
    }

    fn nodeUnavailable(self: *const MetadataVoprCampaignState, node_id: u64) bool {
        return self.gracefully_stopped_node_id == node_id or self.crashed_node_id == node_id;
    }

    fn linksConfinedToNode(self: *const MetadataVoprCampaignState, node_id: u64) bool {
        for (self.active_links[0..self.active_link_count]) |link| {
            if (link.source_id != node_id and link.target_id != node_id) return false;
        }
        return true;
    }
};

fn orderedRemove(comptime T: type, values: []T, index: usize) T {
    const removed = values[index];
    std.mem.copyForwards(T, values[index .. values.len - 1], values[index + 1 ..]);
    return removed;
}

fn metadataVoprNodeId(cluster: *MetadataHttpClusterVopr, index: usize) u64 {
    return cluster.cluster.configs[index].host.http.host.local_node_id;
}

fn metadataVoprReportFailure(
    cfg: MetadataVoprCampaignConfig,
    operation_index: ?usize,
    action: ?MetadataVoprAction,
    err: anyerror,
) void {
    if (operation_index) |index| {
        std.debug.print(
            "metadata VOPR failure seed=0x{x} operation={d} action={s} error={s}\nreplay: {s}\n",
            .{ cfg.seed, index, metadataVoprActionName(action.?), @errorName(err), metadataVoprReplayCommand(cfg) },
        );
    } else {
        std.debug.print(
            "metadata VOPR failure seed=0x{x} phase=liveness error={s}\nreplay: {s}\n",
            .{ cfg.seed, @errorName(err), metadataVoprReplayCommand(cfg) },
        );
    }
}

const MetadataVoprCandidate = struct {
    transition: vopr.transition.Transition,
    action: MetadataVoprAction,
    source_node_id: ?u64 = null,
    target_node_id: ?u64 = null,
    node_index: ?usize = null,
    ticks: u64 = 0,
    message_id: ?u64 = null,
};

const MetadataVoprDriver = struct {
    alloc: std.mem.Allocator,
    cluster: *MetadataHttpClusterVopr,
    cfg: MetadataVoprCampaignConfig,
    source: vopr.choice.Source,
    artifact: ?vopr.trace.Trace,
    flight_recorder: ?*vopr.flight_recorder.Recorder,
    state: MetadataVoprCampaignState = .{},
    occurrence: u64 = 0,
    last_committed: [3]u64 = @splat(0),
    last_applied: [3]u64 = @splat(0),
    leader_failure_at: ?u64 = null,
    monotonic_failure_at: ?u64 = null,
    recovery_failure_at: ?u64 = null,
    injected_failure_at: ?u64 = null,
    quiet_mode: bool = false,
    recovery_satisfied: bool = false,

    const choice_site = vopr.id.stable("choice", "antfly.metadata.transport_action");
    const leader_property = vopr.id.stable("property", "metadata.raft.leader_unique_per_term");
    const monotonic_property = vopr.id.stable("property", "metadata.raft.indices_monotonic");
    const recovery_property = vopr.id.stable("property", "metadata.eventually_recovers_after_quiescence");
    pub const injected_overlap_property = vopr.id.stable("property", "metadata.injected.overlapping_link_fault_safety");

    fn init(
        alloc: std.mem.Allocator,
        cluster: *MetadataHttpClusterVopr,
        cfg: MetadataVoprCampaignConfig,
        source: vopr.choice.Source,
        flight_recorder: ?*vopr.flight_recorder.Recorder,
    ) !MetadataVoprDriver {
        try cfg.validate();
        var scenario_parameters = [_]vopr.trace.Parameter{
            .named("metadata.operation_count", @intCast(cfg.operation_count)),
            .named("metadata.group_id", @intCast(cfg.metadata_group_id)),
            .named("metadata.table_id", @intCast(cfg.table_id)),
            .named("metadata.range_group_id", @intCast(cfg.range_group_id)),
            .named("metadata.split_group_id", @intCast(cfg.split_group_id)),
            .named("metadata.split_transition_id", @intCast(cfg.split_transition_id)),
            .named("metadata.workload", @backingInt(cfg.workload)),
            .named("metadata.injected_bug", @backingInt(cfg.injected_bug)),
        };
        std.mem.sort(vopr.trace.Parameter, &scenario_parameters, {}, struct {
            fn lessThan(_: void, lhs: vopr.trace.Parameter, rhs: vopr.trace.Parameter) bool {
                return lhs.id < rhs.id;
            }
        }.lessThan);
        var self = MetadataVoprDriver{
            .alloc = alloc,
            .cluster = cluster,
            .cfg = cfg,
            .source = source,
            .flight_recorder = flight_recorder,
            .artifact = try vopr.trace.Trace.init(alloc, .{
                .system = "antfly",
                .scenario = "metadata-vopr",
                .scenario_version = metadata_vopr_scenario_version,
                .source_revision = "vopr-metadata-phase1",
                .target = "native",
                .optimize = "test",
            }, .{
                .seed = cfg.seed,
                .transition_budget = @intCast(cfg.operation_count + 64),
                .resource_budget = 3,
                .fixture_hashes = &.{},
                .feature_flags = &.{},
                .backend_ids = &.{vopr.id.stable("backend", "raft.memory")},
                .scenario_parameters = &scenario_parameters,
            }),
        };
        errdefer self.artifact.?.deinit();
        _ = try self.recordObservation(0);
        return self;
    }

    pub fn deinit(self: *MetadataVoprDriver) void {
        if (self.artifact) |*artifact| artifact.deinit();
        self.artifact = null;
    }

    fn trace(self: *MetadataVoprDriver) *vopr.trace.Trace {
        return &self.artifact.?;
    }

    fn actionId(action: MetadataVoprAction, discriminator: u64) u64 {
        return vopr.id.derive("antfly.metadata.action", @as(u64, @backingInt(action)) + 1, discriminator);
    }

    fn appendCandidate(
        candidates: *std.ArrayListUnmanaged(MetadataVoprCandidate),
        alloc: std.mem.Allocator,
        candidate: MetadataVoprCandidate,
    ) !void {
        try candidates.append(alloc, candidate);
    }

    fn enumerate(self: *MetadataVoprDriver, candidates: *std.ArrayListUnmanaged(MetadataVoprCandidate)) !void {
        if (self.quiet_mode and self.state.faultCount() > 0) {
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{ .id = actionId(.heal_all, 0), .name = "metadata.network.heal_all", .kind = .fault },
                .action = .heal_all,
            });
            return;
        }
        for (0..self.cluster.cluster.nodes.len) |node_index| {
            const node_id = metadataVoprNodeId(self.cluster, node_index);
            if (self.state.paused_node_id != null and self.state.paused_node_id.? == node_id) continue;
            if (self.state.nodeUnavailable(node_id)) continue;
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{
                    .id = actionId(.step, node_id),
                    .name = "metadata.node_round",
                    .kind = .scheduler,
                    .actor_id = node_id,
                    .parameter = @intCast(node_index),
                },
                .action = .step,
                .source_node_id = node_id,
                .node_index = node_index,
            });
        }
        const messages = try self.cluster.virtual_network.queuedMessages(self.alloc);
        defer self.alloc.free(messages);
        for (messages) |message| {
            if (message.due_tick <= self.cluster.virtual_network.virtual_tick) {
                try appendCandidate(candidates, self.alloc, .{
                    .transition = .{
                        .id = actionId(.network_deliver, message.id),
                        .name = "metadata.network.deliver_message",
                        .kind = .scheduler,
                        .actor_id = message.source_id,
                        .resource_id = message.id,
                        .parameter = @intCast(@min(message.due_tick, @as(u64, std.math.maxInt(i64)))),
                    },
                    .action = .network_deliver,
                    .message_id = message.id,
                });
            }
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{
                    .id = actionId(.network_drop, message.id),
                    .name = "metadata.network.drop_message",
                    .kind = .fault,
                    .actor_id = message.source_id,
                    .resource_id = message.id,
                },
                .action = .network_drop,
                .message_id = message.id,
            });
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{
                    .id = actionId(.network_duplicate, message.id),
                    .name = "metadata.network.duplicate_message",
                    .kind = .fault,
                    .actor_id = message.source_id,
                    .resource_id = message.id,
                },
                .action = .network_duplicate,
                .message_id = message.id,
            });
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{
                    .id = actionId(.network_delay, message.id),
                    .name = "metadata.network.delay_message",
                    .kind = .fault,
                    .actor_id = message.source_id,
                    .resource_id = message.id,
                    .parameter = 2,
                },
                .action = .network_delay,
                .message_id = message.id,
                .ticks = 2,
            });
            if (message.due_tick > self.cluster.virtual_network.virtual_tick) {
                try appendCandidate(candidates, self.alloc, .{
                    .transition = .{
                        .id = actionId(.network_release, message.id),
                        .name = "metadata.network.release_message",
                        .kind = .scheduler,
                        .actor_id = message.source_id,
                        .resource_id = message.id,
                    },
                    .action = .network_release,
                    .message_id = message.id,
                });
            }
        }
        const next_tick = self.cluster.virtual_network.virtual_tick +| 1;
        try appendCandidate(candidates, self.alloc, .{
            .transition = .{
                .id = actionId(.time_advance, next_tick),
                .name = "metadata.time_advance",
                .kind = .scheduler,
                .parameter = @intCast(@min(next_tick, @as(u64, std.math.maxInt(i64)))),
            },
            .action = .time_advance,
            .ticks = 1,
        });
        if (self.quiet_mode) return;
        try appendCandidate(candidates, self.alloc, .{
            .transition = .{ .id = actionId(.drop_next, 0), .name = "metadata.network.drop_next", .kind = .fault },
            .action = .drop_next,
        });
        try appendCandidate(candidates, self.alloc, .{
            .transition = .{ .id = actionId(.drop_burst, 2), .name = "metadata.network.drop_burst", .kind = .fault, .parameter = 2 },
            .action = .drop_burst,
            .ticks = 2,
        });
        try appendCandidate(candidates, self.alloc, .{
            .transition = .{ .id = actionId(.reset_next, 0), .name = "metadata.network.reset_next", .kind = .fault },
            .action = .reset_next,
        });
        try appendCandidate(candidates, self.alloc, .{
            .transition = .{ .id = actionId(.duplicate_next, 0), .name = "metadata.network.duplicate_next", .kind = .fault },
            .action = .duplicate_next,
        });
        for (1..4) |ticks| {
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{ .id = actionId(.delay_next, ticks), .name = "metadata.network.delay_next", .kind = .fault, .parameter = @intCast(ticks) },
                .action = .delay_next,
                .ticks = ticks,
            });
        }
        try appendCandidate(candidates, self.alloc, .{
            .transition = .{ .id = actionId(.release_fifo, 0), .name = "metadata.network.release_fifo", .kind = .scheduler },
            .action = .release_fifo,
        });
        try appendCandidate(candidates, self.alloc, .{
            .transition = .{ .id = actionId(.release_random, 0), .name = "metadata.network.release_seeded", .kind = .scheduler },
            .action = .release_random,
        });

        if (self.state.faultCount() == 0) {
            for (1..3) |capacity| {
                try appendCandidate(candidates, self.alloc, .{
                    .transition = .{
                        .id = actionId(.start_queue_limit, capacity),
                        .name = "metadata.network.limit_queue",
                        .kind = .fault,
                        .parameter = @intCast(capacity),
                    },
                    .action = .start_queue_limit,
                    .ticks = capacity,
                });
            }
            for (0..self.cluster.cluster.nodes.len) |node_index| {
                const node_id = metadataVoprNodeId(self.cluster, node_index);
                try appendCandidate(candidates, self.alloc, .{
                    .transition = .{
                        .id = actionId(.start_route_unavailable, node_id),
                        .name = "metadata.network.route_unavailable",
                        .kind = .fault,
                        .actor_id = node_id,
                    },
                    .action = .start_route_unavailable,
                    .source_node_id = node_id,
                });
                try appendCandidate(candidates, self.alloc, .{
                    .transition = .{
                        .id = actionId(.pause_node, node_id),
                        .name = "metadata.node.pause",
                        .kind = .fault,
                        .actor_id = node_id,
                        .parameter = @intCast(node_index),
                    },
                    .action = .pause_node,
                    .source_node_id = node_id,
                    .node_index = node_index,
                });
            }
        }
        if (self.state.active_node_count == 0 and
            self.state.queue_capacity == null and
            self.state.unavailable_node_id == null and
            self.state.paused_node_id == null and
            self.state.gracefully_stopped_node_id == null and
            self.state.crashed_node_id == null)
        {
            for (0..self.cluster.cluster.nodes.len) |node_index| {
                const node_id = metadataVoprNodeId(self.cluster, node_index);
                // Existing link faults may overlap a node lifecycle only when
                // they are incident to that node, leaving the other two nodes
                // as an intact healthy quorum.
                if (!self.state.linksConfinedToNode(node_id)) continue;
                try appendCandidate(candidates, self.alloc, .{
                    .transition = .{
                        .id = actionId(.graceful_stop_node, node_id),
                        .name = "metadata.node.graceful_stop",
                        .kind = .fault,
                        .actor_id = node_id,
                        .parameter = @intCast(node_index),
                    },
                    .action = .graceful_stop_node,
                    .source_node_id = node_id,
                    .node_index = node_index,
                });
                try appendCandidate(candidates, self.alloc, .{
                    .transition = .{
                        .id = actionId(.crash_node, node_id),
                        .name = "metadata.node.crash",
                        .kind = .fault,
                        .actor_id = node_id,
                        .parameter = @intCast(node_index),
                    },
                    .action = .crash_node,
                    .source_node_id = node_id,
                    .node_index = node_index,
                });
            }
        }
        if (self.state.queue_capacity) |capacity| try appendCandidate(candidates, self.alloc, .{
            .transition = .{
                .id = actionId(.stop_queue_limit, capacity),
                .name = "metadata.network.clear_queue_limit",
                .kind = .fault,
                .parameter = @intCast(capacity),
            },
            .action = .stop_queue_limit,
            .ticks = capacity,
        });
        if (self.state.unavailable_node_id) |node_id| try appendCandidate(candidates, self.alloc, .{
            .transition = .{
                .id = actionId(.stop_route_unavailable, node_id),
                .name = "metadata.network.route_restored",
                .kind = .fault,
                .actor_id = node_id,
            },
            .action = .stop_route_unavailable,
            .source_node_id = node_id,
        });
        if (self.state.paused_node_id) |node_id| try appendCandidate(candidates, self.alloc, .{
            .transition = .{
                .id = actionId(.resume_node, node_id),
                .name = "metadata.node.resume",
                .kind = .fault,
                .actor_id = node_id,
            },
            .action = .resume_node,
            .source_node_id = node_id,
        });

        // Preserve a healthy-quorum-oriented budget: up to two directed link
        // faults may overlap, while a whole-node isolation remains exclusive.
        if (self.state.active_node_count == 0 and self.state.active_link_count < self.state.active_links.len) {
            for (0..self.cluster.cluster.nodes.len) |source_index| {
                const source_id = metadataVoprNodeId(self.cluster, source_index);
                for (0..self.cluster.cluster.nodes.len) |target_index| {
                    if (source_index == target_index) continue;
                    const target_id = metadataVoprNodeId(self.cluster, target_index);
                    const link = raft_vopr.VirtualHttpNetwork.Link{ .source_id = source_id, .target_id = target_id };
                    if (self.state.containsLink(link)) continue;
                    const link_id = vopr.id.derive("antfly.metadata.link", source_id, target_id);
                    try appendCandidate(candidates, self.alloc, .{
                        .transition = .{
                            .id = actionId(.start_link_partition, link_id),
                            .name = "metadata.network.partition_link",
                            .kind = .fault,
                            .actor_id = source_id,
                            .resource_id = target_id,
                        },
                        .action = .start_link_partition,
                        .source_node_id = source_id,
                        .target_node_id = target_id,
                    });
                }
                if (self.state.faultCount() == 0) {
                    try appendCandidate(candidates, self.alloc, .{
                        .transition = .{
                            .id = actionId(.start_node_partition, source_id),
                            .name = "metadata.network.partition_node",
                            .kind = .fault,
                            .actor_id = source_id,
                        },
                        .action = .start_node_partition,
                        .source_node_id = source_id,
                    });
                }
            }
        }
        for (self.state.active_links[0..self.state.active_link_count]) |link| {
            const link_id = vopr.id.derive("antfly.metadata.link", link.source_id, link.target_id);
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{
                    .id = actionId(.stop_link_partition, link_id),
                    .name = "metadata.network.heal_link",
                    .kind = .fault,
                    .actor_id = link.source_id,
                    .resource_id = link.target_id,
                },
                .action = .stop_link_partition,
                .source_node_id = link.source_id,
                .target_node_id = link.target_id,
            });
        }
        for (self.state.active_node_ids[0..self.state.active_node_count]) |node_id| {
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{
                    .id = actionId(.stop_node_partition, node_id),
                    .name = "metadata.network.heal_node",
                    .kind = .fault,
                    .actor_id = node_id,
                },
                .action = .stop_node_partition,
                .source_node_id = node_id,
            });
        }
        if (self.state.faultCount() > 0) try appendCandidate(candidates, self.alloc, .{
            .transition = .{ .id = actionId(.heal_all, 0), .name = "metadata.network.heal_all", .kind = .fault },
            .action = .heal_all,
        });

        if (self.state.gracefully_stopped_node_id orelse self.state.crashed_node_id) |node_id| {
            const node_index = for (0..self.cluster.cluster.nodes.len) |candidate_index| {
                if (metadataVoprNodeId(self.cluster, candidate_index) == node_id) break candidate_index;
            } else return error.MetadataVoprNodeMissing;
            try appendCandidate(candidates, self.alloc, .{
                .transition = .{
                    .id = actionId(.restart_node, node_id),
                    .name = "metadata.node.restart",
                    .kind = .fault,
                    .actor_id = node_id,
                    .parameter = @intCast(node_index),
                },
                .action = .restart_node,
                .source_node_id = node_id,
                .node_index = node_index,
            });
        }
    }

    fn runActions(self: *MetadataVoprDriver, count: usize) !void {
        for (0..count) |_| try self.runOne();
    }

    fn runOne(self: *MetadataVoprDriver) !void {
        var candidates: std.ArrayListUnmanaged(MetadataVoprCandidate) = .empty;
        defer candidates.deinit(self.alloc);
        try self.enumerate(&candidates);
        var transitions = vopr.transition.List{};
        defer transitions.deinit(self.alloc);
        for (candidates.items) |candidate| try transitions.append(self.alloc, candidate.transition);
        try transitions.canonicalize();
        const selected_id = try self.source.choose(.{
            .site_id = choice_site,
            .site_name = "antfly.metadata.transport_action",
            .occurrence = self.occurrence,
            .enabled = transitions.items.items,
        });
        const enabled_ids = try self.alloc.alloc(u64, transitions.items.items.len);
        defer self.alloc.free(enabled_ids);
        for (transitions.items.items, 0..) |enabled, index| enabled_ids[index] = enabled.id;
        try self.trace().addChoice(.{
            .site_id = choice_site,
            .site_name = "antfly.metadata.transport_action",
            .occurrence = self.occurrence,
            .enabled_ids = enabled_ids,
            .selected_id = selected_id,
        });
        const selected = for (candidates.items) |candidate| {
            if (candidate.transition.id == selected_id) break candidate;
        } else return error.SelectedMetadataActionMissing;

        const state_before = self.state;
        self.execute(selected) catch |err| {
            metadataVoprReportFailure(self.cfg, @intCast(self.occurrence), selected.action, err);
            return err;
        };
        self.occurrence += 1;
        try self.trace().addTransition(.{
            .index = self.occurrence,
            .id = selected.transition.id,
            .name = selected.transition.name,
            .kind = selected.transition.kind,
            .actor_id = selected.transition.actor_id,
            .resource_id = selected.transition.resource_id,
            .parameter = selected.transition.parameter,
            .payload_digest = selected.transition.payloadDigest(),
        });
        if (selected.transition.kind == .fault) try self.recordFaultChanges(selected, state_before);
        try self.trace().addEvent(.{
            .index = self.occurrence,
            .ordinal = 0,
            .id = vopr.id.stable("event", "metadata.action_applied"),
            .name = "metadata.action_applied",
            .kind = .state_change,
            .actor_id = selected.transition.actor_id,
            .resource_id = selected.transition.resource_id,
            .payload_digest = @bitCast(selected.transition.parameter),
        });
        if (self.flight_recorder) |recorder| {
            var source_buffer: [32]u8 = undefined;
            var target_buffer: [32]u8 = undefined;
            var parameter_buffer: [32]u8 = undefined;
            const source = if (selected.source_node_id) |node_id|
                try std.fmt.bufPrint(&source_buffer, "{d}", .{node_id})
            else
                "none";
            const target = if (selected.target_node_id) |node_id|
                try std.fmt.bufPrint(&target_buffer, "{d}", .{node_id})
            else
                "none";
            const parameter = try std.fmt.bufPrint(&parameter_buffer, "{d}", .{selected.transition.parameter});
            const details = try std.fmt.allocPrint(
                self.alloc,
                "action={s} kind={s} source={s} target={s} parameter={s} quiet={}",
                .{ @tagName(selected.action), @tagName(selected.transition.kind), source, target, parameter, self.quiet_mode },
            );
            defer self.alloc.free(details);
            try recorder.record(.{
                .index = self.occurrence,
                .ordinal = 0,
                .id = vopr.id.stable("event", "metadata.action_applied"),
                .name = "metadata.action_applied",
                .kind = .state_change,
                .actor_id = selected.transition.actor_id,
                .resource_id = selected.transition.resource_id,
                .payload_digest = @bitCast(selected.transition.parameter),
                .details = details,
                .fields = &.{
                    .{ .name = "action", .value = @tagName(selected.action) },
                    .{ .name = "transition_kind", .value = @tagName(selected.transition.kind) },
                    .{ .name = "source_node", .value = source },
                    .{ .name = "target_node", .value = target },
                    .{ .name = "parameter", .value = parameter },
                    .{ .name = "quiet_mode", .value = if (self.quiet_mode) "true" else "false" },
                },
            });
        }
        _ = try self.recordObservation(self.occurrence);
        try self.evaluateProperties(self.occurrence);
    }

    const FaultChange = struct {
        id: u64,
        name: []const u8,
        phase: vopr.trace.FaultPhase,
    };

    fn recordFaultChanges(self: *MetadataVoprDriver, selected: MetadataVoprCandidate, before: MetadataVoprCampaignState) !void {
        var changes: [12]FaultChange = undefined;
        var count: usize = 0;
        switch (selected.action) {
            .start_link_partition, .stop_link_partition => {
                const link_id = vopr.id.derive("antfly.metadata.link", selected.source_node_id.?, selected.target_node_id.?);
                changes[count] = .{
                    .id = vopr.id.derive("fault.metadata.link-partition", link_id, 0),
                    .name = "metadata.network.partition_link",
                    .phase = if (selected.action == .start_link_partition) .start else .end,
                };
                count += 1;
            },
            .start_node_partition, .stop_node_partition => {
                changes[count] = nodeFaultChange(
                    "metadata.network.partition_node",
                    selected.source_node_id.?,
                    if (selected.action == .start_node_partition) .start else .end,
                );
                count += 1;
            },
            .start_queue_limit, .stop_queue_limit => {
                changes[count] = .{
                    .id = vopr.id.derive("fault.metadata.queue-capacity", selected.ticks, 0),
                    .name = "metadata.network.queue_capacity",
                    .phase = if (selected.action == .start_queue_limit) .start else .end,
                };
                count += 1;
            },
            .start_route_unavailable, .stop_route_unavailable => {
                changes[count] = nodeFaultChange(
                    "metadata.network.route_unavailable",
                    selected.source_node_id.?,
                    if (selected.action == .start_route_unavailable) .start else .end,
                );
                count += 1;
            },
            .pause_node, .resume_node => {
                changes[count] = nodeFaultChange(
                    "metadata.node.paused",
                    selected.source_node_id.?,
                    if (selected.action == .pause_node) .start else .end,
                );
                count += 1;
            },
            .graceful_stop_node => {
                changes[count] = nodeFaultChange("metadata.node.gracefully_stopped", selected.source_node_id.?, .start);
                count += 1;
            },
            .crash_node => {
                changes[count] = nodeFaultChange("metadata.node.crashed", selected.source_node_id.?, .start);
                count += 1;
            },
            .restart_node => {
                const name: []const u8 = if (before.crashed_node_id == selected.source_node_id.?)
                    "metadata.node.crashed"
                else
                    "metadata.node.gracefully_stopped";
                changes[count] = nodeFaultChange(name, selected.source_node_id.?, .end);
                count += 1;
            },
            .heal_all => {
                for (before.active_links[0..before.active_link_count]) |link| {
                    const link_id = vopr.id.derive("antfly.metadata.link", link.source_id, link.target_id);
                    changes[count] = .{
                        .id = vopr.id.derive("fault.metadata.link-partition", link_id, 0),
                        .name = "metadata.network.partition_link",
                        .phase = .end,
                    };
                    count += 1;
                }
                for (before.active_node_ids[0..before.active_node_count]) |node_id| {
                    changes[count] = nodeFaultChange("metadata.network.partition_node", node_id, .end);
                    count += 1;
                }
                if (before.queue_capacity) |capacity| {
                    changes[count] = .{
                        .id = vopr.id.derive("fault.metadata.queue-capacity", capacity, 0),
                        .name = "metadata.network.queue_capacity",
                        .phase = .end,
                    };
                    count += 1;
                }
                if (before.unavailable_node_id) |node_id| {
                    changes[count] = nodeFaultChange("metadata.network.route_unavailable", node_id, .end);
                    count += 1;
                }
                if (before.paused_node_id) |node_id| {
                    changes[count] = nodeFaultChange("metadata.node.paused", node_id, .end);
                    count += 1;
                }
                if (before.gracefully_stopped_node_id) |node_id| {
                    changes[count] = nodeFaultChange("metadata.node.gracefully_stopped", node_id, .end);
                    count += 1;
                }
                if (before.crashed_node_id) |node_id| {
                    changes[count] = nodeFaultChange("metadata.node.crashed", node_id, .end);
                    count += 1;
                }
            },
            else => {
                changes[count] = .{ .id = selected.transition.id, .name = selected.transition.name, .phase = .pulse };
                count += 1;
            },
        }
        std.mem.sort(FaultChange, changes[0..count], {}, struct {
            fn lessThan(_: void, lhs: FaultChange, rhs: FaultChange) bool {
                if (lhs.id != rhs.id) return lhs.id < rhs.id;
                return @backingInt(lhs.phase) < @backingInt(rhs.phase);
            }
        }.lessThan);
        for (changes[0..count]) |change| try self.trace().addFault(.{
            .index = self.occurrence,
            .id = change.id,
            .name = change.name,
            .phase = change.phase,
        });
    }

    fn nodeFaultChange(name: []const u8, node_id: u64, phase: vopr.trace.FaultPhase) FaultChange {
        return .{ .id = vopr.id.derive("fault.metadata.node", vopr.id.stable("fault-kind", name), node_id), .name = name, .phase = phase };
    }

    fn execute(self: *MetadataVoprDriver, selected: MetadataVoprCandidate) !void {
        switch (selected.action) {
            .step => try self.cluster.stepNode(selected.node_index.?),
            .network_deliver => try self.cluster.virtual_network.deliverMessage(selected.message_id.?),
            .network_drop => try self.cluster.virtual_network.dropMessage(selected.message_id.?),
            .network_duplicate => _ = try self.cluster.virtual_network.duplicateMessage(selected.message_id.?),
            .network_delay => try self.cluster.virtual_network.delayMessage(selected.message_id.?, selected.ticks),
            .network_release => try self.cluster.virtual_network.releaseMessage(selected.message_id.?),
            .time_advance => self.cluster.advanceVoprTime(selected.ticks),
            .drop_next => {
                try self.cluster.cluster.inject(.drop_next);
            },
            .drop_burst => {
                try self.cluster.cluster.inject(.{ .drop_burst = @intCast(selected.ticks) });
            },
            .reset_next => {
                try self.cluster.cluster.inject(.reset_next);
            },
            .duplicate_next => {
                try self.cluster.cluster.inject(.duplicate_next);
            },
            .delay_next => {
                try self.cluster.cluster.inject(.{ .delay_next_ticks = selected.ticks });
            },
            .start_queue_limit => {
                try self.cluster.cluster.inject(.{ .queue_capacity = @intCast(selected.ticks) });
                self.state.queue_capacity = @intCast(selected.ticks);
            },
            .stop_queue_limit => {
                try self.cluster.cluster.inject(.clear_queue_capacity);
                self.state.queue_capacity = null;
            },
            .start_route_unavailable => {
                const node_id = selected.source_node_id.?;
                try self.cluster.cluster.inject(.{ .route_unavailable = node_id });
                self.state.unavailable_node_id = node_id;
            },
            .stop_route_unavailable => {
                const node_id = selected.source_node_id.?;
                self.cluster.cluster.heal(.{ .route_unavailable = node_id });
                self.state.unavailable_node_id = null;
            },
            .pause_node => {
                self.state.paused_node_id = selected.source_node_id.?;
            },
            .resume_node => {
                if (self.state.paused_node_id != selected.source_node_id.?) return error.MetadataVoprFaultNotActive;
                self.state.paused_node_id = null;
            },
            .release_fifo => {
                try self.cluster.cluster.inject(.release_fifo);
            },
            .release_random => {
                try self.cluster.cluster.inject(.{ .release_random = self.cfg.seed ^ self.occurrence });
            },
            .start_link_partition => {
                const link = raft_vopr.VirtualHttpNetwork.Link{ .source_id = selected.source_node_id.?, .target_id = selected.target_node_id.? };
                try self.cluster.cluster.inject(.{ .partition_link = link });
                try self.state.addLink(link);
            },
            .start_node_partition => {
                const node_id = selected.source_node_id.?;
                try self.cluster.cluster.inject(.{ .partition_node = node_id });
                try self.state.addNode(node_id);
            },
            .stop_link_partition => {
                const link = raft_vopr.VirtualHttpNetwork.Link{ .source_id = selected.source_node_id.?, .target_id = selected.target_node_id.? };
                self.cluster.cluster.heal(.{ .partition_link = link });
                try self.state.removeLink(link);
            },
            .stop_node_partition => {
                const node_id = selected.source_node_id.?;
                self.cluster.cluster.heal(.{ .partition_node = node_id });
                try self.state.removeNode(node_id);
            },
            .heal_all => {
                self.cluster.cluster.healAll();
                if (self.state.crashed_node_id) |node_id| {
                    const node_index = for (0..self.cluster.cluster.nodes.len) |candidate_index| {
                        if (metadataVoprNodeId(self.cluster, candidate_index) == node_id) break candidate_index;
                    } else return error.MetadataVoprNodeMissing;
                    try self.cluster.restartNode(node_index);
                }
                self.state.clear();
            },
            .graceful_stop_node => {
                const node_id = selected.source_node_id.?;
                if (self.state.gracefully_stopped_node_id != null or self.state.crashed_node_id != null)
                    return error.MetadataVoprFaultBudgetExceeded;
                try self.cluster.cluster.inject(.{ .route_unavailable = node_id });
                self.state.gracefully_stopped_node_id = node_id;
            },
            .crash_node => {
                const node_id = selected.source_node_id.?;
                if (self.state.gracefully_stopped_node_id != null or self.state.crashed_node_id != null)
                    return error.MetadataVoprFaultBudgetExceeded;
                // The host remains allocated but is unreachable and receives
                // no rounds. Restart destroys this volatile process image and
                // reconstructs it from the preserved durable dependencies.
                try self.cluster.cluster.inject(.{ .route_unavailable = node_id });
                self.state.crashed_node_id = node_id;
            },
            .restart_node => {
                const node_id = selected.source_node_id.?;
                if (self.state.crashed_node_id == node_id) {
                    try self.cluster.restartNode(selected.node_index.?);
                    self.state.crashed_node_id = null;
                } else if (self.state.gracefully_stopped_node_id == node_id) {
                    self.state.gracefully_stopped_node_id = null;
                } else return error.MetadataVoprFaultNotActive;
                self.cluster.cluster.heal(.{ .route_unavailable = node_id });
            },
        }
    }

    fn recordObservation(self: *MetadataVoprDriver, index: u64) !u64 {
        var builder = vopr.observation.Builder{};
        defer builder.deinit(self.alloc);
        try builder.addNamed(self.alloc, "metadata.network.queued", @intCast(self.cluster.virtual_network.queuedCount()));
        try builder.addNamed(self.alloc, "metadata.network.tick", @intCast(@min(self.cluster.virtual_network.virtual_tick, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.requests", @intCast(@min(self.cluster.virtual_network.request_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.delivered", @intCast(@min(self.cluster.virtual_network.delivered_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.dropped", @intCast(@min(self.cluster.virtual_network.dropped_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.duplicated", @intCast(@min(self.cluster.virtual_network.duplicated_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.delayed", @intCast(@min(self.cluster.virtual_network.delayed_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.reset", @intCast(@min(self.cluster.virtual_network.reset_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.unavailable", @intCast(@min(self.cluster.virtual_network.unavailable_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.network.saturated", @intCast(@min(self.cluster.virtual_network.saturated_count, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.fault.active", @intFromBool(self.state.faultCount() > 0));
        try builder.addNamed(self.alloc, "metadata.fault.active_count", @intCast(self.state.faultCount()));
        try builder.addNamed(self.alloc, "metadata.fault.partitioned_links", @intCast(self.state.active_link_count));
        try builder.addNamed(self.alloc, "metadata.fault.partitioned_nodes", @intCast(self.state.active_node_count));
        try builder.addNamed(self.alloc, "metadata.fault.route_unavailable", @intFromBool(self.state.unavailable_node_id != null));
        try builder.addNamed(self.alloc, "metadata.fault.queue_limited", @intFromBool(self.state.queue_capacity != null));
        try builder.addNamed(self.alloc, "metadata.fault.node_paused", @intFromBool(self.state.paused_node_id != null));
        try builder.addNamed(self.alloc, "metadata.fault.node_gracefully_stopped", @intFromBool(self.state.gracefully_stopped_node_id != null));
        try builder.addNamed(self.alloc, "metadata.fault.node_crashed", @intFromBool(self.state.crashed_node_id != null));
        try builder.addNamed(self.alloc, "metadata.phase.quiet", @intFromBool(self.quiet_mode));
        var leader_count: i64 = 0;
        var commit_total: u64 = 0;
        var applied_total: u64 = 0;
        for (self.cluster.cluster.nodes, 0..) |*node, node_index| {
            if (self.state.nodeUnavailable(metadataVoprNodeId(self.cluster, node_index))) continue;
            if (node.raftStatus(self.cluster.metadata_group_id)) |status| {
                leader_count += @intFromBool(status.soft.role == .leader);
                commit_total +|= status.hard.commit_index;
                applied_total +|= status.applied_index;
            }
        }
        try builder.addNamed(self.alloc, "metadata.raft.leader_count", leader_count);
        try builder.addNamed(self.alloc, "metadata.raft.commit_total", @intCast(@min(commit_total, @as(u64, std.math.maxInt(i64)))));
        try builder.addNamed(self.alloc, "metadata.raft.applied_total", @intCast(@min(applied_total, @as(u64, std.math.maxInt(i64)))));
        try builder.canonicalize();
        const digest = builder.digest();
        try self.trace().addObservation(.{ .index = index, .digest = digest, .features = builder.features.items });
        return digest;
    }

    fn evaluateProperties(self: *MetadataVoprDriver, index: u64) !void {
        var leader_count: usize = 0;
        var leader_terms: [3]u64 = undefined;
        var leader_unique = true;
        var monotonic = true;
        for (self.cluster.cluster.nodes, 0..) |*node, node_index| {
            if (self.state.nodeUnavailable(metadataVoprNodeId(self.cluster, node_index))) continue;
            if (node.raftStatus(self.cluster.metadata_group_id)) |status| {
                if (status.soft.role == .leader) {
                    for (leader_terms[0..leader_count]) |term| {
                        if (term == status.hard.current_term) leader_unique = false;
                    }
                    leader_terms[leader_count] = status.hard.current_term;
                    leader_count += 1;
                }
                monotonic = monotonic and status.hard.commit_index >= self.last_committed[node_index] and status.applied_index >= self.last_applied[node_index];
                self.last_committed[node_index] = status.hard.commit_index;
                self.last_applied[node_index] = status.applied_index;
            }
        }
        if (!leader_unique and self.leader_failure_at == null) self.leader_failure_at = index;
        if (!monotonic and self.monotonic_failure_at == null) self.monotonic_failure_at = index;
        var pending: [4]vopr.trace.PropertyRecord = undefined;
        var pending_count: usize = 0;
        pending[pending_count] = .{
            .index = index,
            .property_id = leader_property,
            .name = "metadata.raft.leader_unique_per_term",
            .kind = .always,
            .condition = leader_unique,
            .details = "at most one metadata leader is visible in each term",
        };
        pending_count += 1;
        pending[pending_count] = .{
            .index = index,
            .property_id = monotonic_property,
            .name = "metadata.raft.indices_monotonic",
            .kind = .always,
            .condition = monotonic,
            .details = "per-node commit and applied indices do not regress",
        };
        pending_count += 1;
        if (self.quiet_mode) {
            const recovered = leader_count == 1;
            self.recovery_satisfied = self.recovery_satisfied or recovered;
            pending[pending_count] = .{
                .index = index,
                .property_id = recovery_property,
                .name = "metadata.eventually_recovers_after_quiescence",
                .kind = .eventually_after_quiescence,
                .condition = recovered,
                .details = "a single metadata leader is restored during the quiet suffix",
            };
            pending_count += 1;
        }
        if (self.cfg.injected_bug == .overlapping_link_fault_safety) {
            const safe = self.state.active_link_count < 2;
            if (!safe and self.injected_failure_at == null) self.injected_failure_at = index;
            pending[pending_count] = .{
                .index = index,
                .property_id = injected_overlap_property,
                .name = "metadata.injected.overlapping_link_fault_safety",
                .kind = .always,
                .condition = safe,
                .details = "synthetic meta-test invariant fails only when two directed link faults overlap",
            };
            pending_count += 1;
        }
        std.mem.sort(vopr.trace.PropertyRecord, pending[0..pending_count], {}, struct {
            fn lessThan(_: void, lhs: vopr.trace.PropertyRecord, rhs: vopr.trace.PropertyRecord) bool {
                return lhs.property_id < rhs.property_id;
            }
        }.lessThan);
        for (pending[0..pending_count]) |record| try self.trace().addProperty(record);
    }

    fn beginQuietSuffix(self: *MetadataVoprDriver, budget: usize) !void {
        if (budget == 0) return error.InvalidQuietSuffixBudget;
        self.quiet_mode = true;
        try self.runActions(budget);
        if (!self.recovery_satisfied) self.recovery_failure_at = self.occurrence;
    }

    fn healAllRecorded(self: *MetadataVoprDriver) !void {
        if (self.state.faultCount() == 0) return;
        const was_quiet = self.quiet_mode;
        self.quiet_mode = true;
        defer self.quiet_mode = was_quiet;
        try self.runOne();
        if (self.state.faultCount() != 0) return error.MetadataVoprHealTransitionIncomplete;
        for (0..4) |_| try self.cluster.stepAll();
        _ = try self.cluster.waitForMetadataLeader(96) orelse return error.NotLeader;
    }

    fn finish(self: *MetadataVoprDriver) !vopr.trace.Trace {
        try self.source.finish();
        const final_digest = self.trace().observations.items[self.trace().observations.items.len - 1].digest;
        const PendingFailure = struct { index: u64, property_id: u64, name: []const u8 };
        var failures: [4]PendingFailure = undefined;
        var failure_count: usize = 0;
        if (self.leader_failure_at) |index| {
            failures[failure_count] = .{ .index = index, .property_id = leader_property, .name = "metadata.raft.leader_unique_per_term" };
            failure_count += 1;
        }
        if (self.monotonic_failure_at) |index| {
            failures[failure_count] = .{ .index = index, .property_id = monotonic_property, .name = "metadata.raft.indices_monotonic" };
            failure_count += 1;
        }
        if (self.recovery_failure_at) |index| {
            failures[failure_count] = .{ .index = index, .property_id = recovery_property, .name = "metadata.eventually_recovers_after_quiescence" };
            failure_count += 1;
        }
        if (self.injected_failure_at) |index| {
            failures[failure_count] = .{ .index = index, .property_id = injected_overlap_property, .name = "metadata.injected.overlapping_link_fault_safety" };
            failure_count += 1;
        }
        std.mem.sort(PendingFailure, failures[0..failure_count], {}, struct {
            fn lessThan(_: void, lhs: PendingFailure, rhs: PendingFailure) bool {
                if (lhs.index != rhs.index) return lhs.index < rhs.index;
                return lhs.property_id < rhs.property_id;
            }
        }.lessThan);
        for (failures[0..failure_count]) |failure| {
            try self.trace().addFailure(.{
                .index = failure.index,
                .class = .property,
                .property_id = failure.property_id,
                .identity = failure.name,
                .fingerprint = vopr.id.derive("failure", failure.property_id, 1),
                .observation_digest = null,
            });
        }
        self.trace().summary = .{
            .transitions = self.occurrence,
            .final_observation_digest = final_digest,
            .property_failures = failure_count,
        };
        try self.trace().validate();
        const result = self.artifact.?;
        self.artifact = null;
        return result;
    }
};

fn metadataVoprStartFollowerPartition(
    cluster: *MetadataHttpClusterVopr,
    state: *MetadataVoprCampaignState,
) !void {
    if (state.faultCount() != 0) return;
    const leader_index = try metadataVoprLeaderIndex(cluster);
    const follower_index = (leader_index + 1) % cluster.cluster.nodes.len;
    const node_id = metadataVoprNodeId(cluster, follower_index);
    try cluster.cluster.inject(.{ .partition_node = node_id });
    try state.addNode(node_id);
    try cluster.stepAll();
}

fn metadataVoprStartFollowerLinkPartition(
    cluster: *MetadataHttpClusterVopr,
    state: *MetadataVoprCampaignState,
) !void {
    if (state.faultCount() != 0) return;
    const leader_index = try metadataVoprLeaderIndex(cluster);
    const follower_index = (leader_index + 1) % cluster.cluster.nodes.len;
    const link = raft_vopr.VirtualHttpNetwork.Link{
        .source_id = metadataVoprNodeId(cluster, follower_index),
        .target_id = metadataVoprNodeId(cluster, leader_index),
    };
    try cluster.cluster.inject(.{ .partition_link = link });
    try state.addLink(link);
    try cluster.stepAll();
}

fn metadataVoprHealAll(
    cluster: *MetadataHttpClusterVopr,
    state: *MetadataVoprCampaignState,
) !void {
    cluster.cluster.healAll();
    if (state.crashed_node_id) |node_id| {
        const node_index = for (0..cluster.cluster.nodes.len) |candidate_index| {
            if (metadataVoprNodeId(cluster, candidate_index) == node_id) break candidate_index;
        } else return error.MetadataVoprNodeMissing;
        try cluster.restartNode(node_index);
    }
    state.clear();
    for (0..4) |_| try cluster.stepAll();
    _ = try cluster.waitForMetadataLeader(96) orelse return error.NotLeader;
}

fn metadataVoprLeaderIndex(cluster: *MetadataHttpClusterVopr) !usize {
    return (try cluster.waitForMetadataLeader(96)) orelse error.TestExpectedEqual;
}

const VoprStoreLiveProgressContext = struct {
    store_id: u64,
    expected_live: bool,
};

fn voprStoreLiveProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *VoprStoreLiveProgressContext = @ptrCast(@alignCast(ptr));
    const leader_index = currentMetadataLeaderIndex(cluster) orelse return false;
    const stores = try cluster.node(leader_index).listProjectedStores(cluster.alloc);
    defer cluster.node(leader_index).freeProjectedStores(cluster.alloc, stores);
    const store = findProjectedStore(stores, ctx.store_id) orelse return false;
    return store.live == ctx.expected_live;
}

const VoprStoreDrainProgressContext = struct {
    store_id: u64,
    expected_drain_requested: bool,
};

fn voprStoreDrainProgressPredicate(cluster: *MetadataHttpClusterVopr, ptr: *anyopaque) anyerror!bool {
    const ctx: *VoprStoreDrainProgressContext = @ptrCast(@alignCast(ptr));
    const leader_index = currentMetadataLeaderIndex(cluster) orelse return false;
    const stores = try cluster.node(leader_index).listProjectedStores(cluster.alloc);
    defer cluster.node(leader_index).freeProjectedStores(cluster.alloc, stores);
    const store = findProjectedStore(stores, ctx.store_id) orelse return false;
    return store.drain_requested == ctx.expected_drain_requested;
}

fn reportMetadataVoprDrainState(cluster: *MetadataHttpClusterVopr, store_id: u64) void {
    for (cluster.cluster.nodes, 0..) |*node, index| {
        if (node.raftStatus(cluster.metadata_group_id)) |status| {
            std.debug.print(
                "metadata drain state node={d} id={d} role={s} term={d} leader={?d} commit={d} applied={d}\n",
                .{ index, status.id, @tagName(status.soft.role), status.hard.current_term, status.soft.leader_id, status.hard.commit_index, status.applied_index },
            );
        }
        const stores = cluster.node(index).listProjectedStores(cluster.alloc) catch |err| {
            std.debug.print("metadata drain state node={d} stores error={s}\n", .{ index, @errorName(err) });
            continue;
        };
        defer cluster.node(index).freeProjectedStores(cluster.alloc, stores);
        for (stores) |store| {
            if (store.store_id == store_id) {
                std.debug.print(
                    "metadata drain state node={d} store={d} owner={d} live={} drain={}\n",
                    .{ index, store.store_id, store.node_id, store.live, store.drain_requested },
                );
            }
        }
    }
}

fn metadataVoprCreateActiveTable(
    cluster: *MetadataHttpClusterVopr,
    workflow: *metadata_table_workflow.TableWorkflow,
    table_id: u64,
    table_name: []const u8,
    group_id: u64,
    desired_replica_count: u16,
    wait_rounds: usize,
) !void {
    const ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = group_id,
        .table_id = table_id,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    _ = try metadataVoprCreateTableWithRanges(cluster, workflow, .{
        .table_id = table_id,
        .name = table_name,
        .schema_json = split_test_schema,
        .desired_replica_count = desired_replica_count,
        .min_ranges = 1,
    }, ranges[0..], 16);
    const expected_active = @as(usize, desired_replica_count);
    if (expected_active >= cluster.cluster.nodes.len) {
        try std.testing.expect(try cluster.waitForGroupStatus(group_id, .active, wait_rounds));
    } else {
        try std.testing.expect(try cluster.waitForGroupStatusCount(group_id, .active, expected_active, wait_rounds));
    }
}

fn metadataVoprCreateTableWithRanges(
    cluster: *MetadataHttpClusterVopr,
    workflow: *metadata_table_workflow.TableWorkflow,
    table: metadata_table_manager.TableRecord,
    ranges: []const metadata_table_manager.RangeRecord,
    max_rounds: usize,
) !metadata_control_loop.ReconcileSummary {
    var desired = table;
    desired.requires_statement_timeline = try metadata_table_manager.freshDocumentTimeline(cluster.alloc, table);
    var rounds: usize = 0;
    while (rounds < max_rounds) : (rounds += 1) {
        const leader_index = try metadataVoprLeaderIndex(cluster);
        return workflow.createTableWithRanges(&cluster.node(leader_index), desired, ranges) catch |err| switch (err) {
            error.NotLeader => {
                try cluster.stepAll();
                continue;
            },
            else => return err,
        };
    }
    return error.NotLeader;
}

fn metadataVoprAddRange(
    cluster: *MetadataHttpClusterVopr,
    workflow: *metadata_table_workflow.TableWorkflow,
    range: metadata_table_manager.RangeRecord,
    max_rounds: usize,
) !metadata_control_loop.ReconcileSummary {
    var rounds: usize = 0;
    while (rounds < max_rounds) : (rounds += 1) {
        const leader_index = try metadataVoprLeaderIndex(cluster);
        return workflow.addRange(&cluster.node(leader_index), range) catch |err| switch (err) {
            error.NotLeader => {
                try cluster.stepAll();
                continue;
            },
            else => return err,
        };
    }
    return error.NotLeader;
}

fn metadataVoprRunLivenessWorkload(
    cluster: *MetadataHttpClusterVopr,
    cfg: MetadataVoprCampaignConfig,
    driver: *MetadataVoprDriver,
) !void {
    return switch (cfg.workload) {
        .smoke => metadataVoprRunSmokeLivenessWorkload(cluster, cfg),
        .expanded => metadataVoprRunExpandedLivenessWorkload(cluster, cfg, driver),
    };
}

fn metadataVoprRunSmokeLivenessWorkload(
    cluster: *MetadataHttpClusterVopr,
    cfg: MetadataVoprCampaignConfig,
) !void {
    var workflow = metadata_table_workflow.TableWorkflow.init(cluster.alloc);
    defer workflow.deinit();

    try metadataVoprCreateActiveTable(cluster, &workflow, cfg.table_id, "vopr-docs", cfg.range_group_id, 3, 64);
    const split_leader_index = try metadataVoprLeaderIndex(cluster);
    try reportSplitCandidateStatus(cluster.node(split_leader_index), cfg.range_group_id, 256, 180, "doc:m");
    const split_summary = try workflow.requestSplit(&cluster.node(split_leader_index), .{
        .transition_id = cfg.split_transition_id,
        .table_id = cfg.table_id,
        .source_group_id = cfg.range_group_id,
        .destination_group_id = cfg.split_group_id,
        .split_key = "doc:m",
    });
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);
    var split_ctx = MetadataSplitTransitionProgressContext{ .transition_id = cfg.split_transition_id };
    try cluster.assertProgress("metadata-vopr-smoke-split-progress", 48, &split_ctx, metadataSplitTransitionProgressPredicate);
}

fn metadataVoprRunExpandedLivenessWorkload(
    cluster: *MetadataHttpClusterVopr,
    cfg: MetadataVoprCampaignConfig,
    driver: *MetadataVoprDriver,
) !void {
    var workflow = metadata_table_workflow.TableWorkflow.init(cluster.alloc);
    defer workflow.deinit();
    const phase_fault_actions = @max(@as(usize, 1), cfg.operation_count / 12);

    try metadataVoprCreateActiveTable(cluster, &workflow, cfg.table_id, "vopr-docs", cfg.range_group_id, 3, 96);
    try driver.runActions(phase_fault_actions);
    try metadataVoprHealAll(cluster, &driver.state);

    var lifecycle = metadata_table_workflow.TableWorkflow.init(cluster.alloc);
    defer lifecycle.deinit();
    const lifecycle_table_id = cfg.table_id + 1000;
    const lifecycle_group_a = cfg.range_group_id + 1000;
    const lifecycle_group_b = cfg.range_group_id + 1001;
    try metadataVoprStartFollowerPartition(cluster, &driver.state);
    try metadataVoprCreateActiveTable(cluster, &lifecycle, lifecycle_table_id, "vopr-life", lifecycle_group_a, 2, 64);
    const drop_leader_index = try metadataVoprLeaderIndex(cluster);
    const drop_summary = try lifecycle.dropTable(&cluster.node(drop_leader_index), lifecycle_table_id);
    try std.testing.expectEqual(@as(usize, 1), drop_summary.table_removals);
    try metadataVoprHealAll(cluster, &driver.state);
    try std.testing.expect(try cluster.waitForGroupStatus(lifecycle_group_a, .absent, 64));
    try metadataVoprCreateActiveTable(cluster, &lifecycle, lifecycle_table_id, "vopr-life", lifecycle_group_b, 2, 64);
    try std.testing.expect(try cluster.waitForGroupStatusCount(lifecycle_group_b, .active, 2, 64));
    try driver.runActions(phase_fault_actions);
    try metadataVoprHealAll(cluster, &driver.state);

    var churn_workflow = metadata_table_workflow.TableWorkflow.init(cluster.alloc);
    defer churn_workflow.deinit();
    const churn_table_id = cfg.table_id + 3000;
    const churn_group_id = cfg.range_group_id + 3000;
    try churn_workflow.setPlacementCandidates(&.{ 1, 2 });
    try metadataVoprCreateActiveTable(cluster, &churn_workflow, churn_table_id, "vopr-churn", churn_group_id, 2, 64);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(0, churn_group_id, .active, 64));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, churn_group_id, .active, 64));
    try churn_workflow.setPlacementCandidates(&.{ 2, 3 });
    _ = try requireLeasedReconcile(cluster.node(try metadataVoprLeaderIndex(cluster)), churn_workflow.controlLoop());
    try std.testing.expect(try reconcileUntilNodeGroupStatus(
        cluster,
        churn_workflow.controlLoop(),
        0,
        churn_group_id,
        .absent,
        64,
    ));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, churn_group_id, .active, 64));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, churn_group_id, .active, 64));
    try driver.runActions(phase_fault_actions);
    try metadataVoprHealAll(cluster, &driver.state);

    var merge_workflow = metadata_table_workflow.TableWorkflow.init(cluster.alloc);
    defer merge_workflow.deinit();
    const merge_table_id = cfg.table_id + 2000;
    const merge_left_group = cfg.range_group_id + 2000;
    const merge_right_group = cfg.range_group_id + 2001;
    const merge_transition_id = cfg.split_transition_id + 2000;
    const merge_left_range = [_]metadata_table_manager.RangeRecord{.{
        .group_id = merge_left_group,
        .table_id = merge_table_id,
        .start_key = "doc:a",
        .end_key = "doc:m",
    }};
    try metadataVoprStartFollowerLinkPartition(cluster, &driver.state);
    _ = try metadataVoprCreateTableWithRanges(cluster, &merge_workflow, .{
        .table_id = merge_table_id,
        .name = "vopr-merge",
        // Relational control for the generated add-range and merge history.
        // The linked non-host scenario covers this partition with two document ranges.
        .schema_json = split_test_schema,
        .desired_replica_count = 1,
        .min_ranges = 2,
    }, merge_left_range[0..], 16);
    _ = try metadataVoprAddRange(cluster, &merge_workflow, .{
        .group_id = merge_right_group,
        .table_id = merge_table_id,
        .start_key = "doc:m",
        .end_key = "doc:z",
    }, 16);
    try std.testing.expect(try cluster.waitForGroupStatusCount(merge_left_group, .active, 1, 64));
    try std.testing.expect(try cluster.waitForGroupStatusCount(merge_right_group, .active, 1, 64));
    const merge_leader_index = try metadataVoprLeaderIndex(cluster);
    try reportMergeCandidateStatuses(cluster.node(merge_leader_index), merge_left_group, 16, 10, merge_right_group, 12, 12);
    const merge_summary = try merge_workflow.requestMerge(&cluster.node(merge_leader_index), .{
        .transition_id = merge_transition_id,
        .table_id = merge_table_id,
        .donor_group_id = merge_right_group,
        .receiver_group_id = merge_left_group,
        .allow_doc_identity_reassignment = true,
    });
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);
    try metadataVoprHealAll(cluster, &driver.state);
    var merge_ctx = MetadataMergeTransitionProgressContext{ .transition_id = merge_transition_id };
    try cluster.assertProgress("metadata-vopr-merge-progress", 48, &merge_ctx, metadataMergeTransitionProgressPredicate);
    try driver.runActions(phase_fault_actions);
    try metadataVoprHealAll(cluster, &driver.state);

    const topo_leader_index = try metadataVoprLeaderIndex(cluster);
    try metadataVoprStartFollowerLinkPartition(cluster, &driver.state);
    try cluster.node(topo_leader_index).upsertNode(.{ .node_id = 3, .role = "maintenance" });
    try cluster.node(topo_leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = false });
    try metadataVoprHealAll(cluster, &driver.state);
    var store_down_ctx = VoprStoreLiveProgressContext{ .store_id = 3, .expected_live = false };
    try cluster.assertProgress("metadata-vopr-store-down", 32, &store_down_ctx, voprStoreLiveProgressPredicate);
    try cluster.node(try metadataVoprLeaderIndex(cluster)).upsertNode(.{ .node_id = 3, .role = "data" });
    try cluster.node(try metadataVoprLeaderIndex(cluster)).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true });
    var store_up_ctx = VoprStoreLiveProgressContext{ .store_id = 3, .expected_live = true };
    try cluster.assertProgress("metadata-vopr-store-up", 32, &store_up_ctx, voprStoreLiveProgressPredicate);
    try driver.runActions(phase_fault_actions);
    try metadataVoprHealAll(cluster, &driver.state);

    const split_leader_index = try metadataVoprLeaderIndex(cluster);
    try reportSplitCandidateStatus(cluster.node(split_leader_index), cfg.range_group_id, 256, 180, "doc:m");
    try metadataVoprStartFollowerPartition(cluster, &driver.state);
    const split_summary = try workflow.requestSplit(&cluster.node(split_leader_index), .{
        .transition_id = cfg.split_transition_id,
        .table_id = cfg.table_id,
        .source_group_id = cfg.range_group_id,
        .destination_group_id = cfg.split_group_id,
        .split_key = "doc:m",
    });
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);
    try cluster.restartNode(split_leader_index);
    try metadataVoprHealAll(cluster, &driver.state);
    _ = try metadataVoprLeaderIndex(cluster);
    var split_ctx = MetadataSplitTransitionProgressContext{ .transition_id = cfg.split_transition_id };
    try cluster.assertProgress("metadata-vopr-restart-split-progress", 64, &split_ctx, metadataSplitTransitionProgressPredicate);

    try metadataVoprStartFollowerLinkPartition(cluster, &driver.state);
    try metadataVoprHealAll(cluster, &driver.state);
    const shutdown_leader_index = try metadataVoprLeaderIndex(cluster);
    const shutdown_node_id = metadataVoprNodeId(cluster, (shutdown_leader_index + 1) % cluster.cluster.nodes.len);
    var drain_ctx = VoprStoreDrainProgressContext{ .store_id = shutdown_node_id, .expected_drain_requested = true };
    try cluster.node(shutdown_leader_index).requestNodeShutdown(shutdown_node_id);
    cluster.assertProgress("metadata-vopr-store-drain-requested", 48, &drain_ctx, voprStoreDrainProgressPredicate) catch |err| {
        reportMetadataVoprDrainState(cluster, shutdown_node_id);
        return err;
    };
    try driver.runActions(phase_fault_actions);
    try metadataVoprHealAll(cluster, &driver.state);
    try cluster.assertProgress("metadata-vopr-store-drain-requested", 48, &drain_ctx, voprStoreDrainProgressPredicate);
}

const MetadataVoprScratch = struct {
    alloc: std.mem.Allocator,
    io_impl: *std.Io.Threaded, // vopr-audit: allow(native_thread_or_io) metadata VOPR retains native storage as an explicit differential backend
    sub_path: []u8,

    fn init(alloc: std.mem.Allocator) !MetadataVoprScratch {
        const io_impl = try alloc.create(std.Io.Threaded); // vopr-audit: allow(native_thread_or_io) metadata VOPR retains native storage as an explicit differential backend
        errdefer alloc.destroy(io_impl);
        io_impl.* = std.Io.Threaded.init(alloc, .{}); // vopr-audit: allow(native_thread_or_io) differential scratch backend only
        errdefer io_impl.deinit();
        var random_bytes: [12]u8 = undefined;
        io_impl.io().random(&random_bytes); // vopr-audit: allow(host_entropy) random bytes isolate a normalized scratch path and never enter choices observations or events
        var encoded: [std.base64.url_safe.Encoder.calcSize(random_bytes.len)]u8 = undefined;
        _ = std.base64.url_safe.Encoder.encode(&encoded, &random_bytes);
        const sub_path = try alloc.dupe(u8, &encoded);
        errdefer alloc.free(sub_path);
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{sub_path});
        defer alloc.free(path);
        try std.Io.Dir.cwd().createDirPath(io_impl.io(), path);
        return .{ .alloc = alloc, .io_impl = io_impl, .sub_path = sub_path };
    }

    pub fn deinit(self: *MetadataVoprScratch) void {
        const path = std.fmt.allocPrint(self.alloc, ".zig-cache/tmp/{s}", .{self.sub_path}) catch null;
        if (path) |owned_path| {
            std.Io.Dir.cwd().deleteTree(self.io_impl.io(), owned_path) catch {};
            self.alloc.free(owned_path);
        }
        self.alloc.free(self.sub_path);
        self.io_impl.deinit();
        self.alloc.destroy(self.io_impl);
        self.* = undefined;
    }
};

pub fn runMetadataVoprCampaignWithChoices(
    alloc: std.mem.Allocator,
    cfg: MetadataVoprCampaignConfig,
    source: vopr.choice.Source,
) !vopr.trace.Trace {
    return try runMetadataVoprCampaignWithChoicesAndRecorder(alloc, cfg, source, null);
}

pub fn runMetadataVoprCampaignWithChoicesAndRecorder(
    alloc: std.mem.Allocator,
    cfg: MetadataVoprCampaignConfig,
    source: vopr.choice.Source,
    recorder: ?*vopr.flight_recorder.Recorder,
) !vopr.trace.Trace {
    return try runMetadataVoprCampaignWithChoicesAndRaftTrace(alloc, cfg, source, null, recorder);
}

fn runMetadataVoprCampaignWithChoicesAndRaftTrace(
    alloc: std.mem.Allocator,
    cfg: MetadataVoprCampaignConfig,
    source: vopr.choice.Source,
    raft_trace_writer: ?*std.Io.Writer,
    recorder: ?*vopr.flight_recorder.Recorder,
) !vopr.trace.Trace {
    var scratch = try MetadataVoprScratch.init(alloc);
    defer scratch.deinit();

    var store_a = raft_engine.core.MemoryStorage.init(alloc);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(alloc);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(alloc);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = alloc, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = alloc, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = alloc, .store = &store_c, .peers = &.{ 1, 2, 3 } };
    var raft_loggers: [3]raft_trace_logger.RaftNdjsonTraceLogger = undefined;
    if (raft_trace_writer) |writer| {
        const factories = [_]*TestDescriptorFactory{ &factory_a, &factory_b, &factory_c };
        for (&raft_loggers, factories) |*logger, factory| {
            logger.* = .{ .writer = writer };
            factory.trace_group_id = cfg.metadata_group_id;
            factory.trace_logger = logger.traceLogger();
        }
    }

    const root_a = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-vopr-{x}-a", .{ scratch.sub_path, cfg.seed });
    defer alloc.free(root_a);
    const root_b = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-vopr-{x}-b", .{ scratch.sub_path, cfg.seed });
    defer alloc.free(root_b);
    const root_c = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-vopr-{x}-c", .{ scratch.sub_path, cfg.seed });
    defer alloc.free(root_c);
    const cat_a = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-vopr-{x}-a.txt", .{ scratch.sub_path, cfg.seed });
    defer alloc.free(cat_a);
    const cat_b = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-vopr-{x}-b.txt", .{ scratch.sub_path, cfg.seed });
    defer alloc.free(cat_b);
    const cat_c = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-vopr-{x}-c.txt", .{ scratch.sub_path, cfg.seed });
    defer alloc.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, cfg.metadata_group_id, root_a, cat_a),
        makeHostVoprConfig(2, cfg.metadata_group_id, root_b, cat_b),
        makeHostVoprConfig(3, cfg.metadata_group_id, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(alloc, cfg.metadata_group_id, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();

    _ = try startBootstrappedMetadataCluster(&cluster, 48, true);

    var driver = try MetadataVoprDriver.init(alloc, &cluster, cfg, source, recorder);
    defer driver.deinit();
    if (cfg.workload == .smoke) {
        try driver.runActions(cfg.operation_count);
        try driver.healAllRecorded();
    }
    metadataVoprRunLivenessWorkload(&cluster, cfg, &driver) catch |err| {
        metadataVoprReportFailure(cfg, null, null, err);
        return err;
    };
    try driver.healAllRecorded();
    // Heal hostile faults, then permit only node/message/time transitions. The
    // bounded quiet suffix is itself part of the decision trace and is checked
    // by an eventually-after-quiescence property.
    try driver.beginQuietSuffix(12);
    return try driver.finish();
}

pub fn recordMetadataVoprCampaign(alloc: std.mem.Allocator, cfg: MetadataVoprCampaignConfig) !vopr.trace.Trace {
    var seeded = vopr.choice.Seeded.init(cfg.seed);
    return try runMetadataVoprCampaignWithChoices(alloc, cfg, seeded.source());
}

pub fn replayMetadataVoprCampaign(alloc: std.mem.Allocator, recorded: *const vopr.trace.Trace) !vopr.trace.Trace {
    return try replayMetadataVoprCampaignWithRaftTrace(alloc, recorded, null);
}

pub fn replayMetadataVoprCampaignToRaftTrace(
    alloc: std.mem.Allocator,
    recorded: *const vopr.trace.Trace,
    writer: *std.Io.Writer,
) !vopr.trace.Trace {
    return try replayMetadataVoprCampaignWithRaftTrace(alloc, recorded, writer);
}

fn replayMetadataVoprCampaignWithRaftTrace(
    alloc: std.mem.Allocator,
    recorded: *const vopr.trace.Trace,
    writer: ?*std.Io.Writer,
) !vopr.trace.Trace {
    const cfg = try MetadataVoprCampaignConfig.fromTrace(recorded);
    var replay_source = vopr.choice.Replay{ .records = recorded.choices.items };
    var replayed = try runMetadataVoprCampaignWithChoicesAndRaftTrace(alloc, cfg, replay_source.source(), writer, null);
    errdefer replayed.deinit();
    const expected = try recorded.renderAlloc(alloc);
    defer alloc.free(expected);
    const actual = try replayed.renderAlloc(alloc);
    defer alloc.free(actual);
    if (!std.mem.eql(u8, expected, actual)) return error.MetadataVoprReplayArtifactDiverged;
    return replayed;
}

pub const MetadataVoprReduction = struct {
    artifact: vopr.trace.Trace,
    original_transitions: u64,
    reduced_transitions: u64,
    target_fingerprint: u64,
    attempts: u64,

    pub fn deinit(self: *MetadataVoprReduction) void {
        self.artifact.deinit();
        self.* = undefined;
    }
};

pub fn reduceMetadataVoprCampaign(
    alloc: std.mem.Allocator,
    recorded: *const vopr.trace.Trace,
    max_attempts: u64,
) !MetadataVoprReduction {
    if (max_attempts == 0) return error.InvalidReductionAttemptBudget;
    const target = if (recorded.failures.items.len > 0) recorded.failures.items[0].fingerprint else return error.FailingTraceRequired;
    var proof = try replayMetadataVoprCampaign(alloc, recorded);
    proof.deinit();
    var current = try cloneMetadataTrace(alloc, recorded);
    errdefer current.deinit();
    const original_count = current.summary.?.transitions;
    var attempts: u64 = 0;

    // First shrink the generated workload budget. The fixed final decision is
    // retained explicitly so every candidate still includes the quiet
    // workload and final observation checkpoint.
    var cfg = try MetadataVoprCampaignConfig.fromTrace(&current);
    if (cfg.workload == .smoke) {
        var candidate_count = cfg.operation_count;
        while (candidate_count > 0 and attempts < max_attempts) {
            candidate_count -= 1;
            attempts += 1;
            const quiet_suffix_choices = 12;
            const selections = try alloc.alloc(u64, candidate_count + quiet_suffix_choices);
            defer alloc.free(selections);
            for (current.choices.items[0..candidate_count], selections[0..candidate_count]) |record, *selection| selection.* = record.selected_id;
            const current_quiet = current.choices.items[current.choices.items.len - quiet_suffix_choices ..];
            for (current_quiet, selections[candidate_count..]) |record, *selection| selection.* = record.selected_id;
            var scripted = vopr.choice.Scripted{ .selections = selections };
            var candidate_cfg = cfg;
            candidate_cfg.operation_count = candidate_count;
            var candidate = runMetadataVoprCampaignWithChoices(alloc, candidate_cfg, scripted.source()) catch continue;
            defer candidate.deinit();
            if (!metadataTraceHasFingerprint(&candidate, target)) continue;
            var exact = replayMetadataVoprCampaign(alloc, &candidate) catch continue;
            exact.deinit();
            const replacement = try cloneMetadataTrace(alloc, &candidate);
            current.deinit();
            current = replacement;
            cfg = candidate_cfg;
        }
    }

    // Then simplify individual scheduling/fault choices while preserving the
    // target. Equal-length candidates must be lexicographically smaller, which
    // makes the pass convergent and deterministic.
    var changed = true;
    while (changed and attempts < max_attempts) {
        changed = false;
        var choice_index = current.choices.items.len;
        while (choice_index > 0 and attempts < max_attempts) {
            choice_index -= 1;
            const record = current.choices.items[choice_index];
            for (record.enabled_ids) |alternative| {
                if (alternative == record.selected_id or attempts == max_attempts) continue;
                attempts += 1;
                var mutating = vopr.choice.Mutating.init(current.choices.items, choice_index, alternative, 0x6d65_7461_7265_6475 +% attempts);
                var candidate = runMetadataVoprCampaignWithChoices(alloc, cfg, mutating.source()) catch continue;
                defer candidate.deinit();
                if (!metadataTraceHasFingerprint(&candidate, target)) continue;
                if (!try metadataTraceSimpler(alloc, &candidate, &current)) continue;
                var exact = replayMetadataVoprCampaign(alloc, &candidate) catch continue;
                exact.deinit();
                const replacement = try cloneMetadataTrace(alloc, &candidate);
                current.deinit();
                current = replacement;
                changed = true;
                break;
            }
            if (changed) break;
        }
    }

    return .{
        .artifact = current,
        .original_transitions = original_count,
        .reduced_transitions = current.summary.?.transitions,
        .target_fingerprint = target,
        .attempts = attempts,
    };
}

fn metadataTraceHasFingerprint(artifact: *const vopr.trace.Trace, target: u64) bool {
    for (artifact.failures.items) |failure| if (failure.fingerprint == target) return true;
    return false;
}

fn cloneMetadataTrace(alloc: std.mem.Allocator, artifact: *const vopr.trace.Trace) !vopr.trace.Trace {
    const bytes = try artifact.renderAlloc(alloc);
    defer alloc.free(bytes);
    return try vopr.trace.parseAlloc(alloc, bytes);
}

fn metadataTraceSimpler(alloc: std.mem.Allocator, candidate: *const vopr.trace.Trace, current: *const vopr.trace.Trace) !bool {
    if (candidate.summary.?.transitions != current.summary.?.transitions) return candidate.summary.?.transitions < current.summary.?.transitions;
    const candidate_bytes = try candidate.renderAlloc(alloc);
    defer alloc.free(candidate_bytes);
    const current_bytes = try current.renderAlloc(alloc);
    defer alloc.free(current_bytes);
    return std.mem.lessThan(u8, candidate_bytes, current_bytes);
}

fn runMetadataVoprCampaign(alloc: std.mem.Allocator, cfg: MetadataVoprCampaignConfig) !void {
    var recorded = try recordMetadataVoprCampaign(alloc, cfg);
    defer recorded.deinit();
    var replayed = try replayMetadataVoprCampaign(alloc, &recorded);
    defer replayed.deinit();
}

pub fn discoverMetadataVoprInjectedOverlap(alloc: std.mem.Allocator, seed: u64) !vopr.trace.Trace {
    const base_id = 70_000 + seed % 1_000_000;
    var discovery = MetadataOverlapDiscoveryChoice{};
    return try runMetadataVoprCampaignWithChoices(alloc, .{
        .seed = seed,
        .operation_count = 2,
        .metadata_group_id = base_id,
        .table_id = base_id + 1,
        .range_group_id = base_id + 2,
        .split_group_id = base_id + 3,
        .split_transition_id = base_id + 4,
        .injected_bug = .overlapping_link_fault_safety,
    }, discovery.source());
}

test "metadata VOPR injected overlap bug is discovered replayed and reduced" {
    var discovered = try discoverMetadataVoprInjectedOverlap(std.testing.allocator, 0xA17F_FA11);
    defer discovered.deinit();
    try std.testing.expectEqual(@as(usize, 1), discovered.failures.items.len);
    try std.testing.expectEqual(MetadataVoprDriver.injected_overlap_property, discovered.failures.items[0].property_id.?);

    var replayed = try replayMetadataVoprCampaign(std.testing.allocator, &discovered);
    replayed.deinit();
    var reduced = try reduceMetadataVoprCampaign(std.testing.allocator, &discovered, 8);
    defer reduced.deinit();
    try std.testing.expectEqual(discovered.failures.items[0].fingerprint, reduced.target_fingerprint);
    try std.testing.expect(reduced.reduced_transitions <= reduced.original_transitions);
    var reduced_replay = try replayMetadataVoprCampaign(std.testing.allocator, &reduced.artifact);
    reduced_replay.deinit();
}

test "metadata VOPR seeded smoke campaign" {
    try runMetadataVoprCampaign(std.testing.allocator, .{
        .seed = 0xA17F_0001,
        .operation_count = 24,
        .metadata_group_id = 6100,
        .table_id = 6101,
        .range_group_id = 6102,
        .split_group_id = 6103,
        .split_transition_id = 6104,
    });
}

test "metadata VOPR trace exactly replays 100 consecutive times" {
    var recorded = try recordMetadataVoprCampaign(std.testing.allocator, .{
        .seed = 0xA17F_0100,
        .operation_count = 1,
        .metadata_group_id = 6120,
        .table_id = 6121,
        .range_group_id = 6122,
        .split_group_id = 6123,
        .split_transition_id = 6124,
    });
    defer recorded.deinit();
    for (0..100) |_| {
        var replayed = try replayMetadataVoprCampaign(std.testing.allocator, &recorded);
        replayed.deinit();
    }
}

test "metadata VOPR records crash interval and durable-state restart lifecycle" {
    var choices = MetadataNodeCrashLifecycleChoice{};
    var recorded = try runMetadataVoprCampaignWithChoices(std.testing.allocator, .{
        .seed = 0xA17F_C2A5,
        .operation_count = 2,
        .metadata_group_id = 6150,
        .table_id = 6151,
        .range_group_id = 6152,
        .split_group_id = 6153,
        .split_transition_id = 6154,
    }, choices.source());
    defer recorded.deinit();

    var crash_id: ?u64 = null;
    var saw_start = false;
    var saw_end = false;
    for (recorded.faults.items) |fault_record| {
        if (!std.mem.eql(u8, fault_record.name, "metadata.node.crashed")) continue;
        crash_id = crash_id orelse fault_record.id;
        try std.testing.expectEqual(crash_id.?, fault_record.id);
        saw_start = saw_start or fault_record.phase == .start;
        saw_end = saw_end or fault_record.phase == .end;
    }
    try std.testing.expect(saw_start and saw_end);
    var saw_crashed_observation = false;
    for (recorded.observations.items) |observation_record| {
        for (observation_record.features) |feature| {
            if (std.mem.eql(u8, feature.name, "metadata.fault.node_crashed") and feature.value == 1)
                saw_crashed_observation = true;
        }
    }
    try std.testing.expect(saw_crashed_observation);

    var replayed = try replayMetadataVoprCampaign(std.testing.allocator, &recorded);
    replayed.deinit();
}

test "metadata VOPR expanded generated workload campaign" {
    try runMetadataVoprCampaign(std.testing.allocator, .{
        .seed = 0xA17F_0002,
        .operation_count = 48,
        .metadata_group_id = 6200,
        .table_id = 6201,
        .range_group_id = 6202,
        .split_group_id = 6203,
        .split_transition_id = 6204,
        .workload = .expanded,
    });
}

fn startMetadataAdminServers(
    comptime N: usize,
    alloc: std.mem.Allocator,
    cluster: *MetadataHttpClusterVopr,
    shared_io: *std.Io.Threaded,
    listeners: *[N]metadata_http_test_runtime.Runtime,
    servers: *[N]metadata_http_server.MetadataHttpServer,
    sources: *[N]MetadataAdminVoprSource,
    base_uris: *[N][]const u8,
) !void {
    const http_alloc = leanVoprHttpAllocator();
    var started: usize = 0;
    errdefer {
        for (0..started) |i| listeners[i].deinit();
        for (0..started) |i| servers[i].deinit();
    }

    for (0..N) |i| {
        sources[i] = .{ .node = cluster.node(i) };
        servers[i] = metadata_http_server.MetadataHttpServer.init(alloc, .{}, sources[i].iface());
        listeners[i] = try metadata_http_test_runtime.Runtime.startShared(http_alloc, shared_io.io(), &servers[i]);
        started += 1;
    }

    var uri_count: usize = 0;
    errdefer for (0..uri_count) |i| alloc.free(base_uris[i]);
    for (0..N) |i| {
        base_uris[i] = try listeners[i].baseUri(alloc);
        uri_count += 1;
    }
}

fn deinitMetadataAdminServers(comptime N: usize, servers: *[N]metadata_http_server.MetadataHttpServer) void {
    for (servers) |*server| server.deinit();
}

fn requestNodeShutdownViaVoprAdmin(
    cluster: *MetadataHttpClusterVopr,
    source_index: usize,
    node_id: u64,
) !void {
    var source = MetadataAdminVoprSource{ .node = cluster.node(source_index) };
    var server = metadata_http_server.MetadataHttpServer.init(cluster.alloc, .{}, source.iface());
    defer server.deinit();
    var runtime = try metadata_http_test_runtime.Runtime.startOwned(cluster.alloc, &server);
    defer runtime.deinit();
    const base_uri = try runtime.baseUri(cluster.alloc);
    defer cluster.alloc.free(base_uri);
    var executor = std_http_executor.StdHttpExecutor.init(cluster.alloc, .{});
    defer executor.deinit();
    var client = metadata_http_client.MetadataHttpClient.init(cluster.alloc, executor.executor());
    try client.requestNodeShutdown(base_uri, node_id, "{\"type\":\"remove\",\"reason\":\"sim\"}");
}

test "metadata VOPR http cluster observes learner changes without a voter change" {
    const original: raft_reconciler.PlacementIntent = .{
        .record = .{ .group_id = 7, .replica_id = 1, .local_node_id = 1 },
        .peer_node_ids = &.{ 1, 2 },
        .learner_node_ids = &.{3},
    };
    var replacement = original;
    replacement.learner_node_ids = &.{4};
    try std.testing.expect(!containsProjectedPlacementIntent(&.{original}, replacement));
    try std.testing.expect(hashPlacementIntentSlice(&.{original}) != hashPlacementIntentSlice(&.{replacement}));
}

test "metadata VOPR http cluster drives table placement convergence" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4000, root_a, cat_a),
        makeHostVoprConfig(2, 4000, root_b, cat_b),
        makeHostVoprConfig(3, 4000, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4000, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const summary = try workflow.createTable(&cluster.node(leader_index), .{
        .table_id = 41,
        .requires_statement_timeline = true,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, .{
        .group_id = 4101,
        .table_id = 41,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);

    try std.testing.expect(try cluster.waitForGroupStatus(4101, .active, 32));

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    try std.testing.expectEqual(@as(usize, 3), intents.len);

    const nodes = try cluster.node(leader_index).listProjectedNodes(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedNodes(std.testing.allocator, nodes);
    try std.testing.expectEqual(@as(usize, 3), nodes.len);
}

test "metadata-only cluster preserves external data placements without shadow replicas" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-only-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-only-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-only-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-only-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-only-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-only-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4050, root_a, cat_a),
        makeHostVoprConfig(2, 4050, root_b, cat_b),
        makeHostVoprConfig(3, 4050, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4050, &configs, &deps);
    defer cluster.deinit();
    cluster.setDataPlaneOwnership(.external);
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const summary = try workflow.createTable(&cluster.node(leader_index), .{
        .table_id = 46,
        .requires_statement_timeline = true,
        .name = "external_docs",
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, .{
        .group_id = 4601,
        .table_id = 46,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    for (0..8) |_| try cluster.stepAll();

    const read_leader = cluster.currentMetadataLeaderIndex() orelse return error.TestExpectedEqual;
    const before = cluster.manual_clock.clock().nowRealtimeMs();
    const proof = try cluster.linearizable_read_drivers[read_leader].ensureUntil(.{});
    try std.testing.expectEqual(read_leader, (try proof.authoritativeNode(&cluster)).index);
    try std.testing.expectEqual(before, cluster.manual_clock.clock().nowRealtimeMs());

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    try std.testing.expectEqual(@as(usize, 3), intents.len);
    const factories = [_]*TestDescriptorFactory{ &factory_a, &factory_b, &factory_c };
    for (0..3) |index| {
        try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(index).status(4601));
        try std.testing.expect(!factories[index].group_stores.contains(4601));
    }
}

test "metadata VOPR http cluster serves public lifecycle from a non-host node after public create" {
    try PublicDocumentScenario.run(publicDocumentLifecycle, 4860);
}

fn publicDocumentLifecycle(scenario: *PublicDocumentScenario) !void {
    const cluster = scenario.cluster();
    const fixture = scenario.fixture;
    var client = scenario.publicClient();
    const created = try scenario.createPublicRange("clustered public docs");
    defer fixture.alloc.free(created.physical_name);
    const group_id = created.group_id;
    const gateway = try scenario.addNonHost();
    try gateway.expectAbsent(group_id);
    const client_index = gateway.follower;
    const client_base = gateway.api_url.?;

    // Exercise the local/eventual and leader-authoritative compact routing
    // paths independently. The authoritative capture must complete a real
    // Raft read barrier and must not reinterpret this follower's admin fixture
    // as linearizable state.
    var local_catalog_source = PublicApiCatalogSource{
        .node = cluster.node(client_index),
        .metadata_snapshot_mode = .local,
    };
    const local_catalog = local_catalog_source.iface();
    const routing = try local_catalog.routingSource();
    var eventual_routing = try routing.eventualSnapshot(null);
    defer eventual_routing.deinit();
    try std.testing.expectEqual(@as(usize, 1), eventual_routing.value.tables.len);
    try std.testing.expectEqualStrings(created.physical_name, eventual_routing.value.tables[0].name);
    var authoritative_routing = try routing.linearizableSnapshot(
        local_catalog.budget(null).nowNs() +| (5 * std.time.ns_per_s),
    );
    defer authoritative_routing.deinit();
    try std.testing.expectEqual(@as(usize, 1), authoritative_routing.value.tables.len);
    try std.testing.expectEqualStrings(created.physical_name, authoritative_routing.value.tables[0].name);
    try std.testing.expectEqual(cluster.metadata_group_id, authoritative_routing.value.metadata_group_id);
    try std.testing.expect(authoritative_routing.value.catalog_revision >= eventual_routing.value.catalog_revision);

    const TableListEntry = struct { name: []const u8 };

    var listed_tables = try client.fetchTables(client_base, null);
    defer listed_tables.deinit(std.heap.page_allocator);
    var parsed_tables = try std.json.parseFromSlice([]TableListEntry, std.heap.page_allocator, listed_tables.body, .{ .ignore_unknown_fields = true });
    defer parsed_tables.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_tables.value.len);
    try std.testing.expectEqualStrings("docs", parsed_tables.value[0].name);

    var prefixed_tables = try client.fetchTables(client_base, "do");
    defer prefixed_tables.deinit(std.heap.page_allocator);
    var parsed_prefixed_tables = try std.json.parseFromSlice([]TableListEntry, std.heap.page_allocator, prefixed_tables.body, .{ .ignore_unknown_fields = true });
    defer parsed_prefixed_tables.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed_prefixed_tables.value.len);

    var updated_schema = try client.updateTableSchema(client_base, "docs",
        \\{"default_type":"doc","enforce_types":true,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"},"body":{"type":"text"},"status":{"type":"keyword"}}}}}}
    );
    defer updated_schema.deinit(std.heap.page_allocator);
    // Pending visibility acknowledges the mutation without a schema body.
    // Observe it through the same non-host without replaying the PUT.
    switch (updated_schema.outcome) {
        .applied => try std.testing.expect(std.mem.indexOf(u8, updated_schema.body, "\"document_schemas\"") != null),
        .committed_visibility_pending => {},
        else => return error.UnexpectedPublicSchemaOutcome,
    }
    try std.testing.expect(try waitForProjectedTableFieldContains(cluster, created.physical_name, .schema_json, "\"body\":{\"type\":\"text\"}", true, 40));
    try std.testing.expect(try waitForNodeProjectedTableFieldContains(cluster, client_index, created.physical_name, .indexes_json, "\"full_text_index_v0\"", true, 96));
    try gateway.server.?.refreshRemoteMetadataSnapshot();
    var observed_schema = try client.fetchTable(client_base, "docs");
    defer observed_schema.deinit(std.heap.page_allocator);
    var observed = try std.json.parseFromSlice(metadata_openapi.TableStatus, std.heap.page_allocator, observed_schema.body, .{});
    defer observed.deinit();
    const table_id = observed.value.table_id orelse return error.PublicTableIdMissing;
    try std.testing.expectEqual(created.table_id, try std.fmt.parseInt(u64, table_id, 10));
    try std.testing.expect(observed.value.statement_ready orelse false);
    const schema = observed.value.schema orelse return error.PublicSchemaMissing;
    const schemas = schema.document_schemas orelse return error.PublicSchemaMissing;
    try std.testing.expect(schemas.map.get("doc") != null);

    const create_index_body = try test_contract_helpers.encodeCreateIndexRequest(std.heap.page_allocator, "embed_idx");
    defer std.heap.page_allocator.free(create_index_body);
    var created_index = try client.createTableIndex(client_base, "docs", "embed_idx", create_index_body);
    defer created_index.deinit(std.heap.page_allocator);
    try std.testing.expect(try waitForProjectedTableFieldContains(cluster, created.physical_name, .indexes_json, "\"embed_idx\"", true, 40));

    try scenario.maintainAll();
    var listed_indexes = try client.fetchTableIndexes(client_base, "docs");
    defer listed_indexes.deinit(std.heap.page_allocator);
    var parsed_indexes = try std.json.parseFromSlice([]std.json.Value, std.heap.page_allocator, listed_indexes.body, .{});
    defer parsed_indexes.deinit();
    try std.testing.expectEqual(@as(usize, 3), parsed_indexes.value.len);

    var batch = try client.fetchBatch(client_base, "docs",
        \\{"inserts":{"doc:a":{"title":"alpha","body":"hello clustered world","status":"published"},"doc:b":{"title":"beta","body":"secondary clustered document","status":"draft"}},"sync_level":"full_text"}
    );
    defer batch.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), batch.status);
    try std.testing.expect(std.mem.indexOf(u8, batch.body, "\"inserted\":2") != null);

    var query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"match":{"field":"body","text":"clustered"}},"fields":["title","body"],"count":true,"profile":true,"limit":10}
    );
    defer query.deinit(std.heap.page_allocator);
    var query_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, std.heap.page_allocator, query.body, .{});
    defer query_responses.deinit();
    const query_result = query_responses.value.responses.?[0];
    try std.testing.expectEqual(@as(u64, 2), query_result.hits.?.total.?.value);
    try std.testing.expectEqual(@as(usize, 0), query_result.hits.?.hits.?.len);
    try std.testing.expect(query_result.profile != null);
    try std.testing.expectEqual(@as(i64, 1), query_result.profile.?.object.get("shards").?.object.get("total").?.integer);
    try std.testing.expectEqual(false, query_result.profile.?.object.get("merge") != null);

    var deleted = try client.fetchBatch(client_base, "docs",
        \\{"deletes":["doc:a"]}
    );
    defer deleted.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), deleted.status);
    try std.testing.expect(std.mem.indexOf(u8, deleted.body, "\"deleted\":1") != null);
    try expectDeletedDocument(&client, client_base, "doc:a");

    var dropped_index = try client.deleteTableIndex(client_base, "docs", "embed_idx");
    defer dropped_index.deinit(std.heap.page_allocator);
    try std.testing.expect(try waitForProjectedTableFieldContains(cluster, created.physical_name, .indexes_json, "\"embed_idx\"", false, 40));

    try gateway.server.?.refreshRemoteMetadataSnapshot();
    var listed_indexes_after_drop = try client.fetchTableIndexes(client_base, "docs");
    defer listed_indexes_after_drop.deinit(std.heap.page_allocator);
    var parsed_indexes_after_drop = try std.json.parseFromSlice([]std.json.Value, std.heap.page_allocator, listed_indexes_after_drop.body, .{});
    defer parsed_indexes_after_drop.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed_indexes_after_drop.value.len);

    var dropped_table = try client.dropTable(client_base, "docs");
    defer dropped_table.deinit(std.heap.page_allocator);
    try std.testing.expect(dropped_table.outcome == .applied);
    var absent = ProjectedTablePresenceProgressContext{ .table_name = created.physical_name, .expected_present = false };
    try std.testing.expect(try cluster.runUntil(40, &absent, projectedTablePresenceProgressPredicate));
    try gateway.server.?.refreshRemoteMetadataSnapshot();
    var listed_tables_after_drop = try client.fetchTables(client_base, null);
    defer listed_tables_after_drop.deinit(std.heap.page_allocator);
    var parsed_tables_after_drop = try std.json.parseFromSlice([]TableListEntry, std.heap.page_allocator, listed_tables_after_drop.body, .{ .ignore_unknown_fields = true });
    defer parsed_tables_after_drop.deinit();
    try std.testing.expectEqual(@as(usize, 0), parsed_tables_after_drop.value.len);
}

test "metadata VOPR http cluster seeds default admin for auth-enabled public api" {
    var vopr_alloc_state: LeanVoprAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer _ = vopr_alloc_state.deinit();
    const vopr_alloc = vopr_alloc_state.allocator();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(vopr_alloc);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(vopr_alloc);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(vopr_alloc);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = vopr_alloc, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = vopr_alloc, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = vopr_alloc, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(vopr_alloc, ".zig-cache/tmp/{s}/meta-sim-auth-seed-a", .{tmp.sub_path});
    defer vopr_alloc.free(root_a);
    const root_b = try std.fmt.allocPrint(vopr_alloc, ".zig-cache/tmp/{s}/meta-sim-auth-seed-b", .{tmp.sub_path});
    defer vopr_alloc.free(root_b);
    const root_c = try std.fmt.allocPrint(vopr_alloc, ".zig-cache/tmp/{s}/meta-sim-auth-seed-c", .{tmp.sub_path});
    defer vopr_alloc.free(root_c);
    const cat_a = try std.fmt.allocPrint(vopr_alloc, ".zig-cache/tmp/{s}/meta-sim-auth-seed-a.txt", .{tmp.sub_path});
    defer vopr_alloc.free(cat_a);
    const cat_b = try std.fmt.allocPrint(vopr_alloc, ".zig-cache/tmp/{s}/meta-sim-auth-seed-b.txt", .{tmp.sub_path});
    defer vopr_alloc.free(cat_b);
    const cat_c = try std.fmt.allocPrint(vopr_alloc, ".zig-cache/tmp/{s}/meta-sim-auth-seed-c.txt", .{tmp.sub_path});
    defer vopr_alloc.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4868, root_a, cat_a),
        makeHostVoprConfig(2, 4868, root_b, cat_b),
        makeHostVoprConfig(3, 4868, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(vopr_alloc, 4868, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    _ = try startBootstrappedMetadataCluster(&cluster, 24, true);

    var auth_managers: [3]VoprAuthManager = undefined;
    var auth_count: usize = 0;
    var auth_init_complete = false;
    errdefer if (!auth_init_complete) {
        for (auth_managers[0..auth_count]) |*auth| auth.deinit();
    };
    for (&auth_managers) |*auth| {
        auth.* = try VoprAuthManager.init(vopr_alloc);
        auth_count += 1;
    }
    auth_init_complete = true;
    defer for (auth_managers[0..auth_count]) |*auth| auth.deinit();

    const roots = [_][]const u8{ root_a, root_b, root_c };
    var public_api: PublicApiTestRig(3) = undefined;
    try public_api.initLeaderBackedWithAuthInPlace(vopr_alloc, &cluster, roots, &auth_managers);
    defer public_api.deinit();

    const admin_auth = try encodeBasicAuthorization(std.heap.page_allocator, "admin", "vopr-bootstrap-password");
    defer std.heap.page_allocator.free(admin_auth);

    for (public_api.api_base_uris) |base_uri| {
        const status_uri = try std.fmt.allocPrint(
            std.heap.page_allocator,
            "{s}/db/v1{s}",
            .{ base_uri, api_http_routes.Routes.status },
        );
        defer std.heap.page_allocator.free(status_uri);

        var unauthorized = try public_api.client_executor.executor().execute(std.heap.page_allocator, .{
            .method = .GET,
            .uri = status_uri,
        });
        defer unauthorized.deinit(std.heap.page_allocator);
        try std.testing.expectEqual(@as(u16, 401), unauthorized.status);

        var authorized = try public_api.client_executor.executor().execute(std.heap.page_allocator, .{
            .method = .GET,
            .uri = status_uri,
            .authorization = admin_auth,
        });
        defer authorized.deinit(std.heap.page_allocator);
        try std.testing.expectEqual(@as(u16, 200), authorized.status);
    }
}

test "metadata VOPR http cluster forwards public split flow from a non-host node after public create" {
    try PublicDocumentScenario.run(publicDocumentSplit, 4861);
}

fn publicDocumentSplit(scenario: *PublicDocumentScenario) !void {
    const cluster = scenario.cluster();
    const fixture = scenario.fixture;
    var client = scenario.publicClient();
    const created = try scenario.createPublicRange("split public docs");
    defer fixture.alloc.free(created.physical_name);
    const group_id = created.group_id;
    const before = try scenario.captureSplitFence(fixture.data_servers[0].read_source.catalog, created.physical_name, created.table_id, group_id);
    for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
    var metadata_client = metadata_http_client.MetadataHttpClient.init(std.heap.page_allocator, fixture.executor.executor());
    _ = metadata_client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
    const split_body = try std.fmt.allocPrint(std.testing.allocator, "{{\"transition_id\":486101,\"source_group_id\":{d},\"destination_group_id\":{d},\"split_key\":\"doc:m\"}}", .{
        group_id,
        group_id + 1,
    });
    defer std.testing.allocator.free(split_body);
    try metadata_client.requestTableSplit(
        fixture.metadata_base_uris[(try scenario.leader()).index],
        created.physical_name,
        split_body,
    );

    try scenario.finishSplit(created.table_id, 486101);
    const gateway = try scenario.addNonHost();
    const route = try waitForSplitResolvedGroups(cluster, gateway.server.?.read_source.catalog, created.physical_name, 48);
    const left_group = route.left_group;
    const right_group = route.right_group;
    try std.testing.expect(left_group != 0);
    try std.testing.expect(right_group != 0);
    try std.testing.expect(left_group != right_group);
    try std.testing.expectEqual(group_id, left_group);
    try std.testing.expectEqual(group_id + 1, right_group);
    _ = try scenario.waitGroupLeader(left_group, 3);
    _ = try scenario.waitGroupLeader(right_group, 3);
    try gateway.expectAbsent(left_group);
    try gateway.expectAbsent(right_group);
    errdefer {
        scenario.traceSplitGroup(left_group);
        scenario.traceSplitGroup(right_group);
    }
    const client_base = gateway.api_url.?;
    try scenario.maintainAll();
    for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();

    var batch = try client.fetchBatch(client_base, "docs",
        \\{"inserts":{"doc:a":{"title":"alpha","body":"hello left side","status":"published"},"doc:b":{"title":"beta","body":"hello left beta","status":"published"},"doc:y":{"title":"gamma","body":"hello right gamma","status":"published"},"doc:z":{"title":"zeta","body":"hello right side","status":"published"}},"sync_level":"full_text"}
    );
    defer batch.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), batch.status);
    try std.testing.expect(std.mem.indexOf(u8, batch.body, "\"inserted\":4") != null);
    try scenario.publishAfterBatch();

    var lookup = try client.fetchLookup(client_base, "docs", "doc:z", null);
    defer lookup.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, lookup.body, "\"zeta\"") != null);

    var query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"match":{"field":"body","text":"hello"}},"fields":["title","body"],"limit":10}
    );
    defer query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, query.body, "\"_id\":\"doc:a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, query.body, "\"_id\":\"doc:z\"") != null);

    try expectHelloCountProfile(&client, client_base, "docs", 4, 2, true);
    try scenario.verifySplitOwners(gateway.server.?.read_source.catalog, created.physical_name, before, route, 48);

    var deleted = try client.fetchBatch(client_base, "docs",
        \\{"deletes":["doc:y","doc:z"]}
    );
    defer deleted.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), deleted.status);
    try std.testing.expect(std.mem.indexOf(u8, deleted.body, "\"deleted\":2") != null);
    try expectDeletedDocument(&client, client_base, "doc:z");
}

test "metadata VOPR http cluster forwards public merge flow from a non-host node after public create" {
    try PublicDocumentScenario.run(publicDocumentMerge, 4862);
}

fn publicDocumentMerge(scenario: *PublicDocumentScenario) !void {
    const fixture = scenario.fixture;
    const created = try scenario.createPublicRange("merge public docs");
    defer fixture.alloc.free(created.physical_name);
    const left = created.group_id;
    const right = left + 1;
    for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
    var metadata_client = metadata_http_client.MetadataHttpClient.init(std.heap.page_allocator, fixture.executor.executor());
    _ = metadata_client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
    const split_body = try std.fmt.allocPrint(fixture.alloc, "{{\"transition_id\":486201,\"source_group_id\":{d},\"destination_group_id\":{d},\"split_key\":\"doc:m\"}}", .{ left, right });
    defer fixture.alloc.free(split_body);
    try metadata_client.requestTableSplit(fixture.metadata_base_uris[(try scenario.leader()).index], created.physical_name, split_body);
    try scenario.finishSplit(created.table_id, 486201);
    _ = try scenario.waitGroupLeader(left, 3);
    _ = try scenario.waitGroupLeader(right, 3);
    const gateway = try scenario.addNonHost();
    try scenario.maintainAll();
    try gateway.expectAbsent(left);
    try gateway.expectAbsent(right);
    const groups = try waitForSplitResolvedGroups(scenario.cluster(), gateway.server.?.read_source.catalog, created.physical_name, 48);
    try std.testing.expectEqual(left, groups.left_group);
    try std.testing.expectEqual(right, groups.right_group);

    const base = gateway.api_url.?;
    var client = scenario.publicClient();
    var seed = try client.fetchBatch(base, "docs", merge_seed_batch_body);
    defer seed.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), seed.status);
    try expectBodyContainsAll(seed.body, &.{"\"inserted\":2"});
    try scenario.publishAfterBatch();
    try expectHelloCountProfile(&client, base, "docs", 2, 2, true);
    for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
    const merge_body = try std.fmt.allocPrint(fixture.alloc, "{{\"transition_id\":486202,\"donor_group_id\":{d},\"receiver_group_id\":{d}}}", .{ right, left });
    defer fixture.alloc.free(merge_body);
    try metadata_client.requestTableMerge(fixture.metadata_base_uris[(try scenario.leader()).index], created.physical_name, merge_body);
    const verify: MergePublicVerificationConfig = .{
        .active_rounds = 96,
        .absent_rounds = 96,
        .route_rounds = 96,
        .leader_rounds = 160,
        .lookup_rounds = 160,
    };
    try scenario.finishMerge(created.table_id, left, 486202, 160, verify);
    try gateway.expectAbsent(left);
    try gateway.expectAbsent(right);
    try scenario.verifyMergedDocuments(&gateway.server.?, base, created.physical_name, left, verify);

    var updated = try client.fetchBatch(base, "docs",
        \\{"inserts":{"doc:z":{"title":"zeta","body":"hello merged right side"}},"sync_level":"full_text"}
    );
    defer updated.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), updated.status);
    try expectBodyContainsAll(updated.body, &.{"\"inserted\":1"});
    try scenario.publishAfterBatch();
    var lookup = try client.fetchLookup(base, "docs", "doc:z", null);
    defer lookup.deinit(std.heap.page_allocator);
    try expectBodyContainsAll(lookup.body, &.{"hello merged right side"});
    try expectHelloCountProfile(&client, base, "docs", 2, 1, false);
    var deleted = try client.fetchBatch(base, "docs",
        \\{"deletes":["doc:z"]}
    );
    defer deleted.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), deleted.status);
    try expectBodyContainsAll(deleted.body, &.{"\"deleted\":1"});
    try expectDeletedDocument(&client, base, "doc:z");
}

test "metadata VOPR http cluster survives metadata leader restart during placement reconcile" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-r-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-r-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-r-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-r-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-r-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-r-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4100, root_a, cat_a),
        makeHostVoprConfig(2, 4100, root_b, cat_b),
        makeHostVoprConfig(3, 4100, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4100, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    _ = try workflow.createTable(&cluster.node(leader_index), .{
        .table_id = 42,
        .requires_statement_timeline = true,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, .{
        .group_id = 4201,
        .table_id = 42,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    try cluster.stepAll();
    try cluster.restartNode(leader_index);
    _ = try cluster.waitForMetadataLeader(24);
    try std.testing.expect(try cluster.waitForGroupStatus(4201, .active, 40));

    const tables = try cluster.node(leader_index).listProjectedTables(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedTables(std.testing.allocator, tables);
    try std.testing.expectEqual(@as(usize, 1), tables.len);
}

test "metadata VOPR http cluster drops table topology across leader restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-drop-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-drop-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-drop-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-drop-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-drop-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-drop-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4200, root_a, cat_a),
        makeHostVoprConfig(2, 4200, root_b, cat_b),
        makeHostVoprConfig(3, 4200, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4200, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    _ = try workflow.createTable(&cluster.node(leader_index), .{
        .table_id = 43,
        .requires_statement_timeline = true,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, .{
        .group_id = 4301,
        .table_id = 43,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try std.testing.expect(try cluster.waitForGroupStatus(4301, .active, 32));

    const drop_summary = try workflow.dropTable(&cluster.node(leader_index), 43);
    try std.testing.expectEqual(@as(usize, 1), drop_summary.table_removals);
    try std.testing.expectEqual(@as(usize, 1), drop_summary.range_removals);
    try std.testing.expectEqual(@as(usize, 3), drop_summary.placement_removals);

    try cluster.stepAll();
    try cluster.restartNode(leader_index);
    const new_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try cluster.waitForGroupStatus(4301, .absent, 48));

    const tables = try cluster.node(new_leader).listProjectedTables(std.testing.allocator);
    defer cluster.node(new_leader).freeProjectedTables(std.testing.allocator, tables);
    try std.testing.expectEqual(@as(usize, 0), tables.len);

    const ranges = try cluster.node(new_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(new_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 0), ranges.len);

    const intents = try cluster.node(new_leader).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(new_leader).freeProjectedPlacementIntents(std.testing.allocator, intents);
    try std.testing.expectEqual(@as(usize, 0), intents.len);
}

test "metadata VOPR recovery skips an isolated candidate" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var stores = [_]raft_engine.core.MemoryStorage{
        raft_engine.core.MemoryStorage.init(std.testing.allocator),
        raft_engine.core.MemoryStorage.init(std.testing.allocator),
        raft_engine.core.MemoryStorage.init(std.testing.allocator),
    };
    defer for (&stores) |*store| store.deinit();
    var factories = [_]TestDescriptorFactory{
        .{ .alloc = std.testing.allocator, .store = &stores[0], .peers = &.{ 1, 2, 3 } },
        .{ .alloc = std.testing.allocator, .store = &stores[1], .peers = &.{ 1, 2, 3 } },
        .{ .alloc = std.testing.allocator, .store = &stores[2], .peers = &.{ 1, 2, 3 } },
    };
    var roots: [3][]u8 = undefined;
    var catalogs: [3][]u8 = undefined;
    for (0..3) |index| {
        roots[index] = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/isolated-candidate-{d}", .{ tmp.sub_path, index });
        catalogs[index] = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/isolated-candidate-{d}.txt", .{ tmp.sub_path, index });
    }
    defer for (roots, catalogs) |root, catalog| {
        std.testing.allocator.free(root);
        std.testing.allocator.free(catalog);
    };
    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4300, roots[0], catalogs[0]),
        makeHostVoprConfig(2, 4300, roots[1], catalogs[1]),
        makeHostVoprConfig(3, 4300, roots[2], catalogs[2]),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factories[0]),
        makeHostVoprDeps(&factories[1]),
        makeHostVoprDeps(&factories[2]),
    };
    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4300, &configs, &deps);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.virtual_network.partitionNode(1);
    try cluster.virtual_network.partitionNode(2);
    try cluster.bootstrapMetadataReplicas();
    cluster.virtual_network.healNode(2);

    try cluster.node(0).campaignMetadataGroup();
    const isolated = cluster.cluster.node(0).raftStatus(4300) orelse return error.MissingRaftStatus;
    try std.testing.expect(isolated.soft.role == .pre_candidate or isolated.soft.role == .candidate);
    try std.testing.expect(cluster.currentMetadataLeaderIndex() == null);
    try std.testing.expect(try cluster.campaignBestMetadataCandidate());
    const reachable = cluster.cluster.node(1).raftStatus(4300) orelse return error.MissingRaftStatus;
    try std.testing.expect(reachable.soft.role == .pre_candidate or reachable.soft.role == .candidate or reachable.soft.role == .leader);
    try std.testing.expect((try cluster.waitForMetadataLeader(32)) != null);
}

test "metadata VOPR http cluster converges placement after candidate churn" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-churn-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-churn-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-churn-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-churn-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-churn-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-churn-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4300, root_a, cat_a),
        makeHostVoprConfig(2, 4300, root_b, cat_b),
        makeHostVoprConfig(3, 4300, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4300, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try workflow.setPlacementCandidates(&.{ 1, 2 });
    const create_summary = try workflow.createTable(&cluster.node(leader_index), .{
        .table_id = 44,
        .requires_statement_timeline = true,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, .{
        .group_id = 4401,
        .table_id = 44,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try std.testing.expectEqual(@as(usize, 2), create_summary.placement_upserts);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(0, 4401, .active, 32));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4401, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(4401));

    try workflow.setPlacementCandidates(&.{ 2, 3 });
    const churn_summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    // Relocation updates all three affected records atomically: the new
    // learner, the draining source, and the retained voter whose peer set
    // changes. Omitting the retained voter leaves a stale membership view.
    try std.testing.expectEqual(@as(usize, 3), churn_summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), churn_summary.placement_removals);

    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4401, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 4401, .active, 40));

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    try std.testing.expectEqual(@as(usize, 3), intents.len);
    var saw_one = false;
    var saw_two = false;
    var saw_three = false;
    for (intents) |intent| {
        if (intent.record.group_id != 4401) continue;
        if (intent.record.local_node_id == 1) {
            saw_one = true;
            try std.testing.expectEqual(raft_reconciler.PlacementServingState.draining, intent.serving_state);
        }
        if (intent.record.local_node_id == 2) saw_two = true;
        if (intent.record.local_node_id == 3) saw_three = true;
        try std.testing.expectEqualSlices(u64, &.{ 1, 2, 3 }, intent.peer_node_ids);
    }
    try std.testing.expect(saw_one);
    try std.testing.expect(saw_two);
    try std.testing.expect(saw_three);
}

test "metadata VOPR http cluster drives split intent through the control loop" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-split-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-split-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-split-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-split-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-split-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-split-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4400, root_a, cat_a),
        makeHostVoprConfig(2, 4400, root_b, cat_b),
        makeHostVoprConfig(3, 4400, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4400, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    _ = try workflow.createTable(&cluster.node(leader_index), .{
        .table_id = 45,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, .{
        .group_id = 4501,
        .table_id = 45,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });
    try std.testing.expect(try cluster.waitForGroupStatus(4501, .active, 32));
    try reportSplitCandidateStatus(&cluster.node(leader_index), 4501, 12, 4096, "doc:m");

    const split_summary = try workflow.requestSplit(&cluster.node(leader_index), .{
        .transition_id = 45001,
        .table_id = 45,
        .source_group_id = 4501,
        .destination_group_id = 4502,
        .split_key = "doc:m",
    });
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    var split_ctx = MetadataSplitTransitionProgressContext{ .transition_id = 45001 };
    try cluster.assertProgress("split-intent-progress", 24, &split_ctx, metadataSplitTransitionProgressPredicate);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    try std.testing.expectEqual(@as(u64, 45001), transitions[0].transition_id);

    const observation = (try cluster.node(query_index).observeSplitTransition(45001)) orelse return error.TestExpectedEqual;
    try std.testing.expect(observation.status.phase != .prepare or observation.status.source_split_phase != .prepare);
}

test "metadata VOPR http cluster drives merge intent through the control loop (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-merge-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-merge-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-merge-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-merge-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-merge-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-merge-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4500, root_a, cat_a),
        makeHostVoprConfig(2, 4500, root_b, cat_b),
        makeHostVoprConfig(3, 4500, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4500, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    _ = try workflow.createTable(&cluster.node(leader_index), .{
        .table_id = 46,
        .schema_json = split_test_schema,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, .{
        .group_id = 4601,
        .table_id = 46,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    _ = try workflow.addRange(&cluster.node(leader_index), .{
        .group_id = 4602,
        .table_id = 46,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });
    try std.testing.expect(try cluster.waitForGroupStatus(4601, .active, 32));
    try std.testing.expect(try cluster.waitForGroupStatus(4602, .active, 32));
    try reportMergeCandidateStatuses(&cluster.node(leader_index), 4601, 16, 4096, 4602, 12, 3072);

    const merge_summary = try workflow.requestMerge(&cluster.node(leader_index), .{
        .transition_id = 46001,
        .table_id = 46,
        .donor_group_id = 4602,
        .receiver_group_id = 4601,
        .allow_doc_identity_reassignment = true,
    });
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    var merge_ctx = MetadataMergeTransitionProgressContext{ .transition_id = 46001 };
    try cluster.assertProgress("merge-intent-progress", 24, &merge_ctx, metadataMergeTransitionProgressPredicate);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    try std.testing.expectEqual(@as(u64, 46001), transitions[0].transition_id);

    const observation = (try cluster.node(query_index).observeMergeTransition(46001)) orelse return error.TestExpectedEqual;
    try std.testing.expect(observation.donor.phase != .prepare or observation.receiver.phase != .prepare);
}

test "metadata VOPR http cluster drives automatic split through the control loop" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4510, root_a, cat_a),
        makeHostVoprConfig(2, 4510, root_b, cat_b),
        makeHostVoprConfig(3, 4510, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4510, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4511,
        .table_id = 451,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 451,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 4511, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 4511, 256, 180, "doc:m");
    try cluster.stepAll();

    _ = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;
    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, null, query_index, 32));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);

    const remaining_splits = try cluster.node(finalize_leader).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedSplitTransitions(std.testing.allocator, remaining_splits);
    try std.testing.expectEqual(@as(usize, 0), remaining_splits.len);
}

test "metadata VOPR http cluster uses live median key for automatic split planning" {
    try PublicDocumentScenario.run(struct {
        fn check(scenario: *PublicDocumentScenario) !void {
            try scenario.liveMedian(4512, 45112, false);
        }
    }.check, 4512);
}

test "metadata VOPR http cluster uses remote live median key when metadata leader is not a shard replica" {
    try PublicDocumentScenario.run(struct {
        fn check(scenario: *PublicDocumentScenario) !void {
            try scenario.liveMedian(4513, 45113, true);
        }
    }.check, 4513);
}

test "metadata VOPR http cluster completes automatic split after metadata leader restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4515, root_a, cat_a),
        makeHostVoprConfig(2, 4515, root_b, cat_b),
        makeHostVoprConfig(3, 4515, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4515, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 45151,
        .table_id = 4515,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 4515,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 45151, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 45151, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try cluster.restartNode(query_index);
    _ = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, null, leader_index, 48));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
}

test "metadata VOPR http cluster completes automatic split after metadata leader partition" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-partition-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-partition-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-partition-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-partition-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-partition-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-partition-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4516, root_a, cat_a),
        makeHostVoprConfig(2, 4516, root_b, cat_b),
        makeHostVoprConfig(3, 4516, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4516, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 45161,
        .table_id = 4516,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 4516,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 45161, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 45161, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try isolateMetadataNode(&cluster, query_index);
    const new_leader = (try waitForMetadataLeaderExcluding(&cluster, query_index, 64)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, new_leader, new_leader, 64));

    const retirement = try retireFinalizedSplitTransition(cluster.node(new_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(new_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(new_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
}

test "metadata VOPR http cluster completes automatic split under delayed raft transport" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    var delayed_a = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_a.deinit();
    var delayed_b = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_b.deinit();
    var delayed_c = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_c.deinit();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4517, root_a, cat_a),
        makeHostVoprConfig(2, 4517, root_b, cat_b),
        makeHostVoprConfig(3, 4517, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDepsWithTransportExecutor(&factory_a, delayed_a.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_b, delayed_b.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_c, delayed_c.executor()),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4517, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(48)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 45171,
        .table_id = 4517,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 4517,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 64);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 45171, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 45171, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;
    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, null, query_index, 128));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
}

test "metadata VOPR http cluster completes automatic split after leader restart under delayed raft transport" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    var delayed_a = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_a.deinit();
    var delayed_b = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_b.deinit();
    var delayed_c = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_c.deinit();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4519, root_a, cat_a),
        makeHostVoprConfig(2, 4519, root_b, cat_b),
        makeHostVoprConfig(3, 4519, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDepsWithTransportExecutor(&factory_a, delayed_a.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_b, delayed_b.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_c, delayed_c.executor()),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4519, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(48)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 45191,
        .table_id = 4519,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 4519,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 64);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 45191, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 45191, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try cluster.restartNode(query_index);
    _ = (try cluster.waitForMetadataLeader(64)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, null, leader_index, 128));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
}

test "metadata VOPR http cluster completes automatic split after source group leader restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-source-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-source-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-source-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-source-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-source-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-source-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4544, root_a, cat_a),
        makeHostVoprConfig(2, 4544, root_b, cat_b),
        makeHostVoprConfig(3, 4544, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4544, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 45441,
        .table_id = 4544,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 4544,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 45441, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 45441, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    const source_leader_index = (try waitForGroupLeaderIndex(&cluster, 45441, 64)) orelse return error.TestExpectedEqual;
    try cluster.restartNode(source_leader_index);
    _ = (try cluster.waitForMetadataLeader(64)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, null, query_index, 64));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
}

test "metadata VOPR http cluster completes automatic split after destination group leader restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-destination-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-destination-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-destination-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-destination-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-destination-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-destination-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4545, root_a, cat_a),
        makeHostVoprConfig(2, 4545, root_b, cat_b),
        makeHostVoprConfig(3, 4545, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4545, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 45451,
        .table_id = 4545,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 4545,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedGroupDocsAcrossReplicaRoots(&cluster, roots[0..], 45451, &.{
        .{ .key = "doc:a", .value = "{\"title\":\"alpha\",\"body\":\"left\"}" },
        .{ .key = "doc:m", .value = "{\"title\":\"mid\",\"body\":\"middle\"}" },
        .{ .key = "doc:z", .value = "{\"title\":\"zeta\",\"body\":\"right\"}" },
    });
    try std.testing.expect(try waitForMedianKeyEquals(&cluster, cluster.node(leader_index), 45451, "doc:m", 64));

    try reportSplitCandidateStatus(cluster.node(leader_index), 45451, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;
    const destination_group_id = transitions[0].destination_group_id;

    var destination_progress = MetadataSplitFinalizedOrGroupReadyProgressContext{
        .transition_id = transition_id,
        .group_id = destination_group_id,
        .fallback_index = query_index,
    };
    try std.testing.expect(try cluster.runUntil(160, &destination_progress, metadataSplitFinalizedOrGroupReadyProgressPredicate));

    if (destination_progress.group_index) |index| {
        try cluster.restartNode(index);
        _ = (try cluster.waitForMetadataLeader(64)) orelse return error.TestExpectedEqual;

        try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, null, query_index, 96));
    } else {
        try std.testing.expect(destination_progress.finalized);
    }

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    if (destination_progress.group_index == null) {
        const post_finalize_destination = (try waitForGroupLeaderIndex(&cluster, destination_group_id, 96)) orelse return error.TestExpectedEqual;
        try cluster.restartNode(post_finalize_destination);
        _ = (try cluster.waitForMetadataLeader(64)) orelse return error.TestExpectedEqual;
        try cluster.stepAll();
    }

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
}

test "metadata VOPR http cluster completes automatic split after leader partition under delayed raft transport" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    var delayed_a = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_a.deinit();
    var delayed_b = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_b.deinit();
    var delayed_c = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_c.deinit();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-partition-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-partition-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-partition-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    factory_a.split_runtime.replica_root_dir = root_a;
    factory_b.split_runtime.replica_root_dir = root_b;
    factory_c.split_runtime.replica_root_dir = root_c;
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-partition-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-partition-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-split-delay-partition-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4521, root_a, cat_a),
        makeHostVoprConfig(2, 4521, root_b, cat_b),
        makeHostVoprConfig(3, 4521, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDepsWithTransportExecutor(&factory_a, delayed_a.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_b, delayed_b.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_c, delayed_c.executor()),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4521, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 48, true);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 45211,
        .table_id = 4521,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 4521,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 64);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 45211, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 45211, 256, 180, "doc:m");
    try cluster.stepAll();

    const split_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), split_summary.split_admissions);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try isolateMetadataNode(&cluster, query_index);
    const new_leader = (try waitForMetadataLeaderExcluding(&cluster, query_index, 96)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, transition_id, new_leader, new_leader, 160));

    const retirement = try retireFinalizedSplitTransition(cluster.node(new_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(new_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(new_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
}

fn runNativeSplitTraffic(comptime cfg: AutomaticSplitPublicTrafficScenario) !void {
    try PublicDocumentScenario.run(struct {
        fn check(scenario: *PublicDocumentScenario) !void {
            try scenario.automaticSplit(cfg);
        }
    }.check, cfg.table_id);
}

test "metadata VOPR http cluster serves public traffic across automatic split under delayed raft transport" {
    try runNativeSplitTraffic(.{
        .table_id = 4518,
        .path_prefix = "metadata-vopr-auto-split-public-delay",
        .description = "automatic split public delay docs",
        .delayed_transport = true,
        .bootstrap_rounds = 48,
        .range_create_rounds = 64,
        .projected_index_rounds = 64,
        .finalize_rounds = 128,
        .verify = .{
            .route_rounds = 64,
            .active_rounds = 64,
            .leader_rounds = 192,
            .lookup_rounds = 160,
            .count_profile_rounds = 160,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic split after leader restart under delayed raft transport" {
    try runNativeSplitTraffic(.{
        .table_id = 4523,
        .path_prefix = "metadata-vopr-auto-split-public-delay-restart",
        .description = "automatic split public delay restart docs",
        .delayed_transport = true,
        .bootstrap_rounds = 48,
        .range_create_rounds = 64,
        .projected_index_rounds = 96,
        .finalize_rounds = 160,
        .post_failure_leader_wait_rounds = 96,
        .ensure_source_group_text_index_before_transition = true,
        .failure_mode = .restart_metadata_leader,
        .verify = .{
            .route_rounds = 96,
            .active_rounds = 96,
            .leader_rounds = 192,
            .lookup_rounds = 160,
            .count_profile_rounds = 160,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic split after source leader restart under delayed raft transport" {
    try runNativeSplitTraffic(.{
        .table_id = 4548,
        .path_prefix = "metadata-vopr-auto-split-public-source-restart",
        .description = "automatic split public source restart docs",
        .delayed_transport = true,
        .bootstrap_rounds = 48,
        .range_create_rounds = 64,
        .projected_index_rounds = 96,
        .finalize_rounds = 160,
        .post_failure_leader_wait_rounds = 96,
        .failure_mode = .restart_source_group_leader,
        .verify = .{
            .route_rounds = 96,
            .active_rounds = 96,
            .leader_rounds = 192,
            .lookup_rounds = 160,
            .expect_mid_doc = false,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic split after leader partition under delayed raft transport" {
    try runNativeSplitTraffic(.{
        .table_id = 4522,
        .path_prefix = "metadata-vopr-auto-split-public-delay-partition",
        .description = "automatic split public delay partition docs",
        .delayed_transport = true,
        .bootstrap_rounds = 48,
        .range_create_rounds = 64,
        .projected_index_rounds = 96,
        .finalize_rounds = 160,
        .post_failure_leader_wait_rounds = 96,
        .failure_mode = .partition_metadata_leader,
        .verify = .{
            .route_rounds = 96,
            .active_rounds = 96,
            .leader_rounds = 192,
            .lookup_rounds = 160,
            .right_active_count = 2,
            .count_profile_rounds = 160,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic split after metadata leader partition" {
    try runNativeSplitTraffic(.{
        .table_id = 4527,
        .path_prefix = "metadata-vopr-auto-split-public-partition",
        .description = "automatic split public partition docs",
        .delayed_transport = false,
        .bootstrap_rounds = 24,
        .range_create_rounds = 32,
        .projected_index_rounds = 96,
        .finalize_rounds = 64,
        .post_failure_leader_wait_rounds = 64,
        .failure_mode = .partition_metadata_leader,
        .verify = .{
            .route_rounds = 48,
            .active_rounds = 48,
            .leader_rounds = 160,
            .lookup_rounds = 160,
            .right_active_count = 2,
            .count_profile_rounds = 160,
        },
    });
}

test "metadata VOPR distributed data survives split partition node restart and modeled storage crash" {
    var recorded = try recordDistributedDataVoprCampaign(std.testing.allocator, .{
        .seed = 0xd157_71b0_7ed0_0001,
        .table_id = 4553,
    });
    defer recorded.deinit();
    try std.testing.expectEqual(@as(u64, 4), recorded.summary.?.transitions);
    try std.testing.expectEqual(@as(usize, 0), recorded.failures.items.len);
    var replayed = try replayDistributedDataVoprCampaign(std.testing.allocator, &recorded);
    replayed.deinit();

    // Search history 1 at base seed 0xa17f5500 exposed the missing healing
    // suffix after merge-leader isolation. Force both partition boundaries.
    const Scenario = DistributedDataVoprScenario;
    const selections = [_]vopr.id.StableId{
        Scenario.delayed_on_id,
        Scenario.split_partition_metadata_id,
        Scenario.merge_partition_metadata_id,
        Scenario.execute_id,
    };
    var scripted = vopr.choice.Scripted{ .selections = &selections };
    var partitioned = try runDistributedDataVoprCampaignWithChoices(std.testing.allocator, .{
        .seed = 0xa17f5500,
        .table_id = 86608,
    }, scripted.source(), null);
    defer partitioned.deinit();
    try std.testing.expectEqual(@as(usize, 0), partitioned.failures.items.len);
    var partitioned_replay = try replayDistributedDataVoprCampaign(std.testing.allocator, &partitioned);
    partitioned_replay.deinit();
}

test "metadata VOPR http cluster drives automatic merge through the control loop (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4520, root_a, cat_a),
        makeHostVoprConfig(2, 4520, root_b, cat_b),
        makeHostVoprConfig(3, 4520, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4520, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 4521,
            .table_id = 452,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 4522,
            .table_id = 452,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 452,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 4521, 16, 10, 4522, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, null, query_index, 32));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);

    const remaining_merges = try cluster.node(finalize_leader).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedMergeTransitions(std.testing.allocator, remaining_merges);
    try std.testing.expectEqual(@as(usize, 0), remaining_merges.len);
}

test "metadata VOPR http cluster completes automatic merge after metadata leader restart (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4525, root_a, cat_a),
        makeHostVoprConfig(2, 4525, root_b, cat_b),
        makeHostVoprConfig(3, 4525, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4525, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 45251,
            .table_id = 4525,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 45252,
            .table_id = 4525,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 4525,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 45251, 16, 10, 45252, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try cluster.restartNode(query_index);
    _ = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, null, leader_index, 48));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
}

test "metadata VOPR http cluster completes automatic merge after donor group leader restart (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-donor-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-donor-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-donor-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-donor-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-donor-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-donor-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4546, root_a, cat_a),
        makeHostVoprConfig(2, 4546, root_b, cat_b),
        makeHostVoprConfig(3, 4546, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4546, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 45461,
            .table_id = 4546,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 45462,
            .table_id = 4546,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 4546,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 45461, 16, 10, 45462, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    const donor_leader_index = (try waitForGroupLeaderIndex(&cluster, 45462, 64)) orelse return error.TestExpectedEqual;
    try cluster.restartNode(donor_leader_index);
    _ = (try cluster.waitForMetadataLeader(64)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, null, query_index, 64));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
}

test "metadata VOPR http cluster completes automatic merge after receiver group leader restart (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-receiver-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-receiver-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-receiver-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-receiver-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-receiver-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-receiver-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4547, root_a, cat_a),
        makeHostVoprConfig(2, 4547, root_b, cat_b),
        makeHostVoprConfig(3, 4547, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4547, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 45471,
            .table_id = 4547,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 45472,
            .table_id = 4547,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 4547,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 45471, 16, 10, 45472, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    const receiver_leader_index = (try waitForGroupLeaderIndex(&cluster, 45471, 64)) orelse return error.TestExpectedEqual;
    try cluster.restartNode(receiver_leader_index);
    _ = (try cluster.waitForMetadataLeader(64)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, null, query_index, 64));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
}

test "metadata VOPR http cluster completes automatic merge after metadata leader partition (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-partition-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-partition-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-partition-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-partition-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-partition-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-partition-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4526, root_a, cat_a),
        makeHostVoprConfig(2, 4526, root_b, cat_b),
        makeHostVoprConfig(3, 4526, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4526, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 45261,
            .table_id = 4526,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 45262,
            .table_id = 4526,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 4526,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 45261, 16, 10, 45262, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try isolateMetadataNode(&cluster, query_index);
    const new_leader = (try waitForMetadataLeaderExcluding(&cluster, query_index, 64)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, new_leader, new_leader, 64));

    const retirement = try retireFinalizedMergeTransition(cluster.node(new_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(new_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(new_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
}

test "metadata VOPR http cluster completes automatic merge under delayed raft transport (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    var delayed_a = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_a.deinit();
    var delayed_b = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_b.deinit();
    var delayed_c = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_c.deinit();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4529, root_a, cat_a),
        makeHostVoprConfig(2, 4529, root_b, cat_b),
        makeHostVoprConfig(3, 4529, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDepsWithTransportExecutor(&factory_a, delayed_a.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_b, delayed_b.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_c, delayed_c.executor()),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4529, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(48)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 45291,
            .table_id = 4529,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 45292,
            .table_id = 4529,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 4529,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 64);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 45291, 16, 10, 45292, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, null, query_index, 128));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse query_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
}

test "metadata VOPR http cluster completes automatic merge after leader restart under delayed raft transport (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    var delayed_a = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_a.deinit();
    var delayed_b = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_b.deinit();
    var delayed_c = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_c.deinit();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4531, root_a, cat_a),
        makeHostVoprConfig(2, 4531, root_b, cat_b),
        makeHostVoprConfig(3, 4531, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDepsWithTransportExecutor(&factory_a, delayed_a.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_b, delayed_b.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_c, delayed_c.executor()),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4531, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(48)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 45311,
            .table_id = 4531,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 45312,
            .table_id = 4531,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 4531,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 64);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 45311, 16, 10, 45312, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try cluster.restartNode(query_index);
    _ = (try cluster.waitForMetadataLeader(64)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, null, leader_index, 128));

    const finalize_leader = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(finalize_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(finalize_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(finalize_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
}

test "metadata VOPR http cluster completes automatic merge after leader partition under delayed raft transport (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    var delayed_a = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_a.deinit();
    var delayed_b = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_b.deinit();
    var delayed_c = raft_vopr.DelayingRequestExecutor.init(std.testing.allocator, 2 * std.time.ns_per_ms);
    defer delayed_c.deinit();

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-partition-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-partition-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-partition-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-partition-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-partition-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-merge-delay-partition-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4532, root_a, cat_a),
        makeHostVoprConfig(2, 4532, root_b, cat_b),
        makeHostVoprConfig(3, 4532, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDepsWithTransportExecutor(&factory_a, delayed_a.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_b, delayed_b.executor()),
        makeHostVoprDepsWithTransportExecutor(&factory_c, delayed_c.executor()),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4532, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(48)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 45321,
            .table_id = 4532,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 45322,
            .table_id = 4532,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .schema_json = split_test_schema,
        .table_id = 4532,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 64);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .min_shard_size_bytes = 30,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);

    try reportMergeCandidateStatuses(cluster.node(leader_index), 45321, 16, 10, 45322, 12, 12);
    try cluster.stepAll();

    const merge_summary = try requireLeasedReconcile(cluster.node(leader_index), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), merge_summary.merge_upserts);

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const transitions = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, transitions);
    try std.testing.expectEqual(@as(usize, 1), transitions.len);
    const transition_id = transitions[0].transition_id;

    try isolateMetadataNode(&cluster, query_index);
    const new_leader = (try waitForMetadataLeaderExcluding(&cluster, query_index, 96)) orelse return error.TestExpectedEqual;
    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, transition_id, new_leader, new_leader, 160));

    const retirement = try retireFinalizedMergeTransition(cluster.node(new_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(new_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(new_leader).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
}

test "metadata VOPR http cluster serves public traffic across automatic merge under delayed raft transport" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4530,
        .description = "automatic merge public delay docs",
        .delayed_transport = true,
        .projected_index_rounds = 64,
        .finalize_rounds = 128,
        .verify = .{
            .active_rounds = 64,
            .absent_rounds = 64,
            .route_rounds = 64,
            .leader_rounds = 128,
            .lookup_rounds = 160,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge after leader restart under delayed raft transport" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4534,
        .description = "automatic merge public delay restart docs",
        .delayed_transport = true,
        .projected_index_rounds = 96,
        .finalize_rounds = 160,
        .post_failure_leader_wait_rounds = 96,
        .failure_mode = .restart_metadata_leader,
        .verify = .{
            .active_rounds = 96,
            .absent_rounds = 96,
            .route_rounds = 96,
            .leader_rounds = 160,
            .lookup_rounds = 160,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge after donor leader restart under delayed raft transport" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4549,
        .description = "automatic merge public donor restart docs",
        .delayed_transport = true,
        .projected_index_rounds = 96,
        .finalize_rounds = 160,
        .post_failure_leader_wait_rounds = 96,
        .failure_mode = .restart_donor_group_leader,
        .verify = .{
            .active_rounds = 96,
            .absent_rounds = 96,
            .route_rounds = 96,
            .leader_rounds = 160,
            .lookup_rounds = 160,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge after leader partition under delayed raft transport" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4533,
        .description = "automatic merge public delay partition docs",
        .delayed_transport = true,
        .projected_index_rounds = 96,
        .finalize_rounds = 160,
        .post_failure_leader_wait_rounds = 96,
        .failure_mode = .partition_metadata_leader,
        .verify = .{
            .active_rounds = 96,
            .absent_rounds = 96,
            .route_rounds = 96,
            .leader_rounds = 160,
            .lookup_rounds = 160,
            .removed_absent_count = 2,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader partition" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4528,
        .description = "automatic merge public partition docs",
        .delayed_transport = false,
        .projected_index_rounds = 64,
        .finalize_rounds = 64,
        .post_failure_leader_wait_rounds = 64,
        .failure_mode = .partition_metadata_leader,
        .verify = .{
            .active_rounds = 48,
            .absent_rounds = 48,
            .route_rounds = 48,
            .leader_rounds = 96,
            .lookup_rounds = 160,
            .removed_absent_count = 2,
        },
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge without an injected fault" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4535,
        .description = "automatic merge public none",
        .failure_mode = .none,
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge after metadata leader restart" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4536,
        .description = "automatic merge public restart_metadata_leader",
        .failure_mode = .restart_metadata_leader,
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge after donor group leader restart" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4537,
        .description = "automatic merge public restart_donor_group_leader",
        .failure_mode = .restart_donor_group_leader,
    });
}

test "metadata VOPR http cluster serves public traffic across automatic merge after receiver group leader restart" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4538,
        .description = "automatic merge public restart_receiver_group_leader",
        .failure_mode = .restart_receiver_group_leader,
    });
}

test "metadata VOPR http cluster recovers automatic merge after a lost receipt and two leader transfers" {
    try runAutomaticMergePublicTrafficScenario(.{
        .table_id = 4539,
        .description = "automatic merge public replace_after_lost_reply",
        .failure_mode = .replace_after_lost_reply,
    });
}

test "metadata VOPR http cluster survives leader restart before forced automatic split reconcile" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-reallocate-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-reallocate-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-reallocate-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const roots = [_][]const u8{ root_a, root_b, root_c };
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-reallocate-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-reallocate-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-auto-reallocate-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4530, root_a, cat_a),
        makeHostVoprConfig(2, 4530, root_b, cat_b),
        makeHostVoprConfig(3, 4530, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4530, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, true);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4531,
        .table_id = 453,
        .start_key = "doc:a",
        .end_key = null,
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 453,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    var auto_loop = metadata_control_loop.MetadataControlLoop.initWithConfig(std.testing.allocator, .{
        .max_shard_size_bytes = 100,
        .disable_shard_alloc = true,
    });
    defer auto_loop.deinit();
    try bootstrapDesiredLoop(cluster.node(leader_index), &auto_loop);
    try seedDefaultSplitCandidateDocs(&cluster, cluster.node(leader_index), roots[0..], 4531, 64);

    try reportSplitCandidateStatus(cluster.node(leader_index), 4531, 384, 180, "doc:m");
    try cluster.stepAll();

    try cluster.node(leader_index).requestReallocation(1);
    const requested = (try cluster.node(leader_index).getProjectedReallocationRequest()) orelse return error.TestExpectedEqual;

    try cluster.restartNode(leader_index);
    const new_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;

    const request = (try cluster.node(new_leader).getProjectedReallocationRequest()) orelse return error.TestExpectedReallocationRequest;
    try std.testing.expectEqual(requested.request_id, request.request_id);
    // Pre-request size reports cannot acknowledge a forced scan. The durable
    // request must survive restart until every placed voter observes its ID.
    const awaiting_reports = try requireLeasedReconcile(cluster.node(new_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 0), awaiting_reports.split_admissions);
    try std.testing.expectEqual(request.request_id, (try cluster.node(new_leader).getProjectedReallocationRequest()).?.request_id);
    for (0..64) |_| {
        const all_observed = for (0..cluster.cluster.nodes.len) |index| {
            const observed = (try cluster.node(index).getProjectedReallocationRequest()) orelse break false;
            if (observed.request_id != request.request_id) break false;
        } else true;
        if (all_observed) break;
        try cluster.stepAll();
    } else return error.TestExpectedVotersToObserveReallocationRequest;
    var fresh_status = makeGroupStatus(4531, 384, 180, cluster.manual_clock.clock().nowRealtimeMs());
    fresh_status.observed_reallocation_request_id = request.request_id;
    try reportHealthyStoreStatuses(cluster.node(new_leader), &.{fresh_status});
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(new_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 1), summary.split_admissions);
    // Admission starts the split; it does not complete the forced scan. Keep
    // the request until the resulting topology has converged observations.
    try std.testing.expectEqual(request.request_id, (try cluster.node(new_leader).getProjectedReallocationRequest()).?.request_id);
    const repeated = try requireLeasedReconcile(cluster.node(new_leader), &auto_loop);
    try std.testing.expectEqual(@as(usize, 0), repeated.split_admissions);
    try std.testing.expectEqual(request.request_id, (try cluster.node(new_leader).getProjectedReallocationRequest()).?.request_id);
}

test "metadata VOPR http cluster publishes split topology after finalize" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-final-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-final-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-final-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-final-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-final-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-final-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4700, root_a, cat_a),
        makeHostVoprConfig(2, 4700, root_b, cat_b),
        makeHostVoprConfig(3, 4700, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4700, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4701,
        .table_id = 47,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 47,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);
    try reportSplitCandidateStatus(&cluster.node(leader_index), 4701, 12, 4096, "doc:m");

    _ = try workflow.requestSplit(&cluster.node(leader_index), .{
        .transition_id = 47001,
        .table_id = 47,
        .source_group_id = 4701,
        .destination_group_id = 4702,
        .split_key = "doc:m",
    });

    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, 47001, null, leader_index, 32));

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(query_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    const ranges = try cluster.node(query_index).listProjectedRanges(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);

    const splits = try cluster.node(query_index).listProjectedSplitTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedSplitTransitions(std.testing.allocator, splits);
    try std.testing.expectEqual(@as(usize, 0), splits.len);
}

test "metadata VOPR http cluster publishes merge topology after finalize (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-final-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-final-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-final-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-final-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-final-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-final-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4800, root_a, cat_a),
        makeHostVoprConfig(2, 4800, root_b, cat_b),
        makeHostVoprConfig(3, 4800, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4800, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 4801,
            .table_id = 48,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 4802,
            .table_id = 48,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 48,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 32);
    try reportMergeCandidateStatuses(&cluster.node(leader_index), 4801, 16, 4096, 4802, 12, 3072);

    _ = try workflow.requestMerge(&cluster.node(leader_index), .{
        .transition_id = 48001,
        .table_id = 48,
        .donor_group_id = 4802,
        .receiver_group_id = 4801,
        .allow_doc_identity_reassignment = true,
    });

    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, 48001, null, leader_index, 32));

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(query_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    const ranges = try cluster.node(query_index).listProjectedRanges(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);

    const merges = try cluster.node(query_index).listProjectedMergeTransitions(std.testing.allocator);
    defer cluster.node(query_index).freeProjectedMergeTransitions(std.testing.allocator, merges);
    try std.testing.expectEqual(@as(usize, 0), merges.len);
}

test "metadata VOPR http cluster provisions split destination replicas across nodes" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-multi-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-multi-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-multi-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-multi-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-multi-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-split-multi-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4810, root_a, cat_a),
        makeHostVoprConfig(2, 4810, root_b, cat_b),
        makeHostVoprConfig(3, 4810, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4810, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4811,
        .table_id = 481,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    const create_summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 481,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 40);
    try std.testing.expectEqual(@as(usize, 3), create_summary.placement_upserts);
    try reportSplitCandidateStatus(&cluster.node(leader_index), 4811, 12, 4096, "doc:m");

    _ = try workflow.requestSplit(&cluster.node(leader_index), .{
        .transition_id = 48101,
        .table_id = 481,
        .source_group_id = 4811,
        .destination_group_id = 4812,
        .split_key = "doc:m",
    });

    try std.testing.expect(try waitForSplitTransitionFinalized(&cluster, 48101, null, leader_index, 40));

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedSplitTransition(cluster.node(query_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 2), retirement.removal.range_upserts);

    try std.testing.expect(try cluster.waitForGroupStatus(4811, .active, 40));
    try std.testing.expect(try cluster.waitForGroupStatus(4812, .active, 40));
}

test "metadata VOPR http cluster retires merge donor replicas across nodes (relational control)" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-multi-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-multi-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-multi-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-multi-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-multi-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/meta-sim-merge-multi-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4820, root_a, cat_a),
        makeHostVoprConfig(2, 4820, root_b, cat_b),
        makeHostVoprConfig(3, 4820, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4820, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();
    try cluster.publishClusterNodes(leader_index);
    try cluster.publishClusterStores(leader_index);

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 4821,
            .table_id = 482,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 4822,
            .table_id = 482,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    const create_summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 482,
        .name = "docs",
        .schema_json = split_test_schema,
        .desired_replica_count = 3,
        .min_ranges = 2,
    }, initial_ranges[0..], 40);
    try std.testing.expectEqual(@as(usize, 2), create_summary.range_upserts);
    try std.testing.expectEqual(@as(usize, 6), create_summary.placement_upserts);
    try reportMergeCandidateStatuses(&cluster.node(leader_index), 4821, 16, 4096, 4822, 12, 3072);

    _ = try workflow.requestMerge(&cluster.node(leader_index), .{
        .transition_id = 48201,
        .table_id = 482,
        .donor_group_id = 4822,
        .receiver_group_id = 4821,
        .allow_doc_identity_reassignment = true,
    });

    try std.testing.expect(try waitForMergeTransitionFinalized(&cluster, 48201, null, leader_index, 40));

    const query_index = currentMetadataLeaderIndex(&cluster) orelse leader_index;
    const retirement = try retireFinalizedMergeTransition(cluster.node(query_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_upserts);
    try std.testing.expectEqual(@as(usize, 1), retirement.removal.range_removals);

    try std.testing.expect(try cluster.waitForGroupStatus(4821, .active, 40));
    try std.testing.expect(try cluster.waitForGroupStatus(4822, .absent, 40));
}

// Real storage owners for document tests. Metadata hosts no shadow replicas.
// Keep the fixture and every in-flight request alive through scheduler drain.
const PublicDocumentScenario = struct {
    const Fixture = @import("../vopr/production_cluster.zig").Fixture;
    const Scenario = *const fn (*PublicDocumentScenario) anyerror!void;

    fixture: *Fixture,
    non_host: ?*NonHost = null,

    // The non-host connects after all three voters are placed. It owns a
    // separate enrolled store, API listener and Raft transport. Start with
    // a follower and keep all voters available for authoritative requests.
    const NonHost = struct {
        const Lane = @import("../storage/vopr_durable_job_lane.zig").Lane;
        const Backend = @import("antfly_local_sources").storage_background_runtime.BackendRuntimeHandle;
        const Capacity = @import("../vopr/production_cluster.zig").ModeledCapacitySource;

        runtime: ?Backend = null,
        jobs: ?Lane = null,
        root_buffer: [128]u8 = undefined,
        catalog_buffer: [128]u8 = undefined,
        capacity: Capacity = undefined,
        server: ?data_mod.runtime.DataServer = null,
        transport: ?raft_transport.HttpxRuntime = null,
        api_url: ?[]u8 = null,
        follower: usize = 0,

        fn start(self: *NonHost, fixture: *Fixture) !void {
            const alloc = fixture.alloc;
            const io = fixture.sim.io();
            const quorum = &fixture.metadata.?.cluster;
            const current = (try waitForMetadataReadAuthority(quorum, 48)).node_index;
            self.follower = (current + 1) % VoprPublicClusterFixture.node_count;
            var metadata_urls: [VoprPublicClusterFixture.node_count][]const u8 = undefined;
            for (&metadata_urls, 0..) |*url, i| url.* = fixture.metadata_base_uris[(self.follower + i) % metadata_urls.len];
            const executors: [VoprPublicClusterFixture.node_count]http_common.RequestExecutor = @splat(fixture.executor.executor());
            self.runtime = try Backend.init(alloc, .{
                .backend = .manual,
                .borrowed_io = .{ .general = io },
                .filesystem_io = io,
            });
            self.jobs = Lane.init(alloc, io);
            self.runtime.?.ptr().durable_jobs = self.jobs.?.lane();
            self.capacity = .{
                .sim = fixture.sim,
                .root = try std.fmt.bufPrint(&self.root_buffer, ".zig-cache/tmp/{s}/production-data-4", .{fixture.metadata.?.tmp.sub_path}),
                .catalog = try std.fmt.bufPrint(&self.catalog_buffer, ".zig-cache/tmp/{s}/production-data-4.catalog", .{fixture.metadata.?.tmp.sub_path}),
                .capacity_bytes = 2 * 1024 * 1024 * 1024,
                .domain_id = @as(u128, vopr.id.stable("full-cluster", "public-nonhost")),
            };
            self.server = try data_mod.runtime.DataServer.initFromMetadataApiUrls(alloc, .{
                .replica_root_dir = self.capacity.root,
                .replica_catalog_path = self.capacity.catalog,
                .data_raft_state_backend = .file_image,
                .store_registration = .{
                    .node_id = 4,
                    .store_id = 4,
                    .api_url = "",
                    .raft_url = "",
                    .failure_domain = "rack-d",
                },
                .process_memory_limit_bytes = 512 * 1024 * 1024,
                .capacity_source = self.capacity.source(),
                .backend_runtime = self.runtime.?.ptr(),
                .h1_disconnect_probe = fixture.http_disconnect_probe.iface(),
                .api_server_cfg = .{
                    .internal_service_secret = vopr_internal_service_secret,
                    .internal_service_issuer = "metadata-vopr",
                    .setting_authority_secret = Fixture.settings_key,
                    .setting_authority_issuer = Fixture.settings_issuer,
                },
                .metadata_request_executors = &executors,
                .data_raft_request_executor = fixture.raft_executor.executor(),
                .data_raft_listener_external = true,
                .data_raft_async_send_worker_count = 1,
            }, &metadata_urls);
            const server = &self.server.?;
            const raft = server.data_raft orelse return error.MissingDataRaft;
            self.transport = try raft_transport.HttpxRuntime.start(alloc, io, raft.host.http_host.server.executor());
            server.store_registration.?.raft_url = self.transport.?.base_uri;
            try server.startPublicHttp();
            self.api_url = try server.baseUri(alloc);
            try fixture.enrollDataServer(server, self.capacity.root);
            try server.refreshRemoteMetadataSnapshot();
            try server.runControlRoundOnly();
            const leader_index = (try waitForMetadataReadAuthority(quorum, 48)).node_index;
            try std.testing.expect(leader_index != self.follower);
            const leader_node = quorum.node(leader_index);
            var snapshot = try leader_node.adminSnapshot();
            defer leader_node.freeAdminSnapshot(&snapshot);
            for (snapshot.stores) |store| {
                if (store.store_id != 4 or store.node_id != 4) continue;
                try std.testing.expect(store.reporter_incarnation != 0);
                try std.testing.expect(store.replica_root_incarnation != 0);
                try std.testing.expect(!std.mem.allEqual(u8, &store.replica_root_public_key, 0));
                try std.testing.expectEqualStrings(self.api_url.?, store.api_url);
                try std.testing.expectEqualStrings(self.transport.?.base_uri, store.raft_url);
                return;
            }
            return error.StoreRegistrationNotVisible;
        }

        fn expectAbsent(self: *NonHost, group: u64) !void {
            const raft = self.server.?.data_raft orelse return error.MissingDataRaft;
            try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, raft.host.http_host.host.status(group));
            try std.testing.expect(raft.host.http_host.host.raftStatus(group) == null);
        }

        fn stop(self: *NonHost) void {
            if (self.server) |*server| {
                server.beginTeardown();
                if (server.data_raft) |raft| raft.beginTransportShutdown();
            }
            if (self.transport) |*transport| transport.requestStop();
        }

        fn deinit(self: *NonHost, alloc: std.mem.Allocator) void {
            if (self.server) |*server| server.quiesceBackgroundWork();
            if (self.transport) |*transport| transport.deinit();
            if (self.server) |*server| server.deinit();
            if (self.api_url) |url| alloc.free(url);
            if (self.jobs) |*jobs| jobs.deinit();
            if (self.runtime) |*runtime| runtime.deinit();
            alloc.destroy(self);
        }
    };

    fn addNonHost(self: *PublicDocumentScenario) !*NonHost {
        const non_host = try self.fixture.alloc.create(NonHost);
        non_host.* = .{};
        self.non_host = non_host;
        try non_host.start(self.fixture);
        return non_host;
    }

    fn run(scenario: Scenario, seed: u64) !void {
        var allocator = LeanVoprAllocator.init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
        // The scenario allocator is separate from std.testing.allocator.
        // Preserve the original failure, and also fail successful runs
        // when RPC buffers or statement readers outlive fixture teardown.
        const result = runWithAllocator(scenario, seed, allocator.allocator());
        const leaks = allocator.deinit();
        try result;
        try std.testing.expectEqual(@as(usize, 0), leaks);
    }

    fn runWithAllocator(scenario: Scenario, seed: u64, alloc: std.mem.Allocator) !void {
        var sim = try vopr.vopr_io.VoprIo.init(.{
            .seed = seed,
            .tasks = .{ .stack_size = 32 * 1024 * 1024 },
            .network = .{ .max_sockets = 96, .stream_capacity = 256 * 1024 },
            .files = .{ .capacity_bytes = 64 * 1024 * 1024 },
            .instrumentation = .{ .enabled = false, .map_digest = seed },
        });
        defer sim.deinit();
        {
            const fixture = try Fixture.create(alloc, &sim);
            defer fixture.deinit();
            var test_case = PublicDocumentScenario{ .fixture = fixture };
            defer if (test_case.non_host) |server| server.deinit(alloc);
            var task = try sim.io().concurrent(execute, .{ &test_case, scenario });
            defer {
                if (test_case.non_host) |server| server.stop();
                if (!fixture.cleanup_sound) fixture.beginTeardown();
                _ = sim.cancelAndDrainTasksForTeardown(alloc, 100_000) catch |err|
                    std.debug.panic("public scenario teardown failed with {s}", .{@errorName(err)});
                if (task.any_future != null) task.cancel(sim.io()) catch {};
            }
            var choices = vopr.choice.PrefixedCooperativeSeeded.init(&.{}, seed);
            var enabled: vopr.transition.List = .{};
            defer enabled.deinit(alloc);
            var events: vopr.event.Sink = .{};
            defer events.deinit(alloc);
            const scheduler = sim.scheduler();
            for (0..1_000_000) |step| {
                const snapshot = sim.futureTaskSnapshot(task.any_future orelse break) orelse return error.PublicScenarioTaskMissing;
                if (snapshot.status == .finished) break;
                enabled.items.clearRetainingCapacity();
                events.deinit(alloc);
                try scheduler.enumerateReady(&enabled, alloc);
                try enabled.canonicalize();
                if (enabled.items.items.len == 0) return error.PublicScenarioDeadlock;
                const selected = try choices.source().choose(.{
                    .site_id = vopr.id.stable("choice", "metadata.public-document.scheduler"),
                    .site_name = "metadata.public-document.scheduler",
                    .occurrence = step,
                    .enabled = enabled.items.items,
                });
                try scheduler.executeReady(selected, &events, alloc);
            } else return error.PublicScenarioTransitionBudgetExceeded;
            try task.await(sim.io());
        }
        if (sim.firstCapabilityViolation()) |failure|
            std.debug.print("public document VOPR seed={d} first capability violation={s} sequence={d}\n", .{ seed, @tagName(failure.operation), failure.sequence });
        try sim.ensureNoCapabilityViolation();
        try std.testing.expect(sim.scheduler().quiescent());
    }

    fn execute(self: *PublicDocumentScenario, scenario: Scenario) anyerror!void {
        try self.fixture.startPublicScenario();
        for (&self.fixture.data_servers) |*server| {
            const http = if (server.http_server) |*value| value else return error.PublicScenarioServerMissing;
            if (http.cfg.statement_install == null or http.cfg.statement_participant == null)
                return error.PublicScenarioStatementTransportMissing;
        }
        try scenario(self);
        if (self.fixture.driver_failure) |err| return err;

        // Finish normally while the scheduler can still service waits. The
        // harness keeps its bounded cancellation path for failed histories.
        if (self.non_host) |gateway| {
            gateway.stop();
            gateway.deinit(self.fixture.alloc);
            self.non_host = null;
        }
        try self.fixture.finishPublicScenario();
    }

    fn cluster(self: *PublicDocumentScenario) *MetadataHttpClusterVopr {
        return &self.fixture.metadata.?.cluster;
    }

    fn leader(self: *PublicDocumentScenario) !MetadataHttpNodeVopr {
        const quorum = self.cluster();
        return quorum.node(quorum.currentMetadataLeaderIndex() orelse return error.MetadataLeaderUnavailable);
    }

    fn publicClient(self: *PublicDocumentScenario) api_http_client.ApiHttpClient {
        var client = api_http_client.ApiHttpClient.init(std.heap.page_allocator, self.fixture.public_executor.executor());
        _ = client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
        return client;
    }

    const CreatedRange = struct { table_id: u64, group_id: u64, physical_name: []u8 };

    fn submitPublicCreate(self: *PublicDocumentScenario, description: []const u8) anyerror!void {
        const alloc = std.heap.page_allocator;
        var client = self.publicClient();
        const body = try test_contract_helpers.encodeCreateTableRequest(alloc, description);
        defer alloc.free(body);
        var created = try client.createTable(self.fixture.data_api_uris[0], "docs", body);
        defer created.deinit(alloc);
        // A committed CREATE can precede activation. Observe it below without
        // resubmitting the mutation or accepting other committed outcomes.
        switch (created.outcome) {
            .applied => {},
            .committed_visibility_pending => return,
            else => return error.UnexpectedPublicCreateOutcome,
        }
        var table = try std.json.parseFromSlice(struct { name: []const u8 }, alloc, created.body, .{ .ignore_unknown_fields = true });
        defer table.deinit();
        try std.testing.expectEqualStrings("docs", table.value.name);
    }

    // Public CREATE waits for the timeline. Drive placement and activation
    // while the request is outstanding, as the production controllers do.
    fn createPublicRange(self: *PublicDocumentScenario, description: []const u8) !CreatedRange {
        const io = self.fixture.sim.io();
        var task = try io.concurrent(submitPublicCreate, .{ self, description });
        defer if (task.any_future != null) task.cancel(io) catch {};
        var range = FirstProjectedRangeProgressContext{
            .fallback_index = (try self.leader()).index,
            .expected_range_count = 1,
            .expected_active_count = 0,
        };
        for (0..128) |_| {
            if (try firstProjectedRangeProgressPredicate(self.cluster(), &range)) break;
            if (task.any_future) |future| {
                const state = self.fixture.sim.futureTaskSnapshot(future) orelse return error.PublicScenarioTaskMissing;
                if (state.status != .finished) {
                    try io.sleep(.fromMilliseconds(100), .awake);
                    continue;
                }
            }
            try task.await(io);
            return error.PublicCreateMissingProjection;
        } else return error.PublicCreateProjectionTimeout;
        try std.testing.expect(range.table_id != 0 and range.group_id != 0);
        const node = try self.leader();
        const alloc = self.fixture.alloc;
        const tables = try node.listProjectedTables(alloc);
        defer node.freeProjectedTables(alloc, tables);
        try std.testing.expectEqual(@as(usize, 1), tables.len);
        try std.testing.expectEqual(range.table_id, tables[0].table_id);
        const physical = tables[0].name;
        try std.testing.expect(std.mem.startsWith(u8, physical, "table:"));

        var workflow = metadata_table_workflow.TableWorkflow.init(alloc);
        defer workflow.deinit();
        try workflow.bootstrapDesiredFromCommitted(&node);
        _ = try node.reconcileOnceEnsuringLease(workflow.controlLoop());
        _ = try self.awaitActivation(physical, range.table_id, range.group_id, 3);
        try task.await(io);
        try self.maintainAll();

        var client = self.publicClient();
        var observed = try client.fetchTable(self.fixture.data_api_uris[0], "docs");
        defer observed.deinit(std.heap.page_allocator);
        const Status = struct { name: []const u8, table_id: []const u8, statement_ready: bool };
        var table = try std.json.parseFromSlice(Status, alloc, observed.body, .{ .ignore_unknown_fields = true });
        defer table.deinit();
        try std.testing.expectEqualStrings("docs", table.value.name);
        try std.testing.expectEqual(range.table_id, try std.fmt.parseInt(u64, table.value.table_id, 10));
        try std.testing.expect(table.value.statement_ready);
        return .{ .table_id = range.table_id, .group_id = range.group_id, .physical_name = try alloc.dupe(u8, physical) };
    }

    fn createRange(self: *PublicDocumentScenario, workflow: *metadata_table_workflow.TableWorkflow, id: u64, group: u64, description: []const u8, replicas: u16) !usize {
        const node = try self.leader();
        const summary = try workflow.createTable(&node, .{
            .table_id = id,
            .name = "docs",
            .description = description,
            .schema_json = api_tables.default_schema_json,
            .indexes_json = api_tables.default_indexes_json,
            .desired_replica_count = replicas,
            .min_ranges = 1,
            .requires_statement_timeline = true,
        }, .{ .group_id = group, .table_id = id, .start_key = "", .end_key = null });
        try std.testing.expectEqual(@as(usize, replicas), summary.placement_upserts);
        return self.awaitActivation("docs", id, group, replicas);
    }

    fn awaitActivation(self: *PublicDocumentScenario, name: []const u8, id: u64, group: u64, replicas: usize) !usize {
        // The first activation needs a live voter. Run placement and data
        // Raft before polling the same recovery driver used by the workload.
        for (0..128) |_| {
            try self.refreshCatalogs();
            try self.fixture.runDataControlRound();
            if (self.groupLeader(group, replicas) != null) break;
            if (self.fixture.driver_failure) |err| return err;
            try self.fixture.sim.io().sleep(.fromMilliseconds(100), .awake);
        } else return error.PublicScenarioPlacementTimeout;
        for (0..128) |_| {
            try self.fixture.runOneControlRound();
            const current = try self.leader();
            var snapshot = try current.adminSnapshot();
            defer current.freeAdminSnapshot(&snapshot);
            const table = api_tables.findTableByName(&snapshot, name) orelse return error.TableNotFound;
            try std.testing.expectEqual(id, table.table_id);
            try std.testing.expect(table.requires_statement_timeline);
            if (table.statement_timeline == null) continue;
            try self.refreshCatalogs();
            return self.groupLeader(group, replicas) orelse error.PublicScenarioLeaderUnavailable;
        }
        return error.PublicScenarioActivationTimeout;
    }

    fn refreshCatalogs(self: *PublicDocumentScenario) !void {
        for (&self.fixture.data_servers) |*server| try server.refreshRemoteMetadataSnapshot();
    }

    fn groupLeader(self: *PublicDocumentScenario, group: u64, replicas: usize) ?usize {
        var result: ?usize = null;
        var active: usize = 0;
        for (&self.fixture.data_servers, 0..) |*server, i| {
            const raft = server.data_raft orelse return null;
            const host = raft.host.http_host.host;
            if (host.status(group) == .absent) continue;
            const status = host.raftStatus(group) orelse return null;
            if (host.status(group) != .active or status.conf_state.voters.len != replicas or
                status.conf_state.voters_outgoing.len != 0 or
                std.mem.indexOfScalar(u64, status.conf_state.voters, status.id) == null) return null;
            active += 1;
            if (status.soft.role == .leader) {
                if (result != null) return null;
                result = i;
            }
        }
        return if (active == replicas) result else null;
    }

    fn waitGroupLeader(self: *PublicDocumentScenario, group: u64, replicas: usize) !usize {
        return self.waitGroupLeaderWithin(group, replicas, 96);
    }

    fn waitGroupLeaderWithin(self: *PublicDocumentScenario, group: u64, replicas: usize, rounds: usize) !usize {
        for (0..rounds) |_| {
            if (self.groupLeader(group, replicas)) |index| return index;
            try self.fixture.runOneControlRound();
        }
        return error.PublicScenarioLeaderUnavailable;
    }

    // Manual scenarios schedule data control explicitly. A metadata
    // election tick alone cannot resolve participants or advance idle
    // frontiers after a cross-range batch.
    fn publishAfterBatch(self: *PublicDocumentScenario) !void {
        try self.fixture.runOneControlRound();
        try self.maintainAll();
    }

    fn maintainAll(self: *PublicDocumentScenario) !void {
        try self.refreshCatalogs();
        for (0..VoprPublicClusterFixture.node_count) |index| try self.fixture.runManagedIndexMaintenance(index);
        if (self.non_host) |gateway| try gateway.server.?.refreshRemoteMetadataSnapshot();
    }

    fn expectNonHost(self: *PublicDocumentScenario, i: usize, group: u64) !void {
        const raft = self.fixture.data_servers[i].data_raft orelse return error.MissingDataRaft;
        try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, raft.host.http_host.host.status(group));
        try std.testing.expect(raft.host.http_host.host.raftStatus(group) == null);
    }

    // The adapter performs the same authenticated median RPC as deployment
    // scaling. Never look for a shadow database below a metadata replica.
    fn admitAtMedian(self: *PublicDocumentScenario, group: u64, metadata_leader: usize) !u64 {
        const quorum = self.cluster();
        const fixture = self.fixture;
        const metadata = fixture.metadata.?;
        var adapter = @import("../raft/hosted_shard_ops.zig").HostedShardDbAdapter.init(
            fixture.alloc,
            try metadata.externalCatalogSource(metadata_leader),
            fixture.transition_routers[metadata_leader].router(),
            fixture.executor.executor(),
            null,
        );
        _ = adapter.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
        quorum.external_shard_db_adapter = adapter.adapter();
        defer quorum.external_shard_db_adapter = null;
        // Metadata transfer alone does not refresh a data leader report.
        // The authenticated median RPC selects an eligible remote replica
        // from these reports, just like the reconcile pass below.
        for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
        try quorum.stepAll();
        if (!try waitForMedianKeyEquals(quorum, quorum.node(metadata_leader), group, "doc:m", 64))
            return error.MedianReplicaNotReady;

        var loop = metadata_control_loop.MetadataControlLoop.initWithConfig(fixture.alloc, .{
            .max_shard_size_bytes = 100,
        });
        defer loop.deinit();
        loop.setClock(fixture.backend_runtimes[0].ptr().clock());
        loop.reconciler.config.monotonic_clock = fixture.backend_runtimes[0].ptr().monotonicClock();
        try loop.stateRef().syncProjected(quorum.node(metadata_leader));
        try loop.stateRef().seedDesiredFromProjected();
        // A real report includes physical roots, the current leader and its
        // voter fingerprint. Do not synthesize sizes or a split key.
        for (0..32) |_| {
            for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
            try quorum.stepAll();
            const summary = try requireLeasedReconcile(quorum.node(metadata_leader), &loop);
            if (summary.split_admissions != 0) {
                try std.testing.expectEqual(@as(usize, 1), summary.split_admissions);
                const current = try self.leader();
                const records = try current.listProjectedSplitTransitions(fixture.alloc);
                defer current.freeProjectedSplitTransitions(fixture.alloc, records);
                try std.testing.expectEqual(@as(usize, 1), records.len);
                try std.testing.expectEqual(group, records[0].source_group_id);
                try std.testing.expectEqualStrings("doc:m", records[0].split_key.?);
                return records[0].transition_id;
            }
            try fixture.runOneControlRound();
        }
        return error.PublicScenarioAutomaticSplitAdmissionTimeout;
    }

    // A public fixture has a live metadata tick driver. Hold its turn while
    // delivering the leadership handoff, including the new term's Ready work.
    // Calling runUntil here would race the driver and can tick through the
    // transfer timeout before the target is scheduled. Use the actual Raft
    // voter id (which need not equal the HTTP host's node id).
    fn startMetadataTransferLocked(self: *PublicDocumentScenario, prior: usize, next: usize) !u64 {
        const quorum = self.cluster();
        const group = quorum.metadata_group_id;
        const source = quorum.node(prior).sim().raftStatus(group) orelse return error.MetadataLeaderUnavailable;
        const target = quorum.node(next).sim().raftStatus(group) orelse return error.MetadataTransferTargetMissing;
        if (quorum.currentMetadataLeaderIndex() != prior) return error.NotLeader;
        try quorum.node(prior).sim().transferLeader(group, target.id);
        return source.hard.current_term;
    }

    fn stepMetadataTransferLocked(self: *PublicDocumentScenario, next: usize, term: u64) !?u64 {
        const quorum = self.cluster();
        const driver = &quorum.linearizable_read_drivers[next];
        {
            driver.ensure_mutex.lockUncancelable(driver.io());
            defer driver.ensure_mutex.unlock(driver.io());
            quorum.scheduler_gate.lock();
            defer quorum.scheduler_gate.unlock();
            try quorum.stepReadIndexLocked();
        }
        if (quorum.currentMetadataLeaderIndex() != next) return null;
        const current = quorum.node(next).sim().raftStatus(quorum.metadata_group_id) orelse return null;
        if (current.hard.current_term <= term) return error.MetadataTransferTermDidNotAdvance;
        return current.hard.current_term;
    }

    fn liveMedian(self: *PublicDocumentScenario, table: u64, group: u64, transfer: bool) !void {
        var workflow = metadata_table_workflow.TableWorkflow.init(self.fixture.alloc);
        defer workflow.deinit();
        const source = try self.createRange(&workflow, table, group, "live median docs", 3);
        const quorum = self.cluster();
        var metadata_leader = (try self.leader()).index;
        if (transfer) {
            const target = (metadata_leader + 1) % VoprPublicClusterFixture.node_count;
            {
                const fixture = self.fixture;
                try fixture.metadata_driver_turn.lock(fixture.sim.io());
                defer fixture.metadata_driver_turn.unlock(fixture.sim.io());
                const term = try self.startMetadataTransferLocked(metadata_leader, target);
                for (0..96) |_| {
                    if (try self.stepMetadataTransferLocked(target, term) != null) break;
                } else return error.MedianLeaderTransferTimeout;
            }
            metadata_leader = (try waitForMetadataReadAuthority(quorum, 96)).node_index;
            try std.testing.expectEqual(target, metadata_leader);
            if (quorum.node(metadata_leader).status(group) == .active) return error.MedianPlannedByLocalHost;
        }

        var client = self.publicClient();
        const client_base = self.fixture.data_api_uris[source];
        try self.maintainAll();
        var batch = try client.fetchBatch(client_base, "docs",
            \\{"inserts":{"doc:a":{"title":"alpha","body":"left"},"doc:m":{"title":"mid","body":"middle"},"doc:z":{"title":"zeta","body":"right"}},"sync_level":"full_index"}
        );
        defer batch.deinit(std.heap.page_allocator);
        if (std.mem.indexOf(u8, batch.body, "\"inserted\":3") == null) return error.MedianBatchIncomplete;
        var lookup = try client.fetchLookup(client_base, "docs", "doc:m", null);
        defer lookup.deinit(std.heap.page_allocator);
        if (std.mem.indexOf(u8, lookup.body, "\"mid\"") == null) return error.MedianLookupMissing;
        _ = try self.admitAtMedian(group, metadata_leader);
    }

    // Copy the activated capability by value before the split. No catalog
    // borrow, owner lease or client survives a possible server replacement.
    fn captureSplitFence(self: *PublicDocumentScenario, catalog: api_table_catalog.CatalogSource, name: []const u8, table: u64, group: u64) !metadata_api.CatalogRouteFence {
        const alloc = self.fixture.alloc;
        var original = (try api_table_catalog.authoritativeTableRoutingSnapshot(alloc, catalog, name, null)) orelse return error.TableNotFound;
        defer original.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 1), original.ranges.len);
        try std.testing.expect(original.coversKeyspace());
        const route = original.resolveRouteForKey("doc:z") orelse return error.MissingSplitRoute;
        const before = original.fenceForRoute(route);
        try before.validate();
        try std.testing.expectEqual(table, before.table_id);
        try std.testing.expectEqual(group, before.route.group_id);
        try std.testing.expect(before.requires_statement_timeline and before.statement_timeline != null);
        try original.validateGroupFence(before, .{});
        return before;
    }

    fn verifySplitOwners(
        self: *PublicDocumentScenario,
        catalog: api_table_catalog.CatalogSource,
        name: []const u8,
        before: metadata_api.CatalogRouteFence,
        groups: SplitResolvedGroups,
        rounds: usize,
    ) !void {
        const fixture = self.fixture;
        const alloc = fixture.alloc;
        var published = (try api_table_catalog.authoritativeTableRoutingSnapshot(alloc, catalog, name, null)) orelse return error.TableNotFound;
        defer published.deinit(alloc);
        const point = published.authoritativePoint(catalog) orelse return error.MissingSplitDescriptor;
        try std.testing.expectEqual(@as(usize, 2), published.ranges.len);
        try std.testing.expect(published.coversKeyspace());
        try std.testing.expectEqual(before.table_id, published.table_id);
        try std.testing.expectEqual(before.metadata_group_id, point.metadata_group_id);
        try std.testing.expectEqualDeep(before.metadata_incarnation, point.metadata_incarnation);
        try std.testing.expect(point.catalog_revision > before.catalog_revision);
        try std.testing.expect(published.requires_statement_timeline);
        try std.testing.expectEqualDeep(before.statement_timeline, published.statement_timeline);
        try std.testing.expectError(error.TopologyChanged, published.validateGroupFence(before, .{}));

        // Use one independent authoritative point for both current leaders.
        // Observe only: a cold open or descriptor refresh could repair the
        // very owner left stale by the handoff and mask a bad publication.
        for ([_][]const u8{ "doc:a", "doc:z" }, [_]u64{ groups.left_group, groups.right_group }) |key, group| {
            const route = published.resolveRouteForKey(key) orelse return error.MissingSplitRoute;
            try std.testing.expectEqual(group, route.group_id);
            const fence = published.fenceForRoute(route);
            try fence.validate();
            try published.validateGroupFence(fence, .{});
            const ns = route.identity_namespace;
            const lineage = fence.statement_timeline.?.lineage;
            for (0..rounds) |_| {
                const index = self.groupLeader(group, 3) orelse return error.PublicScenarioLeaderUnavailable;
                const owner = fixture.data_servers[index].kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
                var descriptor = try owner.loadDescriptorFromRoutingSnapshot(alloc, group, name, point.*);
                defer descriptor.deinit(alloc);
                // This probe never queues for an open or a writer. The
                // scenario's bounded progress rounds govern contention.
                const observed = owner.observeResidentStatement(group, name, descriptor, lineage, null, .decision, std.math.maxInt(u64)) catch |err| switch (err) {
                    error.StatementOwnerNotResident, error.RaftApplyWriterUnavailable, error.StorageBusy, error.StorageReadTemporarilyUnavailable => {
                        try fixture.sim.io().sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                try std.testing.expect(observed.progress.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }));
                try std.testing.expectEqualDeep(lineage, observed.progress.progress.owner.lineage);
                try std.testing.expect(observed.progress.progress.seal == null);
                break;
            } else return error.SplitOwnerDescriptorUnavailable;
        }
    }

    fn automaticSplit(self: *PublicDocumentScenario, cfg: AutomaticSplitPublicTrafficScenario) !void {
        const fixture = self.fixture;
        const quorum = self.cluster();
        const group = cfg.table_id * 10 + 1;
        var workflow = metadata_table_workflow.TableWorkflow.init(fixture.alloc);
        defer workflow.deinit();
        const source = try self.createRange(&workflow, cfg.table_id, group, cfg.description, 3);
        try self.maintainAll();
        try std.testing.expect(try waitForNodeProjectedTableFieldContains(quorum, source, "docs", .indexes_json, "\"full_text_index_v0\"", true, cfg.projected_index_rounds));
        var seed_client = self.publicClient();
        const previous_delays = quorum.virtual_network.delayed_count;
        if (cfg.delayed_transport) quorum.virtual_network.delayNextTicks(2);
        var seed = try seed_client.fetchBatch(fixture.data_api_uris[source], "docs", split_seed_batch_body);
        defer seed.deinit(std.heap.page_allocator);
        try std.testing.expectEqual(@as(u16, 201), seed.status);
        if (cfg.delayed_transport) try std.testing.expect(quorum.virtual_network.delayed_count > previous_delays);
        try std.testing.expect(std.mem.indexOf(u8, seed.body, "\"inserted\":3") != null);
        if (cfg.ensure_source_group_text_index_before_transition) try self.maintainAll();
        const before = try self.captureSplitFence(fixture.data_servers[source].read_source.catalog, "docs", cfg.table_id, group);
        var ingress = source;
        const transition = try self.admitAtMedian(group, (try self.leader()).index);
        const owner = (try self.leader()).index;
        const phase = try fixture.metadata.?.externalDataSplitPhase(transition) orelse return error.PublicScenarioSplitMissing;
        switch (phase) {
            .prepare, .bootstrap_peer, .replay_deltas, .cutover_ready => {},
            else => return error.PublicScenarioSplitClosedBeforeFault,
        }
        switch (cfg.failure_mode) {
            .none => {},
            .restart_metadata_leader => {
                try fixture.restartHostedMetadataNode(owner);
                _ = (try quorum.waitForMetadataLeader(cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
            .restart_source_group_leader => {
                const live_source = self.groupLeader(group, 3) orelse return error.PublicScenarioLeaderUnavailable;
                try fixture.restartPublicScenarioDataServer(live_source);
                ingress = live_source;
                _ = (try quorum.waitForMetadataLeader(cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
            .partition_metadata_leader => {
                try isolateMetadataNode(quorum, owner);
                _ = (try waitForMetadataLeaderExcluding(quorum, owner, cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
            .partition_then_restart_source_with_storage_crash => return error.ModeledStorageRequired,
        }
        if (cfg.failure_mode != .none) {
            const proof = try waitForMetadataReadAuthority(quorum, cfg.post_failure_leader_wait_rounds);
            if (cfg.failure_mode == .partition_metadata_leader) try std.testing.expect(proof.node_index != owner);
        }
        try self.finishSplitWithin(cfg.table_id, transition, cfg.finalize_rounds);
        if (cfg.failure_mode == .partition_metadata_leader) try self.verifyIsolatedCatalog(owner, 1, 2);
        var stage: enum { lookup_route, membership, publication, report, lookup, write, maintenance, query, count, owners } = .lookup_route;
        errdefer std.log.warn("post-split verification stage={s}", .{@tagName(stage)});

        // The statement decision publishes both ranges atomically, before
        // marker retirement. Verify the two committed records and all data
        // through ordinary reads without repairing either group by hand.
        const current = try self.leader();
        const ranges = try current.listProjectedRanges(fixture.alloc);
        defer current.freeProjectedRanges(fixture.alloc, ranges);
        try std.testing.expectEqual(@as(usize, 2), ranges.len);
        const verify = cfg.verify;
        const groups = try waitForSplitResolvedGroups(quorum, fixture.data_servers[ingress].read_source.catalog, "docs", verify.route_rounds);
        try std.testing.expectEqual(group, groups.left_group);
        try std.testing.expect(groups.right_group != group);
        errdefer {
            self.traceSplitGroup(groups.left_group);
            self.traceSplitGroup(groups.right_group);
        }
        stage = .membership;
        for ([_]u64{ groups.left_group, groups.right_group }, [_]usize{ verify.left_active_count, verify.right_active_count }) |id, required| {
            _ = try self.waitGroupLeaderWithin(id, 3, verify.leader_rounds);
            var active: usize = 0;
            for (&fixture.data_servers) |*server| {
                const raft = server.data_raft orelse return error.MissingDataRaft;
                if (raft.host.http_host.host.status(id) == .active) active += 1;
            }
            try std.testing.expect(active >= required);
        }
        stage = .publication;
        try self.maintainAll();
        stage = .report;
        for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
        stage = .lookup;
        // A replacement server owns new endpoint storage. Acquire the URI
        // after the fault, never retain its predecessor across the restart.
        var client = self.publicClient();
        const base = fixture.data_api_uris[ingress];
        try std.testing.expect(try waitForLookupContains(quorum, &client, base, "docs", "doc:a", "\"alpha\"", verify.lookup_rounds));
        try std.testing.expect(try waitForLookupContains(quorum, &client, base, "docs", "doc:m", "\"mid\"", verify.lookup_rounds));
        try std.testing.expect(try waitForLookupContains(quorum, &client, base, "docs", "doc:z", "\"zeta\"", verify.lookup_rounds));
        stage = .write;
        var inserted = try client.fetchBatch(base, "docs", split_post_batch_body);
        defer inserted.deinit(std.heap.page_allocator);
        try std.testing.expectEqual(@as(u16, 201), inserted.status);
        try expectBodyContainsAll(inserted.body, &.{"\"inserted\":2"});
        stage = .maintenance;
        try self.publishAfterBatch();
        stage = .query;
        try std.testing.expect(try waitForQueryContainsAll(quorum, &client, base, "docs", shared_hello_query_body, &split_query_needles, verify.lookup_rounds));
        stage = .count;
        try std.testing.expect(try waitForHelloCountProfile(quorum, &client, base, "docs", 5, 2, true, verify.count_profile_rounds orelse verify.lookup_rounds));
        stage = .owners;
        try self.verifySplitOwners(fixture.data_servers[ingress].read_source.catalog, "docs", before, groups, verify.route_rounds);
    }

    // Run the ordinary authenticated successor RPC. Discard its first
    // successful reply and suppress further delivery until both elections.
    const MergeReplyLoss = struct {
        scenario: *PublicDocumentScenario,
        receiver: u64,
        transition: u64,
        metadata_index: usize = undefined,
        replacement_term: u64 = 0,
        next_epoch: u64 = 0,
        activation: [32]u8 = undefined,
        term: u64 = 0,
        digest: [32]u8 = @splat(0),
        lost: ?StatementActivation.Split.Installed = null,
        published: ?StatementRuntime.Publication = null,

        fn deliver(ptr: *anyopaque, node: u64, term: u64, name: []const u8, table: u64, group: u64, digest: [32]u8, request: StatementRequest) anyerror!?StatementActivation.Split.Installed {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (group != self.receiver or node == 0 or node > VoprPublicClusterFixture.node_count)
                return error.UnexpectedMergeReceiver;
            if (self.lost != null) return error.Timeout;
            const issuing = try self.scenario.leader();
            const status = issuing.sim().raftStatus(issuing.cluster.metadata_group_id) orelse return error.NotLeader;
            if (status.hard.current_term != term) return error.NotLeader;
            const fixture = self.scenario.fixture;
            // Use the same request lifetime as the production delivery loop.
            // The signed receipt is a value, independent of the HTTP buffers.
            var arena = std.heap.ArenaAllocator.init(fixture.alloc);
            defer arena.deinit();
            var client = api_http_client.ApiHttpClient.init(arena.allocator(), fixture.executor.executor());
            _ = client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
            const receipt = try @import("../api/distributed_txn.zig").fetchStatementSuccessor(
                &client,
                fixture.data_api_uris[@intCast(node - 1)],
                group,
                name,
                table,
                digest,
                .{
                    .deadline_ns = request.deadline_ns,
                    .io = request.deadline_io,
                    .cancellation = request.cancellation,
                },
            );
            self.metadata_index = issuing.index;
            self.term = term;
            self.digest = digest;
            self.lost = receipt;
            return error.Timeout;
        }

        // Opening the immutable delivery requires ReadIndex on the owner being
        // checked. A stale local projection cannot satisfy either observation.
        fn requirePending(self: *@This(), table: u64, index: usize, term: u64) !void {
            var owner = try StatementOwner.open(self.scenario.cluster());
            defer owner.close();
            if (owner.node.index != index or owner.term != term) return error.MergeReceiptAuthorityChanged;
            const request = StatementService.statementRound(owner.statementIo(), .none);
            const point = try StatementService.loadStatementSplitDelivery(&owner, owner.alloc, term, table, self.receiver, self.digest, request);
            defer owner.alloc.free(point.decision);
            if (point.other_parent_key == null) return error.MergeReceiptMissingDonor;
            if (self.next_epoch == 0) {
                var arena = std.heap.ArenaAllocator.init(owner.alloc);
                defer arena.deinit();
                const decision = try StatementActivation.Split.Decision.read(arena.allocator(), point.decision);
                const plan = try decision.split.prepare(arena.allocator(), StatementActivation.Receipt.from(decision.prior), decision.prior);
                if (plan.kind != .merge or plan.destination != self.receiver or plan.source != self.receiver + 1 or
                    plan.transition != self.transition or plan.prior.ranges.len != 2 or plan.next.ranges.len != 1 or
                    plan.next_epoch == 0 or plan.next_epoch == plan.prior_epoch)
                    return error.UnexpectedMergeDecision;
                // The injected timeout deliberately bypasses normal publication
                // validation. Verify that the dropped reply itself certifies
                // this exact two-parent epoch and log position.
                const first = self.lost orelse return error.MergeReceiptNotObserved;
                const placement = first.mounted.placement;
                const stores = try owner.node.listProjectedStores(owner.alloc);
                defer owner.node.freeProjectedStores(owner.alloc, stores);
                const signer = for (stores) |item| {
                    if (item.node_id == placement.node and item.store_id == placement.store and
                        item.replica_root_incarnation == placement.root) break try StatementActivation.SignerClaim.resolve(
                        owner.projectedStore() orelse return error.MissingMetadataStore,
                        owner.metadata_group_id,
                        item,
                        .{ .deadline_ns = request.deadline_ns, .io = request.deadline_io, .cancellation = request.cancellation },
                    );
                } else return error.MergeReceiptSignerMissing;
                const parents = try StatementActivation.Split.Parents.select(&plan, self.receiver, &decision, point.parent_key, point.other_parent_key);
                try first.verifyPair(&plan, 0, parents.proofs[0..2].*, parents.keys, parents.sequence, signer);
                self.next_epoch = plan.next_epoch;
                self.activation = plan.next.logicalDigest();
            }
            const store = owner.projectedStore() orelse return error.MissingMetadataStore;
            if (try store.statementSplitPublished(owner.metadata_group_id, table, self.digest, .{}))
                return error.MergePublishedWithheldReceipt;
        }

        fn transferMetadata(self: *@This(), table: u64) !void {
            const fixture = self.scenario.fixture;
            const quorum = self.scenario.cluster();
            const next = (self.metadata_index + 1) % VoprPublicClusterFixture.node_count;
            // Serialize with the tick driver as for a hosted metadata restart.
            // Advance the real transfer messages and Ready work, without running
            // another transition controller or campaigning a different voter.
            try fixture.metadata_driver_turn.lock(fixture.sim.io());
            defer fixture.metadata_driver_turn.unlock(fixture.sim.io());
            try self.requirePending(table, self.metadata_index, self.term);
            const term = try self.scenario.startMetadataTransferLocked(self.metadata_index, next);
            if (term != self.term) return error.NotLeader;
            for (0..96) |_| {
                const elected = try self.scenario.stepMetadataTransferLocked(next, term) orelse continue;
                self.requirePending(table, next, elected) catch |err| switch (err) {
                    error.NotLeader, error.CatalogRoutingSnapshotTimeout => continue,
                    else => return err,
                };
                // Retire the old coordinator and injector together. Rebuild
                // through the normal queue and authenticated peer transport.
                const state = &quorum.statements.?;
                state.owners.lockUncancelable(state.io);
                defer state.owners.unlock(state.io);
                if (state.worker.load(.acquire)) return error.MergeCoordinatorBusy;
                state.coordinator = .{ .observe_merge = &self.published };
                self.replacement_term = elected;
                return;
            }
            return error.MergeMetadataTransferTimeout;
        }

        fn replaceLeaders(self: *@This(), table: u64) !void {
            const scenario = self.scenario;
            const fixture = scenario.fixture;
            for (0..128) |_| {
                try fixture.runOneControlRound();
                if (self.lost != null) break;
            } else return error.MergeReceiptNotObserved;
            const first = self.lost.?;
            try self.requirePending(table, self.metadata_index, self.term);
            const old = try scenario.waitGroupLeader(self.receiver, 3);
            if (old + 1 != first.mounted.placement.node) return error.MergeReceiverChangedBeforeTransfer;
            const successor = (old + 1) % VoprPublicClusterFixture.node_count;
            const raft = fixture.data_servers[old].data_raft orelse return error.MissingDataRaft;
            const target = fixture.data_servers[successor].data_raft orelse return error.MissingDataRaft;
            const outgoing = raft.host.http_host.host.raftStatus(self.receiver) orelse return error.PublicScenarioLeaderUnavailable;
            if (outgoing.soft.role != .leader) return error.MergeReceiverChangedBeforeTransfer;
            const status = target.host.http_host.host.raftStatus(self.receiver) orelse return error.PublicScenarioLeaderUnavailable;
            try raft.host.http_host.transferLeader(self.receiver, status.id);
            for (0..128) |_| {
                if (scenario.groupLeader(self.receiver, 3) == successor) {
                    const receiver_status = target.host.http_host.host.raftStatus(self.receiver) orelse return error.PublicScenarioLeaderUnavailable;
                    // The recovered entry retains its original term. The live
                    // receiver must have won a newer election with that entry.
                    if (receiver_status.hard.current_term <= outgoing.hard.current_term)
                        return error.MergeReceiverTermDidNotAdvance;
                    if (receiver_status.hard.commit_index >= first.ack.index and
                        receiver_status.applied_index >= first.ack.index) break;
                }
                try fixture.sim.io().sleep(.fromMilliseconds(10), .awake);
            } else return error.MergeReceiverTransferTimeout;
            try self.transferMetadata(table);
        }

        fn verify(self: *@This(), table: u64) !usize {
            const first = self.lost orelse return error.MergeReceiptNotObserved;
            const published = self.published orelse return error.MergeReplayNotObserved;
            const second = published.owner;
            const next = (self.metadata_index + 1) % VoprPublicClusterFixture.node_count;
            if (published.index != next or published.term != self.replacement_term or published.term <= self.term)
                return error.MergeReplayWrongCoordinator;
            if (published.table != table or !std.meta.eql(published.decision, self.digest)) return error.MergeDecisionChanged;
            if (second.mounted.group != self.receiver or
                second.mounted.placement.node != first.mounted.placement.node % VoprPublicClusterFixture.node_count + 1)
                return error.MergeReplayWrongReceiver;
            if (first.mounted.primary_root == second.mounted.primary_root) return error.MergeReplayReusedPrimaryRoot;
            try std.testing.expectEqual(first.ack.term, second.ack.term);
            try std.testing.expectEqual(first.ack.index, second.ack.index);
            var owner = try StatementOwner.open(self.scenario.cluster());
            defer owner.close();
            if (owner.node.index == self.metadata_index) return error.MergePublicationOnOldCoordinator;
            try owner.ensureLinearizableReadWithContext(StatementService.statementRound(owner.statementIo(), .none));
            const store = owner.projectedStore() orelse return error.MissingMetadataStore;
            // Go through the same metadata projection as a replacement
            // coordinator. A pending decision cannot yield a fresh basis.
            const group = owner.metadata_group_id;
            if (!try store.statementSplitPublished(group, table, self.digest, .{}))
                return error.MergeReplayNotPublished;
            const basis = try store.statementSplitBasis(group, table, .{}) orelse return error.MergeDecisionStillPending;
            if (basis.ranges != 1 or !std.meta.eql(basis.activation, self.activation))
                return error.MergeActivationMismatch;
            if (!try store.quepaxaPlacementReserved(group, self.receiver + 1))
                return error.MergeDonorNotRetired;
            if (try store.getRange(owner.alloc, group, self.receiver + 1)) |present| {
                defer metadata_table_manager.freeRange(owner.alloc, present);
                return error.MergeDonorStillRouted;
            }
            const index: usize = @intCast(second.mounted.placement.node - 1);
            if (self.scenario.groupLeader(self.receiver, 3) != index) return error.MergeReplayWrongReceiver;
            return index;
        }

        fn verifyRoute(self: *@This(), table: u64, index: usize) !void {
            const fixture = self.scenario.fixture;
            const catalog = fixture.data_servers[index].read_source.catalog;
            var route = try api_table_catalog.captureTableRouting(fixture.alloc, catalog, "docs", .init(null), true) orelse return error.TableNotFound;
            defer route.deinit(fixture.alloc);
            if (route.table_id != table or route.ranges.len != 1 or route.ranges[0].group_id != self.receiver or
                route.topology_epoch != self.next_epoch or route.statement_timeline == null)
                return error.MergeWriteEpochMismatch;
        }
    };

    // Start with a native split. Its siblings share a document namespace,
    // so automatic admission can safely select two nonempty ranges.
    fn createMergeSiblings(self: *PublicDocumentScenario, workflow: *metadata_table_workflow.TableWorkflow, table: u64, left: u64, description: []const u8) !usize {
        _ = try self.createRange(workflow, table, left, description, 3);
        for (&self.fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
        const node = try self.leader();
        const id = table * 100 + 1;
        const admission = try workflow.requestSplit(&node, .{
            .transition_id = id,
            .table_id = table,
            .source_group_id = left,
            .destination_group_id = left + 1,
            .split_key = "doc:m",
        });
        try std.testing.expectEqual(@as(usize, 1), admission.split_admissions);
        try self.finishSplit(table, id);
        const source = try self.waitGroupLeader(left, 3);
        _ = try self.waitGroupLeader(left + 1, 3);
        try self.maintainAll();
        return source;
    }

    fn nominateMerge(self: *PublicDocumentScenario, table: u64, left: u64) !u64 {
        const fixture = self.fixture;
        var loop = metadata_control_loop.MetadataControlLoop.initWithConfig(fixture.alloc, .{
            .max_shard_size_bytes = 256 * 1024 * 1024,
            .min_shard_size_bytes = 128 * 1024 * 1024,
            .min_shard_merge_age_millis = 0,
        });
        defer loop.deinit();
        loop.setClock(fixture.backend_runtimes[0].ptr().clock());
        loop.reconciler.config.monotonic_clock = fixture.backend_runtimes[0].ptr().monotonicClock();
        try loop.stateRef().syncProjected(try self.leader());
        try loop.stateRef().seedDesiredFromProjected();
        for (0..32) |_| {
            for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
            try self.cluster().stepAll();
            const summary = try requireLeasedReconcile(try self.leader(), &loop);
            if (summary.merge_upserts != 0) {
                try std.testing.expectEqual(@as(usize, 1), summary.merge_upserts);
                const current = try self.leader();
                const records = try current.listProjectedMergeTransitions(fixture.alloc);
                defer current.freeProjectedMergeTransitions(fixture.alloc, records);
                try std.testing.expectEqual(@as(usize, 1), records.len);
                const record = records[0];
                try std.testing.expect(record.phase == .prepare and record.online == null);
                try std.testing.expectEqual(table, record.table_contract.table_id);
                try std.testing.expectEqual(left, record.receiver_group_id);
                try std.testing.expectEqual(left + 1, record.donor_group_id);
                return record.transition_id;
            }
            try fixture.runOneControlRound();
        }
        return error.PublicScenarioAutomaticMergeAdmissionTimeout;
    }

    fn finishMerge(self: *PublicDocumentScenario, table: u64, left: u64, transition: u64, rounds: usize, verify: MergePublicVerificationConfig) !void {
        const fixture = self.fixture;
        const quorum = self.cluster();
        const right = left + 1;
        for (0..rounds) |_| {
            const node = try self.leader();
            const records = try node.listProjectedMergeTransitions(fixture.alloc);
            defer node.freeProjectedMergeTransitions(fixture.alloc, records);
            const row = records[findMergeTransition(records, transition) orelse return error.PublicScenarioMergeMissing];
            if (row.phase == .rolled_back or row.phase == .rolling_back) return error.PublicScenarioMergeRolledBack;
            if (row.phase == .finalized) break;
            try fixture.runOneControlRound();
        } else return error.PublicScenarioMergeTimeout;

        // The two-parent publication itself must collapse the cover and
        // retire the donor. Removing its terminal marker cannot repair it.
        {
            var owner = try StatementOwner.open(quorum);
            defer owner.close();
            const request = StatementService.statementRound(owner.statementIo(), .none);
            try owner.ensureLinearizableReadWithContext(request);
            var snapshot = try owner.node.adminSnapshot();
            defer owner.node.freeAdminSnapshot(&snapshot);
            const row = snapshot.merge_transitions[findMergeTransition(snapshot.merge_transitions, transition) orelse return error.PublicScenarioMergeMissing];
            try std.testing.expect(row.phase == .finalized and row.online == null and row.table_contract.table_id == table);
            try std.testing.expectEqual(left, row.receiver_group_id);
            try std.testing.expectEqual(right, row.donor_group_id);
            const current = api_tables.findTableByName(&snapshot, row.table_contract.table_name) orelse return error.TableNotFound;
            try std.testing.expect(current.table_id == table and current.requires_statement_timeline and current.statement_timeline != null);
            try std.testing.expectEqual(@as(usize, 1), snapshot.ranges.len);
            const merged = snapshot.ranges[0];
            try std.testing.expect(merged.table_id == table and merged.group_id == left and merged.start_key.len == 0 and merged.end_key == null);
            const store = owner.projectedStore() orelse return error.MissingMetadataStore;
            try std.testing.expect(try store.quepaxaPlacementReserved(owner.metadata_group_id, right));
            try owner.submitStatement(owner.term, .{ .remove_merge_transition = .{ .transition_id = transition } }, request);
            const remaining = try owner.node.listProjectedMergeTransitions(fixture.alloc);
            defer owner.node.freeProjectedMergeTransitions(fixture.alloc, remaining);
            try std.testing.expect(findMergeTransition(remaining, transition) == null);
        }
        try self.refreshCatalogs();
        _ = try self.waitGroupLeaderWithin(left, verify.merged_active_count, verify.leader_rounds);
        for (0..@max(verify.active_rounds, verify.absent_rounds)) |_| {
            var absent: usize = 0;
            var active: usize = 0;
            for (&fixture.data_servers) |*server| {
                const raft = server.data_raft orelse return error.MissingDataRaft;
                if (raft.host.http_host.host.status(right) == .absent) absent += 1;
                if (raft.host.http_host.host.status(left) == .active) active += 1;
            }
            if (absent >= verify.removed_absent_count and active >= verify.merged_active_count) break;
            try fixture.runOneControlRound();
        } else return error.PublicScenarioMergePlacementTimeout;
        try self.maintainAll();
        for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
    }

    fn verifyMergedDocuments(self: *PublicDocumentScenario, server: *data_mod.runtime.DataServer, base: []const u8, name: []const u8, left: u64, verify: MergePublicVerificationConfig) !void {
        const quorum = self.cluster();
        var client = self.publicClient();
        const resolved = try waitForResolvedGroupForKey(quorum, server.read_source.catalog, name, "doc:z", left, verify.route_rounds);
        try std.testing.expectEqual(left, resolved);
        // Check the transferred row and search postings before any write
        // can recreate them on the receiver.
        try std.testing.expect(try waitForLookupContains(quorum, &client, base, "docs", "doc:a", "\"alpha\"", verify.lookup_rounds));
        try std.testing.expect(try waitForLookupContains(quorum, &client, base, "docs", "doc:z", "\"zeta\"", verify.lookup_rounds));
        try std.testing.expect(try waitForQueryContainsAll(quorum, &client, base, "docs", shared_hello_query_body, merge_query_needles[0..2], verify.lookup_rounds));
        try std.testing.expect(try waitForHelloCountProfile(quorum, &client, base, "docs", 2, 1, false, verify.lookup_rounds));
    }

    fn automaticMerge(self: *PublicDocumentScenario, cfg: AutomaticMergePublicTrafficScenario) !void {
        const fixture = self.fixture;
        const quorum = self.cluster();
        const left = cfg.table_id * 10 + 1;
        const right = left + 1;
        var workflow = metadata_table_workflow.TableWorkflow.init(fixture.alloc);
        defer workflow.deinit();
        const source = try self.createMergeSiblings(&workflow, cfg.table_id, left, cfg.description);
        try std.testing.expect(try waitForNodeProjectedTableFieldContains(quorum, source, "docs", .indexes_json, "\"full_text_index_v0\"", true, cfg.projected_index_rounds));
        {
            var client = self.publicClient();
            const delays = quorum.virtual_network.delayed_count;
            if (cfg.delayed_transport) quorum.virtual_network.delayNextTicks(2);
            var seed = try client.fetchBatch(fixture.data_api_uris[source], "docs", merge_seed_batch_body);
            defer seed.deinit(std.heap.page_allocator);
            try std.testing.expectEqual(@as(u16, 201), seed.status);
            try expectBodyContainsAll(seed.body, &.{"\"inserted\":2"});
            if (cfg.delayed_transport) try std.testing.expect(quorum.virtual_network.delayed_count > delays);
            try self.publishAfterBatch();
            try expectHelloCountProfile(&client, fixture.data_api_uris[source], "docs", 2, 2, true);
        }

        const transition = try self.nominateMerge(cfg.table_id, left);
        const owner = (try self.leader()).index;
        var loss = MergeReplyLoss{ .scenario = self, .receiver = left, .transition = transition };
        defer if (cfg.failure_mode == .replace_after_lost_reply) {
            quorum.statements.?.coordinator.split_installer = null;
            quorum.statements.?.coordinator.observe_merge = null;
        };
        switch (cfg.failure_mode) {
            .none => {},
            .restart_metadata_leader => {
                try fixture.restartHostedMetadataNode(owner);
                _ = (try quorum.waitForMetadataLeader(cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
            .restart_donor_group_leader, .restart_receiver_group_leader => {
                const target = if (cfg.failure_mode == .restart_donor_group_leader) right else left;
                const live = self.groupLeader(target, 3) orelse return error.PublicScenarioLeaderUnavailable;
                try fixture.restartPublicScenarioDataServer(live);
            },
            .partition_metadata_leader => {
                try isolateMetadataNode(quorum, owner);
                _ = (try waitForMetadataLeaderExcluding(quorum, owner, cfg.post_failure_leader_wait_rounds)) orelse return error.TestExpectedEqual;
            },
            .replace_after_lost_reply => {
                quorum.statements.?.coordinator.split_installer = .{ .ptr = &loss, .deliver = MergeReplyLoss.deliver };
                try loss.replaceLeaders(cfg.table_id);
            },
        }
        if (cfg.failure_mode != .none and cfg.failure_mode != .replace_after_lost_reply) {
            const proof = try waitForMetadataReadAuthority(quorum, cfg.post_failure_leader_wait_rounds);
            if (cfg.failure_mode == .partition_metadata_leader) try std.testing.expect(proof.node_index != owner);
        }
        try self.finishMerge(cfg.table_id, left, transition, cfg.finalize_rounds, cfg.verify);
        if (cfg.failure_mode == .partition_metadata_leader) try self.verifyIsolatedCatalog(owner, 2, 1);
        const replace = cfg.failure_mode == .replace_after_lost_reply;
        const writer = if (replace) try loss.verify(cfg.table_id) else source;
        if (replace and writer == source) return error.MergeWriteCoordinatorUnchanged;

        const base = fixture.data_api_uris[source];
        try self.verifyMergedDocuments(&fixture.data_servers[source], base, "docs", left, cfg.verify);
        var client = self.publicClient();
        // Write once through the replacement and read back through the original
        // ingress. Committed-pending HTTP 202 also reports the inserted count.
        if (replace) try loss.verifyRoute(cfg.table_id, writer);
        var inserted = try client.fetchBatch(fixture.data_api_uris[writer], "docs", merge_post_batch_body);
        defer inserted.deinit(std.heap.page_allocator);
        try std.testing.expectEqual(@as(u16, 201), inserted.status);
        if (replace) try loss.verifyRoute(cfg.table_id, writer);
        try expectBodyContainsAll(inserted.body, &.{"\"inserted\":1"});
        try self.publishAfterBatch();
        try std.testing.expect(try waitForQueryContainsAll(quorum, &client, base, "docs", shared_hello_query_body, &merge_query_needles, cfg.verify.lookup_rounds));
        try std.testing.expect(try waitForHelloCountProfile(quorum, &client, base, "docs", 3, 1, false, cfg.verify.lookup_rounds));
    }

    fn verifyIsolatedCatalog(self: *PublicDocumentScenario, isolated: usize, prior_count: usize, published_count: usize) !void {
        // Exercise the actual endpoint callbacks without changing a DataServer's
        // read preference or repairing its cache before the public batch.
        const old = self.fixture.metadata_sources[isolated].iface();
        var stale = try old.tableRoutingSnapshot("docs", null);
        defer old.freeRoutingSnapshot(&stale);
        try std.testing.expectEqual(prior_count, stale.ranges.len);
        const request = StatementService.statementRound(self.fixture.sim.io(), .none);
        if (old.linearizableTableRoutingSnapshot("docs", request)) |value| {
            var borrowed = value;
            defer old.freeRoutingSnapshot(&borrowed);
            return error.IsolatedCatalogReadAccepted;
        } else |err| try std.testing.expectEqual(error.NotLeader, err);

        const active = self.fixture.metadata_sources[(try self.leader()).index].iface();
        var published = try active.linearizableTableRoutingSnapshot("docs", request);
        defer active.freeRoutingSnapshot(&published);
        try std.testing.expectEqual(published_count, published.ranges.len);
        try std.testing.expect(published.catalog_revision > stale.catalog_revision);
        try std.testing.expectEqual(@as(usize, 1), stale.tables.len);
        try std.testing.expectEqual(@as(usize, 1), published.tables.len);
        try std.testing.expect(stale.tables[0].statement_timeline != null);
        try std.testing.expectEqualDeep(stale.tables[0].statement_timeline, published.tables[0].statement_timeline);
    }

    fn finishSplit(self: *PublicDocumentScenario, id: u64, transition: u64) !void {
        try self.finishSplitWithin(id, transition, 512);
    }

    // Compare the local Raft truth to the route advertised to the control
    // plane. No RPCs, extra control rounds or changes to the retry policy.
    fn traceSplitGroup(self: *PublicDocumentScenario, group: u64) void {
        const fixture = self.fixture;
        const current = self.leader() catch return;
        const stores = current.listProjectedStores(fixture.alloc) catch return;
        defer current.freeProjectedStores(fixture.alloc, stores);
        for (&fixture.data_servers, 0..) |*server, i| {
            if (!fixture.data_server_live[i]) continue;
            const raft = server.data_raft orelse continue;
            const host = raft.host.http_host.host;
            const status = host.raftStatus(group) orelse continue;
            var advertised = false;
            var endpoint_current = false;
            var reported_term: u64 = 0;
            for (stores) |store| {
                if (store.node_id != i + 1) continue;
                endpoint_current = std.mem.eql(u8, store.api_url, fixture.data_api_uris[i]) and
                    std.mem.eql(u8, store.raft_url, fixture.data_raft_uris[i]);
                for (store.group_statuses) |report| {
                    if (report.group_id != group) continue;
                    advertised = report.local_leader;
                    reported_term = report.raft_term;
                }
            }
            std.debug.print("vopr split t={} round={} group={} replica={} role={s} term={} leader={?d} last={} commit={} applied={} advertised_leader={} advertised_term={} endpoint_current={} ticks={}\n", .{
                fixture.sim.monotonic_ns, fixture.driver_rounds, group,             status.id,                     @tagName(status.soft.role),
                status.hard.current_term, status.soft.leader_id, status.last_index, status.hard.commit_index,      status.applied_index,
                advertised,               reported_term,         endpoint_current,  fixture.raft_driver_rounds[i],
            });
        }
    }

    fn traceSplitTransition(self: *PublicDocumentScenario, transition: u64) void {
        const current = self.leader() catch return;
        const rows = current.listProjectedSplitTransitions(self.fixture.alloc) catch return;
        defer current.freeProjectedSplitTransitions(self.fixture.alloc, rows);
        const row = rows[findSplitTransition(rows, transition) orelse return];
        std.debug.print("vopr split id={} phase={s} metadata_node={}\n", .{ transition, @tagName(row.phase), current.index });
        self.traceSplitGroup(row.source_group_id);
        self.traceSplitGroup(row.destination_group_id);
    }

    fn finishSplitWithin(self: *PublicDocumentScenario, id: u64, transition: u64, rounds: usize) !void {
        const metadata = self.fixture.metadata.?;
        errdefer self.traceSplitTransition(transition);
        for (0..rounds) |_| {
            if (try metadata.externalDataSplitFinalized(transition)) break;
            try self.fixture.runOneControlRound();
        } else return error.PublicScenarioSplitTimeout;
        try metadata.retireTableSplit(id, transition);
        try self.refreshCatalogs();
    }
};

test "metadata VOPR http cluster forwards public table io from a non-host node" {
    try PublicDocumentScenario.run(forwardPublicTableIo, 4830);
}

fn forwardPublicTableIo(scenario: *PublicDocumentScenario) !void {
    var workflow = metadata_table_workflow.TableWorkflow.init(scenario.fixture.alloc);
    defer workflow.deinit();
    const actual_host_index = try scenario.createRange(&workflow, 483, 4831, "forwarded docs", 1);
    const client_index: usize = if (actual_host_index == 0) 1 else 0;
    try scenario.expectNonHost(client_index, 4831);
    var client = scenario.publicClient();
    const client_base = scenario.fixture.data_api_uris[client_index];

    var batch = try client.fetchBatch(client_base, "docs",
        \\{"inserts":{"doc:z":{"title":"zeta","body":"hello forwarded world","status":"published","created_at":"2026-03-01T00:00:00Z"},"doc:y":{"title":"gamma","body":"hello forwarded extra","status":"published","created_at":"2026-03-20T00:00:00Z"},"doc:x":{"title":"beta","body":"hello hidden","status":"draft","created_at":"2026-03-10T00:00:00Z"},"doc:w":{"title":"alpine","body":"wild forwarded token","status":"published","created_at":"2026-03-12T00:00:00Z"}},"sync_level":"full_text"}
    );
    defer batch.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, batch.body, "\"inserted\":4") != null);

    try scenario.fixture.runManagedIndexMaintenance(actual_host_index);

    var lookup = try client.fetchLookup(client_base, "docs", "doc:z", null);
    defer lookup.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, lookup.body, "\"zeta\"") != null);

    var query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"match":{"field":"body","text":"forwarded"}},"fields":["title","body"],"limit":10}
    );
    defer query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, query.body, "\"_id\":\"doc:z\"") != null);

    var filtered_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"match":{"field":"body","text":"hello"}},"filter_query":{"term":"published","field":"status"},"exclusion_query":{"term":"gamma","field":"title"},"fields":["title","body","status"],"limit":10}
    );
    defer filtered_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"_id\":\"doc:z\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"_id\":\"doc:y\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"_id\":\"doc:x\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"status\":\"published\"") != null);

    var phrase_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"match_phrase":"forwarded world","field":"body"},"fields":["title","body"],"limit":10}
    );
    defer phrase_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, phrase_query.body, "\"_id\":\"doc:z\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, phrase_query.body, "\"_id\":\"doc:y\"") == null);

    var date_range_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"field":"created_at","start":"2026-03-15T00:00:00Z","end":"2026-03-25T00:00:00Z","inclusive_end":true},"fields":["title","created_at"],"limit":10}
    );
    defer date_range_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, date_range_query.body, "\"_id\":\"doc:y\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, date_range_query.body, "\"_id\":\"doc:z\"") == null);

    var wildcard_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"wildcard":"alp*","field":"title"},"fields":["title"],"limit":10}
    );
    defer wildcard_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, wildcard_query.body, "\"_id\":\"doc:w\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, wildcard_query.body, "\"_id\":\"doc:z\"") == null);

    var regexp_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"regexp":"^g.*a$","field":"title"},"fields":["title"],"limit":10}
    );
    defer regexp_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, regexp_query.body, "\"_id\":\"doc:y\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, regexp_query.body, "\"_id\":\"doc:w\"") == null);

    try expectCountProfile(&client, client_base, "docs", "forwarded", 3, 1, false);

    var deleted = try client.fetchBatch(client_base, "docs",
        \\{"deletes":["doc:z","doc:y","doc:w"]}
    );
    defer deleted.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, deleted.body, "\"deleted\":3") != null);

    try expectDeletedDocument(&client, client_base, "doc:z");
}

test "metadata VOPR http cluster forwards public table io across split ranges from a non-host node" {
    try PublicDocumentScenario.run(forwardSplitPublicTableIo, 4840);
}

fn forwardSplitPublicTableIo(scenario: *PublicDocumentScenario) !void {
    var workflow = metadata_table_workflow.TableWorkflow.init(scenario.fixture.alloc);
    defer workflow.deinit();
    _ = try scenario.createRange(&workflow, 484, 4841, "split forwarded docs", 1);
    for (&scenario.fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
    const leader = try scenario.leader();
    const admission = try workflow.requestSplit(&leader, .{
        .transition_id = 48401,
        .table_id = 484,
        .source_group_id = 4841,
        .destination_group_id = 4842,
        .split_key = "doc:m",
    });
    try std.testing.expectEqual(@as(usize, 1), admission.split_admissions);
    try scenario.finishSplit(484, 48401);

    const left = try scenario.waitGroupLeader(4841, 1);
    const right = try scenario.waitGroupLeader(4842, 1);
    try std.testing.expect(left != right);
    const client_index: usize = for (0..VoprPublicClusterFixture.node_count) |i| {
        if (i != left and i != right) break i;
    } else return error.TestExpectedEqual;
    try scenario.expectNonHost(client_index, 4841);
    try scenario.expectNonHost(client_index, 4842);
    const catalog = scenario.fixture.data_servers[client_index].read_source.catalog;
    const routed_groups = try waitForSplitResolvedGroups(scenario.cluster(), catalog, "docs", 40);
    try std.testing.expectEqual(@as(u64, 4841), routed_groups.left_group);
    try std.testing.expectEqual(@as(u64, 4842), routed_groups.right_group);
    try std.testing.expectEqual(@as(?u64, 4842), try api_table_catalog.resolveGroupForKey(scenario.fixture.alloc, catalog, "docs", "doc:m"));
    var client = scenario.publicClient();
    const client_base = scenario.fixture.data_api_uris[client_index];

    var batch = try client.fetchBatch(client_base, "docs",
        \\{"inserts":{"doc:a":{"title":"alpha","body":"hello left","status":"published","score":10},"doc:b":{"title":"beta","body":"hello draft","status":"draft","score":3},"doc:y":{"title":"gamma","body":"hello extra right","status":"published","score":8},"doc:z":{"title":"zeta","body":"hello right","status":"published","score":9},"doc:m":{"title":"alpine","body":"midpoint hello","status":"published","score":6}},"sync_level":"full_text"}
    );
    defer batch.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), batch.status);
    try std.testing.expect(std.mem.indexOf(u8, batch.body, "\"inserted\":5") != null);

    try scenario.publishAfterBatch();

    var lookup = try client.fetchLookup(client_base, "docs", "doc:z", null);
    defer lookup.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, lookup.body, "\"zeta\"") != null);

    var query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"match":{"field":"body","text":"hello"}},"fields":["title","body"],"limit":10}
    );
    defer query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, query.body, "\"_id\":\"doc:a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, query.body, "\"_id\":\"doc:z\"") != null);

    var filtered_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"match":{"field":"body","text":"hello"}},"filter_query":{"term":"published","field":"status"},"exclusion_query":{"term":"gamma","field":"title"},"fields":["title","body","status"],"limit":10}
    );
    defer filtered_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"_id\":\"doc:a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"_id\":\"doc:z\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"_id\":\"doc:y\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"_id\":\"doc:b\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, filtered_query.body, "\"status\":\"published\"") != null);

    var prefix_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"prefix":"alp","field":"title"},"fields":["title"],"limit":10}
    );
    defer prefix_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, prefix_query.body, "\"_id\":\"doc:a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, prefix_query.body, "\"_id\":\"doc:m\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, prefix_query.body, "\"_id\":\"doc:z\"") == null);

    var term_range_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"field":"title","min":"alpha","max":"beta","inclusive_max":false},"fields":["title"],"limit":10}
    );
    defer term_range_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, term_range_query.body, "\"_id\":\"doc:a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, term_range_query.body, "\"_id\":\"doc:m\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, term_range_query.body, "\"_id\":\"doc:b\"") == null);

    var numeric_range_query = try client.fetchQuery(client_base, "docs",
        \\{"full_text_search":{"field":"score","min":9,"max":10,"inclusive_max":true},"fields":["title","score"],"limit":10}
    );
    defer numeric_range_query.deinit(std.heap.page_allocator);
    try std.testing.expect(std.mem.indexOf(u8, numeric_range_query.body, "\"_id\":\"doc:a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, numeric_range_query.body, "\"_id\":\"doc:z\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, numeric_range_query.body, "\"_id\":\"doc:y\"") == null);

    try expectHelloCountProfile(&client, client_base, "docs", 5, 2, true);

    var deleted = try client.fetchBatch(client_base, "docs",
        \\{"deletes":["doc:y","doc:z","doc:m"]}
    );
    defer deleted.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), deleted.status);
    try std.testing.expect(std.mem.indexOf(u8, deleted.body, "\"deleted\":3") != null);
    try expectDeletedDocument(&client, client_base, "doc:z");
}

test "metadata VOPR http cluster forwards public table io after merge finalization from a non-host node" {
    try PublicDocumentScenario.run(forwardMergedPublicTableIo, 4850);
}

test "metadata VOPR http cluster forwards public table io after independent range merge under a follower link partition" {
    try PublicDocumentScenario.run(struct {
        fn check(scenario: *PublicDocumentScenario) !void {
            try runIndependentDocumentMerge(scenario, true);
        }
    }.check, 4853);
}

fn forwardMergedPublicTableIo(scenario: *PublicDocumentScenario) !void {
    try runIndependentDocumentMerge(scenario, false);
    try expectMergedControlSnapshotUnderDiagnosticPressure(scenario);
}

fn expectMergedControlSnapshotUnderDiagnosticPressure(scenario: *PublicDocumentScenario) !void {
    const Probe = struct {
        fn released(cache: *@import("snapshot_transfer.zig").Cache) !u64 {
            cache.mutex.lockUncancelable(std.Options.debug_io);
            defer cache.mutex.unlock(std.Options.debug_io);
            try std.testing.expectEqual(@as(usize, 0), cache.reserved);
            try std.testing.expectEqual(@as(usize, 0), cache.retained);
            for (&cache.entries) |*entry| try std.testing.expect(entry.* == null);
            return cache.next_token;
        }
    };

    const fixture = scenario.fixture;
    const node = (try scenario.leader()).index;
    const transfers = &fixture.metadata_servers[node].transfers;
    const before = try Probe.released(&transfers.control);
    const diagnostic = &transfers.diagnostic;
    _ = try Probe.released(diagnostic);
    {
        // Hold a real in-progress diagnostic capture. Check that an additional
        // capture cannot be admitted, without allocating any snapshot bytes.
        const now = platform_time.monotonicNs();
        const held = try diagnostic.reserve(fixture.alloc, now);
        defer diagnostic.cancel(fixture.alloc, held);
        if (diagnostic.reserve(fixture.alloc, now)) |unexpected| {
            diagnostic.cancel(fixture.alloc, unexpected);
            return error.ExpectedDiagnosticSnapshotSaturation;
        } else |err| {
            if (err != error.ResourceTemporarilyUnavailable) return err;
        }

        // Match the root refresh's public capture and the fixture's 512 ms
        // publication window. A diagnostic retry would sleep for a second.
        var client = metadata_http_client.MetadataHttpClient.init(fixture.alloc, fixture.executor.executor());
        _ = client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");
        var budget: metadata_http_client.RequestBudget = .{ .io = fixture.sim.io(), .deadline_ns = 0 };
        budget.deadline_ns = budget.nowNs() +| 512 * std.time.ns_per_ms;
        var snapshot = try client.fetchPagedSnapshot(fixture.metadata_base_uris[node], true, false, budget);
        defer snapshot.deinit();
        try std.testing.expect(budget.nowNs() < budget.deadline_ns);
        const table = findAdminTableByName(&snapshot.value, "docs") orelse return error.TableNotFound;
        try std.testing.expectEqual(@as(u64, 485), table.table_id);
        try std.testing.expect(table.requires_statement_timeline and table.statement_timeline != null);
        try std.testing.expectEqual(@as(usize, 1), snapshot.value.ranges.len);
        const range = snapshot.value.ranges[0];
        try std.testing.expect(range.table_id == table.table_id and range.group_id == 4851);
        try std.testing.expect(range.start_key.len == 0 and range.end_key == null);

        // A fallback to the unpaged route cannot satisfy this proof. The
        // client must release its transfer before the diagnostic slot opens.
        const issued = try Probe.released(&transfers.control);
        try std.testing.expect(issued != before and issued & 1 == 0);
    }
    _ = try Probe.released(diagnostic);
}

fn runIndependentDocumentMerge(scenario: *PublicDocumentScenario, partition: bool) !void {
    const fixture = scenario.fixture;
    const quorum = scenario.cluster();
    const dropped = quorum.virtual_network.dropped_count;
    var faults: MetadataVoprCampaignState = .{};
    errdefer if (partition) quorum.cluster.healAll();
    if (partition) try metadataVoprStartFollowerLinkPartition(quorum, &faults);
    var workflow = metadata_table_workflow.TableWorkflow.init(fixture.alloc);
    defer workflow.deinit();
    const node = try scenario.leader();
    const summary = try workflow.createTableWithRanges(&node, .{
        .table_id = 485,
        .name = "docs",
        .description = "merge forwarded docs",
        .schema_json = api_tables.default_schema_json,
        .indexes_json = api_tables.default_indexes_json,
        .desired_replica_count = 1,
        .min_ranges = 1,
        .requires_statement_timeline = true,
    }, &.{
        .{ .group_id = 4851, .table_id = 485, .start_key = "", .end_key = "doc:m" },
        .{ .group_id = 4852, .table_id = 485, .start_key = "doc:m", .end_key = null },
    });
    try std.testing.expectEqual(@as(usize, 2), summary.range_upserts);
    try std.testing.expectEqual(@as(usize, 2), summary.placement_upserts);
    const left = try scenario.awaitActivation("docs", 485, 4851, 1);
    const right = try scenario.waitGroupLeader(4852, 1);
    const client_index: usize = for (0..VoprPublicClusterFixture.node_count) |i| {
        if (i != left and i != right) break i;
    } else return error.TestExpectedEqual;
    try scenario.expectNonHost(client_index, 4851);
    try scenario.expectNonHost(client_index, 4852);
    var checkpoint: []const u8 = "activated";
    errdefer std.debug.print("vopr independent merge stage={s} partition={}\n", .{ checkpoint, partition });
    try scenario.maintainAll();
    const base = fixture.data_api_uris[client_index];
    var client = scenario.publicClient();
    var seed = try client.fetchBatch(base, "docs", merge_seed_batch_body);
    defer seed.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), seed.status);
    try expectBodyContainsAll(seed.body, &.{"\"inserted\":2"});
    checkpoint = "seeded";
    try scenario.publishAfterBatch();
    try expectHelloCountProfile(&client, base, "docs", 2, 2, true);
    for (&fixture.data_servers) |*server| try server.runStoreStatusRoundOnly();
    try scenario.cluster().stepAll();

    // Independent ranges own different document namespaces. Exercise
    // explicit reassignment here, in addition to automatic sibling merges.
    const current = try scenario.leader();
    const admission = try workflow.requestMerge(&current, .{
        .transition_id = 48501,
        .table_id = 485,
        .donor_group_id = 4852,
        .receiver_group_id = 4851,
        .allow_doc_identity_reassignment = true,
    });
    try std.testing.expectEqual(@as(usize, 1), admission.merge_upserts);
    const rows = try current.listProjectedMergeTransitions(fixture.alloc);
    defer current.freeProjectedMergeTransitions(fixture.alloc, rows);
    const transition = rows[findMergeTransition(rows, 48501) orelse return error.PublicScenarioMergeMissing];
    try std.testing.expect(transition.phase == .prepare and transition.allow_doc_identity_reassignment);
    try std.testing.expect(!std.meta.eql(transition.table_contract.source_identity, transition.table_contract.target_identity));
    if (partition) {
        try std.testing.expectEqual(@as(usize, 1), faults.active_link_count);
        const link = faults.active_links[0];
        try std.testing.expect(quorum.virtual_network.isLinkPartitioned(link));
        try std.testing.expect(quorum.virtual_network.dropped_count > dropped);
        try metadataVoprHealAll(quorum, &faults);
        try std.testing.expect(!quorum.virtual_network.isLinkPartitioned(link));
    }
    const verify: MergePublicVerificationConfig = .{
        .active_rounds = 96,
        .absent_rounds = 96,
        .route_rounds = 96,
        .leader_rounds = 160,
        .lookup_rounds = 160,
        .merged_active_count = 1,
    };
    checkpoint = "finalized";
    try scenario.finishMerge(485, 4851, 48501, 160, verify);
    try scenario.expectNonHost(client_index, 4851);
    try scenario.expectNonHost(client_index, 4852);
    try scenario.verifyMergedDocuments(&fixture.data_servers[client_index], base, "docs", 4851, verify);

    var batch = try client.fetchBatch(base, "docs",
        \\{"inserts":{"doc:z":{"title":"zeta","body":"hello merged remote"}},"sync_level":"full_text"}
    );
    defer batch.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), batch.status);
    try expectBodyContainsAll(batch.body, &.{"\"inserted\":1"});
    checkpoint = "rewritten";
    try scenario.publishAfterBatch();
    var lookup = try client.fetchLookup(base, "docs", "doc:z", null);
    defer lookup.deinit(std.heap.page_allocator);
    try expectBodyContainsAll(lookup.body, &.{ "zeta", "hello merged remote" });
    var query = try client.fetchQuery(base, "docs",
        \\{"full_text_search":{"match":{"field":"body","text":"merged"}},"fields":["title","body"],"limit":10}
    );
    defer query.deinit(std.heap.page_allocator);
    try expectBodyContainsAll(query.body, &.{"\"_id\":\"doc:z\""});
    var deleted = try client.fetchBatch(base, "docs",
        \\{"deletes":["doc:z"]}
    );
    defer deleted.deinit(std.heap.page_allocator);
    try std.testing.expectEqual(@as(u16, 201), deleted.status);
    try expectBodyContainsAll(deleted.body, &.{"\"deleted\":1"});
    try expectDeletedDocument(&client, base, "doc:z");
}

test "metadata VOPR http cluster reconverges placement from committed node membership" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-nodes-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-nodes-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-nodes-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-nodes-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-nodes-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-nodes-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4600, root_a, cat_a),
        makeHostVoprConfig(2, 4600, root_b, cat_b),
        makeHostVoprConfig(3, 4600, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4600, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    try cluster.stepAll();

    try cluster.node(leader_index).upsertNode(.{ .node_id = 1, .role = "data" });
    try cluster.node(leader_index).upsertNode(.{ .node_id = 2, .role = "data" });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4701,
        .table_id = 47,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    const create_summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 47,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);
    try std.testing.expectEqual(@as(usize, 2), create_summary.placement_upserts);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4701, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(4701));

    // Removing a node invalidates an outstanding placement CAS. Preserve
    // its existing serving state until an explicit drain can be committed.
    const leader = cluster.node(leader_index);
    {
        const before = try leader.listProjectedPlacementIntents(std.testing.allocator);
        defer leader.freeProjectedPlacementIntents(std.testing.allocator, before);
        const original = for (before) |intent| {
            if (intent.record.local_node_id == 1) break intent;
        } else return error.MissingRelocationSource;
        try leader.removeNode(1);
        var stale = original;
        stale.serving_state = .draining;
        const version = original.record.metadata_version;
        try leader.upsertReplicaIntent(stale, version, version, false);
        const after = try leader.listProjectedPlacementIntents(std.testing.allocator);
        defer leader.freeProjectedPlacementIntents(std.testing.allocator, after);
        try std.testing.expect(containsProjectedPlacementIntent(after, original));
    }
    try leader.registerNode(.{ .node_id = 1, .role = "data" });
    try leader.requestNodeShutdown(1);
    try leader.upsertNode(.{ .node_id = 3, .role = "data" });
    try cluster.stepAll();

    const reconcile_summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), reconcile_summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), reconcile_summary.placement_removals);
    // Legacy node records provide placement candidates but no store-status
    // channel. Reconciliation can safely expand the Raft membership and stage
    // the source for draining, but must not retire it without store evidence.
    try std.testing.expect(try cluster.waitForNodeGroupStatus(0, 4701, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4701, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 4701, .active, 40));

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var saw_draining_one = false;
    var saw_bootstrapping_three = false;
    for (intents) |intent| {
        if (intent.record.group_id != 4701) continue;
        if (intent.record.local_node_id == 1 and intent.serving_state == .draining) saw_draining_one = true;
        if (intent.record.local_node_id == 3 and intent.serving_state == .bootstrapping) saw_bootstrapping_three = true;
    }
    try std.testing.expect(saw_draining_one);
    try std.testing.expect(saw_bootstrapping_three);

    const nodes = try cluster.node(leader_index).listProjectedNodes(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedNodes(std.testing.allocator, nodes);
    try std.testing.expectEqual(3, nodes.len);
    var saw_one = false;
    var saw_two = false;
    var saw_three = false;
    for (nodes) |record| {
        if (record.node_id == 1) saw_one = std.mem.eql(u8, record.lifecycle, metadata_table_manager.node_lifecycle_draining);
        if (record.node_id == 2) saw_two = true;
        if (record.node_id == 3) saw_three = true;
    }
    try std.testing.expect(saw_one);
    try std.testing.expect(saw_two);
    try std.testing.expect(saw_three);
}

test "metadata VOPR http cluster reconverges placement from committed live stores" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-stores-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-stores-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-stores-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-stores-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-stores-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-stores-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4700, root_a, cat_a),
        makeHostVoprConfig(2, 4700, root_b, cat_b),
        makeHostVoprConfig(3, 4700, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4700, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4801,
        .table_id = 48,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    const create_summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 48,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);
    try std.testing.expectEqual(@as(usize, 2), create_summary.placement_upserts);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4801, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(4801));

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = false });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true });
    try cluster.stepAll();

    const reconcile_summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), reconcile_summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), reconcile_summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(
        &cluster,
        workflow.controlLoop(),
        0,
        4801,
        .absent,
        40,
    ));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4801, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 4801, .active, 40));

    const stores = try cluster.node(leader_index).listProjectedStores(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedStores(std.testing.allocator, stores);
    try std.testing.expectEqual(@as(usize, 3), stores.len);
    var saw_live_two = false;
    var saw_live_three = false;
    for (stores) |record| {
        if (record.node_id == 2 and record.live) saw_live_two = true;
        if (record.node_id == 3 and record.live) saw_live_three = true;
        if (record.node_id == 1) try std.testing.expect(!record.live);
    }
    try std.testing.expect(saw_live_two);
    try std.testing.expect(saw_live_three);
}

test "metadata VOPR http cluster drains node through shutdown API" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-shutdown-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-shutdown-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-shutdown-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-shutdown-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-shutdown-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-shutdown-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4720, root_a, cat_a),
        makeHostVoprConfig(2, 4720, root_b, cat_b),
        makeHostVoprConfig(3, 4720, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4720, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true });

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4821,
        .table_id = 482,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    const create_summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 482,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);
    try std.testing.expectEqual(@as(usize, 2), create_summary.placement_upserts);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(0, 4821, .active, 40));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4821, .active, 40));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(4821));

    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true });
    try requestNodeShutdownViaVoprAdmin(&cluster, leader_index, 1);
    var drain_ctx = VoprStoreDrainProgressContext{ .store_id = 1, .expected_drain_requested = true };
    try cluster.assertProgress("metadata-vopr-node-shutdown-drain-requested", 32, &drain_ctx, voprStoreDrainProgressPredicate);

    const reconcile_summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), reconcile_summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), reconcile_summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 0, 4821, .absent, 64));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 4821, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 4821, .active, 64));

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var saw_two = false;
    var saw_three = false;
    for (intents) |intent| {
        if (intent.record.group_id != 4821) continue;
        try std.testing.expect(intent.record.local_node_id != 1);
        if (intent.record.local_node_id == 2) saw_two = true;
        if (intent.record.local_node_id == 3) saw_three = true;
    }
    try std.testing.expect(saw_two);
    try std.testing.expect(saw_three);
}

test "metadata VOPR http cluster ignores live stores without available capacity" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-cap-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-cap-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-cap-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-cap-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-cap-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-cap-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4800, root_a, cat_a),
        makeHostVoprConfig(2, 4800, root_b, cat_b),
        makeHostVoprConfig(3, 4800, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4800, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{
        .store_id = 1,
        .node_id = 1,
        .role = "data",
        .live = true,
        .capacity_bytes = 1024,
        .available_bytes = 0,
    });
    try cluster.node(leader_index).upsertStore(.{
        .store_id = 2,
        .node_id = 2,
        .role = "data",
        .live = true,
        .capacity_bytes = 1024,
        .available_bytes = 800,
    });
    try cluster.node(leader_index).upsertStore(.{
        .store_id = 3,
        .node_id = 3,
        .role = "data",
        .live = true,
        .capacity_bytes = 1024,
        .available_bytes = 600,
    });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 4901,
        .table_id = 49,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    const summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 49,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);
    try std.testing.expectEqual(@as(usize, 2), summary.placement_upserts);
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(0).status(4901));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 4901, .active, 1));

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var saw_two = false;
    var saw_three = false;
    for (intents) |intent| {
        if (intent.record.group_id != 4901) continue;
        if (intent.record.local_node_id == 2) saw_two = true;
        if (intent.record.local_node_id == 3) saw_three = true;
        try std.testing.expect(intent.record.local_node_id != 1);
    }
    try std.testing.expect(saw_two);
    try std.testing.expect(saw_three);
}

test "metadata VOPR http cluster rebalances after store capacity churn" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-rebalance-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-rebalance-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-rebalance-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-rebalance-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-rebalance-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-rebalance-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4900, root_a, cat_a),
        makeHostVoprConfig(2, 4900, root_b, cat_b),
        makeHostVoprConfig(3, 4900, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4900, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 700 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 100 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 5001,
        .table_id = 50,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 50,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5001, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(5001));

    try std.testing.expectEqual(@as(usize, 2), try cluster.node(leader_index).reportStoreStatuses(&.{
        .{
            .store_id = 1,
            .live = true,
            .health_class = "healthy",
            .capacity_bytes = 1024,
            .available_bytes = 0,
        },
        .{
            .store_id = 3,
            .live = true,
            .health_class = "healthy",
            .capacity_bytes = 1024,
            .available_bytes = 850,
        },
    }));
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 0, 5001, .absent, 40));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5001, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 5001, .active, 40));
}

test "metadata VOPR http cluster survives leader restart after reported store status churn" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-status-restart-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-status-restart-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-status-restart-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-status-restart-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-status-restart-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-status-restart-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4950, root_a, cat_a),
        makeHostVoprConfig(2, 4950, root_b, cat_b),
        makeHostVoprConfig(3, 4950, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4950, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 700 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 100 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 5201,
        .table_id = 52,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 52,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5201, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(5201));

    try cluster.node(leader_index).reportStoreStatus(.{
        .store_id = 1,
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 0,
    });
    try cluster.node(leader_index).reportStoreStatus(.{
        .store_id = 3,
        .live = true,
        .health_class = "healthy",
        .capacity_bytes = 1024,
        .available_bytes = 850,
    });
    try cluster.stepAll();

    try cluster.restartNode(leader_index);
    const new_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    const summary = try requireLeasedReconcile(cluster.node(new_leader), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 0, 5201, .absent, 40));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5201, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 5201, .active, 40));
}

test "metadata VOPR http cluster transfers reconcile lease on leader restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-lease-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-lease-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-lease-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-lease-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-lease-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-lease-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4970, root_a, cat_a),
        makeHostVoprConfig(2, 4970, root_b, cat_b),
        makeHostVoprConfig(3, 4970, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4970, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const leader_index = (try cluster.waitForMetadataLeader(24)) orelse return error.TestExpectedEqual;
    try cluster.node(leader_index).campaignMetadataGroup();
    var rounds: usize = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();

    const leader_status = try cluster.node(leader_index).metadataStatus();
    try std.testing.expect(leader_status.reconcile_lease_enabled);
    try std.testing.expect(leader_status.reconcile_lease_held_by_local);
    try std.testing.expectEqual(cluster.cluster.configs[leader_index].host.http.host.local_node_id, leader_status.reconcile_lease_owner_node_id);

    const follower_index = if (leader_index == 0) @as(usize, 1) else @as(usize, 0);
    const follower_status = try cluster.node(follower_index).metadataStatus();
    try std.testing.expect(!follower_status.reconcile_lease_held_by_local);
    try std.testing.expectEqual(leader_status.reconcile_lease_owner_node_id, follower_status.reconcile_lease_owner_node_id);

    try cluster.restartNode(leader_index);
    const new_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    try cluster.node(new_leader).campaignMetadataGroup();
    rounds = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();

    const new_leader_status = try cluster.node(new_leader).metadataStatus();
    try std.testing.expect(new_leader_status.reconcile_lease_held_by_local);
    try std.testing.expectEqual(cluster.cluster.configs[new_leader].host.http.host.local_node_id, new_leader_status.reconcile_lease_owner_node_id);
    const restarted_status = try cluster.node(leader_index).metadataStatus();
    try std.testing.expect(!restarted_status.reconcile_lease_held_by_local);
    try std.testing.expectEqual(new_leader_status.reconcile_lease_owner_node_id, restarted_status.reconcile_lease_owner_node_id);
}

test "metadata VOPR http cluster recovers from a ready persistence stall without term churn" {
    const PersistenceStall = struct {
        cluster: ?*MetadataHttpClusterVopr = null,
        node_index: usize,
        armed: bool = false,
        fired: bool = false,
        peer_rounds: usize = 12,
        last_leader_node_id: u64 = 0,
        leadership_changes: usize = 0,

        fn scheduler(self: *@This()) storage_sim.CompletionScheduler {
            return .{
                .ctx = self,
                .wait_ns_fn = waitNs,
            };
        }

        fn waitNs(ptr: ?*anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            if (!self.armed) return;
            self.armed = false;
            self.fired = true;

            const cluster = self.cluster orelse return error.PersistenceStallClusterUnavailable;
            const node_id = cluster.cluster.configs[self.node_index].host.http.host.local_node_id;
            try cluster.virtual_network.partitionNode(node_id);
            defer cluster.virtual_network.healNode(node_id);

            // The callback runs synchronously inside WalReplicaState.persist().
            // Advance only the peers while that exact durability completion is
            // blocked, matching a slow fsync without pausing unrelated work.
            var round: usize = 0;
            while (round < self.peer_rounds) : (round += 1) {
                try cluster.stepAllExcept(self.node_index);
                try self.observePeerLeadership(cluster);
            }
        }

        fn observePeerLeadership(
            self: *@This(),
            cluster: *MetadataHttpClusterVopr,
        ) !void {
            var observed_leader_node_id: u64 = 0;
            for (0..cluster.cluster.nodes.len) |index| {
                if (index == self.node_index) continue;
                const status = cluster.cluster.node(index).raftStatus(4972) orelse continue;
                if (status.soft.role != .leader) continue;
                const node_id = cluster.cluster.configs[index].host.http.host.local_node_id;
                if (observed_leader_node_id != 0 and observed_leader_node_id != node_id) {
                    return error.MultiplePersistenceStallPeerLeaders;
                }
                observed_leader_node_id = node_id;
            }
            if (observed_leader_node_id == 0 or observed_leader_node_id == self.last_leader_node_id) return;
            self.last_leader_node_id = observed_leader_node_id;
            self.leadership_changes += 1;
        }
    };

    const ReadBarrierRecorder = struct {
        const contexts = [_][]const u8{
            "issue-398-linearizable-read-0",
            "issue-398-linearizable-read-1",
            "issue-398-linearizable-read-2",
            "issue-398-linearizable-read-3",
        };

        completed_mask: u8 = 0,

        fn observer(self: *@This()) raft_state_machine.ReadStateObserver {
            return .{
                .ptr = self,
                .vtable = &.{ .on_read_states = onReadStates },
            };
        }

        fn onReadStates(ptr: *anyopaque, group_id: u64, read_states: []const raft_engine.core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (group_id != 4972) return;
            for (read_states) |read_state| {
                for (contexts, 0..) |context, index| {
                    if (!std.mem.eql(u8, read_state.request_ctx, context)) continue;
                    self.completed_mask |= @as(u8, 1) << @intCast(index);
                }
            }
        }

        fn completed(self: *const @This(), index: usize) bool {
            return self.completed_mask & (@as(u8, 1) << @intCast(index)) != 0;
        }

        fn allCompleted(self: *const @This()) bool {
            const expected_mask = (@as(u8, 1) << contexts.len) - 1;
            return self.completed_mask == expected_mask;
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-ready-stall-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-ready-stall-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-ready-stall-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-ready-stall-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-ready-stall-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-ready-stall-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    var configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4972, root_a, cat_a),
        makeHostVoprConfig(2, 4972, root_b, cat_b),
        makeHostVoprConfig(3, 4972, root_c, cat_c),
    };
    var persistence_stalls = [_]PersistenceStall{
        .{ .node_index = 0 },
        .{ .node_index = 1 },
        .{ .node_index = 2 },
    };
    for (&configs, 0..) |*config, index| {
        config.host.http.host.replica_state_backend = .wal;
        config.host.wal_replica_state.wal.artificial_sync_delay_ns = 1;
        config.host.wal_replica_state.wal.commit_scheduler = persistence_stalls[index].scheduler();
    }

    var read_barriers = [_]ReadBarrierRecorder{ .{}, .{}, .{} };
    var deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };
    for (&deps, 0..) |*dep, index| dep.host.read_state_observer = read_barriers[index].observer();

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4972, configs[0..], deps[0..]);
    defer cluster.deinit();
    for (&persistence_stalls) |*stall| stall.cluster = &cluster;
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const stalled_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    persistence_stalls[stalled_leader].last_leader_node_id =
        cluster.cluster.configs[stalled_leader].host.http.host.local_node_id;

    persistence_stalls[stalled_leader].armed = true;
    try cluster.node(stalled_leader).upsertStore(.{
        .store_id = 398,
        .node_id = cluster.cluster.configs[stalled_leader].host.http.host.local_node_id,
        .role = "persistence-stall-probe",
        .live = true,
    });

    var rounds: usize = 0;
    while (rounds < 12 and !persistence_stalls[stalled_leader].fired) : (rounds += 1) try cluster.stepAll();
    try std.testing.expect(persistence_stalls[stalled_leader].fired);

    const recovered_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    try std.testing.expect(recovered_leader != stalled_leader);

    rounds = 0;
    while (rounds < 24) : (rounds += 1) try cluster.stepAll();
    const stable_status = cluster.cluster.node(recovered_leader).raftStatus(4972) orelse return error.MissingRaftStatus;
    try std.testing.expect(stable_status.soft.role == .leader);
    const stable_term = stable_status.hard.current_term;
    try persistence_stalls[stalled_leader].observePeerLeadership(&cluster);
    try std.testing.expectEqual(@as(usize, 1), persistence_stalls[stalled_leader].leadership_changes);
    try std.testing.expectEqual(
        cluster.cluster.configs[recovered_leader].host.http.host.local_node_id,
        persistence_stalls[stalled_leader].last_leader_node_id,
    );

    const lease_status = try cluster.node(recovered_leader).metadataStatus();
    try std.testing.expect(lease_status.reconcile_lease_held_by_local);
    try std.testing.expectEqual(
        cluster.cluster.configs[recovered_leader].host.http.host.local_node_id,
        lease_status.reconcile_lease_owner_node_id,
    );
    const initial_lease_expiry_ms = lease_status.reconcile_lease_expires_at_ms;

    // Exercise more than a full 2s lease TTL. Reads are issued throughout the
    // window, every renewal is observed without a lease gap, and the leader
    // and term are checked on every control round.
    var observed_lease_renewal = false;
    rounds = 0;
    while (rounds < 32) : (rounds += 1) {
        if (rounds % 8 == 0) {
            const read_index = rounds / 8;
            if (read_index > 0) try std.testing.expect(read_barriers[recovered_leader].completed(read_index - 1));
            try cluster.cluster.node(recovered_leader).runtime.svc.requestReadIndex(
                4972,
                ReadBarrierRecorder.contexts[read_index],
            );
        }
        try cluster.stepAll();
        const round_status = cluster.cluster.node(recovered_leader).raftStatus(4972) orelse return error.MissingRaftStatus;
        try std.testing.expectEqual(stable_term, round_status.hard.current_term);
        try std.testing.expect(round_status.soft.role == .leader);

        const round_lease_status = try cluster.node(recovered_leader).metadataStatus();
        try std.testing.expect(round_lease_status.reconcile_lease_held_by_local);
        try std.testing.expectEqual(
            cluster.cluster.configs[recovered_leader].host.http.host.local_node_id,
            round_lease_status.reconcile_lease_owner_node_id,
        );
        observed_lease_renewal = observed_lease_renewal or
            round_lease_status.reconcile_lease_expires_at_ms > initial_lease_expiry_ms;
    }
    try std.testing.expect(observed_lease_renewal);
    try std.testing.expect(read_barriers[recovered_leader].allCompleted());

    for (0..3) |index| {
        const quiet_status = cluster.cluster.node(index).raftStatus(4972) orelse return error.MissingRaftStatus;
        try std.testing.expectEqual(stable_term, quiet_status.hard.current_term);
        try std.testing.expectEqual(index == recovered_leader, quiet_status.soft.role == .leader);
    }
}

test "metadata VOPR http cluster load balanced backup retries a real election" {
    var barrier_io = std.Io.Threaded.init(std.testing.allocator, .{
        .stack_size = lean_vopr_thread_stack_size,
        .async_limit = .nothing,
        .concurrent_limit = .limited(2),
    });
    defer barrier_io.deinit();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/backup-election-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/backup-election-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/backup-election-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/backup-election-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/backup-election-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/backup-election-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4973, root_a, cat_a),
        makeHostVoprConfig(2, 4973, root_b, cat_b),
        makeHostVoprConfig(3, 4973, root_c, cat_c),
    };
    var read_drivers = [_]PublicApiLinearizableReadDriver{
        .{ .node_index = 0, .request_scope = 1 },
        .{ .node_index = 1, .request_scope = 1 },
        .{ .node_index = 2, .request_scope = 1 },
    };
    var deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };
    for (&deps, 0..) |*dep, index| dep.host.read_state_observer = read_drivers[index].observer();

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4973, configs[0..], deps[0..]);
    defer cluster.deinit();
    for (&read_drivers) |*driver| driver.cluster = &cluster;
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    const initial_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    try cluster.publishClusterNodes(initial_leader);
    try cluster.publishClusterStores(initial_leader);

    try cluster.node(initial_leader).upsertTable(.{
        .table_id = 398,
        .requires_statement_timeline = true,
        .name = "docs",
        .description = "backup election integration",
        .indexes_json = api_tables.default_indexes_json,
        .placement_role = "data",
    });
    try cluster.node(initial_leader).upsertRange(.{
        .group_id = 4974,
        .table_id = 398,
        .start_key = "",
        .end_key = null,
    });
    var rounds: usize = 0;
    while (rounds < 8) : (rounds += 1) try cluster.stepAll();
    const ConcurrentBarrierWorker = struct {
        driver: *PublicApiLinearizableReadDriver,
        start: *std.Io.Event,
        entered: *std.atomic.Value(u32),
        completed: *std.atomic.Value(u32),
        proof: ?PublicApiLinearizableReadProof = null,
        failure: ?anyerror = null,

        fn run(self: *@This()) void {
            self.start.waitUncancelable(std.Options.debug_io);
            _ = self.entered.fetchAdd(1, .acq_rel);
            self.proof = self.driver.ensure() catch |err| {
                self.failure = err;
                _ = self.completed.fetchAdd(1, .acq_rel);
                return;
            };
            _ = self.completed.fetchAdd(1, .acq_rel);
        }
    };
    var start: std.Io.Event = .unset;
    var entered = std.atomic.Value(u32).init(0);
    var completed = std.atomic.Value(u32).init(0);
    var external_barrier = ConcurrentBarrierWorker{
        .driver = &read_drivers[initial_leader],
        .start = &start,
        .entered = &entered,
        .completed = &completed,
    };
    var internal_barrier = ConcurrentBarrierWorker{
        .driver = &cluster.linearizable_read_drivers[initial_leader],
        .start = &start,
        .entered = &entered,
        .completed = &completed,
    };

    // Hold the cluster lane until both independent drivers attempt their
    // barriers. This deterministically proves that per-driver mutexes cannot
    // bypass the shared scheduler gate, then lets both requests complete.
    cluster.scheduler_gate.lock();
    var scheduler_locked = true;
    defer if (scheduler_locked) cluster.scheduler_gate.unlock();
    const baseline_contentions = cluster.scheduler_gate.contentions.load(.acquire);
    var external_thread = try barrier_io.io().concurrent(
        ConcurrentBarrierWorker.run,
        .{&external_barrier},
    );
    var internal_thread = barrier_io.io().concurrent(
        ConcurrentBarrierWorker.run,
        .{&internal_barrier},
    ) catch |err| {
        start.set(std.Options.debug_io);
        cluster.scheduler_gate.unlock();
        scheduler_locked = false;
        external_thread.await(barrier_io.io());
        return err;
    };
    start.set(std.Options.debug_io);
    const concurrent_barrier_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while ((entered.load(.acquire) != 2 or
        cluster.scheduler_gate.contentions.load(.acquire) < baseline_contentions + 2) and
        platform_time.monotonicNs() < concurrent_barrier_deadline)
    {
        platform_clock.Clock.real().sleepMs(1);
    }
    const both_barriers_entered = entered.load(.acquire) == 2;
    const both_barriers_contended = cluster.scheduler_gate.contentions.load(.acquire) >= baseline_contentions + 2;
    const both_barriers_blocked = completed.load(.acquire) == 0;
    cluster.scheduler_gate.unlock();
    scheduler_locked = false;
    external_thread.await(barrier_io.io());
    internal_thread.await(barrier_io.io());

    try std.testing.expect(both_barriers_entered);
    try std.testing.expect(both_barriers_contended);
    try std.testing.expect(both_barriers_blocked);
    try std.testing.expect(external_barrier.failure == null);
    try std.testing.expect(internal_barrier.failure == null);
    const initial_barrier_proof = external_barrier.proof orelse return error.TestUnexpectedResult;
    const internal_barrier_proof = internal_barrier.proof orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(initial_leader, initial_barrier_proof.node_index);
    try std.testing.expectEqual(initial_leader, internal_barrier_proof.node_index);
    try std.testing.expectEqual(
        initial_leader,
        (try initial_barrier_proof.authoritativeNode(&cluster)).index,
    );

    var node_config = try common_config.Config.parseFromSlice(std.testing.allocator,
        \\{
        \\  "connections": {
        \\    "test-backups": {
        \\      "kind": "external_io",
        \\      "capabilities": ["backup.write", "restore.read"],
        \\      "external_io": { "protocol": "filesystem", "root": "/" }
        \\    }
        \\  }
        \\}
    );
    defer node_config.deinit();

    var db_paths: [3][]u8 = undefined;
    var dbs: [3]db_mod.DB = undefined;
    var db_count: usize = 0;
    defer {
        for (dbs[0..db_count]) |*db| db.close();
        for (db_paths[0..db_count]) |path| std.testing.allocator.free(path);
    }
    var writes: [3]api_table_writes.BoundTableWriteSource = undefined;
    for (0..3) |index| {
        db_paths[index] = try std.fmt.allocPrint(
            std.testing.allocator,
            ".zig-cache/tmp/{s}/backup-election-db-{d}",
            .{ tmp.sub_path, index },
        );
        dbs[index] = try db_mod.DB.open(std.testing.allocator, db_paths[index], .{});
        db_count += 1;
        try dbs[index].batch(.{
            .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }},
            .timestamp_ns = 1,
        });
        writes[index] = api_table_writes.BoundTableWriteSource.init("docs", &dbs[index]);
    }

    var http_io = std.Io.Threaded.init(leanVoprHttpAllocator(), .{ .stack_size = lean_vopr_thread_stack_size });
    defer http_io.deinit();
    var status_sources: [3]PublicApiStatusSource = undefined;
    var servers: [3]api_http_server.ApiHttpServer = undefined;
    var listeners: [3]api_http_test_runtime.Runtime = undefined;
    var started: usize = 0;
    defer {
        for (listeners[0..started]) |*listener| listener.deinit();
        for (servers[0..started]) |*server| server.deinit();
    }
    for (0..3) |index| {
        status_sources[index] = .{
            .node = cluster.node(index),
            .linearizable_read_driver = &read_drivers[index],
        };
        servers[index] = api_http_server.ApiHttpServer.initForTestingWithRequestAllocator(
            std.testing.allocator,
            leanVoprHttpAllocator(),
            .{ .node_config = &node_config },
            status_sources[index].iface(),
            null,
            writes[index].source(),
        );
        listeners[index] = try api_http_test_runtime.Runtime.startShared(
            leanVoprHttpAllocator(),
            http_io.io(),
            &servers[index],
        );
        started += 1;
    }
    var api_base_uris: [3][]u8 = undefined;
    var uri_count: usize = 0;
    defer for (api_base_uris[0..uri_count]) |uri| std.testing.allocator.free(uri);
    for (0..3) |index| {
        api_base_uris[index] = try listeners[index].baseUri(std.testing.allocator);
        uri_count += 1;
    }
    var client_executor: std_http_executor.StdHttpExecutor = undefined;
    client_executor.initSharedInPlace(std.heap.page_allocator, .{}, &http_io);
    defer client_executor.deinit();
    var client = api_http_client.ApiHttpClient.init(std.heap.page_allocator, client_executor.executor());
    _ = client.withInternalServiceAuth(vopr_internal_service_secret, "metadata-vopr");

    const initial_leader_node_id = cluster.cluster.configs[initial_leader].host.http.host.local_node_id;
    try cluster.virtual_network.partitionNode(initial_leader_node_id);
    defer cluster.virtual_network.healNode(initial_leader_node_id);

    var ordered_endpoints: [3][]const u8 = undefined;
    ordered_endpoints[0] = api_base_uris[initial_leader];
    var next_endpoint: usize = 1;
    for (0..3) |index| {
        if (index == initial_leader) continue;
        ordered_endpoints[next_endpoint] = api_base_uris[index];
        next_endpoint += 1;
    }

    const backup_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/backup-election-output", .{tmp.sub_path});
    defer std.testing.allocator.free(backup_root);
    const cwd = try std.process.currentPathAlloc(std.testing.io, std.testing.allocator);
    defer std.testing.allocator.free(cwd);
    const backup_root_abs = try std.fs.path.resolve(std.testing.allocator, &.{ cwd, backup_root });
    defer std.testing.allocator.free(backup_root_abs);
    const location_uri = try std.fmt.allocPrint(std.testing.allocator, "file://{s}", .{backup_root_abs});
    defer std.testing.allocator.free(location_uri);
    const backup_body = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"backup_id\":\"election-snap\",\"location\":\"{s}\",\"connection\":\"test-backups\",\"table_names\":[\"docs\"]}}",
        .{location_uri},
    );
    defer std.testing.allocator.free(backup_body);

    var backup_response = try client.fetchClusterBackupFromEndpoints(&ordered_endpoints, backup_body);
    defer backup_response.deinit(std.heap.page_allocator);
    try std.testing.expect(backup_response.attempts > 1);
    const elected_leader = (try cluster.waitForMetadataLeader(32)) orelse return error.TestExpectedEqual;
    try std.testing.expect(elected_leader != initial_leader);
    // A completed barrier remains bound to the node and term that produced
    // it. It must fail closed after a handoff instead of authorizing a capture
    // from the newly elected leader, which has not completed this request.
    try std.testing.expectError(error.NotLeader, initial_barrier_proof.authoritativeNode(&cluster));

    var manifest = try backups_api.readClusterManifest(std.testing.allocator, backup_root_abs, "election-snap");
    defer manifest.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), manifest.tables.len);
    try std.testing.expectEqualStrings("docs", manifest.tables[0].name);

    // Inject authority loss after the atomic topology entry is committed and
    // applied but before the caller receives success. The exact simulation
    // source must preserve the ambiguous outcome instead of replaying the
    // destructive operation, while the committed table and all of its ranges
    // disappear together.
    cluster.metadata_proposal_post_apply_failure = error.NotLeader;
    try std.testing.expectError(
        error.MetadataMutationOutcomeUnknown,
        status_sources[elected_leader].iface().dropTableExact(std.testing.allocator, "docs"),
    );
    try std.testing.expect(cluster.metadata_proposal_post_apply_failure == null);
    const projected_tables = try cluster.node(elected_leader).listProjectedTables(std.testing.allocator);
    defer cluster.node(elected_leader).freeProjectedTables(std.testing.allocator, projected_tables);
    try std.testing.expectEqual(@as(usize, 0), projected_tables.len);
    const projected_ranges = try cluster.node(elected_leader).listProjectedRanges(std.testing.allocator);
    defer cluster.node(elected_leader).freeProjectedRanges(std.testing.allocator, projected_ranges);
    try std.testing.expectEqual(@as(usize, 0), projected_ranges.len);
}

test "metadata VOPR http cluster skips reconcile work without lease ownership" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-no-lease-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-no-lease-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-no-lease-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-no-lease-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4971, root_a, cat_a),
        makeHostVoprConfig(2, 4971, root_b, cat_b),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4971, configs[0..], deps[0..]);
    defer cluster.deinit();
    try cluster.startAll();
    defer cluster.stopAll();
    try cluster.bootstrapMetadataReplicas();
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try workflow.controlLoop().stateRef().tableManager().upsertTable(.{
        .table_id = 77,
        .name = "docs",
        .desired_replica_count = 1,
        .min_ranges = 1,
    });
    try workflow.controlLoop().stateRef().tableManager().upsertRange(.{
        .group_id = 7701,
        .table_id = 77,
        .start_key = "doc:a",
        .end_key = "doc:z",
    });

    try std.testing.expect((try cluster.node(0).reconcileOnceIfLeaseHeld(workflow.controlLoop())) == null);
    try std.testing.expect((try cluster.node(1).reconcileOnceIfLeaseHeld(workflow.controlLoop())) == null);

    const status = try cluster.node(0).metadataStatus();
    try std.testing.expect(status.reconcile_lease_enabled);
    try std.testing.expect(!status.reconcile_lease_held_by_local);
    try std.testing.expectEqual(@as(u64, 0), status.reconcile_lease_owner_node_id);

    const projected_tables = try cluster.node(0).listProjectedTables(std.testing.allocator);
    defer cluster.node(0).freeProjectedTables(std.testing.allocator, projected_tables);
    try std.testing.expectEqual(@as(usize, 0), projected_tables.len);
}

test "metadata VOPR http cluster rebalances away from high lease pressure" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pressure-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pressure-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pressure-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pressure-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pressure-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pressure-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 4960, root_a, cat_a),
        makeHostVoprConfig(2, 4960, root_b, cat_b),
        makeHostVoprConfig(3, 4960, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 4960, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 950, .lease_pressure = 5, .read_load = 10, .write_load = 8 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900, .lease_pressure = 8, .read_load = 12, .write_load = 8 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 880, .lease_pressure = 12, .read_load = 18, .write_load = 10 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 5301,
        .table_id = 53,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 53,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);

    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5301, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(5301));

    const stable_fingerprint = metadata_table_manager.voterSetFingerprint(&.{ 1, 2 }, null);
    try std.testing.expectEqual(@as(usize, 3), try cluster.node(leader_index).reportStoreStatuses(&.{
        .{
            .store_id = 1,
            .live = true,
            .health_class = "healthy",
            .capacity_bytes = 1024,
            .available_bytes = 950,
            .lease_pressure = 96,
            .read_load = 200,
            .write_load = 140,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 5301,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 2,
                .voter_set_known = true,
                .voter_set_fingerprint = stable_fingerprint,
            }})[0..]),
        },
        .{
            .store_id = 2,
            .live = true,
            .health_class = "healthy",
            .capacity_bytes = 1024,
            .available_bytes = 900,
            .lease_pressure = 8,
            .read_load = 12,
            .write_load = 8,
            .group_statuses = @constCast((&[_]metadata_table_manager.GroupStatusReport{.{
                .group_id = 5301,
                .local_voter = true,
                .voter_count = 2,
                .voter_set_known = true,
                .voter_set_fingerprint = stable_fingerprint,
            }})[0..]),
        },
        .{ .store_id = 3, .live = true, .health_class = "healthy", .capacity_bytes = 1024, .available_bytes = 880, .lease_pressure = 12, .read_load = 18, .write_load = 10 },
    }));
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expectEqual(@as(usize, 0), summary.repair_placement_groups);
    try std.testing.expectEqual(@as(usize, 1), summary.rebalance_placement_groups);
    const status = try cluster.node(leader_index).metadataStatus();
    try std.testing.expectEqual(@as(usize, 0), status.rebalance_placement_groups);
    try std.testing.expectEqual(@as(usize, 0), status.repair_placement_groups);
    try std.testing.expectEqual(@as(usize, 1), status.overloaded_stores);
    var admin_snapshot = try cluster.node(leader_index).adminSnapshot();
    defer cluster.node(leader_index).freeAdminSnapshot(&admin_snapshot);
    try std.testing.expectEqual(status.rebalance_placement_groups, admin_snapshot.status.rebalance_placement_groups);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 0, 5301, .absent, 40));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5301, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 5301, .active, 40));
}

test "metadata VOPR http cluster repairs replica count after store recovery" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-repair-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-repair-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-repair-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-repair-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-repair-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-repair-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5000, root_a, cat_a),
        makeHostVoprConfig(2, 5000, root_b, cat_b),
        makeHostVoprConfig(3, 5000, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5000, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 700 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 5101,
        .table_id = 51,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    const create_summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 51,
        .name = "docs",
        .desired_replica_count = 3,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);
    try std.testing.expectEqual(@as(usize, 2), create_summary.placement_upserts);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5101, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(5101));

    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 800 });
    try cluster.stepAll();

    const repair_summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    // Adding the missing voter updates the new learner and both retained
    // voters so every placement carries the same expanded peer set.
    try std.testing.expectEqual(@as(usize, 3), repair_summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), repair_summary.placement_removals);
    try std.testing.expectEqual(@as(usize, 1), repair_summary.repair_placement_groups);
    try std.testing.expectEqual(@as(usize, 0), repair_summary.rebalance_placement_groups);
    const repair_status = try cluster.node(leader_index).metadataStatus();
    try std.testing.expectEqual(@as(usize, 0), repair_status.repair_placement_groups);
    try std.testing.expectEqual(@as(usize, 0), repair_status.rebalance_placement_groups);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 5101, .active, 40));

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var active_count: usize = 0;
    for (intents) |intent| {
        if (intent.record.group_id == 5101) active_count += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), active_count);
}

test "metadata VOPR http cluster spreads multi-range placement across stores" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-spread-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-spread-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-spread-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-spread-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-spread-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-spread-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5100, root_a, cat_a),
        makeHostVoprConfig(2, 5100, root_b, cat_b),
        makeHostVoprConfig(3, 5100, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5100, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 850 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 800 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{
        .{
            .group_id = 5201,
            .table_id = 52,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 5202,
            .table_id = 52,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    };
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 52,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 2,
    }, initial_ranges[0..], 32);

    _ = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try cluster.stepAll();

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var counts = [_]usize{ 0, 0, 0 };
    var group_5201: usize = 0;
    var group_5202: usize = 0;
    for (intents) |intent| {
        if (intent.record.group_id != 5201 and intent.record.group_id != 5202) continue;
        if (intent.record.group_id == 5201) group_5201 += 1;
        if (intent.record.group_id == 5202) group_5202 += 1;
        if (intent.record.local_node_id >= 1 and intent.record.local_node_id <= 3) {
            counts[intent.record.local_node_id - 1] += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 2), group_5201);
    try std.testing.expectEqual(@as(usize, 2), group_5202);
    try std.testing.expect(counts[0] > 0);
    try std.testing.expect(counts[1] > 0);
    try std.testing.expect(counts[2] > 0);
}

test "metadata VOPR http cluster preserves valid placement when a better store appears" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-sticky-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-sticky-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-sticky-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-sticky-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-sticky-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-sticky-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5200, root_a, cat_a),
        makeHostVoprConfig(2, 5200, root_b, cat_b),
        makeHostVoprConfig(3, 5200, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5200, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 700 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const initial_ranges = [_]metadata_table_manager.RangeRecord{.{
        .group_id = 5301,
        .table_id = 53,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }};
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 53,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, initial_ranges[0..], 32);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5301, .active, 1));

    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 0), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.active, cluster.node(0).status(5301));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.active, cluster.node(1).status(5301));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(5301));
}

test "metadata VOPR http cluster rotates replica pairs across tables and ranges" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pairs-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pairs-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pairs-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pairs-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pairs-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-pairs-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5300, root_a, cat_a),
        makeHostVoprConfig(2, 5300, root_b, cat_b),
        makeHostVoprConfig(3, 5300, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5300, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 850 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 54,
        .name = "docs_a",
        .desired_replica_count = 2,
        .min_ranges = 2,
    }, &.{
        .{
            .group_id = 5401,
            .table_id = 54,
            .start_key = "doc:a",
            .end_key = "doc:m",
        },
        .{
            .group_id = 5402,
            .table_id = 54,
            .start_key = "doc:m",
            .end_key = "doc:z",
        },
    }, 32);
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 55,
        .name = "docs_b",
        .desired_replica_count = 2,
        .min_ranges = 2,
    }, &.{
        .{
            .group_id = 5501,
            .table_id = 55,
            .start_key = "item:a",
            .end_key = "item:m",
        },
        .{
            .group_id = 5502,
            .table_id = 55,
            .start_key = "item:m",
            .end_key = "item:z",
        },
    }, 32);

    try cluster.stepAll();

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);

    var pairs = std.AutoHashMapUnmanaged(u128, usize).empty;
    defer pairs.deinit(std.testing.allocator);
    for ([_]u64{ 5401, 5402, 5501, 5502 }) |group_id| {
        var peers = std.ArrayListUnmanaged(u64).empty;
        defer peers.deinit(std.testing.allocator);
        for (intents) |intent| {
            if (intent.record.group_id != group_id) continue;
            try peers.append(std.testing.allocator, intent.record.local_node_id);
        }
        try std.testing.expectEqual(@as(usize, 2), peers.items.len);
        const lo = @min(peers.items[0], peers.items[1]);
        const hi = @max(peers.items[0], peers.items[1]);
        const entry = try pairs.getOrPut(std.testing.allocator, (@as(u128, hi) << 64) | @as(u128, lo));
        if (!entry.found_existing) entry.value_ptr.* = 0;
        entry.value_ptr.* += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), pairs.count());
    var it = pairs.iterator();
    while (it.next()) |entry| {
        try std.testing.expect(entry.value_ptr.* <= 2);
    }
}

test "metadata VOPR http cluster rebalances one table while preserving another valid placement" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-rebalance-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-rebalance-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-rebalance-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-rebalance-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-rebalance-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-rebalance-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5400, root_a, cat_a),
        makeHostVoprConfig(2, 5400, root_b, cat_b),
        makeHostVoprConfig(3, 5400, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5400, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 850 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 800 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 56,
        .name = "docs_a",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 5601,
        .table_id = 56,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }}, 32);
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 57,
        .name = "docs_b",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 5702,
        .table_id = 57,
        .start_key = "item:a",
        .end_key = "item:z",
    }}, 32);

    const intents_before = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents_before);
    var before_5702 = std.ArrayListUnmanaged(u64).empty;
    defer before_5702.deinit(std.testing.allocator);
    for (intents_before) |intent| {
        if (intent.record.group_id == 5702) try before_5702.append(std.testing.allocator, intent.record.local_node_id);
    }
    try std.testing.expectEqual(@as(usize, 2), before_5702.items.len);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 0 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 1, 5601, .absent, 40));

    const intents_after = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents_after);
    var after_5601 = std.ArrayListUnmanaged(u64).empty;
    defer after_5601.deinit(std.testing.allocator);
    var after_5702 = std.ArrayListUnmanaged(u64).empty;
    defer after_5702.deinit(std.testing.allocator);
    for (intents_after) |intent| {
        if (intent.record.group_id == 5601) try after_5601.append(std.testing.allocator, intent.record.local_node_id);
        if (intent.record.group_id == 5702) try after_5702.append(std.testing.allocator, intent.record.local_node_id);
    }
    try std.testing.expectEqual(@as(usize, 2), after_5601.items.len);
    try std.testing.expectEqual(@as(usize, 2), after_5702.items.len);
    try std.testing.expect(!std.mem.containsAtLeast(u64, after_5601.items, 1, &.{2}));
    std.mem.sort(u64, before_5702.items, {}, std.sort.asc(u64));
    std.mem.sort(u64, after_5702.items, {}, std.sort.asc(u64));
    try std.testing.expectEqualSlices(u64, before_5702.items, after_5702.items);

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var saw_5601_1 = false;
    var saw_5601_3 = false;
    var saw_5702_1 = false;
    var saw_5702_3 = false;
    for (intents) |intent| {
        switch (intent.record.group_id) {
            5601 => {
                if (intent.record.local_node_id == 1) saw_5601_1 = true;
                if (intent.record.local_node_id == 3) saw_5601_3 = true;
                try std.testing.expect(intent.record.local_node_id != 2);
            },
            5702 => {
                if (intent.record.local_node_id == 1) saw_5702_1 = true;
                if (intent.record.local_node_id == 3) saw_5702_3 = true;
                try std.testing.expect(intent.record.local_node_id != 2);
            },
            else => {},
        }
    }
    try std.testing.expect(saw_5601_1);
    try std.testing.expect(saw_5601_3);
    try std.testing.expect(saw_5702_1);
    try std.testing.expect(saw_5702_3);
}

test "metadata VOPR http cluster prefers healthy stores before degraded ones" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-health-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-health-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-health-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-health-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-health-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-health-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5500, root_a, cat_a),
        makeHostVoprConfig(2, 5500, root_b, cat_b),
        makeHostVoprConfig(3, 5500, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5500, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .health_class = "degraded", .live = true, .capacity_bytes = 1024, .available_bytes = 980 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 700 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 650 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 58,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 5801,
        .table_id = 58,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }}, 32);

    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(0).status(5801));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 5801, .active, 1));

    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .health_class = "healthy", .live = true, .capacity_bytes = 1024, .available_bytes = 0 });
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    // The degraded store is a last-resort target. It may join the expanded
    // membership, but it cannot pass the healthy-target cutover gate, so the
    // healthy source must remain serving until target health recovers.
    try std.testing.expect(try cluster.waitForNodeGroupStatus(0, 5801, .active, 40));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 5801, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 5801, .active, 1));

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var saw_degraded_target = false;
    var saw_draining_source = false;
    for (intents) |intent| {
        if (intent.record.group_id != 5801) continue;
        if (intent.record.local_node_id == 1 and intent.serving_state == .bootstrapping) saw_degraded_target = true;
        if (intent.record.local_node_id == 2 and intent.serving_state == .draining) saw_draining_source = true;
    }
    try std.testing.expect(saw_degraded_target);
    try std.testing.expect(saw_draining_source);
}

test "metadata VOPR http cluster prefers cross-domain placement for a range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-domain-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-domain-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-domain-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-domain-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-domain-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-domain-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5600, root_a, cat_a),
        makeHostVoprConfig(2, 5600, root_b, cat_b),
        makeHostVoprConfig(3, 5600, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5600, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .failure_domain = "rack-a", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .failure_domain = "rack-a", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 600 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 59,
        .name = "docs",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 5901,
        .table_id = 59,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }}, 32);

    try std.testing.expect(try cluster.waitForNodeGroupStatus(2, 5901, .active, 32));
    const other_on_a = try cluster.waitForNodeGroupStatus(0, 5901, .active, 1) or try cluster.waitForNodeGroupStatus(1, 5901, .active, 1);
    try std.testing.expect(other_on_a);

    const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
    var saw_three = false;
    var saw_one_or_two = false;
    for (intents) |intent| {
        if (intent.record.group_id != 5901) continue;
        if (intent.record.local_node_id == 3) saw_three = true;
        if (intent.record.local_node_id == 1 or intent.record.local_node_id == 2) saw_one_or_two = true;
    }
    try std.testing.expect(saw_three);
    try std.testing.expect(saw_one_or_two);
}

test "metadata VOPR http cluster mixes health domain and minimal-movement policy" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-policy-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-policy-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-policy-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-policy-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-policy-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-mixed-policy-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5700, root_a, cat_a),
        makeHostVoprConfig(2, 5700, root_b, cat_b),
        makeHostVoprConfig(3, 5700, root_c, cat_c),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5700, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "data", .health_class = "healthy", .failure_domain = "rack-a", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .health_class = "healthy", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "data", .health_class = "healthy", .failure_domain = "rack-c", .live = true, .capacity_bytes = 1024, .available_bytes = 850 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 60,
        .name = "docs_a",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 6001,
        .table_id = 60,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }}, 32);
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 61,
        .name = "docs_b",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 6101,
        .table_id = 61,
        .start_key = "item:a",
        .end_key = "item:z",
    }}, 32);

    const intents_before = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents_before);
    var before_6001 = std.ArrayListUnmanaged(u64).empty;
    defer before_6001.deinit(std.testing.allocator);
    var before_6101 = std.ArrayListUnmanaged(u64).empty;
    defer before_6101.deinit(std.testing.allocator);
    for (intents_before) |intent| {
        if (intent.record.group_id == 6001) try before_6001.append(std.testing.allocator, intent.record.local_node_id);
        if (intent.record.group_id == 6101) try before_6101.append(std.testing.allocator, intent.record.local_node_id);
    }
    try std.testing.expectEqual(@as(usize, 2), before_6001.items.len);
    try std.testing.expectEqual(@as(usize, 2), before_6101.items.len);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "data", .health_class = "degraded", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 0 });
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 1, 6001, .absent, 40));

    const intents_after = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
    defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents_after);
    var after_6001 = std.ArrayListUnmanaged(u64).empty;
    defer after_6001.deinit(std.testing.allocator);
    var after_6101 = std.ArrayListUnmanaged(u64).empty;
    defer after_6101.deinit(std.testing.allocator);
    for (intents_after) |intent| {
        if (intent.record.group_id == 6001) try after_6001.append(std.testing.allocator, intent.record.local_node_id);
        if (intent.record.group_id == 6101) try after_6101.append(std.testing.allocator, intent.record.local_node_id);
    }
    try std.testing.expectEqual(@as(usize, 2), after_6001.items.len);
    try std.testing.expectEqual(@as(usize, 2), after_6101.items.len);
    try std.testing.expect(!std.mem.containsAtLeast(u64, after_6001.items, 1, &.{2}));
    std.mem.sort(u64, before_6101.items, {}, std.sort.asc(u64));
    std.mem.sort(u64, after_6101.items, {}, std.sort.asc(u64));
    try std.testing.expectEqualSlices(u64, before_6101.items, after_6101.items);
}

test "metadata VOPR http cluster respects table placement roles under churn" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();
    var store_d = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_d.deinit();
    var store_e = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_e.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3, 4, 5 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3, 4, 5 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3, 4, 5 } };
    var factory_d = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_d, .peers = &.{ 1, 2, 3, 4, 5 } };
    var factory_e = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_e, .peers = &.{ 1, 2, 3, 4, 5 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const root_d = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-d", .{tmp.sub_path});
    defer std.testing.allocator.free(root_d);
    const root_e = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-e", .{tmp.sub_path});
    defer std.testing.allocator.free(root_e);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);
    const cat_d = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-d.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_d);
    const cat_e = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-e.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_e);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5800, root_a, cat_a),
        makeHostVoprConfig(2, 5800, root_b, cat_b),
        makeHostVoprConfig(3, 5800, root_c, cat_c),
        makeHostVoprConfig(4, 5800, root_d, cat_d),
        makeHostVoprConfig(5, 5800, root_e, cat_e),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
        makeHostVoprDeps(&factory_d),
        makeHostVoprDeps(&factory_e),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5800, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "hot", .health_class = "healthy", .failure_domain = "rack-a", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "hot", .health_class = "healthy", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "cold", .health_class = "healthy", .failure_domain = "rack-a", .live = true, .capacity_bytes = 1024, .available_bytes = 920 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 4, .node_id = 4, .role = "cold", .health_class = "healthy", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 880 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 5, .node_id = 5, .role = "hot", .health_class = "healthy", .failure_domain = "rack-c", .live = true, .capacity_bytes = 1024, .available_bytes = 300 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 62,
        .name = "hot_docs",
        .placement_role = "hot",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 6201,
        .table_id = 62,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }}, 32);
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 63,
        .name = "cold_docs",
        .placement_role = "cold",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 6301,
        .table_id = 63,
        .start_key = "item:a",
        .end_key = "item:z",
    }}, 32);

    try cluster.stepAll();
    {
        const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
        defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
        var hot_count: usize = 0;
        var cold_count: usize = 0;
        var saw_hot_3 = false;
        var saw_hot_4 = false;
        var saw_cold_3 = false;
        var saw_cold_4 = false;
        var saw_cold_5 = false;
        for (intents) |intent| {
            if (intent.record.group_id == 6201) {
                hot_count += 1;
                if (intent.record.local_node_id == 3) saw_hot_3 = true;
                if (intent.record.local_node_id == 4) saw_hot_4 = true;
            }
            if (intent.record.group_id == 6301) {
                cold_count += 1;
                if (intent.record.local_node_id == 3) saw_cold_3 = true;
                if (intent.record.local_node_id == 4) saw_cold_4 = true;
                if (intent.record.local_node_id == 5) saw_cold_5 = true;
            }
        }
        try std.testing.expectEqual(@as(usize, 2), hot_count);
        try std.testing.expect(!saw_hot_3);
        try std.testing.expect(!saw_hot_4);
        try std.testing.expectEqual(@as(usize, 2), cold_count);
        try std.testing.expect(saw_cold_3);
        try std.testing.expect(saw_cold_4);
        try std.testing.expect(!saw_cold_5);
    }

    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "hot", .health_class = "degraded", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 0 });
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 1, 6201, .absent, 40));
    {
        const intents = try cluster.node(leader_index).listProjectedPlacementIntents(std.testing.allocator);
        defer cluster.node(leader_index).freeProjectedPlacementIntents(std.testing.allocator, intents);
        var saw_hot_1 = false;
        var saw_hot_2 = false;
        var saw_hot_5 = false;
        var saw_cold_3 = false;
        var saw_cold_4 = false;
        var saw_cold_5 = false;
        for (intents) |intent| {
            if (intent.record.group_id == 6201) {
                if (intent.record.local_node_id == 1) saw_hot_1 = true;
                if (intent.record.local_node_id == 2) saw_hot_2 = true;
                if (intent.record.local_node_id == 5) saw_hot_5 = true;
            }
            if (intent.record.group_id == 6301) {
                if (intent.record.local_node_id == 3) saw_cold_3 = true;
                if (intent.record.local_node_id == 4) saw_cold_4 = true;
                if (intent.record.local_node_id == 5) saw_cold_5 = true;
            }
        }
        try std.testing.expect(saw_hot_1);
        try std.testing.expect(!saw_hot_2);
        try std.testing.expect(saw_hot_5);
        try std.testing.expect(saw_cold_3);
        try std.testing.expect(saw_cold_4);
        try std.testing.expect(!saw_cold_5);
    }
}

test "metadata VOPR http cluster repairs only when a matching placement role appears" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();
    var store_d = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_d.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3, 4 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3, 4 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3, 4 } };
    var factory_d = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_d, .peers = &.{ 1, 2, 3, 4 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const root_d = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-d", .{tmp.sub_path});
    defer std.testing.allocator.free(root_d);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);
    const cat_d = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-role-repair-d.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_d);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 5900, root_a, cat_a),
        makeHostVoprConfig(2, 5900, root_b, cat_b),
        makeHostVoprConfig(3, 5900, root_c, cat_c),
        makeHostVoprConfig(4, 5900, root_d, cat_d),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
        makeHostVoprDeps(&factory_d),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 5900, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "hot", .health_class = "healthy", .failure_domain = "rack-a", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "cold", .health_class = "healthy", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "cold", .health_class = "healthy", .failure_domain = "rack-c", .live = true, .capacity_bytes = 1024, .available_bytes = 850 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    const create_summary = try createActiveTableRangesWithSummary(&workflow, &cluster, leader_index, .{
        .table_id = 64,
        .name = "hot_docs",
        .placement_role = "hot",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 6401,
        .table_id = 64,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }}, 40);

    try std.testing.expectEqual(@as(usize, 1), create_summary.placement_upserts);
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(1).status(6401));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(6401));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(3).status(6401));

    try cluster.node(leader_index).upsertStore(.{ .store_id = 4, .node_id = 4, .role = "hot", .health_class = "healthy", .failure_domain = "rack-d", .live = true, .capacity_bytes = 1024, .available_bytes = 800 });
    try cluster.stepAll();

    const repair_summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 2), repair_summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), repair_summary.placement_removals);
    try std.testing.expect(try cluster.waitForNodeGroupStatus(3, 6401, .active, 40));
}

test "metadata VOPR http cluster rebalances after store class promotion and demotion" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var store_a = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();
    var store_c = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_c.deinit();
    var store_d = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store_d.deinit();

    var factory_a = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_a, .peers = &.{ 1, 2, 3, 4 } };
    var factory_b = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_b, .peers = &.{ 1, 2, 3, 4 } };
    var factory_c = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_c, .peers = &.{ 1, 2, 3, 4 } };
    var factory_d = TestDescriptorFactory{ .alloc = std.testing.allocator, .store = &store_d, .peers = &.{ 1, 2, 3, 4 } };

    const root_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-a", .{tmp.sub_path});
    defer std.testing.allocator.free(root_a);
    const root_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-b", .{tmp.sub_path});
    defer std.testing.allocator.free(root_b);
    const root_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-c", .{tmp.sub_path});
    defer std.testing.allocator.free(root_c);
    const root_d = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-d", .{tmp.sub_path});
    defer std.testing.allocator.free(root_d);
    const cat_a = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-a.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_a);
    const cat_b = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-b.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_b);
    const cat_c = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-c.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_c);
    const cat_d = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-vopr-class-d.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(cat_d);

    const configs = [_]raft_vopr.ManagedHttpHostSimulationConfig{
        makeHostVoprConfig(1, 6000, root_a, cat_a),
        makeHostVoprConfig(2, 6000, root_b, cat_b),
        makeHostVoprConfig(3, 6000, root_c, cat_c),
        makeHostVoprConfig(4, 6000, root_d, cat_d),
    };
    const deps = [_]raft_vopr.ManagedHttpHostSimulationDeps{
        makeHostVoprDeps(&factory_a),
        makeHostVoprDeps(&factory_b),
        makeHostVoprDeps(&factory_c),
        makeHostVoprDeps(&factory_d),
    };

    var cluster = try MetadataHttpClusterVopr.init(std.testing.allocator, 6000, configs[0..], deps[0..]);
    defer cluster.deinit();
    defer cluster.stopAll();
    const leader_index = try startBootstrappedMetadataCluster(&cluster, 24, false);

    try cluster.node(leader_index).upsertStore(.{ .store_id = 1, .node_id = 1, .role = "serving", .health_class = "healthy", .failure_domain = "rack-a", .live = true, .capacity_bytes = 1024, .available_bytes = 950 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "bulk", .health_class = "healthy", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 3, .node_id = 3, .role = "archive", .health_class = "healthy", .failure_domain = "rack-c", .live = true, .capacity_bytes = 1024, .available_bytes = 850 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 4, .node_id = 4, .role = "serving", .health_class = "healthy", .failure_domain = "rack-d", .live = true, .capacity_bytes = 1024, .available_bytes = 800 });
    try cluster.stepAll();

    var workflow = metadata_table_workflow.TableWorkflow.init(std.testing.allocator);
    defer workflow.deinit();
    try createActiveTableRanges(&workflow, &cluster, leader_index, .{
        .table_id = 65,
        .name = "serving_docs",
        .placement_role = "serving",
        .desired_replica_count = 2,
        .min_ranges = 1,
    }, &.{.{
        .group_id = 6501,
        .table_id = 65,
        .start_key = "doc:a",
        .end_key = "doc:z",
    }}, 40);

    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(1).status(6501));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(6501));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(3, 6501, .active, 1));

    try cluster.node(leader_index).upsertStore(.{ .store_id = 2, .node_id = 2, .role = "serving", .health_class = "healthy", .failure_domain = "rack-b", .live = true, .capacity_bytes = 1024, .available_bytes = 900 });
    try cluster.node(leader_index).upsertStore(.{ .store_id = 4, .node_id = 4, .role = "bulk", .health_class = "healthy", .failure_domain = "rack-d", .live = true, .capacity_bytes = 1024, .available_bytes = 800 });
    try cluster.stepAll();

    const summary = try requireLeasedReconcile(cluster.node(leader_index), workflow.controlLoop());
    try std.testing.expectEqual(@as(usize, 3), summary.placement_upserts);
    try std.testing.expectEqual(@as(usize, 0), summary.placement_removals);
    try std.testing.expect(try reconcileUntilNodeGroupStatus(&cluster, workflow.controlLoop(), 3, 6501, .absent, 40));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(0, 6501, .active, 1));
    try std.testing.expect(try cluster.waitForNodeGroupStatus(1, 6501, .active, 1));
    try std.testing.expectEqual(raft_host.HostedReplicaStatus.absent, cluster.node(2).status(6501));
}
