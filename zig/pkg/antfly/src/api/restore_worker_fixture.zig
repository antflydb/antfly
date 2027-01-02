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

//! Production worker integration fixture: real metadata Raft/apply store,
//! immutable native seals, scoped owners, and distributed integrity activation.
const std = @import("std");
const http = @import("antfly_source_root").antfly_sources.http_server;
const metadata_service = @import("../metadata/service.zig");

/// Runs metadata rounds until the cluster incarnation the lifecycle driver
/// normally establishes is applied; guarded restore actions require it.
fn establishMetadataIncarnation(svc: *metadata_service.MetadataService) !void {
    for (0..16) |_| {
        try svc.runRound();
        if (try svc.metadataIncarnation() != null) return;
    }
    return error.MetadataIncarnationUnavailable;
}
const metadata = @import("../metadata/api.zig");
const tables = @import("../metadata/table_manager.zig");
const stages = @import("../metadata/restore_staging.zig");
const cohort = @import("antfly_local_sources").metadata_backup_cohort;
const db = @import("antfly_local_sources").storage_db_mod;
const portable_backup = @import("antfly_local_sources").storage_portable_backup;
const native = @import("antfly_local_sources").storage_db_restore_staging;
const owner_api = @import("restore_owner.zig");
const catalog_mod = @import("restore_catalog.zig");
const reads = @import("antfly_local_sources").api_table_read_source;
const writes = @import("antfly_local_sources").api_table_write_source;
const distributed = @import("distributed_txn.zig");
const contract = @import("antfly_local_sources").api_distributed_txn_contract;
const operation = @import("antfly_local_sources").api_operation;
const backups = @import("backups.zig");
const restore_jobs = @import("restore_jobs.zig");
const driver = @import("restore_staging_driver.zig");
const raft_host = @import("../raft/host.zig");
const raft_engine = @import("raft_engine");
const read_gate = @import("../raft/read_gate.zig");

const Fixture = struct {
    alloc: std.mem.Allocator,
    raft: *raft_engine.core.MemoryStorage,
    runtime: *db.background_runtime.BackendRuntime,
    source: http.StatusSource = undefined,
    non_raft: bool = false,
    write_gate: ?db.ReplicationWriteGate = null,
    mirror: ?db.ReplicationAsyncEffectMirror = null,
    owner_count: usize = 3,
    single_table: ?[]const u8 = null,
    population_mode: bool = false,
    population_names: [3][]const u8 = @splat(""),
    node_config: ?*const @import("antfly_local_sources").common_config.Config = null,
    dbs: [3]*db.DB = undefined,
    scopes: [3]native.Scope = undefined,
    cache_paths: [3][]const u8 = undefined,
    indices: [3]u64 = @splat(0),
    sequence: u8 = 0,
    private_catalog: ?*catalog_mod.Catalog = null,
    nonempty_begin_calls: usize = 0,
    // Owner waves join before the driver inspects these counters. Keep
    // concurrent timing updates together without locking across any RPC.
    timings_mutex: std.Io.Mutex = .init,
    imports: usize = 0,
    import_elapsed_ns: u64 = 0,
    import_max_ns: u64 = 0,
    import_apply_elapsed_ns: u64 = 0,
    import_apply_max_ns: u64 = 0,
    materialization_calls: usize = 0,
    materialization_elapsed_ns: u64 = 0,
    materialization_max_ns: u64 = 0,
    import_row_page_bins: [6]usize = @splat(0),
    import_page_kinds: [4]usize = @splat(0),
    imported_artifacts: usize = 0,
    validation_owner_calls: usize = 0,
    validation_owner_elapsed_ns: u64 = 0,
    validation_owner_max_ns: u64 = 0,
    activation_pages: usize = 0,
    activation_rows: usize = 0,
    activation_row_bins: [5]usize = @splat(0),
    status_owner_calls: usize = 0,
    status_owner_elapsed_ns: u64 = 0,
    status_owner_max_ns: u64 = 0,
    validation_timings: catalog_mod.ValidationPort.ValidationTimings = .{},
    source_operations: usize = 0,
    validations: usize = 0,
    publications: usize = 0,
    target_paths: [3][]const u8 = undefined,
    target_open: [3]bool = @splat(false),
    restart_after_commit: bool = false,
    publication_reply_gap: std.atomic.Value(bool) = .init(false),
    validation_route_gaps: usize = 0,
    validation_refusals: usize = 0,
    faults_seen: [3]u8 = @splat(0),
    remote_calls: usize = 0,
    owner_calls: usize = 0,
    reported_http_failure: std.atomic.Value(bool) = .init(false),
    owner_http: ?@import("../raft/transport/http_common.zig").RequestExecutor = null,
    owner_uri: []const u8 = "",
    drop_owner_reply: [3]std.atomic.Value(bool) = @splat(.init(false)),
    rewrite_mode: bool = false,
    donors: [3]*db.DB = undefined,
    donor_indices: [3]u64 = @splat(1),
    root: []const u8 = "",
    tail_injected: bool = false,
    reject_next_parent_write: bool = false,
    facts_alloc: ?std.mem.Allocator = null,
    destination_handoff_writes: usize = 0,
    destination_handoff_identity_reads: usize = 0,

    fn printValidationTimings(self: *@This()) void {
        const t = &self.validation_timings;
        std.debug.print("restore validation session prepare_calls={d} step_calls={d} prepare_progress_ms={d} prepare_snapshot_ms={d} prepare_projection_ms={d} prepare_bind_ms={d} step_progress_ms={d} step_validate_ms={d}\n", .{
            t.prepare_calls.load(.acquire),
            t.step_calls.load(.acquire),
            t.prepare_progress_ns.load(.acquire) / std.time.ns_per_ms,
            t.prepare_snapshot_ns.load(.acquire) / std.time.ns_per_ms,
            t.prepare_projection_ns.load(.acquire) / std.time.ns_per_ms,
            t.prepare_bind_ns.load(.acquire) / std.time.ns_per_ms,
            t.step_progress_ns.load(.acquire) / std.time.ns_per_ms,
            t.step_validate_ns.load(.acquire) / std.time.ns_per_ms,
        });
    }

    fn sourceIo(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, name: []const u8, request: @import("online_merge_io.zig").contract.Request, context: operation.RequestContext) ![]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        _ = @atomicRmw(usize, &self.source_operations, .Add, 1, .monotonic);
        const i = try self.tableIndex(name);
        const original = self.donors[i];
        if (!self.population_mode) try std.testing.expectEqual(@as(u64, 20) + i, group);
        try std.testing.expect(original.core.identity_namespace.eql(request.scope.fence.namespace));
        // Deterministic manual executor: materialize the same production pin,
        // without introducing an asynchronous worker into this failure fixture.
        if (request.operation == .publication) {
            const publication = try original.prepareOnlineSourcePublication(request.scope, context.cancellation);
            return std.json.Stringify.valueAlloc(alloc, publication, .{});
        }
        var input = request;
        if (self.non_raft and input.operation == .admission) input.scope.authority = .native;
        return @import("antfly_local_sources").storage_db_online_merge_io.executeJson(original, alloc, input, context.cancellation);
    }
    fn destinationIndex(self: *@This(), name: []const u8, scope: ?[32]u8, plan_id: ?[16]u8, group: ?u64) !usize {
        const i = try self.tableIndex(name);
        if (!self.target_open[i]) return error.RestoreStagingScopeChanged;
        const expected = self.scopes[i];
        if (!std.mem.eql(u8, &(scope orelse return error.RestoreStagingScopeChanged), &expected.digest()) or
            !std.mem.eql(u8, &(plan_id orelse return error.RestoreStagingScopeChanged), &expected.plan_id) or
            !expected.target_namespace.eql(self.dbs[i].core.identity_namespace)) return error.RestoreStagingScopeChanged;
        if (group) |value| if (value != expected.target_namespace.shard_id) return error.RestoreStagingScopeChanged;
        return i;
    }
    fn sourceBatch(ptr: *anyopaque, _: std.mem.Allocator, name: []const u8, request: db.types.BatchRequest) !?void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (request.restore_staging_scope != null or request.restore_staging_plan_id != null) {
            const command = request.relational_topology orelse return error.UnexpectedCall;
            const i = try self.destinationIndex(name, request.restore_staging_scope, request.restore_staging_plan_id, command.fence.owner_group_id);
            if (command.action != .install_generation_handoff or command.fence.role != .rewrite_destination or
                !command.fence.namespace.eql(self.scopes[i].target_namespace)) return error.RestoreStagingScopeChanged;
            // The logical name is shared by old and hidden generations. Only
            // the exact staging authority may select the hidden owner.
            try std.testing.expectError(error.RestoreStagingScopeChanged, self.destinationIndex(name, null, request.restore_staging_plan_id, command.fence.owner_group_id));
            try std.testing.expectError(error.RestoreStagingScopeChanged, self.destinationIndex(name, request.restore_staging_scope, @as([16]u8, @splat(0)), command.fence.owner_group_id));
            try std.testing.expectError(error.RestoreStagingScopeChanged, self.destinationIndex(name, request.restore_staging_scope, request.restore_staging_plan_id, 20 + i));
            const donor_marker = try self.donors[i].orderedApplyReceipt();
            var apply: Apply = .{ .fixture = self, .index = i };
            try Apply.propose(&apply, request, .{});
            try std.testing.expect(std.meta.eql(donor_marker, try self.donors[i].orderedApplyReceipt()));
            var read = try self.donors[i].core.store.beginReadTxn();
            defer read.abort();
            try std.testing.expect((try @import("antfly_local_sources").storage_db_empty_generation_handoff.loadInstallReceipt(&read)) == null);
            _ = @atomicRmw(usize, &self.destination_handoff_writes, .Add, 1, .monotonic);
            return {};
        }
        const i = try self.tableIndex(name);
        if (self.population_mode) self.donor_indices[i] = @max(self.donor_indices[i], self.indices[i]);
        // Lose the route once before the parent write is proposed. The
        // snapshot retry must still inject and retain the acknowledged write.
        if (request.writes.len != 0 and std.mem.eql(u8, name, "parent") and self.reject_next_parent_write) {
            self.reject_next_parent_write = false;
            return error.GroupLeaderUnavailable;
        }
        self.donor_indices[i] += 1;
        if (self.non_raft) try self.donors[i].batch(request) else try @import("../storage/server_db_adapter.zig").applyOrdered(&self.donors[i], request, .{ .index = self.donor_indices[i], .term = 1 });
        if (self.population_mode) self.indices[i] = self.donor_indices[i];
        return {};
    }
    fn sourceLookup(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, key: []const u8, opts: db.types.LookupOptions, _: read_gate.ReadConsistency) !?reads.LookupResponse {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const original = self.donors[try self.tableIndex(name)];
        const result = (try original.lookup(alloc, key, opts)) orelse return null;
        return .{ .json = result.json, .version = 0 };
    }
    fn destinationLookup(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, name: []const u8, key: []const u8, opts: db.types.LookupOptions, consistency: read_gate.ReadConsistency) !?reads.LookupResponse {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try std.testing.expectEqual(read_gate.ReadConsistency.read_index, consistency);
        const i = try self.destinationIndex(name, opts.restore_staging_scope, opts.restore_staging_plan_id, group);
        const identity = std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_identity\"}");
        if (!identity and !std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_install\"}")) return error.UnexpectedCall;
        try std.testing.expectEqual(@as(usize, 0), key.len);
        if (identity) {
            _ = @atomicRmw(usize, &self.destination_handoff_identity_reads, .Add, 1, .monotonic);
            var invalid = opts;
            invalid.restore_staging_scope = @splat(0);
            try std.testing.expectError(error.RestoreStagingScopeChanged, self.dbs[i].lookup(alloc, key, invalid));
            invalid = opts;
            invalid.restore_staging_plan_id = null;
            try std.testing.expectError(error.RestoreStagingScopeChanged, self.dbs[i].lookup(alloc, key, invalid));
            invalid = opts;
            invalid.restore_staging_plan_id = @splat(0);
            try std.testing.expectError(error.RestoreStagingScopeChanged, self.dbs[i].lookup(alloc, key, invalid));
        }
        const result = (try self.dbs[i].lookup(alloc, key, opts)) orelse return null;
        return .{ .json = result.json, .version = 0 };
    }
    pub fn readFacts(self: *Fixture, name: []const u8, request: @import("online_merge_io.zig").contract.Request) !@import("online_merge_io.zig").contract.AdmissionFacts {
        const raw = try sourceIo(self, self.alloc, request.ownerGroup(), name, request, .{});
        defer self.alloc.free(raw);
        return std.json.parseFromSliceLeaky(@import("online_merge_io.zig").contract.AdmissionFacts, self.facts_alloc.?, raw, .{ .allocate = .alloc_always });
    }
    // Initial open and crash recovery must use the same namespace and
    // receipt authority, including owners created during a rewrite.
    fn openTarget(self: *Fixture, i: usize) !void {
        std.debug.assert(!self.target_open[i]);
        self.dbs[i].* = try db.DB.open(self.alloc, self.target_paths[i], .{
            .backend_runtime = self.runtime,
            .identity_namespace = self.scopes[i].target_namespace,
            .online_source_authority = if (self.non_raft) .native else .raft,
            .replication_write_gate = self.write_gate,
            .primary_backend = .{ .lsm = .{} },
            .start_optional_runtimes = false,
            .start_index_workers = false,
        });
        self.target_open[i] = true;
    }

    fn provisionRewrite(self: *Fixture, i: usize, scope: native.Scope) !void {
        if (self.target_open[i]) return;
        const encoded = (try self.source.getRestoreStaging(self.alloc, scope.plan_id, .{})).?;
        defer self.alloc.free(encoded);
        var job = try std.json.parseFromSlice(stages.Job, self.alloc, encoded, .{});
        defer job.deinit();
        const target = for (job.value.plan.targets) |target| {
            if (target.table.table_id == scope.target_namespace.table_id) break target;
        } else return error.RestoreStagingScopeChanged;
        self.scopes[i] = scope;
        try self.openTarget(i);
        if (self.population_mode) self.donors[i] = self.dbs[i];
        try self.dbs[i].setSchemaJson(self.alloc, target.table.schema_json);
        try self.dbs[i].reserveRestoreStagingScoped(self.alloc, scope);
        const bootstrap = try stages.ownerBootstrapForRangeIndex(self.alloc, job.value.plan, job.value.plan_digest, target, 0);
        try std.testing.expectEqual(scope.digest(), bootstrap.scope.digest());
        try self.dbs[i].installRestoreStagingBootstrap(self.alloc, bootstrap);
        _ = try @import("../metadata/table_provisioner.zig").reconcileDbIndexesWithOptions(self.alloc, self.dbs[i], target.table.indexes_json, .{ .restore_build_only = true });
    }

    /// Cross the production HTTP client, listener and owner route. The fault
    /// transport discards a successful response only after owner() has durably
    /// applied and reopened the destination database.
    fn remoteOwner(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, group: u64, request: owner_api.Request, context: operation.RequestContext) !owner_api.Response {
        const Transport = struct {
            fixture: *Fixture,
            name: []const u8,
            group: u64,
            context: operation.RequestContext,
            fn execute(p: *anyopaque, a: std.mem.Allocator, wire: @import("../raft/transport/http_common.zig").HttpRequest) !@import("../raft/transport/http_common.zig").HttpResponse {
                const self: *@This() = @ptrCast(@alignCast(p));
                const expected = try std.fmt.allocPrint(a, "/internal/v1/groups/{d}/tables/{s}/restore-owner", .{ self.group, self.name });
                defer a.free(expected);
                try std.testing.expect(std.mem.endsWith(u8, wire.uri, expected));
                try std.testing.expectEqual(.POST, wire.method);
                const i = try Fixture.index(self.name);
                _ = @atomicRmw(usize, &self.fixture.remote_calls, .Add, 1, .monotonic);
                var response = try self.fixture.owner_http.?.execute(a, wire);
                if (response.status != 200 and !self.fixture.reported_http_failure.swap(true, .monotonic)) {
                    std.debug.print("restore owner HTTP rejection table={s} status={d} body={s}\n", .{ self.name, response.status, response.body[0..@min(response.body.len, 256)] });
                }
                if (self.fixture.drop_owner_reply[i].swap(false, .acq_rel)) {
                    defer response.deinit(a);
                    try std.testing.expectEqual(@as(u16, 200), response.status);
                    return error.ConnectionResetByPeer;
                }
                return response;
            }
        };
        var transport: Transport = .{ .fixture = @ptrCast(@alignCast(ptr)), .name = name, .group = group, .context = context };
        var client = @import("http_client.zig").ApiHttpClient.init(alloc, .{ .ptr = &transport, .vtable = &.{ .execute = Transport.execute } });
        _ = client.withInternalServiceAuth("restore-worker-test-secret-0123456789", "restore-worker-test");
        return client.fetchRestoreOwner(transport.fixture.owner_uri, group, name, request, context);
    }

    fn descriptor(ptr: *anyopaque, record: raft_host.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &.{record.local_node_id});
        errdefer self.alloc.free(peers);
        return .{ .group = .{ .group_id = record.group_id, .local_node_id = record.local_node_id, .raft_config = .{ .id = record.local_node_id, .group_id = record.group_id, .peers = peers, .election_tick = 5, .heartbeat_tick = 1, .pre_vote = false, .check_quorum = true }, .storage = self.raft.storage() }, .bootstrap = try raft_host.catalog.runtimeBootstrapFromRecord(self.alloc, record) };
    }
    fn freeDescriptor(_: *anyopaque, alloc: std.mem.Allocator, value: *raft_engine.runtime.ReplicaDescriptor) void {
        raft_host.catalog.freeRuntimeBootstrap(alloc, &value.bootstrap);
        alloc.free(value.group.raft_config.peers);
    }
    fn local(_: *anyopaque) u64 {
        return 1;
    }
    fn leader(_: *anyopaque, _: u64, _: @import("table_router.zig").RouteBudget) ?u64 {
        return 1;
    }
    fn localStatus(_: *anyopaque, _: u64) raft_host.HostedReplicaStatus {
        return .active;
    }
    fn uri(_: *anyopaque, _: std.mem.Allocator, _: u64, _: @import("table_router.zig").RouteBudget) !?[]u8 {
        return null;
    }
    fn tableIndex(self: *Fixture, name: []const u8) !usize {
        if (self.single_table) |table| return if (std.mem.eql(u8, table, name)) 0 else error.TableNotFound;
        if (self.population_mode) {
            for (self.population_names, 0..) |stored, i| if (std.mem.eql(u8, stored, name)) return i;
            if (!std.mem.startsWith(u8, name, "table:")) return error.TableNotFound;
            for (&self.population_names, 0..) |*stored, i| if (stored.len == 0) {
                stored.* = try self.facts_alloc.?.dupe(u8, name);
                self.owner_count = @max(self.owner_count, i + 1);
                return i;
            };
            return error.TableNotFound;
        }
        return index(name);
    }
    fn index(name: []const u8) !usize {
        for ([_][]const u8{ "parent", "child", "docs" }, 0..) |value, i| if (std.mem.eql(u8, value, name)) return i;
        return error.TableNotFound;
    }
    const Apply = struct {
        fixture: *Fixture,
        index: usize,
        imported: bool = false,
        fn propose(ptr: *anyopaque, request: db.types.BatchRequest, context: operation.RequestContext) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            self.fixture.indices[self.index] += 1;
            var mutation = request;
            mutation.restore_staging_scope = self.fixture.scopes[self.index].digest();
            const is_import_page = if (request.restore_staging) |command| command == .import_page else false;
            const apply_started_ns = if (is_import_page) @import("antfly_platform").time.monotonicNs() else 0;
            if (self.fixture.non_raft) try self.fixture.dbs[self.index].batchWithVisibilityCancellation(mutation, context.cancellation) else try @import("../storage/server_db_adapter.zig").applyOrdered(&self.fixture.dbs[self.index], mutation, .{ .index = self.fixture.indices[self.index], .term = 1 });
            if (is_import_page) {
                const elapsed_ns = @import("antfly_platform").time.monotonicNs() - apply_started_ns;
                self.imported = true;
                self.fixture.timings_mutex.lockUncancelable(std.testing.io);
                defer self.fixture.timings_mutex.unlock(std.testing.io);
                self.fixture.import_apply_elapsed_ns +|= elapsed_ns;
                self.fixture.import_apply_max_ns = @max(self.fixture.import_apply_max_ns, elapsed_ns);
                const page = request.restore_staging.?.import_page;
                const kind: usize = if (page.source_generation_proof_page) 0 else if (page.artifact_page) 1 else if (page.projection_page) 2 else 3;
                self.fixture.import_page_kinds[kind] += 1;
                self.fixture.imported_artifacts += page.artifacts.len;
                const row_count = request.writes.len;
                const bin: usize = if (row_count == 0) 0 else if (row_count == 1) 1 else if (row_count <= 3) 2 else if (row_count <= 7) 3 else if (row_count <= 15) 4 else 5;
                self.fixture.import_row_page_bins[bin] += 1;
            }
        }
    };
    fn owner(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, group: u64, request: owner_api.Request, context: operation.RequestContext) !owner_api.Response {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        _ = @atomicRmw(usize, &self.owner_calls, .Add, 1, .monotonic);
        const i = try self.tableIndex(name);
        if (self.rewrite_mode) try self.provisionRewrite(i, request.scope);
        try std.testing.expectEqual(self.scopes[i].target_namespace.shard_id, group);
        // Only publication and validation assert the metadata phase. A
        // linearizable progress read on every begin/import page adds a
        // fixture-only metadata round trip absent from the production owner.
        if (request.action == .publish and self.publication_reply_gap.swap(false, .monotonic)) return error.Timeout;
        if (request.action == .publish or request.action == .validate) {
            const progress = (try self.source.getRestoreStagingProgress(alloc, request.scope.plan_id, context)).?;
            try std.testing.expectEqual(if (request.action == .publish) stages.State.published else stages.State.validating, progress.state);
        }
        if (request.action == .validate) {
            if (self.validation_route_gaps != 0) {
                self.validation_route_gaps -= 1;
                return error.GroupLeaderUnavailable;
            }
            if (self.validation_refusals != 0) {
                self.validation_refusals -= 1;
                return error.MetadataMutationNotApplied;
            }
            for (self.dbs[0..self.owner_count], 0..) |target, slot| {
                if (self.population_mode and (!self.target_open[slot] or !std.mem.eql(u8, &self.scopes[slot].plan_id, &request.scope.plan_id))) continue;
                var state = (try target.restoreStagingStatus(alloc)).?;
                defer state.deinit();
                try std.testing.expect(state.value.phase == .imported or state.value.phase == .validated);
            }
            self.validations += 1;
        }
        if (request.action == .begin and !request.scope.empty_generation) self.nonempty_begin_calls += 1;
        const reserved = blk: {
            var before = (try self.dbs[i].restoreStagingStatus(alloc)).?;
            defer before.deinit();
            break :blk before.value.phase == .reserved;
        };
        var apply: Apply = .{ .fixture = self, .index = i };
        const owner_started_ns = @import("antfly_platform").time.monotonicNs();
        const result = try @import("../storage/restore_owner.zig").executeResident(alloc, self.dbs[i], .{ .io = std.testing.io, .runtime = self.runtime, .location_options = .{ .filesystem_io = std.testing.io, .node_config = self.node_config }, .cache_path = self.cache_paths[i], .proposer = .{ .ptr = &apply, .propose = Apply.propose } }, request, context);
        // Snapshot callbacks for different tables may run concurrently.
        // Only the parent owns the write and its acknowledgement.
        if (self.rewrite_mode and std.mem.eql(u8, name, "parent") and !self.tail_injected and result.rewrite != null and result.rewrite.?.snapshot_complete) {
            _ = try sourceBatch(self, alloc, name, .{ .timestamp_ns = 987, .writes = &.{ .{ .key = "row", .value = "{\"id\":1,\"x\":7}" }, .{ .key = "new", .value = "{\"id\":2,\"x\":9}" } }, .deletes = &.{"removed"} }) orelse return error.GroupLeaderUnavailable;
            self.tail_injected = true;
        }
        if (request.action == .import_page) {
            const elapsed_ns = @import("antfly_platform").time.monotonicNs() - owner_started_ns;
            self.timings_mutex.lockUncancelable(std.testing.io);
            defer self.timings_mutex.unlock(std.testing.io);
            self.imports += 1;
            self.import_elapsed_ns +|= elapsed_ns;
            self.import_max_ns = @max(self.import_max_ns, elapsed_ns);
            if (!apply.imported) {
                self.materialization_calls += 1;
                self.materialization_elapsed_ns +|= elapsed_ns;
                self.materialization_max_ns = @max(self.materialization_max_ns, elapsed_ns);
            }
        }
        if (request.action == .validate or request.action == .install_generation_admissions or request.action == .install_native_empty) {
            const elapsed_ns = @import("antfly_platform").time.monotonicNs() - owner_started_ns;
            self.timings_mutex.lockUncancelable(std.testing.io);
            defer self.timings_mutex.unlock(std.testing.io);
            self.validation_owner_calls += 1;
            self.validation_owner_elapsed_ns +|= elapsed_ns;
            self.validation_owner_max_ns = @max(self.validation_owner_max_ns, elapsed_ns);
        }
        if (request.action == .status) {
            const elapsed_ns = @import("antfly_platform").time.monotonicNs() - owner_started_ns;
            self.timings_mutex.lockUncancelable(std.testing.io);
            defer self.timings_mutex.unlock(std.testing.io);
            self.status_owner_calls += 1;
            self.status_owner_elapsed_ns +|= elapsed_ns;
            self.status_owner_max_ns = @max(self.status_owner_max_ns, elapsed_ns);
        }
        if (request.action == .publish) {
            _ = @atomicRmw(usize, &self.publications, .Add, 1, .monotonic);
        }
        // Fault the durable admission transition, whether it came from an
        // explicit begin or the first idempotent snapshot import. Binding the
        // fault to the RPC spelling silently misses implicit admissions.
        const fault_bit: u8 = if (reserved and (result.phase == .importing or (request.scope.empty_generation and result.phase == .imported))) 1 else switch (request.action) {
            .begin => 0,
            .import_page => if (result.rows != 0 or result.phase == .imported) 2 else 0,
            .validate => if (result.phase == .validated) 4 else 0,
            .install_generation_admissions => 32,
            .install_native_empty => 0,
            .publish => 8,
            .cancel => 16,
            .status, .capture_initial => 0,
        };
        if (self.restart_after_commit and fault_bit != 0 and self.faults_seen[i] & fault_bit == 0) {
            self.faults_seen[i] |= fault_bit;
            // Lose the acknowledgement only after durable native apply. The
            // coordinator must rediscover the same scope/phase, not invent a
            // new owner or infer publication from its missing response.
            self.dbs[i].close();
            self.target_open[i] = false;
            try self.openTarget(i);
            if (self.mirror != null and result.phase != .published and result.phase != .canceled)
                try self.dbs[i].attachRestoreStagingReplicationMirror(self.mirror);
            if (self.owner_http != null) {
                self.drop_owner_reply[i].store(true, .release);
                return result;
            }
            return error.ConnectionResetByPeer;
        }
        return result;
    }
    fn lookup(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, key: []const u8, opts: db.types.LookupOptions, consistency: read_gate.ReadConsistency) !?reads.LookupResponse {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try std.testing.expectEqual(read_gate.ReadConsistency.read_index, consistency);
        const i = try self.tableIndex(name);
        var scoped = opts;
        scoped.restore_staging_scope = try self.private_catalog.?.source().restoreScopeForGroup(name, self.scopes[i].target_namespace.shard_id);
        const row = (try self.dbs[i].lookup(alloc, key, scoped)) orelse return null;
        if (self.validation_timings.prepare_calls.load(.monotonic) != 0 and
            std.mem.indexOf(u8, opts.relational_activation_json, "\"mode\":\"page\"") != null)
        {
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, row.json, .{});
            defer parsed.deinit();
            const count = parsed.value.object.get("rows").?.array.items.len;
            self.activation_pages += 1;
            self.activation_rows += count;
            const bucket: usize = if (count == 0) 0 else if (count < 5) 1 else if (count < 16) 2 else if (count < 64) 3 else 4;
            self.activation_row_bins[bucket] += 1;
        }
        return .{ .json = row.json, .version = try self.dbs[i].getTimestamp(alloc, key) };
    }
    fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db.types.ScanOptions, _: read_gate.ReadConsistency) !?reads.ScanResponse {
        return error.UnexpectedCall;
    }
    fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db.types.SearchRequest, _: read_gate.ReadConsistency) !?@import("antfly_local_sources").api_query_response.QueryResponse {
        return error.UnexpectedCall;
    }
    fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db.types.BatchRequest) !?void {
        return error.UnexpectedCall;
    }
    fn begin(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64, name: []const u8, request: distributed.TxnBeginRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const participant = try distributed.participantIdForGroupScoped(alloc, name, group, request.restore_staging_scope, request.restore_staging_plan_id);
        defer alloc.free(participant);
        _ = try self.dbs[try self.tableIndex(name)].beginTransactionScoped(request.txn_id, request.begin_timestamp, request.begin_timestamp, request.participants, std.mem.eql(u8, participant, request.participants[0]), false, request.restore_staging_scope);
    }
    fn prepare(ptr: *anyopaque, _: std.mem.Allocator, _: u64, name: []const u8, request: distributed.TxnPrepareRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.dbs[try self.tableIndex(name)].writeTransaction(request.txn_id, request.req);
    }
    fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, name: []const u8, request: distributed.TxnResolveRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.dbs[try self.tableIndex(name)].resolveTransactionIntents(request.txn_id, request.status, request.commit_version);
    }
    fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, group: u64, name: []const u8, request: distributed.TxnAcknowledgeRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (request.external_decision_owner != null) return error.InvalidTxnRequest;
        const i = try self.destinationIndex(name, request.restore_staging_scope, request.restore_staging_plan_id, group);
        try self.dbs[i].markTransactionParticipantResolved(request.txn_id, request.participant);
    }
    fn acknowledgeMany(ptr: *anyopaque, _: std.mem.Allocator, group: u64, name: []const u8, request: distributed.TxnAcknowledgeManyRequest) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const owner_slot = try self.tableIndex(name);
        // The coordinator owns these acknowledgements, including on
        // abort. Do not turn a missing test adapter into an unrelated
        // CommitPropagationIncomplete during the routing fault matrix.
        const expected = try self.private_catalog.?.source().restoreScopeForGroup(name, group);
        if (request.external_decision_owner != null or
            !std.meta.eql(expected, request.restore_staging_scope) or
            group != self.scopes[owner_slot].target_namespace.shard_id)
            return error.RestoreStagingScopeChanged;
        if (request.restore_staging_plan_id) |plan| {
            if (!std.meta.eql(plan, self.scopes[owner_slot].plan_id)) return error.RestoreStagingScopeChanged;
        }
        try self.dbs[owner_slot].markTransactionParticipantsResolved(request.txn_id, request.participants);
    }

    fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, name: []const u8, id: db.types.TxnId) !db.types.TxnStatus {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.dbs[try self.tableIndex(name)].getTransactionStatus(id);
    }
    fn commit(ptr: *anyopaque, alloc: std.mem.Allocator, requests: []const contract.TableCommitRequest, sync: db.types.SyncLevel, cancel: db.types.CancellationToken) !?contract.CommitOutcome {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try cancel.check();
        self.sequence += 1;
        return try distributed.executeMultiTableCommit(alloc, self.private_catalog.?.source(), .{ .ptr = self, .vtable = &.{ .begin_group = begin, .prepare_group = prepare, .resolve_group = resolve, .status_group = status, .acknowledge_group = acknowledge, .acknowledge_many_group = acknowledgeMany } }, @splat(self.sequence), @as(u64, self.sequence) * 1000, @as(u64, self.sequence) * 1000 + 1, requests, sync, null);
    }
    fn bind(ptr: *anyopaque, _: ?*anyopaque, catalog: *catalog_mod.Catalog) !catalog_mod.ValidationPort.SourcePair {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.private_catalog = catalog;
        return .{ .reader = .{ .ptr = self, .vtable = &.{ .lookup = lookup, .scan = scan, .query = query } }, .writer = .{ .ptr = self, .vtable = &.{ .batch = batch, .commit_batch_with_cancellation = commit } } };
    }
};

pub fn run(comptime Driver: type, invalid_child: bool) !void {
    return runWithSource(Driver, invalid_child, null);
}

const RewritePersistence = struct {
    fn get(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8) !?[]u8 {
        const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
        return svc.projectedStore().?.getRestoreJobValue(alloc, svc.metadata_group_id, key);
    }
    fn load(ptr: *anyopaque, alloc: std.mem.Allocator) ![]restore_jobs.ReplicatedPersistence.OwnedRow {
        const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
        const store = svc.projectedStore().?;
        const rows = try store.listRestoreJobRows(alloc, svc.metadata_group_id);
        defer store.freeRestoreJobRows(alloc, rows);
        const result = try alloc.alloc(restore_jobs.ReplicatedPersistence.OwnedRow, rows.len);
        var initialized: usize = 0;
        errdefer {
            for (result[0..initialized]) |row| {
                alloc.free(row.key);
                alloc.free(row.value);
            }
            alloc.free(result);
        }
        for (rows, result) |row, *out| {
            const key = try alloc.dupe(u8, row.key);
            errdefer alloc.free(key);
            out.* = .{ .key = key, .value = try alloc.dupe(u8, row.value) };
            initialized += 1;
        }
        return result;
    }
    fn put(ptr: *anyopaque, key: []const u8, value: []const u8, term: u64) !void {
        try std.testing.expectEqual(@as(u64, 1), term);
        const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.proposeTransitionCommand(.{ .upsert_restore_job = .{ .key = key, .value = value } });
        try svc.runRound();
    }
    fn delete(ptr: *anyopaque, key: []const u8, _: u64) !void {
        const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
        try svc.proposeTransitionCommand(.{ .remove_restore_job = .{ .key = key } });
        try svc.runRound();
    }
    fn deleteMany(ptr: *anyopaque, keys: []const []const u8, term: u64) !void {
        for (keys) |key| try delete(ptr, key, term);
    }
    fn createWithStaging(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8, value: []const u8, plan: []const u8, term: u64) ![]u8 {
        try std.testing.expectEqual(@as(u64, 1), term);
        const svc: *metadata_service.MetadataService = @ptrCast(@alignCast(ptr));
        try metadata_service.ensureQueryPopulationDecoderWithContext(svc, plan, .{});
        svc.proposeTransitionCommand(.{ .create_restore_job_with_staging = .{ .key = key, .value = value, .plan_json = plan } }) catch |err| {
            std.debug.print("compound staging fixture proposal: {s}\n", .{@errorName(err)});
            return err;
        };
        try svc.runRound();
        return (try get(ptr, alloc, key)) orelse {
            std.debug.print("compound staging fixture did not admit the plan\n", .{});
            return error.RestoreJobCommitNotApplied;
        };
    }
};

/// Real retained donors, peer materialization, immutable rewrite programs and
/// shared metadata publication. Lose replies after durable target commits and
/// reopen targets; acknowledged writes after the source cut must still appear.
pub fn runRewrite(comptime Driver: type) !void {
    for ([_]bool{ false, true }) |non_raft| {
        try runRewriteWithFailure(Driver, false, non_raft, false, false);
        try runRewriteWithFailure(Driver, true, non_raft, false, false);
        try runRewriteWithFailure(Driver, false, non_raft, true, false);
    }
    try runRewriteWithFailure(Driver, false, true, true, true);
}

fn runRewriteWithFailure(comptime Driver: type, invalid_tail: bool, non_raft: bool, empty_generation: bool, unavailable_authority: bool) !void {
    const unsupported_native_empty = unavailable_authority;
    // Exercise the durable failure/reopen matrix without unwinding DWARF on
    // every allocation. Keep SafeAllocator checks and fail on leaked owners.
    var fixture_allocator = try @import("antfly_platform").allocator.CheckedTestAllocator.init();
    defer fixture_allocator.deinit();
    const alloc = fixture_allocator.allocator();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io });
    defer runtime.deinit();
    var api_runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io, .borrowed_io = .{ .general = std.testing.io, .api = std.testing.io } });
    defer api_runtime.deinit();
    var raft = raft_engine.core.MemoryStorage.init(alloc);
    defer raft.deinit();
    var fixture: Fixture = .{ .alloc = alloc, .raft = &raft, .runtime = &runtime, .rewrite_mode = true, .restart_after_commit = true, .root = root, .facts_alloc = a, .non_raft = non_raft };
    var allocated: usize = 0;
    var donors_open: usize = 0;
    defer {
        for (fixture.dbs[0..allocated], 0..) |target, i| {
            if (fixture.target_open[i]) target.close();
            alloc.destroy(target);
        }
        for (fixture.donors[0..donors_open]) |original| {
            original.close();
            alloc.destroy(original);
        }
    }
    var svc = try metadata_service.MetadataService.init(alloc, .{ .host = .{ .local_node_id = 1, .metadata_group_id = 1988, .replica_root_dir = try std.fmt.allocPrint(a, "{s}/metadata", .{root}), .replica_catalog_path = try std.fmt.allocPrint(a, "{s}/metadata-catalog", .{root}) } }, .{ .host = .{ .host = .{ .descriptor_factory = .{ .ptr = &fixture, .vtable = &.{ .build_descriptor = Fixture.descriptor, .free_descriptor = Fixture.freeDescriptor } } } } }, .{});
    defer svc.deinit();
    _ = try svc.ensureMetadataReplica(.{ .group_id = 1988, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .empty });
    try svc.campaignMetadataGroup();
    try establishMetadataIncarnation(&svc);
    const source = http.StatusSource.fromMetadataService(&svc);
    fixture.source = source;
    var node_config = try Driver.nodeConfig(alloc);
    defer node_config.deinit();
    fixture.node_config = &node_config;
    var server = http.ApiHttpServer.init(alloc, .{ .deployment_mode = .standalone, .backend_runtime = &api_runtime, .node_config = &node_config, .online_merge_io = .{ .ptr = &fixture, .execute_fn = Fixture.sourceIo }, .restore_owner = .{ .ptr = &fixture, .execute_fn = Fixture.owner }, .restore_validation = .{ .status = source, .factory = .{ .ptr = &fixture, .bind = Fixture.bind } } }, source, .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.sourceLookup, .lookup_group_local = Fixture.destinationLookup, .scan = Fixture.scan, .query = Fixture.query } }, .{ .ptr = &fixture, .vtable = &.{ .batch = Fixture.sourceBatch } });
    defer server.deinit();
    server.restore_job_store.deinit();
    server.restore_job_store = restore_jobs.Store.initWithIo(alloc, std.testing.io);
    try server.restore_job_store.attachReplicated(restore_jobs.ReplicatedPersistence.fromLocal(&svc, .{ .load = RewritePersistence.load, .get = RewritePersistence.get, .put = RewritePersistence.put, .delete = RewritePersistence.delete, .delete_many = RewritePersistence.deleteMany, .create_with_staging = RewritePersistence.createWithStaging }));
    try server.restore_job_store.prepareReplicatedLeadership(alloc, 1);
    server.restore_leadership_term.store(1, .release);
    const job_id = try restore_jobs.jobIdForIdempotency(a, "rewrite-worker", "one");
    const plan_id = try stages.idForAttempt(job_id, 1);
    const old_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","generated_columns":[{"column":"g","expression":{"op":"add","args":[{"op":"column","column":"x"},{"op":"literal","type":"integer","value":"1"}]}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"x":{"type":"integer"},"g":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const active_schema = try std.mem.replaceOwned(u8, a, old_schema, "\"version\":1", "\"version\":2");
    const next_schema = try std.mem.replaceOwned(u8, a, active_schema, "\"op\":\"add\"", "\"op\":\"multiply\"");
    const proposed = try std.mem.replaceOwned(u8, a, next_schema, "\"value\":\"1\"", if (invalid_tail) "\"value\":\"2000000000000000000\"" else "\"value\":\"3\"");
    var records: [3]tables.TableRecord = undefined;
    var ranges: [3]tables.RangeRecord = undefined;
    for ([_][]const u8{ "parent", "child", "docs" }, 0..) |name, i| {
        const original = try alloc.create(db.DB);
        errdefer if (donors_open == i) alloc.destroy(original);
        // Existing ranges may keep pre-split logical identity aliases which
        // must not be replaced with their current routing group in a rewrite.
        original.* = try db.DB.open(alloc, try std.fmt.allocPrint(a, "{s}/source-{d}", .{ root, i }), .{ .backend_runtime = &runtime, .online_source_authority = if (non_raft) .native else .raft, .identity_namespace = .{ .table_id = 10 + i, .shard_id = 120 + i, .range_id = 220 + i }, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
        fixture.donors[i] = original;
        donors_open += 1;
        const schema = if (i == 2) "{}" else old_schema;
        try original.setSchemaJson(alloc, schema);
        const source_identity = try original.relationalTopologyIdentity();
        try std.testing.expectEqual(@as(@TypeOf(source_identity.generation_handoff_receipt_authority), if (non_raft) .native else .raft), source_identity.generation_handoff_receipt_authority);
        const initial: db.types.BatchRequest = .{ .timestamp_ns = 123, .writes = &.{ .{ .key = "row", .value = "{\"id\":1,\"x\":2}" }, .{ .key = "removed", .value = "{\"id\":3,\"x\":4}" } } };
        if (non_raft) try original.batch(initial) else try @import("../storage/server_db_adapter.zig").applyOrdered(&original, initial, .{ .index = 1, .term = 1 });
        // v1 rows remain physically present but no active/read definition
        // names their epoch. Admission must include the native history map.
        if (i == 0) try original.setSchemaJson(alloc, active_schema);
        records[i] = .{ .table_id = 10 + i, .requires_statement_timeline = i == 2, .name = name, .schema_json = if (i == 0) active_schema else schema };
        ranges[i] = .{ .table_id = 10 + i, .group_id = 20 + i, .range_id = 20 + i, .doc_identity_shard_id = 120 + i, .doc_identity_range_id = 220 + i, .start_key = "" };
        try svc.upsertTable(records[i]);
        try svc.upsertRange(ranges[i]);
        fixture.dbs[i] = try alloc.create(db.DB);
        allocated += 1;
        fixture.target_paths[i] = try std.fmt.allocPrint(a, "{s}/target-{d}", .{ root, i });
        fixture.cache_paths[i] = try std.fmt.allocPrint(a, "{s}/decoder-{d}", .{ root, i });
    }
    try svc.runRound();
    // The standalone API dispatches directly to the test owners. The catalog
    // is always Raft, even when the data owner uses native apply receipts.
    // Bind its identity and document timeline before hashing the rewrite.
    const incarnation = (try svc.metadataIncarnation()) orelse return error.MetadataIncarnationUnavailable;
    var plan = try @import("relational_rewrite_admission.zig").buildBound(a, plan_id, &records, &ranges, "parent", proposed, &fixture, .{}, incarnation, .distributed);
    if (empty_generation) {
        const targets = try a.dupe(stages.Target, plan.targets);
        for (targets) |*target| {
            target.empty_generation = true;
            target.rewrite = null;
            target.rewrite_sources = &.{};
            target.source_artifacts = &.{};
            target.table.schema_json = target.replace.?.table.schema_json;
            target.table.read_schema_json = target.replace.?.table.read_schema_json;
            target.table.indexes_json = target.replace.?.table.indexes_json;
            // An empty-generation rewrite must carry a preview of the real
            // source owner's accepted generations and retirement history.
            // The coordinator will compare this preview again after fencing.
            const old = target.replace.?;
            const handoffs = try a.alloc(stages.GenerationHandoffRange, old.ranges.len);
            for (old.ranges, target.ranges, handoffs) |source_range, destination_range, *handoff| {
                const donor = fixture.donors[try Fixture.index(old.table.name)];
                var read = try donor.core.store.beginReadTxn();
                defer read.abort();
                const source_namespace = donor.core.identity_namespace;
                const summary = try @import("antfly_local_sources").storage_db_empty_generation_handoff.summaryAlloc(a, &read, source_namespace);
                if (!summary.namespace.eql(source_namespace) or summary.intent != null or summary.seal != null) return error.TableGenerationChanged;
                handoff.* = .{
                    .source_group_id = source_range.group_id,
                    .target_group_id = destination_range.group_id,
                    .source_namespace = summary.namespace,
                    .admissions = summary.admissions,
                    .admissions_digest = summary.admissions_digest,
                    .retired_digest = summary.retired_digest,
                    .retired_count = summary.retired_count,
                };
            }
            target.generation_handoffs = handoffs;
            target.graph_retirement_digest = try stages.graphRetirementDigest(a, old.table.table_id, target.table.table_id, target.table.indexes_json);
        }
        try stages.prepareEmptyGenerationHandoffMappingsAlloc(a, targets);
        try stages.prepareTargetProjectionsAlloc(a, targets);
        plan.targets = targets;
        plan.preparing_sources = false;
        plan.cohort_digest = @splat(7);
        try plan.validate(a);
    }
    try plan.requireDistributedTimelines(a);
    // Capture the authenticated plan first. This negative case models an
    // already-admitted plan encountering a root whose authority is missing
    // on recovery, not an unauthenticated source-facts request.
    if (unavailable_authority) for (fixture.donors) |original| {
        var txn = try original.core.store.beginWriteTxn();
        errdefer txn.abort();
        try txn.delete(@import("antfly_local_sources").storage_source_authority.key);
        try txn.commit();
        try std.testing.expectEqual(.unsupported, (try original.relationalTopologyIdentity()).generation_handoff_receipt_authority);
    };
    const plan_json = try std.json.Stringify.valueAlloc(a, plan, .{});
    fixture.reject_next_parent_write = !empty_generation;
    const source_operations_before_execution = fixture.source_operations;
    _ = try server.restore_job_store.start(a, .{ .scope = .cluster, .source_kind = if (empty_generation) .empty_generation else .schema_rewrite, .backup_id = "rewrite", .location = "metadata://rewrite", .connection = "internal", .restore_mode = "overwrite", .idempotency_namespace = "rewrite-worker", .idempotency_key = "one", .table_names = &.{ "parent", "child", "docs" }, .destination_authorization_principal = @import("antfly_local_sources").api_stored_destination_authorization.auth_disabled_principal, .rewrite_plan_json = if (empty_generation) null else plan_json, .generation_plan_json = if (empty_generation) plan_json else null });
    for (0..600) |_| {
        try Driver.work(&server, job_id);
        const bytes = (try server.restore_job_store.load(a, job_id)).?;
        const state = try std.json.parseFromSlice(restore_jobs.JobState, a, bytes, .{});
        if (state.value.phase == .succeeded) {
            try std.testing.expect(!invalid_tail and !unsupported_native_empty);
            const result = try std.json.parseFromSlice(std.json.Value, a, state.value.result_json orelse return error.MissingRestoreResult, .{});
            try std.testing.expectEqualStrings("completed", result.value.object.get("status").?.string);
            try std.testing.expectEqual(@as(i64, 3), result.value.object.get("committed_table_count").?.integer);
            try std.testing.expectEqual(@as(i64, 0), result.value.object.get("failed_table_count").?.integer);
            try std.testing.expectEqual(@as(i64, 0), result.value.object.get("durability_pending_table_count").?.integer);
            break;
        }
        if (state.value.phase == .failed) {
            if (!invalid_tail and !unsupported_native_empty) {
                std.debug.print("rewrite worker failed: {s}\n", .{bytes});
                return error.RewriteWorkerFailed;
            }
            try std.testing.expectEqual(restore_jobs.StagingResolution.canceled, state.value.staging_resolution);
            if (unsupported_native_empty) try std.testing.expectEqualStrings("UnsupportedEmptyGenerationAuthority", state.value.staging_failure);
            break;
        }
    } else {
        std.debug.print("rewrite worker stalled: {s}\n", .{(try server.restore_job_store.load(a, job_id)).?});
        return error.RewriteWorkerDidNotComplete;
    }
    try std.testing.expect(!fixture.reject_next_parent_write);
    try std.testing.expectEqual(!empty_generation, fixture.tail_injected);
    try std.testing.expectEqual(@as(usize, if (!unsupported_native_empty and !invalid_tail) 3 else 0), fixture.destination_handoff_writes);
    try std.testing.expectEqual(empty_generation or !invalid_tail, fixture.destination_handoff_identity_reads != 0);
    if (non_raft) {
        for (fixture.donors) |donor| try std.testing.expect((try donor.orderedApplyReceipt()) == null);
        for (fixture.dbs, fixture.target_open) |target, opened| if (opened) try std.testing.expect((try target.orderedApplyReceipt()) == null);
    }
    var published = (try source.adminSnapshot()).?;
    defer source.freeAdminSnapshot(&published);
    try std.testing.expectEqual(plan.expected_incarnation, published.status.metadata_incarnation);
    try std.testing.expectEqual(records.len, published.tables.len);
    for (published.tables) |record| {
        try std.testing.expectEqual(std.mem.eql(u8, record.name, "docs"), record.requires_statement_timeline);
    }
    if (unsupported_native_empty) {
        // Recover an already admitted unsupported plan through cancellation,
        // never through a fabricated Raft receipt or an endless retry.
        for (published.tables) |record| try std.testing.expect(record.table_id >= 10 and record.table_id <= 12);
        for (fixture.donors) |original| {
            try std.testing.expect((try original.relationalTopologyStatus()).fence == null);
            for ([_][]const u8{ "row", "removed" }) |key| {
                const row = (try original.lookup(alloc, key, .{})).?;
                defer alloc.free(row.json);
                try std.testing.expectEqual(@as(?u64, 123), try original.getTimestamp(alloc, key));
                var parsed = try std.json.parseFromSlice(std.json.Value, alloc, row.json, .{});
                defer parsed.deinit();
                try std.testing.expectEqual(@as(i64, if (std.mem.eql(u8, key, "row")) 2 else 4), parsed.value.object.get("x").?.integer);
            }
        }
        for (fixture.dbs, fixture.target_open) |target, opened| if (opened) {
            try std.testing.expect((try target.relationalTopologyStatus()).fence == null);
            var state = (try target.restoreStagingStatus(alloc)).?;
            defer state.deinit();
            try std.testing.expectEqual(.canceled, state.value.phase);
        };
        return;
    }
    if (invalid_tail) {
        // Target overflow is terminal only for the immutable rewrite. All old
        // names/identities and acknowledged source mutations remain live.
        for (published.tables) |record| try std.testing.expect(record.table_id >= 10 and record.table_id <= 12);
        const original = (try fixture.donors[0].lookup(alloc, "row", .{})).?;
        defer alloc.free(original.json);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, original.json, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(i64, 8), parsed.value.object.get("g").?.integer);
        _ = try Fixture.sourceBatch(&fixture, alloc, "parent", .{ .writes = &.{.{ .key = "after-cancel", .value = "{\"id\":4,\"x\":1}" }} });
        for (plan.targets) |target| for (target.rewrite_sources) |scope| {
            const progress = try fixture.donors[try Fixture.index(target.table.name)].onlineSourceStatus(scope);
            try std.testing.expectEqual(.released, progress.phase);
        };
        return;
    }
    for (published.tables) |record| try std.testing.expect(record.table_id >= 13);
    if (empty_generation) {
        try std.testing.expectEqual(@as(usize, 0), fixture.imports);
        try std.testing.expectEqual(source_operations_before_execution, fixture.source_operations);
        for (fixture.dbs, fixture.donors, 0..) |target, original, i| {
            try std.testing.expect((try target.lookup(alloc, "row", .{})) == null);
            try std.testing.expectEqual(@as(u64, 0), target.core.table_catalog.row_count);
            const retained = (try original.lookup(alloc, "row", .{})).?;
            alloc.free(retained.json);
            try std.testing.expect(fixture.faults_seen[i] & 13 == 13);
        }
        return;
    }
    for (fixture.dbs, 0..) |target, i| {
        const row = (try target.lookup(alloc, "row", .{})).?;
        defer alloc.free(row.json);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, row.json, .{});
        defer parsed.deinit();
        if (i == 0) {
            try std.testing.expectEqual(@as(i64, 21), parsed.value.object.get("g").?.integer);
            try std.testing.expectEqual(@as(?u64, 987), try target.getTimestamp(alloc, "row"));
            try std.testing.expect((try target.lookup(alloc, "removed", .{})) == null);
            const added = (try target.lookup(alloc, "new", .{})).?;
            defer alloc.free(added.json);
            var added_parsed = try std.json.parseFromSlice(std.json.Value, alloc, added.json, .{});
            defer added_parsed.deinit();
            try std.testing.expectEqual(@as(i64, 27), added_parsed.value.object.get("g").?.integer);
        } else if (i == 1) try std.testing.expectEqual(@as(i64, 3), parsed.value.object.get("g").?.integer) else try std.testing.expect(!parsed.value.object.contains("g"));
        try std.testing.expect(fixture.faults_seen[i] & 15 == 15);
    }
}

pub fn runWithSource(comptime Driver: type, invalid_child: bool, override: ?http.StatusSource) !void {
    return runWithPersistence(Driver, invalid_child, override, null);
}

pub fn runWithPersistence(comptime Driver: type, invalid_child: bool, override: ?http.StatusSource, persistence: ?restore_jobs.ReplicatedPersistence) !void {
    return runWithPolicy(Driver, invalid_child, override, persistence, .{});
}

pub const Policy = struct { failover_safe: bool = false, guard: ?http.RestoreExecutionGuard = null, gate: ?db.ReplicationWriteGate = null, mirror: ?db.ReplicationAsyncEffectMirror = null, term: u64 = 1, portable: bool = false, released_docs: bool = false, restart_after_commit: bool = false, table_restore: bool = false, migration: bool = false, generated: bool = false, remote_owner: bool = false, benchmark_rows: usize = 1, benchmark_deadline_ms: u32 = 30_000, validation_route_gaps: usize = 0, validation_refusals: usize = 0, remove_connection_after_publication: bool = false };

fn generatedSchema(alloc: std.mem.Allocator, input: []const u8, default_base: []const u8) ![]const u8 {
    var schema = try std.json.parseFromSlice(std.json.Value, alloc, input, .{});
    defer schema.deinit();
    const a = schema.arena.allocator();
    const properties = schema.value.object.getPtr("document_schemas").?.object.getPtr("row").?.object.getPtr("schema").?.object.getPtr("properties").?;
    const integer = try std.json.parseFromSlice(std.json.Value, a, "{\"type\":\"integer\"}", .{});
    try properties.object.put(a, "base", integer.value);
    try properties.object.put(a, "doubled", integer.value);
    try properties.object.put(a, "later", integer.value);
    const expressions = try std.json.parseFromSlice(std.json.Value, a,
        \\[{"column":"id","expression":{"op":"add","args":[{"op":"column","column":"base"},{"op":"literal","type":"integer","value":"1"}]}},{"column":"doubled","expression":{"op":"multiply","args":[{"op":"column","column":"id"},{"op":"literal","type":"integer","value":"2"}]}}]
    , .{});
    try schema.value.object.put(a, "generated_columns", expressions.value);
    var defaults = try std.json.parseFromSlice(std.json.Value, a, try std.fmt.allocPrint(a, "[{{\"column\":\"base\",\"expression\":{{\"op\":\"literal\",\"type\":\"integer\",\"value\":\"{s}\"}}}}]", .{default_base}), .{});
    if (!std.mem.eql(u8, default_base, "0")) {
        const later = try std.json.parseFromSlice(std.json.Value, a, "{\"column\":\"later\",\"expression\":{\"op\":\"literal\",\"type\":\"integer\",\"value\":\"9\"}}", .{});
        try defaults.value.array.append(later.value);
    }
    try schema.value.object.put(a, "column_defaults", defaults.value);
    const indexes = try std.json.parseFromSlice(std.json.Value, a,
        \\[{"name":"generated_cover","keys":[{"column":"id"}],"include_columns":["doubled"],"where":[{"column":"id","op":"gt","value":0}]}]
    , .{});
    try schema.value.object.put(a, "relational_indexes", indexes.value);
    return std.json.Stringify.valueAlloc(alloc, schema.value, .{});
}

/// Materialize the source snapshot after an accepted child-generation
/// publication. Direct schema mutation is correctly forbidden for an existing
/// external FK child; the backup fixture must exercise the same fenced owner
/// install that a metadata publication drives. The invalid-child variant is
/// intentionally a malformed source backup for restore validation.
fn publishSourceChildSchema(alloc: std.mem.Allocator, parent: *db.DB, source: *db.DB, schema_json: []const u8, namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace) !void {
    const public_schema = @import("antfly_local_sources").schema_mod;
    const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology;
    const catalog = @import("antfly_local_sources").storage_db_relational_integrity_catalog;
    const before_schema = (try source.getSchemaJson(alloc)) orelse return error.MissingSourceSchema;
    defer alloc.free(before_schema);
    const before_catalog = try source.core.store.get(alloc, catalog.key);
    defer alloc.free(before_catalog);
    var before_catalog_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(before_catalog, &before_catalog_digest, .{});
    var parsed = try public_schema.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const runtime_schema = try public_schema.deriveRuntimeTableSchema(alloc, parsed);
    defer @import("antfly_local_sources").storage_schema.freeSchema(alloc, runtime_schema);
    var prepared = try source.core.prepareSchemaMetadataPublishedChild(runtime_schema, &.{.{ .key = "\x00\x00__metadata__:schema_json", .value = schema_json }});
    defer prepared.deinit();
    const generation = (prepared.integrity_catalog.?.catalog.find(.foreign_key, "parent_fk") orelse return error.IntegrityCatalogChanged).generation;
    var after_catalog_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(prepared.integrity_catalog.?.value, &after_catalog_digest, .{});
    var before_schema_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(before_schema, &before_schema_digest, .{});
    var schema_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(schema_json, &schema_digest, .{});
    const identity = try source.relationalTopologyIdentity();
    const fence: topology.Fence = .{
        .role = .child_generation_source,
        .transition_id = 699,
        .attempt = 1,
        .admission_epoch = identity.next_epoch,
        .peer_group_id = namespace.shard_id,
        .owner_group_id = namespace.shard_id,
        .namespace = namespace,
        .catalog_digest = before_catalog_digest,
    };
    try source.applyRelationalTopologyControl(.{ .action = .begin, .fence = fence }, null);
    const parent_identity = try parent.relationalTopologyIdentity();
    const parent_fence: topology.Fence = .{
        .role = .child_generation_parent,
        .transition_id = fence.transition_id,
        .attempt = fence.attempt,
        .admission_epoch = parent_identity.next_epoch,
        .peer_group_id = namespace.shard_id,
        .owner_group_id = parent.core.identity_namespace.shard_id,
        .namespace = parent.core.identity_namespace,
        .catalog_digest = parent_identity.catalog_digest,
    };
    const transition: @import("antfly_local_sources").storage_db_relational_integrity_generation_admission.Transition = .{
        .child_table_id = namespace.table_id,
        .child_table_name = "child",
        .constraint_name = "parent_fk",
        .expected_generation = null,
        .next_generation = generation,
        .plan_id = @splat(6),
        .decision_digest = @splat(7),
    };
    try parent.applyRelationalTopologyControl(.{ .action = .begin, .fence = parent_fence }, null);
    try parent.applyRelationalTopologyControl(.{ .action = .stage_child_generation, .fence = parent_fence, .child_generations = &.{transition} }, null);
    try parent.applyRelationalTopologyControl(.{ .action = .activate_child_generation, .fence = parent_fence, .child_generations = &.{transition} }, null);
    try source.installPublishedChildSchema(alloc, schema_json, .{
        .fence = fence,
        .before_schema_json_digest = before_schema_digest,
        .schema_json_digest = schema_digest,
        .before_catalog_digest = before_catalog_digest,
        .after_catalog_digest = after_catalog_digest,
        .ordered_receipt = .{ .term = 1, .index = 1 },
    });
    try parent.applyRelationalTopologyControl(.{ .action = .acknowledge_child_generation, .fence = parent_fence, .child_generations = &.{transition} }, null);
    {
        var read = try parent.core.store.beginReadTxn();
        defer read.abort();
        const admission = @import("antfly_local_sources").storage_db_relational_integrity_generation_admission;
        const accepted = (try admission.load(&read, transition.child_table_name, transition.constraint_name)) orelse return error.MissingParentGeneration;
        try std.testing.expectEqual(admission.Phase.active, accepted.phase);
        try std.testing.expectEqual(namespace.table_id, accepted.child_table_id);
        try std.testing.expectEqual(generation, accepted.active_generation.?);
    }
    try std.testing.expect((try parent.relationalTopologyStatus()).fence == null);
    try std.testing.expect((try source.relationalTopologyStatus()).fence == null);
}
pub fn runStandaloneMigration(comptime Driver: type, portable: bool) !void {
    return runStandalone(Driver, .{ .portable = portable, .migration = true, .restart_after_commit = true });
}

pub fn runReleasedBackup(comptime Driver: type) !void {
    const policy: Policy = .{ .portable = true, .released_docs = true };
    try runStandalone(Driver, policy);
    try runWithPolicy(Driver, false, null, null, policy);
}

fn runStandalone(comptime Driver: type, policy: Policy) !void {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/catalog", .{root});
    defer alloc.free(path);
    var runtime = try db.background_runtime.BackendRuntimeHandle.init(alloc, .{ .backend = .io_threaded });
    defer runtime.deinit();
    var catalog = try @import("../standalone/runtime.zig").DirectWriterTestCatalog.init(alloc, root, path, runtime.ptr());
    defer catalog.deinit();
    try runWithPolicy(Driver, false, catalog.status(), null, policy);
}

pub fn runWithPolicy(comptime Driver: type, invalid_child: bool, override: ?http.StatusSource, persistence: ?restore_jobs.ReplicatedPersistence, policy: Policy) !void {
    // These fixtures measure restore correctness and durability, rather than
    // allocator stack capture. Retain safety checks and explicit leak failure
    // for every corpus size, including ReleaseFast qualification.
    var fixture_allocator = try @import("antfly_platform").allocator.CheckedTestAllocator.init();
    defer fixture_allocator.deinit();
    const alloc = fixture_allocator.allocator();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io });
    defer runtime.deinit();
    var api_runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io, .borrowed_io = .{ .general = std.testing.io, .api = std.testing.io } });
    defer api_runtime.deinit();
    var raft = raft_engine.core.MemoryStorage.init(alloc);
    defer raft.deinit();
    var svc: metadata_service.MetadataService = undefined;
    var fixture: Fixture = .{ .alloc = alloc, .raft = &raft, .runtime = &runtime, .non_raft = override != null, .write_gate = policy.gate, .mirror = policy.mirror, .restart_after_commit = policy.restart_after_commit, .single_table = if (policy.released_docs) "docs" else null, .owner_count = if (policy.table_restore or policy.released_docs) 1 else 3, .validation_route_gaps = policy.validation_route_gaps, .validation_refusals = policy.validation_refusals, .publication_reply_gap = .init(policy.remove_connection_after_publication) };
    var opened: usize = 0;
    defer for (fixture.dbs[0..opened], 0..) |target, i| {
        if (fixture.target_open[i]) target.close();
        alloc.destroy(target);
    };
    svc = try metadata_service.MetadataService.init(alloc, .{ .host = .{ .local_node_id = 1, .metadata_group_id = 1988, .replica_root_dir = try std.fmt.allocPrint(a, "{s}/metadata", .{root}), .replica_catalog_path = try std.fmt.allocPrint(a, "{s}/metadata-catalog", .{root}) } }, .{ .host = .{ .host = .{ .descriptor_factory = .{ .ptr = &fixture, .vtable = &.{ .build_descriptor = Fixture.descriptor, .free_descriptor = Fixture.freeDescriptor } } } } }, .{});
    defer svc.deinit();
    _ = try svc.ensureMetadataReplica(.{ .group_id = 1988, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .empty });
    try svc.campaignMetadataGroup();
    try establishMetadataIncarnation(&svc);
    const source = override orelse http.StatusSource.fromMetadataService(&svc);
    fixture.source = source;
    var node_config = try Driver.nodeConfig(alloc);
    defer node_config.deinit();
    fixture.node_config = &node_config;
    var server = http.ApiHttpServer.init(alloc, .{ .deployment_mode = if (fixture.non_raft) .standalone else .distributed, .backend_runtime = &api_runtime, .node_config = &node_config, .restore_owner = .{ .ptr = &fixture, .execute_fn = if (policy.remote_owner) Fixture.remoteOwner else Fixture.owner }, .restore_validation = .{ .status = source, .factory = .{ .ptr = &fixture, .bind = Fixture.bind }, .timings = if (policy.benchmark_rows > 1) &fixture.validation_timings else null }, .session_router = .{ .ptr = &fixture, .vtable = &.{ .local_node_id = Fixture.local, .local_status = Fixture.localStatus, .group_leader_node_id = Fixture.leader, .node_base_uri = Fixture.uri } } }, source, null, null);
    defer server.deinit();
    var owner_server = http.ApiHttpServer.init(alloc, .{ .deployment_mode = server.cfg.deployment_mode, .backend_runtime = &api_runtime, .node_config = &node_config, .restore_owner = .{ .ptr = &fixture, .execute_fn = Fixture.owner } }, source, null, null);
    owner_server.cfg.internal_service_secret = "restore-worker-test-secret-0123456789";
    owner_server.cfg.internal_service_issuer = "restore-worker-test";
    defer owner_server.deinit();
    var owner_transport = @import("../raft/transport/std_http_executor.zig").StdHttpExecutor.init(alloc, .{});
    defer owner_transport.deinit();
    var owner_listener: ?@import("http_test_runtime.zig").Runtime = if (policy.remote_owner) try @import("http_test_runtime.zig").Runtime.startOwned(alloc, &owner_server) else null;
    defer if (owner_listener) |*listener| listener.deinit();
    if (owner_listener) |*listener| {
        fixture.owner_uri = try listener.baseUri(a);
        fixture.owner_http = owner_transport.executor();
    }
    server.cfg.hot_standby_failover_safe_mutations_only = policy.failover_safe;
    server.cfg.restore_execution_guard = policy.guard;
    server.restore_leadership_term.store(policy.term, .release);
    server.restore_job_store.deinit();
    server.restore_job_store = restore_jobs.Store.initWithIo(alloc, std.testing.io);
    if (persistence) |store| {
        try server.restore_job_store.attachReplicated(store);
        try server.restore_job_store.prepareReplicatedLeadership(alloc, policy.term);
    } else {
        const job_store = try alloc.create(restore_jobs.OpenedStore);
        job_store.* = try restore_jobs.OpenedStore.open(alloc, try std.fmt.allocPrint(a, "{s}/restore-jobs", .{root}));
        try server.restore_job_store.attach(job_store);
    }
    const location = try std.fmt.allocPrint(a, "file://{s}", .{root});
    const incarnation = (try source.status()).metadata_incarnation orelse return error.MetadataIncarnationUnavailable;
    const admitted = try server.restore_job_store.start(a, .{ .expected_incarnation = incarnation, .scope = if (policy.table_restore) .table else .cluster, .source_kind = .cluster_cohort, .table_name = if (policy.table_restore) "parent" else null, .backup_id = "daily", .location = location, .connection = "test-backups", .idempotency_namespace = "restore-worker-mixed", .table_names = if (policy.table_restore) null else if (policy.released_docs) &.{"docs"} else &.{ "parent", "child", "docs" } });
    const queued = try std.json.parseFromSlice(restore_jobs.JobState, a, admitted, .{});
    const running = (try server.restore_job_store.begin(a, queued.value.job_id)).?;
    const worker = try std.json.parseFromSlice(restore_jobs.JobState, a, running, .{});
    _ = try server.restore_job_store.ensureStagingAttempt(a, worker.value.job_id, worker.value.attempt_id);
    const plan_id = try stages.idForAttempt(worker.value.job_id, worker.value.attempt_id);
    var manifests: [3]backups.TableBackupManifest = undefined;
    var sources: [3]driver.SourceTable = undefined;
    const aggregate: backups.ClusterBackupManifest = if (policy.released_docs) released: {
        // The released artifact predates cohort seals. Exercise the same
        // independent repository path used for historical cluster manifests.
        const prefix = "pkg/antfly-embedded/src/storage/testdata/v02-server/";
        const schema = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, prefix ++ "schema.json", a, .limited(16 * 1024));
        const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, prefix ++ "portable.afb", a, .limited(64 * 1024));
        const artifact = try std.fmt.allocPrint(a, "{s}/docs.afb", .{root});
        try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = artifact, .data = bytes });
        const integrity = try backups.artifactIntegrityAlloc(a, std.testing.io, .portable, artifact);
        try std.testing.expectEqualStrings("0ad23cc649f9c4be700f109d43a7428c8407541cf6d9e5746373ce30a33a3eea", integrity.sha256);
        // IDs in the released doc_identity_batch, key 03 ff 00. The
        // repository verifier checks all three against the AFB before import.
        const group = 0x3c6295b055693e76;
        const table: tables.TableRecord = .{
            .table_id = 0xfcbe982a19ad5897,
            .name = "docs",
            .schema_json = schema,
            .indexes_json =
            \\{"full_text_index_v0":{"type":"full_text"},"dense":{"type":"embeddings","external":true,"dimension":3},"links":{"type":"graph","edge_types":[{"name":"knows"}]}}
            ,
        };
        manifests[0] = try backups.createManifest(a, "daily", .portable, &table, &.{.{
            .group_id = group,
            .range_id = group,
            .doc_identity_shard_id = group,
            .doc_identity_range_id = group,
            .start_key = "",
            .snapshot_path = "docs.afb",
            .artifact_size_bytes = integrity.size_bytes,
            .artifact_sha256 = integrity.sha256,
        }});
        sources[0] = try driver.repositorySource(a, &manifests[0]);
        break :released .{ .backup_id = "daily", .timestamp = "2026-01-01T00:00:00Z", .location = location, .antfly_version = "0.2.5", .expected_table_count = 1, .completed_table_count = 1, .tables = &.{.{ .name = "docs", .table_backup_id = "daily" }} };
    } else current: {
        const plain_schema = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
        const parent_schema = "{\"version\":2,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"unique_constraints\":[{\"name\":\"pk\",\"columns\":[\"id\"]}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
        const child_schema = "{\"version\":2,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"foreign_keys\":[{\"name\":\"parent_fk\",\"child_columns\":[\"id\"],\"parent_table\":\"parent\",\"parent_columns\":[\"id\"]}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
        const previous_doc_schema = "{\"version\":0,\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"name\":{\"type\":\"string\",\"x-antfly-types\":[\"text\"]}}}}}}";
        const active_doc_schema = "{\"version\":1,\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"name\":{\"type\":\"string\",\"x-antfly-types\":[\"keyword\"]}}}}}}";
        var owners: [3]cohort.Owner = undefined;
        var proofs: [3]cohort.TableProof = undefined;
        var seals: [3]cohort.SealReceipt = undefined;
        var originals: [3]db.DB = undefined;
        var originals_open: usize = 0;
        defer for (originals[0..originals_open]) |*original| original.close();
        var namespaces: [3]@import("antfly_local_sources").storage_db_doc_identity.Namespace = undefined;
        var schemas: [3][]const u8 = undefined;
        for ([_][]const u8{ "parent", "child", "docs" }, 0..) |_, i| {
            const namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace = .{ .table_id = 10 + i, .shard_id = 20 + i, .range_id = 20 + i };
            const path = try std.fmt.allocPrint(a, "{s}/source-{d}", .{ root, i });
            originals[i] = try db.DB.open(alloc, path, .{ .backend_runtime = &runtime, .identity_namespace = namespace, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
            originals_open += 1;
            const original = &originals[i];
            namespaces[i] = namespace;
            try original.setSchemaJson(alloc, if (i == 2) (if (policy.migration) previous_doc_schema else "{}") else if (policy.generated) try generatedSchema(a, plain_schema, "0") else plain_schema);
            const input = try a.alloc(db.types.BatchWrite, policy.benchmark_rows);
            for (input, 0..) |*row, ordinal| row.* = .{ .key = if (ordinal == 0) "row" else try std.fmt.allocPrint(a, "row-{d:0>8}", .{ordinal}), .value = if (policy.migration and i == 2) "{\"id\":1,\"name\":\"Old Mapping\"}" else try std.fmt.allocPrint(a, "{{\"id\":{d}}}", .{ordinal + (if (invalid_child and i == 1) @as(usize, 2) else 1)}) };
            if (policy.generated and i < 2) for (input, 0..) |*row, ordinal| {
                row.value = if (ordinal == 0 and !(invalid_child and i == 1)) "{}" else try std.fmt.allocPrint(a, "{{\"base\":{d}}}", .{ordinal + @intFromBool(invalid_child and i == 1)});
            };
            try original.batch(.{ .timestamp_ns = 123, .writes = input });
            const base_schema = switch (i) {
                0 => parent_schema,
                1 => child_schema,
                else => if (policy.migration) active_doc_schema else "{}",
            };
            const schema = if (policy.generated and i < 2) try generatedSchema(a, base_schema, "7") else base_schema;
            schemas[i] = schema;
            if (i != 1) try original.setSchemaJson(alloc, schema);
        }
        if (policy.table_restore) {
            // This request intentionally selects only the parent table. A source
            // parent with an accepted external child generation would require a
            // dependency-complete multi-table restore, so keep this one-table
            // fixture independent instead of bypassing Plan validation.
            schemas[1] = if (policy.generated) try generatedSchema(a, plain_schema, "0") else plain_schema;
        } else {
            // The child source is published only after its parent owner durably
            // accepts the exact FK generation. Snapshot seals then see one
            // coherent source cohort, including the parent admission record.
            try publishSourceChildSchema(alloc, &originals[0], &originals[1], schemas[1], namespaces[1]);
        }
        for ([_][]const u8{ "parent", "child", "docs" }, 0..) |name, i| {
            const original = &originals[i];
            const namespace = namespaces[i];
            const schema = schemas[i];
            const identity = try original.relationalTopologyIdentity();
            const fence: @import("antfly_local_sources").storage_db_relational_integrity_topology.Fence = .{ .transition_id = 700, .attempt = 1, .owner_group_id = namespace.shard_id, .peer_group_id = namespace.shard_id, .admission_epoch = identity.next_epoch, .role = .backup_snapshot, .namespace = namespace, .catalog_digest = identity.catalog_digest };
            try original.applyRelationalTopologyControl(.{ .fence = fence, .action = .begin }, null);
            const seal = try original.sealBackupCohort("cohort", fence, .none);
            try original.applyRelationalTopologyControl(.{ .fence = fence, .action = .release }, null);
            const format: backups.BackupFormat = if (policy.portable) .portable else .native;
            const relative = if (policy.portable) try std.fmt.allocPrint(a, "source-{d}.afb", .{i}) else try std.fmt.allocPrint(a, "source-{d}.snapshots/snapshot", .{i});
            const artifact_path = try std.fmt.allocPrint(a, "{s}/{s}", .{ root, relative });
            var source_summary: ?[]portable_backup.SourceGenerationAdmissionSummaryEntry = null;
            if (policy.portable) {
                var file = try std.Io.Dir.cwd().createFile(std.testing.io, artifact_path, .{});
                defer file.close(std.testing.io);
                var buffer: [65536]u8 = undefined;
                var writer = file.writer(std.testing.io, &buffer);
                try original.exportBackupCohortPortable(seal, &writer.interface, .{ .source_generation_summary_output = .{ .alloc = a, .output = &source_summary } }, .none);
                try writer.end();
                try file.sync(std.testing.io);
            } else _ = try original.exportBackupCohort(seal, "snapshot", .none);
            const integrity = try backups.artifactIntegrityAlloc(a, std.testing.io, format, artifact_path);
            const inventory = if (!policy.portable) try backups.nativeGenerationManifestIntegrityAllocWithCancellation(a, std.testing.io, artifact_path, .none) else null;
            // This descriptor came from the same pinned read transaction as the
            // AFB blocks, even though the live source resumed after its seal.
            const accepted_summary: []const portable_backup.SourceGenerationAdmissionSummaryEntry = if (policy.portable) source_summary orelse return error.BackupIntegrityFailure else &.{};
            const accepted_digest: ?[32]u8 = if (policy.portable) try portable_backup.sourceGenerationAdmissionSummaryDigest(namespace, accepted_summary) else null;
            const table: tables.TableRecord = .{ .table_id = namespace.table_id, .name = name, .schema_json = schema, .read_schema_json = if (policy.migration and i == 2) previous_doc_schema else "", .indexes_json = if (policy.migration and i == 2) "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v1\":{\"type\":\"full_text\"}}" else "{}" };
            manifests[i] = try backups.createManifest(a, "daily", format, &table, &.{.{ .group_id = namespace.shard_id, .range_id = namespace.range_id, .doc_identity_shard_id = namespace.shard_id, .doc_identity_range_id = namespace.range_id, .start_key = "", .snapshot_path = relative, .artifact_size_bytes = integrity.size_bytes, .artifact_sha256 = integrity.sha256, .native_manifest_size_bytes = if (inventory) |v| v.size_bytes else 0, .native_manifest_sha256 = if (inventory) |v| v.sha256 else "", .accepted_generation_summary = accepted_summary, .accepted_generation_summary_digest = accepted_digest }});
            owners[i] = .{ .table_name = name, .range_start = "", .range_end = "", .fence = fence, .artifact_id = "snapshot", .capture_node_id = 1 };
            proofs[i] = .{ .table_id = namespace.table_id, .name = name, .definition = @splat(1), .manifest_definition = cohort.manifestDefinition(name, table.description, schema, table.read_schema_json, table.indexes_json, table.replication_sources_json) };
            seals[i] = .{ .handle = seal, .source_node_id = 1 };
        }
        const proof: cohort.Job = .{ .id = 700, .revision = 20, .attempt_id = "fixture", .backup_id = "daily", .location = location, .connection = "test-backups", .artifact_format = if (policy.portable) .portable else .native, .tables = &proofs, .state = .{ .phase = .publishing, .metadata_digest = @splat(4), .owners = &owners }, .seals = &seals };
        std.mem.sort(cohort.Owner, &owners, {}, struct {
            fn less(_: void, lhs: cohort.Owner, rhs: cohort.Owner) bool {
                return std.mem.lessThan(u8, lhs.table_name, rhs.table_name);
            }
        }.less);
        std.mem.sort(cohort.TableProof, &proofs, {}, struct {
            fn less(_: void, lhs: cohort.TableProof, rhs: cohort.TableProof) bool {
                return std.mem.lessThan(u8, lhs.name, rhs.name);
            }
        }.less);
        for (&manifests, &sources) |*manifest, *selected| selected.* = try driver.cohortSource(a, proof, manifest);
        break :current .{ .backup_id = "daily", .timestamp = "2026-01-01T00:00:00Z", .location = location, .antfly_version = "test", .expected_table_count = 3, .completed_table_count = 3, .tables = &.{ .{ .name = "parent", .table_backup_id = "daily" }, .{ .name = "child", .table_backup_id = "daily" }, .{ .name = "docs", .table_backup_id = "daily" } }, .cohort_json = try std.json.Stringify.valueAlloc(a, proof, .{}) };
    };
    const aggregate_bytes = try std.json.Stringify.valueAlloc(a, aggregate, .{});
    var aggregate_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(aggregate_bytes, &aggregate_digest, .{});
    // Reserve against the actual destination. Replicated document tables
    // need a fresh statement timeline bound to this metadata incarnation.
    const deployment = server.cfg.deployment_mode;
    const selected_sources = sources[0..fixture.owner_count];
    const selected = driver.buildPlan(a, plan_id, aggregate_digest, selected_sources, &.{}, &.{}, "fail_if_exists", deployment);
    const distributed_migration = policy.migration and !deployment.isStandalone();
    var plan = if (distributed_migration) rejected: {
        // A document with an active read mapping is ineligible for a fresh
        // timeline. Check both the planner and the replicated admission gate
        // when a client supplies an otherwise valid standalone plan.
        try std.testing.expectError(error.InvalidRestoreMigrationState, selected);
        break :rejected (try driver.buildPlan(a, plan_id, aggregate_digest, selected_sources, &.{}, &.{}, "fail_if_exists", .standalone)).plan.?;
    } else (try selected).plan.?;
    plan.expected_incarnation = incarnation;
    plan.source_location = location;
    plan.source_connection = "test-backups";
    if (!policy.released_docs) {
        try plan.bindCohortAudiences(a, try driver.hasSingleTableCohortLineage(a, plan));
        try driver.rebindCohortContextSources(a, &plan);
    }
    try plan.validate(a);
    const command = try std.json.Stringify.valueAlloc(a, stages.Command{ .id = plan.id, .action = .reserve, .plan = plan }, .{});
    if (distributed_migration) {
        try std.testing.expectError(error.InvalidRestoreStaging, source.applyRestoreStaging(a, command, .{}));
        try std.testing.expect((try source.getRestoreStaging(a, plan_id, .{})) == null);
        var unchanged = (try source.adminSnapshot()).?;
        defer source.freeAdminSnapshot(&unchanged);
        try std.testing.expectEqual(@as(usize, 0), unchanged.tables.len);
        try std.testing.expectEqual(@as(usize, 0), unchanged.ranges.len);
        try std.testing.expectEqual(@as(usize, 0), fixture.owner_calls);
        try std.testing.expectEqual(@as(usize, 0), fixture.publications);
        return;
    }
    const reserved = try source.applyRestoreStaging(a, command, .{});
    const job = try std.json.parseFromSlice(stages.Job, a, reserved, .{});
    try std.testing.expectEqual(stages.State.importing, job.value.state);
    try std.testing.expectEqualDeep(plan.expected_incarnation, job.value.plan.expected_incarnation);
    try std.testing.expectEqualDeep(plan.audience_bindings, job.value.plan.audience_bindings);
    for (job.value.plan.targets, 0..) |target, i| {
        const needs_timeline = !deployment.isStandalone() and std.mem.eql(u8, target.table.name, "docs");
        try std.testing.expectEqual(needs_timeline, target.table.requires_statement_timeline);
        try std.testing.expect(target.table.statement_timeline == null);
        const scope = try stages.ownerScope(a, job.value.plan, job.value.plan_digest, target, target.ranges[0]);
        fixture.scopes[i] = scope;
        fixture.cache_paths[i] = try std.fmt.allocPrint(a, "{s}/decoder-{d}", .{ root, i });
        fixture.target_paths[i] = try std.fmt.allocPrint(a, "{s}/target-{d}", .{ root, i });
        const database = try alloc.create(db.DB);
        fixture.dbs[i] = database;
        opened += 1;
        try fixture.openTarget(i);
        try database.setSchemaJson(alloc, target.table.schema_json);
        try database.reserveRestoreStagingScoped(alloc, scope);
        const bootstrap = try stages.ownerBootstrapForRangeIndex(alloc, job.value.plan, job.value.plan_digest, target, 0);
        try std.testing.expectEqual(scope.digest(), bootstrap.scope.digest());
        try database.installRestoreStagingBootstrap(alloc, bootstrap);
        _ = try @import("../metadata/table_provisioner.zig").reconcileDbIndexesWithOptions(alloc, database, target.table.indexes_json, .{ .restore_build_only = true });
        // Match production provisioning: initialization is local and hidden;
        // only the authorized owner generation may start emitting HA effects.
        try database.attachRestoreStagingReplicationMirror(policy.mirror);
    }
    var hidden = (try source.adminSnapshot()).?;
    try std.testing.expectEqual(@as(usize, 0), hidden.tables.len);
    source.freeAdminSnapshot(&hidden);
    _ = try server.restore_job_store.retryRunning(a, worker.value, "RestoreStagingYield", 0);
    const started_ns = @import("antfly_platform").time.monotonicNs();
    // Debug and contended runs can admit one row per cooperative slice. Scale
    // the fixture's work bound with its corpus instead of assuming that every
    // owner imports hundreds of rows within the same CPU quantum.
    const corpus_slice_budget = 120 + 8 * policy.benchmark_rows * fixture.owner_count;
    const slice_budget = @max(corpus_slice_budget, if (policy.restart_after_commit) @as(usize, 6000) else 120);
    var connection_removed = false;
    errdefer std.debug.print("restore cohort failed table={} invalid_child={} drop_connection={} removed={} imports={d} validations={d} commits={d} publications={d}\n", .{ policy.table_restore, invalid_child, policy.remove_connection_after_publication, connection_removed, fixture.imports, fixture.validations, fixture.sequence, fixture.publications });
    for (0..slice_budget) |_| {
        if (policy.remove_connection_after_publication and !connection_removed) {
            const staged = (try source.getRestoreStaging(a, plan_id, .{})) orelse return error.RestoreStagingScopeChanged;
            const live = try std.json.parseFromSlice(stages.Job, a, staged, .{});
            if (live.value.state == .published) {
                const current = (try server.restore_job_store.loadRecord(a, worker.value.job_id)).?;
                const saved = try std.json.parseFromSlice(restore_jobs.JobState, a, current, .{});
                try std.testing.expectEqual(restore_jobs.StagingResolution.active, saved.value.staging_resolution);
                server.cfg.node_config = null;
                connection_removed = true;
            }
        }
        try Driver.work(&server, worker.value.job_id);
        // A routing/authentication setup error is not a simulated owner retry.
        // Fail promptly with the first bounded HTTP diagnostic above instead
        // of spending the recovery matrix's whole budget outside the owner.
        if (policy.remote_owner and fixture.remote_calls >= 4 and fixture.owner_calls == 0)
            return error.RestoreOwnerRouteDidNotReachOwner;
        const bytes = (try server.restore_job_store.load(a, worker.value.job_id)).?;
        const state = try std.json.parseFromSlice(restore_jobs.JobState, a, bytes, .{});
        if (policy.validation_route_gaps != 0 or policy.validation_refusals != 0) {
            // Owner routing gaps preserve the pinned attempt and all durable
            // validation progress rather than adding replicated job retries.
            try std.testing.expectEqual(worker.value.attempt_id, state.value.attempt_id);
            if (state.value.phase == .queued) {
                std.debug.print("pinned restore requeued at owner phase={d} cursor={d} validation={d} gaps={d} refusals={d} reason={s}\n", .{ state.value.staging_owner_phase, state.value.staging_owner_cursor, state.value.staging_validation_phase, fixture.validation_route_gaps, fixture.validation_refusals, state.value.last_error orelse "" });
                return error.StagedAttemptRequeued;
            }
        }
        if (state.value.phase == .succeeded) {
            try std.testing.expect(!invalid_child);
            if (policy.remove_connection_after_publication and !connection_removed) return error.PublicationReplyFaultNotObserved;
            if (policy.portable and !policy.table_restore and !policy.released_docs) {
                var parent_progress = (try fixture.dbs[0].restoreStagingStatus(a)) orelse return error.RestoreSourceProofMissing;
                defer parent_progress.deinit();
                // The proof-only page must commit before validation and
                // activation; a successful job alone would not prove it was
                // durably imported into the hidden parent owner.
                try std.testing.expect(parent_progress.value.source_generation_proofs_complete);
            }
            const result = try std.json.parseFromSlice(std.json.Value, a, state.value.result_json orelse return error.MissingRestoreResult, .{});
            if (policy.table_restore) {
                try std.testing.expectEqualStrings("triggered", result.value.object.get("restore").?.string);
                try std.testing.expect(result.value.object.get("committed_table_count") == null);
                try std.testing.expect(result.value.object.get("tables") == null);
            } else {
                try std.testing.expectEqualStrings("completed", result.value.object.get("status").?.string);
                try std.testing.expectEqual(@as(i64, @intCast(fixture.owner_count)), result.value.object.get("committed_table_count").?.integer);
            }
            break;
        }
        if (state.value.phase == .failed) {
            if (!invalid_child) {
                std.debug.print("unexpected restore failure phase={s} reason={s}\n", .{ @tagName(state.value.staging_resolution), state.value.staging_failure });
                return error.UnexpectedRestoreFailure;
            }
            try std.testing.expectEqual(restore_jobs.StagingResolution.canceled, state.value.staging_resolution);
            try std.testing.expectEqualStrings("ConstraintActivationFailed", state.value.staging_failure);
            break;
        }
        if (policy.benchmark_rows > 1 and @import("antfly_platform").time.monotonicNs() - started_ns > @as(u64, policy.benchmark_deadline_ms) * std.time.ns_per_ms) {
            const live_staging_bytes = (try source.getRestoreStaging(a, plan_id, .{})) orelse return error.RestoreStagingScopeChanged;
            var live_staging = try std.json.parseFromSlice(stages.Job, a, live_staging_bytes, .{});
            defer live_staging.deinit();
            std.debug.print("restore benchmark exceeded 30s: rows={d} owner_phase={d} owner_cursor={d} validation_phase={d} validation_owner={d} staging_state={s} staging_completed_owners={d} imports={d} owner_calls={d} import_elapsed_ms={d} max_import_ms={d} apply_elapsed_ms={d} max_apply_ms={d} row_pages={any} page_kinds={any} artifacts={d} validation_calls={d} validation_ms={d} max_validation_ms={d} status_calls={d} status_ms={d} max_status_ms={d} phase={s} error={s}\n", .{
                policy.benchmark_rows * fixture.owner_count,
                state.value.staging_owner_phase,
                state.value.staging_owner_cursor,
                state.value.staging_validation_phase,
                state.value.staging_validation_owner,
                @tagName(live_staging.value.state),
                live_staging.value.completed_owners,
                fixture.imports,
                fixture.owner_calls,
                fixture.import_elapsed_ns / std.time.ns_per_ms,
                fixture.import_max_ns / std.time.ns_per_ms,
                fixture.import_apply_elapsed_ns / std.time.ns_per_ms,
                fixture.import_apply_max_ns / std.time.ns_per_ms,
                fixture.import_row_page_bins,
                fixture.import_page_kinds,
                fixture.imported_artifacts,
                fixture.validation_owner_calls,
                fixture.validation_owner_elapsed_ns / std.time.ns_per_ms,
                fixture.validation_owner_max_ns / std.time.ns_per_ms,
                fixture.status_owner_calls,
                fixture.status_owner_elapsed_ns / std.time.ns_per_ms,
                fixture.status_owner_max_ns / std.time.ns_per_ms,
                @tagName(state.value.phase),
                state.value.last_error orelse "none",
            });
            fixture.printValidationTimings();
            std.debug.print("restore activation pages={d} rows={d} row_bins={any}\n", .{ fixture.activation_pages, fixture.activation_rows, fixture.activation_row_bins });
            std.debug.print("restore source materialization calls={d} elapsed_ms={d} max_ms={d}\n", .{ fixture.materialization_calls, fixture.materialization_elapsed_ns / std.time.ns_per_ms, fixture.materialization_max_ns / std.time.ns_per_ms });
            for (fixture.dbs[0..fixture.owner_count], 0..) |target, owner_index| {
                var owner_progress = (try target.restoreStagingStatus(a)) orelse continue;
                defer owner_progress.deinit();
                std.debug.print("restore benchmark owner={d} phase={s} rows={d} artifacts_complete={} rows_complete={} proof_complete={}\n", .{
                    owner_index,
                    @tagName(owner_progress.value.phase),
                    owner_progress.value.rows,
                    owner_progress.value.artifacts_complete,
                    owner_progress.value.rows_complete,
                    owner_progress.value.source_generation_proofs_complete,
                });
            }
            return error.RestoreBenchmarkDeadlineExceeded;
        }
        try std.testing.io.sleep(.fromMilliseconds(12), .awake);
    } else {
        const state = try std.json.parseFromSlice(restore_jobs.JobState, a, (try server.restore_job_store.load(a, worker.value.job_id)).?, .{});
        std.debug.print("restore worker did not converge: phase={s} attempt={d} staging_attempt={d} owner_phase={d} owner_cursor={d} validation_phase={d} validation_owner={d} error={s}\n", .{
            @tagName(state.value.phase),
            state.value.attempt_id,
            state.value.staging_attempt_id,
            state.value.staging_owner_phase,
            state.value.staging_owner_cursor,
            state.value.staging_validation_phase,
            state.value.staging_validation_owner,
            state.value.last_error orelse "none",
        });
        return error.RestoreWorkerDidNotConverge;
    }
    var published = (try source.adminSnapshot()).?;
    try std.testing.expectEqual(@as(usize, 0), fixture.validation_route_gaps);
    try std.testing.expectEqual(@as(usize, 0), fixture.validation_refusals);
    try std.testing.expectEqual(@as(usize, 0), fixture.nonempty_begin_calls);
    if (policy.benchmark_rows > 1) {
        var artifact_bytes: u64 = 0;
        for (manifests[0..fixture.owner_count]) |manifest| for (manifest.shards) |shard| {
            artifact_bytes += shard.artifact_size_bytes;
        };
        std.debug.print("restore benchmark format={s} rows={d} artifact_bytes={d} owner_import_calls={d} validation_calls={d} integrity_transactions={d} elapsed_ms={d}\n", .{ if (policy.portable) "portable" else "native", policy.benchmark_rows * fixture.owner_count, artifact_bytes, fixture.imports, fixture.validations, fixture.sequence, (@import("antfly_platform").time.monotonicNs() - started_ns) / std.time.ns_per_ms });
        fixture.printValidationTimings();
        std.debug.print("restore activation pages={d} rows={d} row_bins={any}\n", .{ fixture.activation_pages, fixture.activation_rows, fixture.activation_row_bins });
        std.debug.print("restore source materialization calls={d} elapsed_ms={d} max_ms={d}\n", .{ fixture.materialization_calls, fixture.materialization_elapsed_ns / std.time.ns_per_ms, fixture.materialization_max_ns / std.time.ns_per_ms });
    }
    defer source.freeAdminSnapshot(&published);
    if (policy.remote_owner) try std.testing.expect(fixture.remote_calls > fixture.owner_count);
    if (policy.restart_after_commit) for (fixture.faults_seen[0..fixture.owner_count], job.value.plan.targets) |seen, target| {
        var expected: u8 = if (invalid_child) 1 | 2 | 16 else 1 | 2 | 4 | 8;
        if (!invalid_child) for (target.source_generation_admissions) |range_proof| {
            if (range_proof.entries.len != 0) expected |= 32;
        };
        try std.testing.expectEqual(expected, seen);
    };
    if (invalid_child) {
        try std.testing.expectEqual(@as(usize, 0), published.tables.len);
        try std.testing.expectEqual(@as(usize, 0), fixture.validations);
        try std.testing.expectEqual(@as(usize, 0), fixture.publications);
        for (fixture.dbs[0..fixture.owner_count]) |target| {
            try std.testing.expectError(error.RestoreStagingCanceled, target.lookup(alloc, "row", .{}));
            var progress = (try target.restoreStagingStatus(alloc)).?;
            defer progress.deinit();
            try std.testing.expectEqual(native.Phase.canceled, progress.value.phase);
        }
        return;
    }
    try std.testing.expectEqual(fixture.owner_count, published.tables.len);
    try std.testing.expect(fixture.imports >= fixture.owner_count and fixture.validations >= fixture.owner_count);
    // Documents have no relational constraint activation transaction.
    if (policy.released_docs) try std.testing.expectEqual(0, fixture.sequence) else try std.testing.expect(fixture.sequence > 0);
    if (policy.restart_after_commit or policy.remove_connection_after_publication) try std.testing.expect(fixture.publications >= fixture.owner_count) else try std.testing.expectEqual(fixture.owner_count, fixture.publications);
    for (fixture.dbs[0..fixture.owner_count], job.value.plan.targets) |target, plan_target| {
        if (policy.released_docs and std.mem.eql(u8, plan_target.table.name, "docs")) {
            for ([_][]const u8{ "a", "b" }, [_][]const u8{ "zebrafish alpha", "harbor beta" }) |key, body| {
                var row = (try target.lookup(alloc, key, .{ .include_all_fields = true })) orelse return error.MissingReleasedDocument;
                defer row.deinit(alloc);
                try std.testing.expect(std.mem.indexOf(u8, row.json, body) != null);
            }
            try std.testing.expect((try target.lookup(alloc, "row", .{})) == null);
        } else {
            var row = (try target.lookup(alloc, "row", .{})).?;
            defer row.deinit(alloc);
            try std.testing.expect(std.mem.indexOf(u8, row.json, "1") != null);
        }
        var progress = (try target.restoreStagingStatus(alloc)).?;
        defer progress.deinit();
        try std.testing.expectEqual(native.Phase.published, progress.value.phase);
    }
    if (policy.generated) for (fixture.dbs[0..2]) |target| {
        var row = (try target.lookup(alloc, "row", .{ .include_all_fields = true })).?;
        defer row.deinit(alloc);
        var logical = try std.json.parseFromSlice(std.json.Value, alloc, row.json, .{});
        defer logical.deinit();
        try std.testing.expectEqual(@as(i64, 0), logical.value.object.get("base").?.integer);
        try std.testing.expectEqual(@as(i64, 1), logical.value.object.get("id").?.integer);
        try std.testing.expectEqual(@as(i64, 2), logical.value.object.get("doubled").?.integer);
        try std.testing.expect(!logical.value.object.contains("later"));
        try std.testing.expectEqual(@as(u64, 123), try target.getTimestamp(alloc, "row"));
        var reader = try target.beginRelationalRows(alloc, .{ .index = "generated_cover", .fields = &.{ "id", "doubled" }, .conditions = &.{.{ .column = "id", .op = .gt, .value = .{ .integer = 0 } }} });
        defer reader.deinit();
        var page = try reader.nextPage(alloc, std.testing.io, .{ .time_ns = std.time.ns_per_s });
        defer page.deinit();
        try std.testing.expectEqual(@as(usize, 1), page.rows.len);
        try std.testing.expectEqual(@as(usize, 0), page.primary_lookups);
        try std.testing.expectEqualStrings("{\"id\":1,\"doubled\":2}", page.rows[0].json);
    };
    if (policy.migration) {
        // A portable restore of the parent imports the child's FK proof.
        // The lost install reply must recover the original native receipt.
        if (policy.portable) {
            try std.testing.expect(fixture.faults_seen[0] & 32 != 0);
            const admission = (try fixture.dbs[0].restoreGenerationAdmissionReceipt()) orelse return error.RestoreSourceProofMissing;
            const stamp = admission.native_position orelse return error.InvalidControlReceiptPosition;
            try std.testing.expect(stamp.namespace.eql(fixture.scopes[0].target_namespace));
            try std.testing.expect(stamp.sequence != 0);
            try std.testing.expectEqual(@as(u64, 0), admission.applied_term);
            try std.testing.expectEqual(@as(u64, 0), admission.applied_index);
        }
        fixture.dbs[2].close();
        fixture.target_open[2] = false;
        try fixture.openTarget(2);
        const target = fixture.dbs[2];
        var read_result = try target.search(alloc, .{ .index_name = "full_text_index_v0", .full_text = .{ .match = .{ .field = "name", .text = "mapping" } }, .limit = 1 });
        defer read_result.deinit();
        try std.testing.expectEqual(@as(u32, 1), read_result.total_hits);
        var active_result = try target.search(alloc, .{ .index_name = "full_text_index_v1", .full_text = .{ .term = .{ .field = "name", .term = "Old Mapping" } }, .limit = 1 });
        defer active_result.deinit();
        try std.testing.expectEqual(@as(u32, 1), active_result.total_hits);
    }
}

/// One request-owned SQL producer, real Raft metadata admission, native LSM
/// output and the same recovery/validation/publication worker as backups.
pub const PopulationScenario = enum { populated, no_data, abandoned };

pub fn runPopulation(comptime Driver: type, scenario: PopulationScenario) !void {
    const abandoned = scenario == .abandoned;
    const row_count: usize = if (scenario == .no_data) 0 else 129;
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io });
    defer runtime.deinit();
    var api_runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io, .borrowed_io = .{ .general = std.testing.io, .api = std.testing.io } });
    defer api_runtime.deinit();
    var raft = raft_engine.core.MemoryStorage.init(alloc);
    defer raft.deinit();
    var fixture: Fixture = .{ .alloc = alloc, .raft = &raft, .runtime = &runtime, .owner_count = 1, .restart_after_commit = true, .root = root, .facts_alloc = a, .non_raft = false };
    var allocated: usize = 0;
    defer {
        for (fixture.dbs[0..allocated], 0..) |target, i| {
            if (fixture.target_open[i]) target.close();
            alloc.destroy(target);
        }
    }
    var svc = try metadata_service.MetadataService.init(alloc, .{ .host = .{ .local_node_id = 1, .metadata_group_id = 1988, .replica_root_dir = try std.fmt.allocPrint(a, "{s}/metadata", .{root}), .replica_catalog_path = try std.fmt.allocPrint(a, "{s}/metadata-catalog", .{root}) } }, .{ .host = .{ .host = .{ .descriptor_factory = .{ .ptr = &fixture, .vtable = &.{ .build_descriptor = Fixture.descriptor, .free_descriptor = Fixture.freeDescriptor } } } } }, .{});
    defer svc.deinit();
    _ = try svc.ensureMetadataReplica(.{ .group_id = 1988, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .empty });
    try svc.campaignMetadataGroup();
    try establishMetadataIncarnation(&svc);
    const source = http.StatusSource.fromMetadataService(&svc);
    fixture.source = source;
    var node_config = try Driver.nodeConfig(alloc);
    defer node_config.deinit();
    fixture.node_config = &node_config;
    var server = http.ApiHttpServer.init(alloc, .{ .deployment_mode = .standalone, .backend_runtime = &api_runtime, .node_config = &node_config, .online_merge_io = .{ .ptr = &fixture, .execute_fn = Fixture.sourceIo }, .restore_owner = .{ .ptr = &fixture, .execute_fn = Fixture.owner }, .restore_validation = .{ .status = source, .factory = .{ .ptr = &fixture, .bind = Fixture.bind } } }, source, .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.sourceLookup, .lookup_group_local = Fixture.destinationLookup, .scan = Fixture.scan, .query = Fixture.query } }, .{ .ptr = &fixture, .vtable = &.{ .batch = Fixture.sourceBatch } });
    defer server.deinit();
    server.restore_job_store.deinit();
    server.restore_job_store = restore_jobs.Store.initWithIo(alloc, std.testing.io);
    try server.restore_job_store.attachReplicated(restore_jobs.ReplicatedPersistence.fromLocal(&svc, .{ .load = RewritePersistence.load, .get = RewritePersistence.get, .put = RewritePersistence.put, .delete = RewritePersistence.delete, .delete_many = RewritePersistence.deleteMany, .create_with_staging = RewritePersistence.createWithStaging }));
    try server.restore_job_store.prepareReplicatedLeadership(alloc, 1);
    server.restore_leadership_term.store(1, .release);

    const local = @import("antfly_local_sources");
    const sql = local.sql_catalog;
    const population = local.storage_db_relational_population_contract;
    const Backend = struct {
        fn resolve(_: *anyopaque, _: std.mem.Allocator, _: local.sql_ast.Name, _: sql.Action) !sql.Table {
            return error.TableNotFound;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: sql.Table, _: sql.Scan) !sql.Page {
            return error.UnexpectedRowScan;
        }
        fn mutate(_: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: sql.Table, _: []const sql.Mutation) !sql.MutationOutcome {
            return error.UnexpectedMutation;
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn ddl(_: *anyopaque, _: sql.DdlAllocators, _: sql.Ddl) !sql.DdlOutcome {
            return error.UnexpectedMutation;
        }
    };
    var unused: u8 = 0;
    const backend: sql.Backend = .{ .ptr = &unused, .execution_io = std.testing.io, .vtable = &.{ .resolve = Backend.resolve, .scan = Backend.scan, .mutate = Backend.mutate, .checkpoint = Backend.checkpoint, .ddl = Backend.ddl } };
    var text: std.Io.Writer.Allocating = .init(alloc);
    defer text.deinit();
    try text.writer.writeAll("CREATE TABLE parent(n,j) AS VALUES ");
    for (0..129) |i| {
        if (i != 0) try text.writer.writeByte(',');
        try text.writer.print("({d}::BIGINT,{s}::JSONB)", .{ i, if (i % 2 == 0) "'null'" else "NULL" });
    }
    if (scenario == .no_data) try text.writer.writeAll(" WITH NO DATA");
    var compiled = try local.sql_compiler.compile(a, text.written(), .{});
    defer compiled.deinit();
    const producer = try local.sql_relation_population.Source.init(a, backend, &compiled, compiled.statement.catalog_ddl.population.?, &.{}, .{ .result_rows = 1 });
    defer producer.deinit();
    const job_id = try restore_jobs.jobIdForIdempotency(a, "population-worker", "one");
    const plan_id = try stages.idForAttempt(job_id, 1);
    const capture: population.Capture = .{ .capture_id = @splat(1), .definition = producer.definition, .source_definition = producer.source_definition, .target_schema = try stages.runtimeSchemaDigestForTable(a, producer.schema_json), .principal_instance = @splat(5), .catalog_revision = 0, .write_version = 42, .expires_at_ms = if (abandoned) 1 else 9000000000000 };
    const target: stages.Target = .{ .source_table_id = 0, .population = capture, .table = .{ .table_id = 19, .name = "parent", .schema_json = producer.schema_json, .indexes_json = "{}" }, .catalog_binding = .{ .kind = .table, .id = 19, .parent_id = local.system_catalog_domain.default_namespace_id, .name = "parent", .storage_name = "parent" }, .ranges = &.{.{ .table_id = 19, .group_id = 701, .range_id = 701, .doc_identity_shard_id = 701, .doc_identity_range_id = 701, .start_key = "" }} };
    const plan: stages.Plan = .{ .id = plan_id, .cohort_digest = producer.definition, .targets = &.{target} };
    const plan_json = try std.json.Stringify.valueAlloc(a, plan, .{});
    try svc.upsertStore(.{ .store_id = 1, .node_id = 1, .reporter_incarnation = 7, .schema_reader = tables.SchemaReaderCapabilities.current, .relational_topology_protocol_version = tables.query_population_protocol_version });
    try svc.runRound();
    var registered = (try source.adminSnapshot()).?;
    try std.testing.expectEqual(@as(usize, 1), registered.stores.len);
    try std.testing.expectEqual(tables.query_population_protocol_version, registered.stores[0].relational_topology_protocol_version);
    source.freeAdminSnapshot(&registered);
    // Resolve the same built-in default namespace that ordinary SQL DDL
    // uses; no test-only catalog writes.
    _ = try source.systemCatalog(a, .{}, .{ .resolve_many = .{} });
    _ = try server.restore_job_store.start(a, .{ .scope = .cluster, .source_kind = .query_population, .backup_id = "population", .location = "metadata://query-population", .connection = "internal", .idempotency_namespace = "population-worker", .idempotency_key = "one", .table_names = &.{"parent"}, .destination_authorization_principal = local.api_stored_destination_authorization.auth_disabled_principal, .generation_plan_json = plan_json });
    const scope = try stages.ownerScope(a, plan, try plan.digest(a), target, target.ranges[0]);
    fixture.scopes[0] = scope;
    fixture.target_paths[0] = try std.fmt.allocPrint(a, "{s}/population", .{root});
    fixture.cache_paths[0] = try std.fmt.allocPrint(a, "{s}/decoder", .{root});
    fixture.dbs[0] = try alloc.create(db.DB);
    allocated = 1;
    try fixture.openTarget(0);
    try fixture.dbs[0].setSchemaJson(alloc, target.table.schema_json);
    try fixture.dbs[0].reserveRestoreStagingScoped(alloc, scope);
    try fixture.dbs[0].installRestoreStagingBootstrap(alloc, try stages.ownerBootstrapForRangeIndex(alloc, plan, try plan.digest(a), target, 0));
    const Interrupted = struct {
        source: sql.PopulationSource,
        pulls: usize = 0,
        fn next(ptr: *anyopaque, max_rows: u32) !?[]const population.Row {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.pulls != 0) return error.Cancelled;
            self.pulls += 1;
            return self.source.next(self.source.ptr, max_rows);
        }
        fn finish(_: *anyopaque) !void {
            return error.Cancelled;
        }
    };
    var interrupted: Interrupted = .{ .source = producer.iface() };
    var input = producer.iface();
    if (abandoned) {
        input.ptr = &interrupted;
        input.next = Interrupted.next;
        input.finish = Interrupted.finish;
    }
    const delivery = @import("sql/execution/population_delivery.zig");
    const delivered = delivery.deliver(alloc, .{ .port = .{ .ptr = &fixture, .execute_fn = Fixture.owner }, .table = "parent", .group = 701, .scope = scope }, input, .{});
    if (abandoned) try std.testing.expectError(error.Cancelled, delivered) else {
        const cursor = try delivered;
        try std.testing.expect(cursor.sealed);
        try std.testing.expectEqual(@as(u64, @intCast(row_count)), cursor.rows);
    }
    const producer_imports = fixture.imports;
    var hidden = (try source.adminSnapshot()).?;
    try std.testing.expectEqual(@as(usize, 0), hidden.tables.len);
    source.freeAdminSnapshot(&hidden);
    for (0..600) |_| {
        try Driver.work(&server, job_id);
        const bytes = (try server.restore_job_store.load(a, job_id)).?;
        const state = try std.json.parseFromSlice(restore_jobs.JobState, a, bytes, .{});
        if (restore_jobs.isTerminal(state.value.phase)) {
            try std.testing.expectEqual(if (abandoned) restore_jobs.Phase.failed else .succeeded, state.value.phase);
            try std.testing.expectEqual(if (abandoned) restore_jobs.StagingResolution.canceled else .published, state.value.staging_resolution);
            break;
        }
        try std.testing.io.sleep(.fromMilliseconds(10), .awake);
    } else {
        std.debug.print("population worker stalled: {s}\n", .{(try server.restore_job_store.load(a, job_id)).?});
        return error.PopulationWorkerDidNotComplete;
    }
    // Recovery never issues a backup read or another query import request.
    try std.testing.expectEqual(producer_imports, fixture.imports);
    try std.testing.expectEqual(@as(usize, 0), fixture.source_operations);
    var visible = (try source.adminSnapshot()).?;
    defer source.freeAdminSnapshot(&visible);
    try std.testing.expectEqual(@as(usize, if (abandoned) 0 else 1), visible.tables.len);
    if (!abandoned) {
        var reader = try fixture.dbs[0].beginRelationalRows(alloc, .{ .fields = &.{ "n", "j" } });
        defer reader.deinit();
        var count: usize = 0;
        while (true) {
            var page = try reader.nextTypedPage(alloc, std.testing.io, .{ .time_ns = std.time.ns_per_s });
            defer page.deinit();
            for (page.rows) |row| {
                const ordinal = try std.fmt.parseInt(u64, row.key[row.key.len - 16 ..], 16);
                try std.testing.expectEqualSlices(u8, &population.rowKey(capture.capture_id, ordinal), row.key);
                try std.testing.expectEqual(@as(i64, @intCast(ordinal)), row.typed.?.object.get("n").?.integer);
                try std.testing.expectEqualSlices(bool, &.{ false, ordinal % 2 != 0 }, row.sql_nulls.?);
                count += 1;
            }
            if (!page.more) break;
        }
        try std.testing.expectEqual(row_count, count);
    }
}

/// Unchanged original SQL enters the mounted HTTP handler. Source scans use
/// real immutable native read views; destination jobs use real metadata Raft.
pub fn runPopulationPublic(comptime Driver: type, case_id: []const u8, document: bool) !void {
    return runPopulationPublicMode(Driver, case_id, document, true, false);
}
pub fn runPopulationPublicEmpty(comptime Driver: type, document: bool) !void {
    return runPopulationPublicMode(Driver, "sql-0351", document, false, false);
}
pub fn runPopulationPublicRefresh(comptime Driver: type, case_id: []const u8, document: bool, initially_populated: bool) !void {
    return runPopulationPublicMode(Driver, case_id, document, initially_populated, true);
}
fn runPopulationPublicMode(comptime Driver: type, case_id: []const u8, document: bool, with_data: bool, refresh: bool) !void {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io });
    defer runtime.deinit();
    var api_runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io, .borrowed_io = .{ .general = std.testing.io, .api = std.testing.io } });
    defer api_runtime.deinit();
    var raft = raft_engine.core.MemoryStorage.init(alloc);
    defer raft.deinit();
    var fixture: Fixture = .{ .alloc = alloc, .raft = &raft, .runtime = &runtime, .owner_count = 1, .population_mode = true, .rewrite_mode = true, .restart_after_commit = true, .root = root, .facts_alloc = a, .non_raft = false };
    var allocated: usize = 0;
    defer {
        for (fixture.dbs[0..allocated], 0..) |target, i| {
            if (fixture.target_open[i]) target.close();
            alloc.destroy(target);
        }
    }
    var svc = try metadata_service.MetadataService.init(alloc, .{ .host = .{ .local_node_id = 1, .metadata_group_id = 1988, .replica_root_dir = try std.fmt.allocPrint(a, "{s}/metadata", .{root}), .replica_catalog_path = try std.fmt.allocPrint(a, "{s}/metadata-catalog", .{root}) } }, .{ .host = .{ .host = .{ .descriptor_factory = .{ .ptr = &fixture, .vtable = &.{ .build_descriptor = Fixture.descriptor, .free_descriptor = Fixture.freeDescriptor } } } } }, .{});
    defer svc.deinit();
    _ = try svc.ensureMetadataReplica(.{ .group_id = 1988, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .empty });
    try svc.campaignMetadataGroup();
    try establishMetadataIncarnation(&svc);
    const source = http.StatusSource.fromMetadataService(&svc);
    fixture.source = source;
    var node_config = try Driver.nodeConfig(alloc);
    defer node_config.deinit();
    fixture.node_config = &node_config;
    var server = http.ApiHttpServer.init(alloc, .{ .deployment_mode = .standalone, .backend_runtime = &api_runtime, .node_config = &node_config, .online_merge_io = .{ .ptr = &fixture, .execute_fn = Fixture.sourceIo }, .restore_owner = .{ .ptr = &fixture, .execute_fn = Fixture.owner }, .restore_validation = .{ .status = source, .factory = .{ .ptr = &fixture, .bind = Fixture.bind } } }, source, .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.sourceLookup, .lookup_group_local = Fixture.destinationLookup, .scan = Fixture.scan, .query = Fixture.query } }, .{ .ptr = &fixture, .vtable = &.{ .batch = Fixture.sourceBatch } });
    defer server.deinit();
    server.restore_job_store.deinit();
    server.restore_job_store = restore_jobs.Store.initWithIo(alloc, std.testing.io);
    try server.restore_job_store.attachReplicated(restore_jobs.ReplicatedPersistence.fromLocal(&svc, .{ .load = RewritePersistence.load, .get = RewritePersistence.get, .put = RewritePersistence.put, .delete = RewritePersistence.delete, .delete_many = RewritePersistence.deleteMany, .create_with_staging = RewritePersistence.createWithStaging }));
    try server.restore_job_store.prepareReplicatedLeadership(alloc, 1);
    server.restore_leadership_term.store(1, .release);

    const local = @import("antfly_local_sources");
    const SourceTables = @import("sql/testing/parity_sources.zig").Tables(2);
    var inputs: SourceTables = .{ .records = undefined, .reads = undefined };
    const profile = try std.json.parseFromSliceLeaky(struct { schema: std.json.Value, rows: []const struct { key: []const u8, value: std.json.Value } }, a, local.sql_parity_fixtures.read_campaign_profile, .{ .ignore_unknown_fields = true });
    var original = try db.DB.open(alloc, try std.fmt.allocPrint(a, "{s}/source", .{root}), .{ .backend_runtime = &runtime, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
    defer original.close();
    var source_schema = profile.schema;
    if (document) {
        try source_schema.object.put(a, "storage_mode", .{ .string = "document" });
        // Document JSON values use their structural schema types; the logical
        // source values stay identical to the PostgreSQL campaign profile.
        const properties = &source_schema.object.getPtr("document_schemas").?.object.getPtr("row").?.object.getPtr("schema").?.object.getPtr("properties").?.object;
        try properties.getPtr("tags").?.object.put(a, "type", .{ .string = "array" });
        try properties.getPtr("metadata").?.object.put(a, "type", .{ .string = "object" });
    }
    const schema = try std.json.Stringify.valueAlloc(a, source_schema, .{});
    try original.setSchemaJson(alloc, schema);
    const source_writes = try a.alloc(db.types.BatchWrite, profile.rows.len);
    for (profile.rows, source_writes) |row, *write| write.* = .{ .key = row.key, .value = try std.json.Stringify.valueAlloc(a, row.value, .{}) };
    try original.batch(.{ .timestamp_ns = 42, .writes = source_writes });
    inputs.records[0] = .{ .table_id = 7, .requires_statement_timeline = document, .name = "usage_records", .schema_json = schema, .indexes_json = "{}" };
    inputs.reads[0] = @import("antfly_source_root").antfly_sources.table_reads.BoundTableReadSource.init("usage_records", 7, &original, read_gate.alreadyReadSafeBarrier());
    inputs.records[1] = .{ .table_id = 0, .name = "" };
    inputs.reads[1] = @import("antfly_source_root").antfly_sources.table_reads.BoundTableReadSource.init("", 0, &original, read_gate.alreadyReadSafeBarrier());
    server.table_reads = inputs.source();
    try svc.upsertTable(inputs.records[0]);
    try svc.upsertStore(.{ .store_id = 1, .node_id = 1, .reporter_incarnation = 7, .schema_reader = tables.SchemaReaderCapabilities.current, .relational_topology_protocol_version = tables.relational_topology_protocol_version });
    try svc.runRound();
    for (0..fixture.dbs.len) |i| {
        fixture.dbs[i] = try alloc.create(db.DB);
        allocated += 1;
        fixture.target_paths[i] = try std.fmt.allocPrint(a, "{s}/destination-{d}", .{ root, i });
        fixture.cache_paths[i] = try std.fmt.allocPrint(a, "{s}/decoder-{d}", .{ root, i });
    }
    const inventory = try std.json.parseFromSliceLeaky(struct { entries: []const struct { id: []const u8, sql: []const u8 } }, a, local.sql_parity_fixtures.inventory, .{ .ignore_unknown_fields = true });
    const oracle = try std.json.parseFromSliceLeaky(struct {
        inventory_sha256: []const u8,
        profile_sha256: []const u8,
        materialized_diagnostics: []const struct { populated: bool, probes: []const struct { sql: []const u8, code: ?[]const u8 } },
        entries: []const struct { id: []const u8, source_entry_sha256: []const u8, sql: []const u8, command_tag: []const u8, sqlstate: ?[]const u8 = null, columns: []const []const std.json.Value, rows: []const []const std.json.Value, repeat_command_tag: ?[]const u8 = null, repeat_rows: ?[]const []const std.json.Value = null },
    }, a, local.sql_parity_fixtures.population_reference, .{ .ignore_unknown_fields = true });
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(local.sql_parity_fixtures.inventory, &digest, .{});
    try std.testing.expectEqualStrings(oracle.inventory_sha256, &std.fmt.bytesToHex(digest, .lower));
    std.crypto.hash.sha2.Sha256.hash(local.sql_parity_fixtures.read_campaign_profile, &digest, .{});
    try std.testing.expectEqualStrings(oracle.profile_sha256, &std.fmt.bytesToHex(digest, .lower));
    const reference = for (oracle.entries) |entry| {
        if (std.mem.eql(u8, entry.id, case_id)) break entry;
    } else return error.MissingPopulationReference;
    const statement = for (inventory.entries) |entry| {
        if (std.mem.eql(u8, entry.id, case_id)) break entry.sql;
    } else return error.MissingOriginalCase;
    try std.testing.expectEqualStrings(reference.sql, statement);
    var handler: @import("httpx_handler.zig").AntflyApiHandler = .{ .api_server = &server };
    const Request = @import("httpx").Request;
    var request = try Request.init(alloc, .POST, "http://127.0.0.1/db/v1/sql");
    defer request.deinit();
    request.body = try std.json.Stringify.valueAlloc(a, .{ .statement = if (with_data) statement else try std.fmt.allocPrint(a, "{s} WITH NO DATA", .{statement}) }, .{});
    var request_context: @import("httpx").Context = .init(alloc, std.testing.io, &request);
    defer request_context.deinit();
    var response = try handler.executeSQL(&request_context);
    defer response.deinit();
    if (response.status.code != 200 and response.status.code != 202) {
        std.debug.print("public population {s} status={d}: {s}\n", .{ case_id, response.status.code, response.body orelse "" });
        return error.PopulationHttpFailed;
    }
    const body = try std.json.parseFromSliceLeaky(std.json.Value, a, response.body.?, .{});
    const receipt = body.object.get("ddl_receipt") orelse return error.MissingPopulationReceipt;
    const job_id = try std.fmt.parseInt(u64, receipt.object.get("restore_job_id").?.string, 10);
    for (0..600) |_| {
        try Driver.work(&server, job_id);
        const encoded = (try server.restore_job_store.load(a, job_id)).?;
        const state = try std.json.parseFromSliceLeaky(restore_jobs.JobState, a, encoded, .{});
        if (restore_jobs.isTerminal(state.phase)) {
            if (state.phase != .succeeded) std.debug.print("population {s} failed: {s}\n", .{ case_id, encoded });
            try std.testing.expectEqual(restore_jobs.Phase.succeeded, state.phase);
            break;
        }
        try std.testing.io.sleep(.fromMilliseconds(10), .awake);
    } else return error.PopulationWorkerDidNotComplete;
    const empty = !with_data or std.mem.eql(u8, case_id, "sql-0365");
    const expected_count = if (empty) 0 else reference.rows.len;
    const target_schema = (try fixture.dbs[0].getSchemaJson(a)).?;
    var parsed_schema = try @import("tables.zig").parseValidatedTableSchema(a, target_schema);
    defer parsed_schema.deinit(a);
    const typed_schema = try @import("tables.zig").deriveRuntimeTableSchema(a, parsed_schema);
    defer local.storage_schema.freeSchema(a, typed_schema);
    try std.testing.expectEqual(reference.columns.len, typed_schema.relational_columns.len);
    for (typed_schema.relational_columns, reference.columns) |column, expected| {
        try std.testing.expectEqualStrings(expected[0].string, column.name);
        try std.testing.expectEqualStrings("text", expected[1].string);
        try std.testing.expectEqual(local.storage_schema.RelationalColumnType.string, column.column_type);
        try std.testing.expect(column.allows_null and !expected[2].bool);
    }
    const field_names = try a.alloc([]const u8, reference.columns.len);
    for (reference.columns, field_names) |column, *name| name.* = column[0].string;
    var reader = try fixture.dbs[0].beginRelationalRows(alloc, .{ .fields = field_names });
    var reader_open = true;
    defer if (reader_open) reader.deinit();
    var actual_count: usize = 0;
    var seen = try a.alloc(bool, reference.rows.len);
    @memset(seen, false);
    while (true) {
        var page = try reader.nextTypedPage(alloc, std.testing.io, .{ .time_ns = std.time.ns_per_s });
        defer page.deinit();
        for (page.rows) |row| {
            const object = row.typed.?.object;
            const identifier = object.get(field_names[0]).?;
            var matched = false;
            for (reference.rows, 0..) |expected_row, index| {
                if (identifier != .string or !std.mem.eql(u8, identifier.string, expected_row[0].string)) continue;
                for (field_names, expected_row, row.sql_nulls.?) |field, expected, is_null| {
                    const actual = object.get(field) orelse .null;
                    try std.testing.expectEqual(expected == .null, is_null);
                    if (expected == .null) try std.testing.expect(actual == .null) else try std.testing.expectEqualStrings(expected.string, actual.string);
                }
                try std.testing.expect(!seen[index]);
                seen[index] = true;
                matched = true;
                break;
            }
            try std.testing.expect(matched);
            actual_count += 1;
        }
        if (!page.more) break;
    }
    try std.testing.expectEqual(expected_count, actual_count);
    if (empty) {
        try std.testing.expectEqual(@as(usize, 0), inputs.native_reads.load(.monotonic));
        try std.testing.expectEqual(@as(usize, 0), inputs.captures);
    }
    if (reference.repeat_command_tag) |expected_tag| {
        const before_reads = inputs.native_reads.load(.monotonic);
        const before_captures = inputs.captures;
        const before_imports = fixture.imports;
        var repeated_context: @import("httpx").Context = .init(alloc, std.testing.io, &request);
        defer repeated_context.deinit();
        var repeated = try handler.executeSQL(&repeated_context);
        defer repeated.deinit();
        try std.testing.expectEqual(@as(u16, 200), repeated.status.code);
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, repeated.body.?, .{});
        try std.testing.expectEqualStrings(expected_tag, value.object.get("command_tag").?.string);
        try std.testing.expectEqual(@as(i64, 0), value.object.get("rows_affected").?.integer);
        try std.testing.expectEqual(before_reads, inputs.native_reads.load(.monotonic));
        try std.testing.expectEqual(before_captures, inputs.captures);
        try std.testing.expectEqual(before_imports, fixture.imports);
        try std.testing.expectEqual(reference.rows.len, reference.repeat_rows.?.len);
    }
    if (std.mem.startsWith(u8, case_id, "sql-035")) {
        // A published generation stays immutable after the fixture reopens it.
        try std.testing.expectError(error.MaterializedViewReadOnly, fixture.dbs[0].batch(.{ .writes = &.{.{ .key = "forged", .value = "{}" }} }));
        try std.testing.expectError(error.MaterializedViewReadOnly, fixture.dbs[0].batch(.{ .deletes = &.{"forged"} }));
        const encoded = (try server.restore_job_store.load(a, job_id)).?;
        const job = try std.json.parseFromSliceLeaky(restore_jobs.JobState, a, encoded, .{});
        const staged = (try source.getRestoreStaging(a, try stages.idForAttempt(job_id, job.staging_attempt_id), .{})).?;
        const stage = try std.json.parseFromSliceLeaky(stages.Job, a, staged, .{});
        inputs.records[1] = stage.plan.targets[0].table;
        inputs.reads[1] = @import("antfly_source_root").antfly_sources.table_reads.BoundTableReadSource.init(inputs.records[1].name, inputs.records[1].table_id, fixture.dbs[0], read_gate.alreadyReadSafeBarrier());
        var read_request = try Request.init(alloc, .POST, "http://127.0.0.1/db/v1/sql");
        defer read_request.deinit();
        read_request.body = try std.json.Stringify.valueAlloc(a, .{ .statement = "SELECT * FROM usage_records_mv ORDER BY 1" }, .{});
        var read_context: @import("httpx").Context = .init(alloc, std.testing.io, &read_request);
        defer read_context.deinit();
        var selected = try handler.executeSQL(&read_context);
        defer selected.deinit();
        if (selected.status.code != (if (with_data) @as(u16, 200) else 409)) std.debug.print("materialized read {s} status={d}: {s}\n", .{ case_id, selected.status.code, selected.body orelse "" });
        try std.testing.expectEqual(@as(u16, if (with_data) 200 else 409), selected.status.code);
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, selected.body.?, .{});
        if (with_data) {
            const actual_rows = value.object.get("rows").?.array.items;
            try std.testing.expectEqual(reference.rows.len, actual_rows.len);
            for (actual_rows, reference.rows) |actual, expected| {
                try std.testing.expectEqual(expected.len, actual.array.items.len);
                for (actual.array.items, expected) |cell, wanted| {
                    if (wanted == .null) try std.testing.expect(cell == .null) else try std.testing.expectEqualStrings(wanted.string, cell.string);
                }
            }
        } else {
            try std.testing.expectEqualStrings("55000", value.object.get("code").?.string);
            try std.testing.expect(!value.object.get("retryable").?.bool);
            try std.testing.expectEqualStrings("idle", value.object.get("transaction_status").?.string);
        }

        const diagnostics = for (oracle.materialized_diagnostics) |entry| {
            if (entry.populated == with_data) break entry;
        } else return error.MissingPopulationReference;
        for (diagnostics.probes) |probe| {
            if (probe.code == null) continue;
            const rejected_sql = probe.sql;
            var rejected_request = try Request.init(alloc, .POST, "http://127.0.0.1/db/v1/sql");
            defer rejected_request.deinit();
            rejected_request.body = try std.json.Stringify.valueAlloc(a, .{ .statement = rejected_sql }, .{});
            var rejected_context: @import("httpx").Context = .init(alloc, std.testing.io, &rejected_request);
            defer rejected_context.deinit();
            var rejected = try handler.executeSQL(&rejected_context);
            defer rejected.deinit();
            const diagnostic = try std.json.parseFromSliceLeaky(std.json.Value, a, rejected.body.?, .{});
            try std.testing.expectEqual(@as(u16, if (std.mem.eql(u8, probe.code.?, "0A000")) 501 else if (std.mem.eql(u8, probe.code.?, "55000")) 409 else 400), rejected.status.code);
            try std.testing.expectEqualStrings(probe.code.?, diagnostic.object.get("code").?.string);
        }
        const txn = try fixture.dbs[0].beginTransaction(999);
        try std.testing.expectError(error.MaterializedViewReadOnly, fixture.dbs[0].writeTransaction(txn, .{ .writes = &.{.{ .key = "forged", .value = "{}" }} }));
        try fixture.dbs[0].abortTransaction(txn, 1000);

        if (refresh) {
            reader.deinit();
            reader_open = false;
            const prior_bytes = try source.systemCatalog(a, .{}, .{ .resolve_many = .{ .sql_sources = &.{.{ .view_id = stage.plan.targets[0].materialized_view.?.id }} } });
            const prior_snapshot = try std.json.parseFromSliceLeaky(local.system_catalog_domain.ResolvedMany, a, prior_bytes, .{});
            const prior = try @import("../system_catalog/views.zig").Record.decode(a, prior_snapshot.sql_sources[0].?.value.view.source_json);
            const changed = for (profile.rows) |row| {
                if (std.mem.eql(u8, row.value.object.get("id").?.string, "u5")) break row;
            } else return error.MissingSourceRow;
            var next = changed.value;
            try next.object.put(a, "status", .{ .string = "refreshed" });
            try original.batch(.{ .timestamp_ns = 1000, .writes = &.{.{ .key = changed.key, .value = try std.json.Stringify.valueAlloc(a, next, .{}) }} });
            const refresh_reference = for (oracle.entries) |entry| {
                if (std.mem.eql(u8, entry.id, "sql-0356")) break entry;
            } else return error.MissingPopulationReference;
            const refresh_sql = for (inventory.entries) |entry| {
                if (std.mem.eql(u8, entry.id, "sql-0356")) break entry.sql;
            } else return error.MissingOriginalCase;
            try std.testing.expectEqualStrings(refresh_reference.sql, refresh_sql);
            var refresh_request = try Request.init(alloc, .POST, "http://127.0.0.1/db/v1/sql");
            defer refresh_request.deinit();
            refresh_request.body = try std.json.Stringify.valueAlloc(a, .{ .statement = refresh_sql }, .{});
            var refresh_context: @import("httpx").Context = .init(alloc, std.testing.io, &refresh_request);
            defer refresh_context.deinit();
            var refreshed = try handler.executeSQL(&refresh_context);
            defer refreshed.deinit();
            if (refreshed.status.code != 200 and refreshed.status.code != 202) std.debug.print("refresh public failure {s}\n", .{refreshed.body orelse ""});
            try std.testing.expect(refreshed.status.code == 200 or refreshed.status.code == 202);
            const admitted_refresh = try std.json.parseFromSliceLeaky(std.json.Value, a, refreshed.body.?, .{});
            const refresh_job = try std.fmt.parseInt(u64, admitted_refresh.object.get("ddl_receipt").?.object.get("restore_job_id").?.string, 10);
            for (0..600) |_| {
                try Driver.work(&server, refresh_job);
                const state_bytes = (try server.restore_job_store.load(a, refresh_job)).?;
                const state = try std.json.parseFromSliceLeaky(restore_jobs.JobState, a, state_bytes, .{});
                if (restore_jobs.isTerminal(state.phase)) {
                    if (state.phase != .succeeded) std.debug.print("refresh job failure {s}\n", .{state_bytes});
                    try std.testing.expectEqual(restore_jobs.Phase.succeeded, state.phase);
                    break;
                }
                try std.testing.io.sleep(.fromMilliseconds(10), .awake);
            } else return error.PopulationWorkerDidNotComplete;
            const after_bytes = try source.systemCatalog(a, .{}, .{ .resolve_many = .{ .sql_sources = &.{ .{ .view_id = prior.value.id }, .{ .table_id = prior.value.materialization.?.table_id } } } });
            const after = try std.json.parseFromSliceLeaky(local.system_catalog_domain.ResolvedMany, a, after_bytes, .{});
            const replacement = try @import("../system_catalog/views.zig").Record.decode(a, after.sql_sources[0].?.value.view.source_json);
            try std.testing.expect(after.sql_sources[1] == null);
            try std.testing.expectEqual(prior.value.id, replacement.value.id);
            try std.testing.expectEqual(prior.value.generation, replacement.value.generation);
            try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, prior.value.attributes, .{}), try std.json.Stringify.valueAlloc(a, replacement.value.attributes, .{}));
            try std.testing.expectEqualStrings(try prior.value.definition.encode(a), try replacement.value.definition.encode(a));
            try std.testing.expect(replacement.value.materialization.?.table_id != prior.value.materialization.?.table_id);
            const replacement_job = (try source.getRestoreStaging(a, try stages.idForAttempt(refresh_job, 1), .{})).?;
            const replacement_plan = try std.json.parseFromSliceLeaky(stages.Job, a, replacement_job, .{});
            inputs.records[1] = replacement_plan.plan.targets[0].table;
            const replacement_slot = try fixture.tableIndex(inputs.records[1].name);
            inputs.reads[1] = @import("antfly_source_root").antfly_sources.table_reads.BoundTableReadSource.init(inputs.records[1].name, inputs.records[1].table_id, fixture.dbs[replacement_slot], read_gate.alreadyReadSafeBarrier());
            var selected_context: @import("httpx").Context = .init(alloc, std.testing.io, &read_request);
            defer selected_context.deinit();
            var selected_refresh = try handler.executeSQL(&selected_context);
            defer selected_refresh.deinit();
            if (selected_refresh.status.code != 200) std.debug.print("refreshed read failure {s}\n", .{selected_refresh.body orelse ""});
            try std.testing.expectEqual(@as(u16, 200), selected_refresh.status.code);
            const actual = try std.json.parseFromSliceLeaky(std.json.Value, a, selected_refresh.body.?, .{});
            try std.testing.expectEqual(refresh_reference.rows.len, actual.object.get("rows").?.array.items.len);
            for (actual.object.get("rows").?.array.items, refresh_reference.rows) |row, expected| for (row.array.items, expected) |cell, wanted| {
                if (wanted == .null) try std.testing.expect(cell == .null) else try std.testing.expectEqualStrings(wanted.string, cell.string);
            };
            const before_captures = inputs.captures;
            const empty_job = try completePopulationPublic(Driver, &server, &handler, a, "REFRESH MATERIALIZED VIEW usage_records_mv WITH NO DATA");
            try std.testing.expectEqual(before_captures, inputs.captures);
            const empty_bytes = try source.systemCatalog(a, .{}, .{ .resolve_many = .{ .sql_sources = &.{.{ .view_id = prior.value.id }} } });
            const empty_snapshot = try std.json.parseFromSliceLeaky(local.system_catalog_domain.ResolvedMany, a, empty_bytes, .{});
            const empty_record = try @import("../system_catalog/views.zig").Record.decode(a, empty_snapshot.sql_sources[0].?.value.view.source_json);
            try std.testing.expect(!empty_record.value.materialization.?.populated);
            try std.testing.expectEqual(prior.value.generation, empty_record.value.generation);
            try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, prior.value.attributes, .{}), try std.json.Stringify.valueAlloc(a, empty_record.value.attributes, .{}));
            try std.testing.expect(empty_record.value.materialization.?.table_id != replacement.value.materialization.?.table_id);
            const empty_plan_bytes = (try source.getRestoreStaging(a, try stages.idForAttempt(empty_job, 1), .{})).?;
            const empty_plan = try std.json.parseFromSliceLeaky(stages.Job, a, empty_plan_bytes, .{});
            inputs.records[1] = empty_plan.plan.targets[0].table;
            const empty_slot = try fixture.tableIndex(inputs.records[1].name);
            inputs.reads[1] = @import("antfly_source_root").antfly_sources.table_reads.BoundTableReadSource.init(inputs.records[1].name, inputs.records[1].table_id, fixture.dbs[empty_slot], read_gate.alreadyReadSafeBarrier());
            var empty_context: @import("httpx").Context = .init(alloc, std.testing.io, &read_request);
            defer empty_context.deinit();
            var empty_read = try handler.executeSQL(&empty_context);
            defer empty_read.deinit();
            try std.testing.expectEqual(@as(u16, 409), empty_read.status.code);
            const diagnostic = try std.json.parseFromSliceLeaky(std.json.Value, a, empty_read.body.?, .{});
            try std.testing.expectEqualStrings("55000", diagnostic.object.get("code").?.string);
            try std.testing.expect(!diagnostic.object.get("retryable").?.bool);
            try std.testing.expectEqualStrings("idle", diagnostic.object.get("transaction_status").?.string);
        }

        // Execute the unchanged DROP originals (0358/0359), retaining the
        // native reader above across metadata retirement to exercise its lease.
        const drop_id = if (std.mem.eql(u8, case_id, "sql-0352")) "sql-0359" else "sql-0358";
        const drop_sql = for (inventory.entries) |entry| {
            if (std.mem.eql(u8, entry.id, drop_id)) break entry.sql;
        } else return error.MissingOriginalCase;
        const drop_reference = for (oracle.entries) |entry| {
            if (std.mem.eql(u8, entry.id, drop_id)) break entry;
        } else return error.MissingPopulationReference;
        try std.testing.expectEqualStrings(drop_reference.sql, drop_sql);
        var drop_request = try Request.init(alloc, .POST, "http://127.0.0.1/db/v1/sql");
        defer drop_request.deinit();
        drop_request.body = try std.json.Stringify.valueAlloc(a, .{ .statement = drop_sql }, .{});
        var drop_context: @import("httpx").Context = .init(alloc, std.testing.io, &drop_request);
        defer drop_context.deinit();
        var dropped = try handler.executeSQL(&drop_context);
        defer dropped.deinit();
        if (dropped.status.code != 200) std.debug.print("materialized drop {s}: {s}\n", .{ drop_id, dropped.body orelse "" });
        try std.testing.expectEqual(@as(u16, 200), dropped.status.code);
        const drop_value = try std.json.parseFromSliceLeaky(std.json.Value, a, dropped.body.?, .{});
        try std.testing.expectEqualStrings(drop_reference.command_tag, drop_value.object.get("command_tag").?.string);
        var snapshot = (try source.adminSnapshot()).?;
        defer source.freeAdminSnapshot(&snapshot);
        for (snapshot.tables) |table| try std.testing.expect(table.table_id != inputs.records[1].table_id);
        for (snapshot.ranges) |range| try std.testing.expect(range.table_id != inputs.records[1].table_id);
        const missing_bytes = try source.systemCatalog(a, .{}, .{ .resolve_many = .{ .sql_sources = &.{.{ .name = .{ .database = "default", .namespace = "public", .table = "usage_records_mv" } }} } });
        const missing = try std.json.parseFromSliceLeaky(@import("antfly_local_sources").system_catalog_domain.ResolvedMany, a, missing_bytes, .{});
        try std.testing.expect(missing.sql_sources[0] == null);
    }
}

fn completePopulationPublic(comptime Driver: type, server: *http.ApiHttpServer, handler: *@import("httpx_handler.zig").AntflyApiHandler, arena: std.mem.Allocator, statement: []const u8) !u64 {
    const a = std.testing.allocator;
    var request = try @import("httpx").Request.init(a, .POST, "http://127.0.0.1/db/v1/sql");
    defer request.deinit();
    request.body = try std.json.Stringify.valueAlloc(arena, .{ .statement = statement }, .{});
    var context: @import("httpx").Context = .init(a, std.testing.io, &request);
    defer context.deinit();
    var response = try handler.executeSQL(&context);
    defer response.deinit();
    if (response.status.code != 200 and response.status.code != 202) std.debug.print("population lifecycle failure {s}\n", .{response.body orelse ""});
    try std.testing.expect(response.status.code == 200 or response.status.code == 202);
    const value = try std.json.parseFromSliceLeaky(std.json.Value, arena, response.body.?, .{});
    const job = try std.fmt.parseInt(u64, value.object.get("ddl_receipt").?.object.get("restore_job_id").?.string, 10);
    for (0..600) |_| {
        try Driver.work(server, job);
        const encoded = (try server.restore_job_store.load(arena, job)).?;
        const state = try std.json.parseFromSliceLeaky(restore_jobs.JobState, arena, encoded, .{});
        if (restore_jobs.isTerminal(state.phase)) {
            if (state.phase != .succeeded) std.debug.print("population lifecycle job failure {s}\n", .{encoded});
            try std.testing.expectEqual(restore_jobs.Phase.succeeded, state.phase);
            return job;
        }
        try std.testing.io.sleep(.fromMilliseconds(10), .awake);
    }
    return error.PopulationWorkerDidNotComplete;
}
