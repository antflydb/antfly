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

//! Strict single-owner SQL catalog evidence. Commands use production admission
//! and committed Raft apply; this fixture does not simulate quorum/readiness.
const std = @import("std");
const local = @import("antfly_local_sources");
const domain = local.system_catalog_domain;
const operation = local.api_operation;
const storage = @import("../../../metadata/storage/apply_store.zig");
const tables = @import("../../../metadata/table_manager.zig");
const server_mod = @import("antfly_source_root").antfly_sources.http_server;
const handler_mod = @import("../../httpx_handler.zig");
const httpx = @import("httpx");
const wire = @import("antfly_metadata_openapi").types;
const A = std.mem.Allocator;

// Unlike Owner below, this adapter delegates readiness, leader admission and
// guarded mutation to the production metadata service. It deliberately has
// no schema-mutation or data-readiness callbacks that could bypass authority.
const NativeOwner = struct {
    svc: *@import("../../../metadata/service.zig").MetadataService,
    resolutions: usize = 0,
    mutations: usize = 0,
    fault: enum { none, reject_before, lost_after, oom_after, malformed_after, wrong_version_after } = .none,

    fn source(self: *NativeOwner) server_mod.StatusSource {
        return .{ .ptr = self, .vtable = &.{ .status = status, .system_catalog = run, .supports_query_definitions = true } };
    }
    fn status(raw: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
        const self: *NativeOwner = @ptrCast(@alignCast(raw));
        return self.svc.status();
    }
    fn run(raw: *anyopaque, a: A, context: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
        const self: *NativeOwner = @ptrCast(@alignCast(raw));
        switch (call) {
            .resolve_many => self.resolutions += 1,
            .sql_catalog_mutate => |command| if (command.sql_relation != null) {
                self.mutations += 1;
            },
            .snapshot => return error.UnexpectedCatalogSnapshot,
            else => {},
        }
        if (call == .sql_catalog_prepare and call.sql_catalog_prepare.relation != null and self.fault == .reject_before) {
            self.fault = .none;
            return error.CatalogGenerationChanged;
        }
        const relation_command = call == .sql_catalog_mutate and call.sql_catalog_mutate.sql_relation != null;
        const fault = if (relation_command) self.fault else .none;
        if (relation_command) self.fault = .none;
        const response = try @import("../../../system_catalog/operations.zig").call(self.svc, a, context, call);
        switch (fault) {
            .none => return response,
            .reject_before => unreachable,
            .lost_after, .oom_after => {
                a.free(response);
                return if (fault == .oom_after) error.OutOfMemory else error.MetadataMutationOutcomeUnknown;
            },
            .malformed_after => {
                a.free(response);
                return a.dupe(u8, "{invalid");
            },
            .wrong_version_after => {
                defer a.free(response);
                var result = try std.json.parseFromSlice(@import("../../../system_catalog/catalog_mutations.zig").Outcome, a, response, .{});
                defer result.deinit();
                try std.testing.expect(result.value == .success);
                result.value.success.revision += 1;
                return std.json.Stringify.valueAlloc(a, result.value, .{});
            },
        }
    }
};

fn adoptNativeSources(svc: *@import("../../../metadata/service.zig").MetadataService) !void {
    const protocol = @import("../../../metadata/topology_protocol.zig");
    const control = @import("../../../metadata/relation_reconciliation_command.zig");
    // Tracking adoption is a durable, membership-fenced migration step, not
    // implied by CREATE's topology readiness or a local decoder version.
    const floor = if (protocol.current_version >= protocol.constraint_occupancy_version) protocol.constraint_occupancy_version else protocol.relation_reconciliation_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(.{}, floor);
    const proof: protocol.Activation = .{
        // The wire proof names this command's decoder, not a newer admitted
        // cluster floor. Membership identity still comes from readiness.
        .version = floor,
        .incarnation = readiness.metadata_incarnation orelse return error.TableTopologyProtocolUpgradeRequired,
        .member_count = readiness.protected_member_count,
        .membership_fingerprint = readiness.protected_membership_fingerprint,
    };
    // Readiness is an observation, not durable activation. The production
    // worker commits this fence before adoption; this explicit campaign must
    // do the same through leader admission, not rely on CREATE's older floor.
    const activation_bytes = try std.json.Stringify.valueAlloc(svc.alloc, proof, .{});
    defer svc.alloc.free(activation_bytes);
    const activation_receipt = try svc.proposeTopologyActivationWithReceipt(activation_bytes, readiness);
    try svc.waitForTransitionApplied(activation_receipt);
    const bytes = try (control.Command{ .adopt = proof }).encodeAlloc(svc.alloc);
    defer svc.alloc.free(bytes);
    const receipt = try svc.proposeTransitionCommandWithReceipt(.{ .apply_relation_reconciliation = bytes });
    try svc.waitForTransitionApplied(receipt);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const work = try store.relationReconciliationWork(svc.metadata_group_id);
    if (work.epoch == null) return error.SourceAdoptionNotApplied;
}

fn settleNativeOwner(svc: *@import("../../../metadata/service.zig").MetadataService, stage: []const u8) !void {
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    for (0..32) |_| {
        svc.relation_reconciliation_worker.next_round_at_ns = 0;
        try svc.runRound();
        const work = try store.relationReconciliationWork(svc.metadata_group_id);
        if (work.current) |current| if (work.epoch != null and current.epoch.eql(work.epoch.?) and
            current.phase == .ready and current.failure == .none and work.garbage == null and
            work.root != null and work.root.?.eql(local.system_catalog_relation_reconciliation.Generation.of(&current))) return;
    }
    const work = try store.relationReconciliationWork(svc.metadata_group_id);
    std.debug.print("native catalog reconciliation did not converge ({s}): source={d}, phase={any}, failure={any}, root={any}, garbage={any}, pending={any}\n", .{
        stage,
        if (work.epoch) |epoch| epoch.revision else 0,
        if (work.current) |current| current.phase else null,
        if (work.current) |current| current.failure else null,
        work.root,
        work.garbage != null,
        svc.relation_reconciliation_worker.pending,
    });
    return error.ReconciliationDidNotConverge;
}

fn resolveNativeOwner(a: A, svc: *@import("../../../metadata/service.zig").MetadataService) !domain.ResolvedMany {
    try svc.ensureLinearizableReadWithContext(.{});
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.resolveSystemCatalogIdentities(a, svc.metadata_group_id, .{ .relations = &.{.{ .name = "usage_records" }}, .include_query_definitions = true });
}

const NativeCatalogFactory = struct {
    const raft = @import("raft_engine");
    const host = @import("../../../raft/host.zig");
    alloc: A,
    store: *raft.core.MemoryStorage,
    fn iface(self: *@This()) host.ReplicaDescriptorFactory {
        return .{ .ptr = self, .vtable = &.{ .build_descriptor = build, .free_descriptor = free } };
    }
    fn build(raw: *anyopaque, record: host.catalog.ReplicaRecord) !raft.runtime.ReplicaDescriptor {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return .{ .group = .{
            .group_id = record.group_id,
            .local_node_id = record.local_node_id,
            .raft_config = .{ .id = record.local_node_id, .group_id = record.group_id, .peers = try self.alloc.dupe(raft.core.types.NodeId, &.{record.local_node_id}), .election_tick = 5, .heartbeat_tick = 1, .pre_vote = false, .check_quorum = true },
            .storage = self.store.storage(),
        }, .bootstrap = if (record.bootstrap_mode == .empty) .empty else .persisted };
    }
    fn free(raw: *anyopaque, _: A, descriptor: *raft.runtime.ReplicaDescriptor) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.alloc.free(descriptor.group.raft_config.peers);
    }
};

test "httpx SQL catalog validated declarations require execution authority and preserve native owners across restart" {
    // This is single-voter metadata recovery, not quorum failover or data-owner
    // activation qualification. Original cases receive no completion credit.
    const a = std.testing.allocator;
    const raft = @import("raft_engine");
    const service = @import("../../../metadata/service.zig");
    const Factory = NativeCatalogFactory;
    var corpus = try local.sql_parity_fixtures.Corpus.init(a);
    defer corpus.deinit();
    var runtime = try local.storage_background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
    defer runtime.deinit();
    for ([_][]const u8{ "sql-0692", "sql-0706", "sql-0731" }) |id| {
        const original = try corpus.get(id);
        try std.testing.expectEqual(@as(usize, 0), original.params.len);
        var directory = try local.common_test_directory.TestDirectory.init("sql-catalog-native-owner");
        defer directory.cleanup();
        const catalog_path = try std.fmt.allocPrint(a, "{s}/replicas.txt", .{directory.path()});
        defer a.free(catalog_path);
        var raft_store = raft.core.MemoryStorage.init(a);
        defer raft_store.deinit();
        var factory: Factory = .{ .alloc = a, .store = &raft_store };
        const config: @import("../../../raft/managed_host.zig").ManagedHostConfig = .{
            .host = .{ .local_node_id = 1, .metadata_group_id = 1941, .replica_root_dir = directory.path(), .replica_catalog_path = catalog_path },
        };
        var svc = try service.MetadataService.init(a, config, .{ .host = .{ .host = .{ .descriptor_factory = factory.iface() } } }, .{ .observe_local_replica_root = false });
        var open = true;
        defer if (open) svc.deinit();
        _ = try svc.ensureMetadataReplica(.{ .group_id = 1941, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .empty });
        try svc.campaignMetadataGroup();
        for (0..8) |_| try svc.runRound();
        // Anonymous CREATE constraints need a verified namespace cut, even
        // when the namespace is empty. Bootstrap through actual leader and
        // all-voter admission before accepting the first named declaration.
        try adoptNativeSources(&svc);
        try settleNativeOwner(&svc, "before first anonymous CREATE");
        var owner: NativeOwner = .{ .svc = &svc };
        var server = server_mod.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr() }, owner.source(), null, null);
        defer server.deinit();
        var handler: handler_mod.AntflyApiHandler = .{ .api_server = &server };
        const initial_version: i64 = blk: {
            var created = try request(a, &handler, "CREATE TABLE usage_records (id BIGINT PRIMARY KEY, email TEXT)");
            defer created.deinit();
            try std.testing.expectEqual(@as(u16, 202), created.status.code);
            const result = try std.json.parseFromSlice(wire.SQLResponse, a, created.body.?, .{});
            defer result.deinit();
            try std.testing.expectEqual(wire.SQLMutationOutcome.committed_pending, result.value.mutation_outcome.?);
            try std.testing.expectEqualStrings("DDL PENDING", result.value.command_tag);
            try std.testing.expectEqual(.pending, result.value.ddl_receipt.?.state);
            try std.testing.expectEqual(@as(i64, 0), result.value.rows_affected);
            try std.testing.expect(result.value.ddl_receipt.?.schema_version >= 0);
            try std.testing.expect(result.value.ddl_receipt.?.schema_version < std.math.maxInt(u32));
            break :blk result.value.ddl_receipt.?.schema_version;
        };
        try settleNativeOwner(&svc, "after CREATE and source adoption");
        const resolutions = owner.resolutions;
        const mutations = owner.mutations;
        var predecessor = try resolveNativeOwner(a, &svc);
        defer predecessor.deinit(a);
        var response = try request(a, &handler, original.sql);
        defer response.deinit();
        // This fixture owns metadata but has neither the private index build
        // port nor replicated restore jobs. A validated declaration must not
        // bypass historical-row validation by falling back to schema CAS.
        // Successful originals, enforcement and cold postimages are qualified
        // in the mounted index/schema lifecycle campaigns with real owners.
        try std.testing.expectEqual(@as(u16, 501), response.status.code);
        const result = try std.json.parseFromSlice(struct { code: []const u8 }, a, response.body.?, .{ .ignore_unknown_fields = true });
        defer result.deinit();
        try std.testing.expectEqualStrings("0A000", result.value.code);
        try std.testing.expectEqual(resolutions + 1, owner.resolutions);
        try std.testing.expectEqual(mutations, owner.mutations);
        try settleNativeOwner(&svc, "after ALTER");
        var before = try resolveNativeOwner(a, &svc);
        defer before.deinit(a);
        const table = before.relations[0].?;
        try std.testing.expectEqual(initial_version, @as(i64, table.owner.schema_version));
        try std.testing.expect(predecessor.relations[0].?.owner.eql(table.owner));
        try std.testing.expectEqualStrings(predecessor.relations[0].?.table.query_definition.?.schema_json, table.table.query_definition.?.schema_json);
        var parsed = try local.schema_mod.parseValidatedTableSchema(a, table.table.query_definition.?.schema_json);
        defer parsed.deinit(a);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const definitions = try parsed.relationalUniqueDefinitions(arena.allocator());
        try std.testing.expectEqual(@as(usize, 1), definitions.len);
        svc.deinit();
        open = false;
        svc = try service.MetadataService.init(a, config, .{ .host = .{ .host = .{ .descriptor_factory = factory.iface() } } }, .{ .observe_local_replica_root = false });
        open = true;
        _ = try svc.ensureMetadataReplica(.{ .group_id = 1941, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted });
        try svc.campaignMetadataGroup();
        for (0..8) |_| try svc.runRound();
        try settleNativeOwner(&svc, "after restart");
        var recovered = try resolveNativeOwner(a, &svc);
        defer recovered.deinit(a);
        try std.testing.expect(table.owner.eql(recovered.relations[0].?.owner));
        try std.testing.expectEqualStrings(table.table.query_definition.?.schema_json, recovered.relations[0].?.table.query_definition.?.schema_json);
        try std.testing.expectEqualSlices(u8, &before.relation_epoch.?.incarnation, &recovered.relation_epoch.?.incarnation);
    }
}

test "httpx SQL original nullability relaxation preserves ambiguous metadata results across cold authority recovery" {
    // Complements the authenticated mounted data-owner campaign. Faults here
    // occur at the actual metadata operation response, not a fabricated apply
    // result or an outer HTTP reply. Single-voter recovery is not quorum failover.
    const a = std.testing.allocator;
    const raft = @import("raft_engine");
    const service = @import("../../../metadata/service.zig");
    var corpus = try local.sql_parity_fixtures.Corpus.init(a);
    defer corpus.deinit();
    const original = try corpus.get("sql-0745");
    try std.testing.expectEqual(@as(usize, 0), original.params.len);
    var runtime = try local.storage_background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
    defer runtime.deinit();
    for ([_]@FieldType(NativeOwner, "fault"){ .reject_before, .lost_after, .oom_after, .malformed_after, .wrong_version_after }) |fault| {
        var directory = try local.common_test_directory.TestDirectory.init("sql-relaxation-native-authority");
        defer directory.cleanup();
        const catalog_path = try std.fmt.allocPrint(a, "{s}/replicas.txt", .{directory.path()});
        defer a.free(catalog_path);
        var raft_store = raft.core.MemoryStorage.init(a);
        defer raft_store.deinit();
        var factory: NativeCatalogFactory = .{ .alloc = a, .store = &raft_store };
        const config: @import("../../../raft/managed_host.zig").ManagedHostConfig = .{
            .host = .{ .local_node_id = 1, .metadata_group_id = 1941, .replica_root_dir = directory.path(), .replica_catalog_path = catalog_path },
        };
        var svc = try service.MetadataService.init(a, config, .{ .host = .{ .host = .{ .descriptor_factory = factory.iface() } } }, .{ .observe_local_replica_root = false });
        var live = true;
        defer if (live) svc.deinit();
        _ = try svc.ensureMetadataReplica(.{ .group_id = 1941, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .empty });
        try svc.campaignMetadataGroup();
        for (0..8) |_| try svc.runRound();
        try adoptNativeSources(&svc);
        try settleNativeOwner(&svc, "before nullability prerequisite");
        var owner: NativeOwner = .{ .svc = &svc };
        var server = server_mod.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr() }, owner.source(), null, null);
        defer server.deinit();
        var handler: handler_mod.AntflyApiHandler = .{ .api_server = &server };
        {
            var created = try request(a, &handler, "CREATE TABLE usage_records(id UUID PRIMARY KEY,status TEXT NOT NULL DEFAULT 'open')");
            defer created.deinit();
            try std.testing.expectEqual(@as(u16, 202), created.status.code);
        }
        try settleNativeOwner(&svc, "before DROP NOT NULL");
        var before = try resolveNativeOwner(a, &svc);
        defer before.deinit(a);
        const predecessor = before.relations[0].?;
        const attempts = owner.mutations;
        owner.fault = fault;
        var response = try request(a, &handler, original.sql);
        defer response.deinit();
        var recovery_token: ?[]u8 = null;
        defer if (recovery_token) |token| a.free(token);
        if (fault == .reject_before) {
            try std.testing.expectEqual(@as(u16, 409), response.status.code);
            var diagnostic = try std.json.parseFromSlice(wire.SQLDiagnostic, a, response.body.?, .{});
            defer diagnostic.deinit();
            try std.testing.expectEqualStrings("40001", diagnostic.value.code);
            try std.testing.expectEqual(@as(?bool, true), diagnostic.value.retryable);
        } else {
            if (response.status.code != 200 and response.status.code != 202) std.debug.print("metadata relaxation fault={s} status={d} body={s}\n", .{ @tagName(fault), response.status.code, response.body orelse "" });
            try std.testing.expect(response.status.code == 200 or response.status.code == 202);
            var result = try std.json.parseFromSlice(wire.SQLResponse, a, response.body.?, .{});
            defer result.deinit();
            const receipt = result.value.catalog_receipt orelse return error.MissingCatalogReceipt;
            try std.testing.expectEqual(.committed, receipt.state);
            recovery_token = try a.dupe(u8, receipt.recovery_token);
        }
        const admitted: usize = @intFromBool(fault != .reject_before);
        try std.testing.expectEqual(attempts + admitted, owner.mutations);
        try std.testing.expectEqual(.none, owner.fault);
        try settleNativeOwner(&svc, "after metadata response fault");
        var after = try resolveNativeOwner(a, &svc);
        defer after.deinit(a);
        const current = after.relations[0].?;
        try std.testing.expectEqual(predecessor.owner.table_id, current.owner.table_id);
        try std.testing.expectEqual(predecessor.owner.schema_version + @as(u32, if (fault == .reject_before) 0 else 1), current.owner.schema_version);
        if (fault == .reject_before) {
            try std.testing.expect(predecessor.owner.eql(current.owner));
            try std.testing.expectEqualStrings(predecessor.table.query_definition.?.schema_json, current.table.query_definition.?.schema_json);
        } else try std.testing.expect(!std.mem.eql(u8, predecessor.table.query_definition.?.schema_json, current.table.query_definition.?.schema_json));
        svc.deinit();
        live = false;
        svc = try service.MetadataService.init(a, config, .{ .host = .{ .host = .{ .descriptor_factory = factory.iface() } } }, .{ .observe_local_replica_root = false });
        live = true;
        _ = try svc.ensureMetadataReplica(.{ .group_id = 1941, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted });
        try svc.campaignMetadataGroup();
        for (0..8) |_| try svc.runRound();
        try settleNativeOwner(&svc, "after cold metadata recovery");
        var recovered = try resolveNativeOwner(a, &svc);
        defer recovered.deinit(a);
        const actual = recovered.relations[0].?;
        try std.testing.expect(current.owner.eql(actual.owner));
        try std.testing.expectEqualStrings(current.table.query_definition.?.schema_json, actual.table.query_definition.?.schema_json);
        try std.testing.expectEqualSlices(u8, &after.relation_epoch.?.incarnation, &recovered.relation_epoch.?.incarnation);
        if (recovery_token) |token| {
            const receipt = (try @import("../catalog/ordinary_catalog.zig").recoverIfOrdinary(&server, null, .{}, a, token)) orelse return error.MissingCatalogReceipt;
            defer receipt.deinit(a);
            try std.testing.expectEqual(.committed, receipt.state);
        }
        try std.testing.expectEqual(attempts + admitted, owner.mutations); // Cold observation never resubmits.
    }
}

const Case = struct {
    id: []const u8,
    setup: []const []const u8,
    kind: domain.Kind,
    name: []const u8,
    prior_name: ?[]const u8 = null,
    present: bool,
    command_tag: []const u8,
    unchanged: bool = false,
    repeat_noop: bool = false,
};

const Owner = struct {
    alloc: A,
    root: []const u8,
    store: storage.RaftApplyStore,
    open: bool = true,
    metadata_group_id: u64 = 21,
    next_index: u64 = 1,
    apply_index: u64 = 1,
    calls: usize = 0,
    locked: bool = false,
    lose_reply_once: bool = false,

    fn init(a: A, root: []const u8) !Owner {
        var self: Owner = .{ .alloc = a, .root = root, .store = try storage.RaftApplyStore.init(a, .{ .root_dir = root }) };
        errdefer self.deinit();
        // This isolated single-owner fixture supplies membership authority;
        // source adoption and root publication still execute native commands
        // and obtain the receiver's verified source/candidate proof.
        _ = try self.apply(.{ .initialize_metadata_incarnation = activation.incarnation });
        // The decoder floor covers DATABASE/SCHEMA drops, which retire their
        // scope; relation reconciliation keeps proving its own version.
        var decoders = activation;
        decoders.version = @max(activation.version, @import("../../../metadata/topology_protocol.zig").sql_scope_retirement_version);
        const bytes = try std.json.Stringify.valueAlloc(a, decoders, .{});
        defer a.free(bytes);
        _ = try self.apply(.{ .activate_topology_protocol = bytes });
        try self.settlePublication();
        return self;
    }
    fn deinit(self: *Owner) void {
        if (self.open) self.store.deinit();
    }
    fn reopen(self: *Owner) !void {
        self.store.deinit();
        self.open = false;
        self.store = try storage.RaftApplyStore.init(self.alloc, .{ .root_dir = self.root });
        self.open = true;
    }
    fn source(self: *Owner) server_mod.StatusSource {
        return .{ .ptr = self, .vtable = &.{ .status = status, .system_catalog = run, .supports_query_definitions = true } };
    }
    fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
        return .{ .metadata_group_id = 21, .metrics = .{} };
    }
    pub fn ensureTableTopologyProtocolReadyWithContext(_: *Owner, _: operation.RequestContext, _: u16) !void {}
    pub fn validateTableTopologyProtocolReadinessWithContext(_: *Owner, _: operation.RequestContext, _: void) !void {}
    pub fn ensureLinearizableReadWithContext(_: *Owner, context: operation.RequestContext) !void {
        try context.ensureActive();
    }
    pub fn lockCatalogMutation(self: *Owner) void {
        std.debug.assert(!self.locked);
        self.locked = true;
    }
    pub fn unlockCatalogMutation(self: *Owner) void {
        std.debug.assert(self.locked);
        self.locked = false;
    }
    pub fn projectedStore(self: *Owner) ?*storage.RaftApplyStore {
        return &self.store;
    }
    pub fn captureTableCreateGeneration(self: *Owner, a: A, id: u64) !u64 {
        try self.store.ensureDerivedCatalogIndexes(self.metadata_group_id);
        return self.store.captureTableCreateGeneration(a, self.metadata_group_id, id);
    }
    pub fn captureTableDropAdmission(self: *Owner, a: A, name: []const u8) !@import("../../../metadata/service.zig").TableDropAdmission {
        try self.store.ensureDerivedCatalogIndexes(self.metadata_group_id);
        var projection = (try self.store.captureTableDropProjection(a, self.metadata_group_id, name)) orelse return error.TableNotFound;
        defer projection.deinit(a);
        if (projection.fence.active()) return error.TableTransitionActive;
        const expected_name = try a.dupe(u8, projection.table.name);
        const ids = projection.range_group_ids;
        projection.range_group_ids = &.{};
        return .{ .table_id = projection.table.table_id, .expected_name = expected_name, .expected_transition_generation = projection.fence.generation, .range_membership = projection.fence.membership(projection.table.table_id), .range_group_ids = ids };
    }
    pub fn proposeTransitionCommandWithReceipt(self: *Owner, command: storage.TransitionCommand) !u64 {
        std.debug.assert(self.locked);
        const receipt = try self.apply(command);
        self.next_index += 1;
        return receipt;
    }
    fn apply(self: *Owner, command: storage.TransitionCommand) !u64 {
        const bytes = try storage.encodeTransitionCommand(self.alloc, command);
        defer self.alloc.free(bytes);
        const entries = try @import("../../../raft/state_machine/mod.zig").encodeCommittedEntries(self.alloc, &.{.{ .term = 1, .index = self.apply_index, .entry_type = .normal, .data = bytes }});
        defer self.alloc.free(entries);
        try self.store.snapshotBuilder().applyBatch(.{ .group_id = self.metadata_group_id, .commit_index = self.apply_index, .entries_bytes = entries });
        const receipt = self.apply_index;
        self.apply_index += 1;
        return receipt;
    }
    pub fn waitForTransitionAppliedWithContext(_: *Owner, _: u64, context: operation.RequestContext) !void {
        try context.ensureActive();
    }
    pub fn verifyTableCreateProjection(self: *Owner, a: A, table: tables.TableRecord, ranges: []const tables.RangeRecord) !void {
        try self.store.verifyTableCreateProjectionExact(a, self.metadata_group_id, table, ranges);
    }
    pub fn verifyTableDropProjection(self: *Owner, a: A, id: u64) !void {
        if (try self.store.getTable(a, self.metadata_group_id, id)) |table| {
            tables.freeTable(a, table);
            return error.TableTransitionActive;
        }
    }
    const reconciliation = local.system_catalog_relation_reconciliation;
    const worker = @import("../../../metadata/relation_reconciliation_worker.zig");
    const activation: @import("../../../metadata/topology_protocol.zig").Activation = .{
        .version = @import("../../../metadata/topology_protocol.zig").constraint_occupancy_version,
        .incarnation = @splat('1'),
        .member_count = 1,
        .membership_fingerprint = @splat(7),
    };
    fn settlePublication(self: *Owner) !void {
        defer self.store.closeRelationPublicationProof(self.metadata_group_id);
        for (0..512) |_| {
            const work = try self.store.relationReconciliationWork(self.metadata_group_id);
            var intent = try worker.coverageMigration(work, self.metadata_group_id, activation);
            if (intent == null) if (work.current) |state| {
                if (state.phase == .ready and state.failure == .none and work.epoch != null and state.epoch.eql(work.epoch.?)) {
                    const generation = reconciliation.Generation.of(&state);
                    if (work.root == null or !work.root.?.eql(generation)) {
                        _ = self.store.requireRelationPublicationProof(state, @import("antfly_platform").time.monotonicNs()) catch |err| switch (err) {
                            error.CatalogPublicationProofPending => {
                                try self.store.io_impl.io().sleep(.fromMilliseconds(1), .awake);
                                continue;
                            },
                            else => return err,
                        };
                        intent = .{ .publish = .{ .state = state, .prior = work.root, .activation = activation } };
                    } else if (work.garbage == null) return;
                }
            };
            if (intent == null) intent = try worker.nextIntent(work, self.metadata_group_id, true);
            const command = intent orelse return error.TestCatalogPublicationNotReady;
            const bytes = try command.encodeAlloc(self.alloc);
            defer self.alloc.free(bytes);
            _ = try self.apply(.{ .apply_relation_reconciliation = bytes });
        }
        return error.TestCatalogPublicationNotReady;
    }
    fn run(raw: *anyopaque, a: A, context: operation.RequestContext, call: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
        const self: *Owner = @ptrCast(@alignCast(raw));
        self.calls += 1;
        try self.settlePublication();
        const result = switch (call) {
            .mutate => |mutation| try @import("../../../system_catalog/operations.zig").mutate(self, a, context, mutation),
            .resolve_many => |resolution| blk: {
                const found = try self.store.resolveSystemCatalogIdentities(a, self.metadata_group_id, resolution);
                defer found.deinit(a);
                break :blk try std.json.Stringify.valueAlloc(a, found, .{});
            },
            .snapshot => try @import("../../../system_catalog/operations.zig").snapshotJson(self, a, context),
            // DROP DATABASE/SCHEMA retire their scope through the metadata
            // owner, exactly as the production system catalog routes them.
            .scope_retirement_prepare => |prepare| blk: {
                if (!context.setting_admin) return error.Forbidden;
                break :blk try self.store.prepareScopeRetirementManifestJsonWithContext(a, self.metadata_group_id, prepare, context);
            },
            .scope_retirement_submit => |submit| try @import("../../../system_catalog/operations.zig").submitScopeRetirement(self, a, context, submit),
            .scope_retirement_work => |after| blk: {
                if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
                break :blk try self.store.scopeRetirementWorkJson(a, self.metadata_group_id, after);
            },
            .scope_retirement_manifest => |lookup| blk: {
                if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
                break :blk try self.store.scopeRetirementManifestJson(a, self.metadata_group_id, lookup);
            },
            .scope_retirement_observation => |query| blk: {
                if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
                break :blk try self.store.scopeRetirementObservationJson(a, self.metadata_group_id, query);
            },
            else => return error.UnexpectedCatalogCall,
        };
        if (call == .mutate and self.lose_reply_once) {
            self.lose_reply_once = false;
            a.free(result);
            return error.MetadataMutationOutcomeUnknown;
        }
        return result;
    }
};

fn request(a: A, handler: *handler_mod.AntflyApiHandler, sql: []const u8) !httpx.Response {
    var input = try httpx.Request.init(a, .POST, "http://127.0.0.1/db/v1/sql");
    defer input.deinit();
    const body = try std.json.Stringify.valueAlloc(a, .{ .statement = sql }, .{});
    defer a.free(body);
    input.body = body;
    var context = httpx.Context.init(a, std.testing.io, &input);
    defer context.deinit();
    return handler.executeSQL(&context);
}

/// Executes an original whose catalog effect may finish asynchronously. A
/// DATABASE drop retires its scope through the background coordinator, so a
/// pending receipt is driven through that lifecycle and must then recover as
/// committed; the immediate reply only proves admission.
fn executeOriginal(a: A, handler: *handler_mod.AntflyApiHandler, owner: *Owner, sql: []const u8, tag: ?[]const u8, admitted_index: *u64) !void {
    var response = try request(a, handler, sql);
    defer response.deinit();
    admitted_index.* = owner.next_index;
    if (response.status.code == 200) {
        const result = try std.json.parseFromSlice(wire.SQLResponse, a, response.body.?, .{});
        defer result.deinit();
        if (tag) |expected| try std.testing.expectEqualStrings(expected, result.value.command_tag);
        return;
    }
    if (response.status.code != 202) std.debug.print("SQL catalog campaign failure: {s}: {s}\n", .{ sql, response.body orelse "" });
    try std.testing.expectEqual(@as(u16, 202), response.status.code);
    const result = try std.json.parseFromSlice(wire.SQLResponse, a, response.body.?, .{});
    defer result.deinit();
    try std.testing.expectEqual(wire.SQLMutationOutcome.committed_pending, result.value.mutation_outcome.?);
    const token = result.value.catalog_receipt.?.recovery_token;
    const server = handler.api_server;
    // This single-owner fixture is the standalone metadata leader that the
    // background coordinator steps on.
    server.cfg.deployment_mode = .standalone;
    server.cfg.prepared_transaction_group_id = owner.metadata_group_id;
    const context: operation.RequestContext = .{ .setting_admin = true, .schema_validation_authority = true };
    for (0..64) |_| {
        _ = try @import("../../scope_retirement_coordinator.zig").step(server, 0, context);
        var receipt = try @import("../recovery/catalog_recovery.zig").recover(server, null, .{}, a, token);
        defer receipt.deinit(a);
        if (receipt.state == .committed) return;
        try std.testing.expectEqual(.pending, receipt.state);
    }
    return error.TestScopeRetirementIncomplete;
}

fn execute(a: A, handler: *handler_mod.AntflyApiHandler, sql: []const u8, tag: ?[]const u8) !void {
    var response = try request(a, handler, sql);
    defer response.deinit();
    if (response.status.code != 200) std.debug.print("SQL catalog campaign failure: {s}: {s}\n", .{ sql, response.body orelse "" });
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    const result = try std.json.parseFromSlice(wire.SQLResponse, a, response.body.?, .{});
    defer result.deinit();
    if (tag) |expected| try std.testing.expectEqualStrings(expected, result.value.command_tag);
    try std.testing.expectEqual(wire.SQLMutationOutcome.committed, result.value.mutation_outcome.?);
    try std.testing.expectEqual(@as(i64, 0), result.value.rows_affected);
    try std.testing.expectEqual(@as(usize, 0), result.value.rows.len);
    try std.testing.expectEqual(@as(usize, 0), result.value.columns.len);
}

fn parent(kind: domain.Kind) u64 {
    return switch (kind) {
        .database, .tablespace, .query_source, .role, .graph => 0,
        .namespace, .cast, .extension, .publication, .subscription => domain.default_database_id,
        .table, .view, .sequence, .routine, .named_type, .collation => domain.default_namespace_id,
    };
}

fn verify(a: A, owner: *Owner, case: Case, prior_id: ?u64) !void {
    var snapshot = try owner.store.systemCatalogSnapshot(a, owner.metadata_group_id);
    defer snapshot.deinit();
    const resource = snapshot.value.find(case.kind, parent(case.kind), case.name);
    try std.testing.expectEqual(case.present, resource != null);
    if (case.prior_name) |old| {
        try std.testing.expect(snapshot.value.find(case.kind, parent(case.kind), old) == null);
        try std.testing.expectEqual(prior_id.?, resource.?.id);
    }
    if (case.kind == .database and case.present) {
        try std.testing.expect(snapshot.value.find(.namespace, resource.?.id, "public") != null);
    }
    const physical = try owner.store.listTables(a, owner.metadata_group_id);
    defer owner.store.freeTables(a, physical);
    const ranges = try owner.store.listRanges(a, owner.metadata_group_id);
    defer owner.store.freeRanges(a, ranges);
    const count: usize = @intFromBool(case.kind == .table and case.present);
    try std.testing.expectEqual(count, physical.len);
    try std.testing.expectEqual(count, ranges.len);
    if (count != 0) {
        try std.testing.expectEqual(resource.?.id, physical[0].table_id);
        try std.testing.expectEqualStrings(resource.?.storage_name, physical[0].name);
        try std.testing.expectEqual(physical[0].table_id, ranges[0].table_id);
        var parsed = try local.schema_mod.parseValidatedTableSchema(a, physical[0].schema_json);
        defer parsed.deinit(a);
        const native = try local.schema_mod.deriveRuntimeTableSchema(a, parsed);
        defer local.storage_schema.freeSchema(a, native);
        try std.testing.expectEqual(local.storage_schema.StorageMode.relational, native.storage_mode);
        try std.testing.expectEqual(@as(usize, 3), native.relational_columns.len);
        for ([_][]const u8{ "tenant_id", "id", "status" }) |name| {
            var found = false;
            for (native.relational_columns) |column| {
                if (!std.mem.eql(u8, column.name, name)) continue;
                found = true;
                try std.testing.expectEqual(local.storage_schema.RelationalColumnType.string, column.column_type);
                try std.testing.expectEqual(std.mem.eql(u8, name, "status"), column.allows_null);
                try std.testing.expectEqual(!std.mem.eql(u8, name, "status"), column.required);
            }
            try std.testing.expect(found);
        }
    }
}

fn verifyDataOwner(a: A, owner: *Owner, root: []const u8) !void {
    const published_tables = try owner.store.listTables(a, owner.metadata_group_id);
    defer owner.store.freeTables(a, published_tables);
    const published_ranges = try owner.store.listRanges(a, owner.metadata_group_id);
    defer owner.store.freeRanges(a, published_ranges);
    const provisioner = @import("../../../metadata/table_provisioner.zig");
    const summary = try provisioner.reconcileReplicaRoot(a, root, owner.metadata_group_id, &.{ owner.metadata_group_id, published_ranges[0].group_id }, published_tables, published_ranges);
    try std.testing.expectEqual(@as(usize, 1), summary.dbs_opened);
    const path = try provisioner.groupDbPathFromReplicaRoot(a, root, published_ranges[0].group_id);
    defer a.free(path);
    {
        var db = try local.storage_db_selected_root.db.DB.open(a, path, .{});
        defer db.close();
        try db.batch(.{ .writes = &.{.{ .key = "doc:valid", .value = "{\"tenant_id\":\"acme\",\"id\":\"550E8400E29B41D4A716446655440000\",\"status\":null}" }}, .sync_level = .write });
        // Admission must enforce the original NOT NULL after restoration.
        try std.testing.expectError(error.InvalidBatchRequest, db.batch(.{ .writes = &.{.{ .key = "doc:invalid", .value = "{\"tenant_id\":null,\"id\":\"550e8400-e29b-41d4-a716-446655440000\"}" }}, .sync_level = .write }));
    }
    {
        var db = try local.storage_db_selected_root.db.DB.open(a, path, .{});
        defer db.close();
        const row = (try db.get(a, "doc:valid")) orelse return error.MissingSqlRow;
        defer a.free(row);
        const value = try std.json.parseFromSlice(std.json.Value, a, row, .{});
        defer value.deinit();
        try std.testing.expectEqualStrings("acme", value.value.object.get("tenant_id").?.string);
        try std.testing.expectEqualStrings("550e8400-e29b-41d4-a716-446655440000", value.value.object.get("id").?.string);
        try std.testing.expect(value.value.object.get("status").? == .null);
        const invalid = try db.get(a, "doc:invalid");
        defer if (invalid) |bytes| a.free(bytes);
        try std.testing.expect(invalid == null);
    }
}

test "httpx SQL catalog originals commit through native authority and recover topology" {
    // Strict source IDs; a case cannot vanish silently from the campaign.
    const ids = [_][]const u8{ "sql-0095", "sql-0101", "sql-0102", "sql-0103", "sql-0104", "sql-0106", "sql-0108", "sql-0157", "sql-0159", "sql-0676" };
    const a = std.testing.allocator;
    const profile = try std.json.parseFromSlice(struct { format: u8, entries: []const Case }, a, local.sql_parity_fixtures.catalog_campaign, .{});
    defer profile.deinit();
    try std.testing.expectEqual(@as(u8, 1), profile.value.format);
    try std.testing.expectEqual(ids.len, profile.value.entries.len);
    var corpus = try local.sql_parity_fixtures.Corpus.init(a);
    defer corpus.deinit();
    var runtime = try local.storage_background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
    defer runtime.deinit();
    for (profile.value.entries, ids) |case, id| {
        try std.testing.expectEqualStrings(id, case.id);
        const original = try corpus.get(id);
        try std.testing.expectEqual(@as(usize, 0), original.params.len);
        var directory = try local.common_test_directory.TestDirectory.init("sql-catalog-campaign");
        defer directory.cleanup();
        var owner = try Owner.init(a, directory.path());
        defer owner.deinit();
        var server = server_mod.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr() }, owner.source(), null, null);
        defer server.deinit();
        var handler: handler_mod.AntflyApiHandler = .{ .api_server = &server };
        for (case.setup) |sql| try execute(a, &handler, sql, null);
        var before = try owner.store.systemCatalogSnapshot(a, owner.metadata_group_id);
        defer before.deinit();
        const prior_id = if (case.prior_name) |old| before.value.find(case.kind, parent(case.kind), old).?.id else null;
        const before_index = owner.next_index;
        // Admission is one native proposal; a driven scope retirement adds
        // its own lifecycle proposals afterwards.
        var admitted_index: u64 = 0;
        try executeOriginal(a, &handler, &owner, original.sql, case.command_tag, &admitted_index);
        try std.testing.expectEqual(before_index + @intFromBool(!case.unchanged), admitted_index);
        try verify(a, &owner, case, prior_id);
        if (case.repeat_noop) {
            const index = owner.next_index;
            try execute(a, &handler, original.sql, case.command_tag);
            try std.testing.expectEqual(index, owner.next_index);
        }
        var after = try owner.store.systemCatalogSnapshot(a, owner.metadata_group_id);
        defer after.deinit();
        const committed = try std.json.Stringify.valueAlloc(a, after.value, .{});
        defer a.free(committed);
        if (case.unchanged) {
            const unchanged = try std.json.Stringify.valueAlloc(a, before.value, .{});
            defer a.free(unchanged);
            try std.testing.expectEqualStrings(unchanged, committed);
        }
        try owner.reopen();
        try verify(a, &owner, case, prior_id);
        var recovered = try owner.store.systemCatalogSnapshot(a, owner.metadata_group_id);
        defer recovered.deinit();
        const recovered_bytes = try std.json.Stringify.valueAlloc(a, recovered.value, .{});
        defer a.free(recovered_bytes);
        try std.testing.expectEqualStrings(committed, recovered_bytes);
        if (owner.next_index > 1) {
            const bytes = try owner.store.snapshotBuilder().buildSnapshot(a, owner.metadata_group_id);
            defer a.free(bytes);
            const root = try std.fmt.allocPrint(a, "{s}/snapshot", .{directory.path()});
            defer a.free(root);
            var restored = try Owner.init(a, root);
            defer restored.deinit();
            try std.testing.expect(try restored.store.snapshotBuilder().installSnapshot(a, owner.metadata_group_id, owner.apply_index - 1, bytes));
            try verify(a, &restored, case, prior_id);
            if (case.kind == .table and case.present) {
                const replica_root = try std.fmt.allocPrint(a, "{s}/data-owner", .{directory.path()});
                defer a.free(replica_root);
                try verifyDataOwner(a, &restored, replica_root);
            }
        }
    }
}

test "httpx SQL catalog diagnostics preserve authority and uncertain commits are not replayed" {
    const a = std.testing.allocator;
    var runtime = try local.storage_background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
    defer runtime.deinit();
    const Failure = struct { setup: []const []const u8, sql: []const u8, code: []const u8 };
    const failures = [_]Failure{
        .{ .setup = &.{"CREATE SCHEMA tenant_ops"}, .sql = "CREATE SCHEMA tenant_ops", .code = "42P06" },
        .{ .setup = &.{"CREATE DATABASE tenant_ops"}, .sql = "CREATE DATABASE tenant_ops", .code = "42P04" },
        .{ .setup = &.{"CREATE TABLE usage_records (id uuid, status text)"}, .sql = "CREATE TABLE usage_records (id uuid, status text)", .code = "42P07" },
        .{ .setup = &.{}, .sql = "DROP SCHEMA tenant_ops", .code = "3F000" },
        .{ .setup = &.{}, .sql = "DROP DATABASE tenant_ops", .code = "3D000" },
        .{ .setup = &.{}, .sql = "DROP TABLE usage_records", .code = "42P01" },
        .{ .setup = &.{ "CREATE SCHEMA tenant_ops", "CREATE TABLE tenant_ops.child (id bigint)" }, .sql = "DROP SCHEMA tenant_ops", .code = "2BP01" },
    };
    for (failures) |failure| {
        var directory = try local.common_test_directory.TestDirectory.init("sql-catalog-diagnostic");
        defer directory.cleanup();
        var owner = try Owner.init(a, directory.path());
        defer owner.deinit();
        var server = server_mod.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr() }, owner.source(), null, null);
        defer server.deinit();
        var handler: handler_mod.AntflyApiHandler = .{ .api_server = &server };
        for (failure.setup) |sql| try execute(a, &handler, sql, null);
        var before = try owner.store.systemCatalogSnapshot(a, owner.metadata_group_id);
        defer before.deinit();
        const before_bytes = try std.json.Stringify.valueAlloc(a, before.value, .{});
        defer a.free(before_bytes);
        const index = owner.next_index;
        var response = try request(a, &handler, failure.sql);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 400), response.status.code);
        const diagnostic = try std.json.parseFromSlice(wire.SQLDiagnostic, a, response.body.?, .{});
        defer diagnostic.deinit();
        if (!std.mem.eql(u8, failure.code, diagnostic.value.code) or diagnostic.value.retryable != false)
            std.debug.print("SQL catalog diagnostic mismatch: {s}: {s}\n", .{ failure.sql, response.body.? });
        try std.testing.expectEqualStrings(failure.code, diagnostic.value.code);
        try std.testing.expectEqual(@as(?bool, false), diagnostic.value.retryable);
        try std.testing.expect(!owner.locked);
        try std.testing.expectEqual(index, owner.next_index);
        try owner.reopen();
        var after = try owner.store.systemCatalogSnapshot(a, owner.metadata_group_id);
        defer after.deinit();
        const after_bytes = try std.json.Stringify.valueAlloc(a, after.value, .{});
        defer a.free(after_bytes);
        try std.testing.expectEqualStrings(before_bytes, after_bytes);
    }
    var directory = try local.common_test_directory.TestDirectory.init("sql-catalog-uncertain");
    defer directory.cleanup();
    var owner = try Owner.init(a, directory.path());
    defer owner.deinit();
    var server = server_mod.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr() }, owner.source(), null, null);
    defer server.deinit();
    var handler: handler_mod.AntflyApiHandler = .{ .api_server = &server };
    owner.lose_reply_once = true;
    var response = try request(a, &handler, "CREATE SCHEMA tenant_ops");
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 409), response.status.code);
    const diagnostic = try std.json.parseFromSlice(wire.SQLDiagnostic, a, response.body.?, .{});
    defer diagnostic.deinit();
    try std.testing.expectEqualStrings("40003", diagnostic.value.code);
    try std.testing.expectEqual(@as(?bool, false), diagnostic.value.retryable);
    try std.testing.expectEqual(@as(u64, 2), owner.next_index);
    try std.testing.expect(!owner.locked);
    try owner.reopen();
    var committed = try owner.store.systemCatalogSnapshot(a, owner.metadata_group_id);
    defer committed.deinit();
    try std.testing.expect(committed.value.find(.namespace, domain.default_database_id, "tenant_ops") != null);
    try std.testing.expectEqual(@as(u64, 2), owner.next_index);
}
