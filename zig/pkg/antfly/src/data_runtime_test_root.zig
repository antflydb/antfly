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
const runtime = @import("data/runtime.zig");
const raft_batch = @import("data/raft_batch.zig");
const runtime_status = @import("antfly_local_sources").api_runtime_status;
const indexes = @import("api/indexes.zig");
const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const private_provisioning = @import("data/private_provisioning.zig");

// The auth storage adapter deliberately receives storage through an injected
// module to avoid a production import cycle. Focused runtime tests expose the
// same narrow surface as root.zig.
pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;

test {
    _ = runtime;
    _ = @import("data/runtime_status_group_index_test.zig");
    _ = raft_batch;
    _ = runtime_status;
    _ = indexes;
    _ = table_writes;
    _ = private_provisioning;
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_control.zig");

// Match the distributed runtime's inline lake owner. This test root owns
// the coordinator's source implementation without adding physical storage
// implementations to the control catalog shared by native consumers.
pub const lake_execution_backend = @import("api/lake_execution_build_impl.zig");

pub const consumer_tests_only = true;

pub const linked_owner_fixture = @import("api/linked_owner_test_fixture.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

test "data runtime commit requirements activate prepared effects before source admission" {
    const protocol = @import("common/data_raft_protocol.zig");
    const direct: @import("antfly_local_sources").storage_db_selected_root.db.types.BatchRequest = .{ .commit_requires = .direct_enrichments };
    try std.testing.expectEqual(protocol.batch_prepared_enrichments_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, direct));
    const a = std.testing.allocator;
    try std.testing.expectError(error.InvalidBatchRequest, raft_batch.encode(a, "docs", direct));
    var prepared = direct;
    prepared.prepared_enrichments_json = "{}";
    const encoded = try raft_batch.encode(a, "docs", prepared);
    defer a.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "prepared-enrichments-batch-v1") != null);
    try std.testing.expectEqual(protocol.batch_prepared_enrichments_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, prepared));
}

test "data runtime commit requirements prepare seeds only where a packet is safe" {
    const Request = @import("antfly_local_sources").storage_db_selected_root.db.types.BatchRequest;
    const Server = runtime.DataServer;
    const seeded: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"n\":1,\"_artifacts\":{\"notes\":{\"value\":\"x\"}}}" }} };
    const plain: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"n\":1}" }} };
    try std.testing.expect(try Server.seedPreparationEligible(std.testing.allocator, seeded));
    // A mapped table's plain write is a candidate; only its owner can tell.
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, plain));
    try std.testing.expect(Server.seedPreparationCandidate(plain));
    try std.testing.expect(!Server.seedPreparationCandidate(.{ .deletes = &.{"doc"} }));
    inline for (.{ .write, .full_text, .enrichments, .full_index }) |level| {
        var leveled = seeded;
        leveled.sync_level = level;
        try std.testing.expect(try Server.seedPreparationEligible(std.testing.allocator, leveled));
    }
    // `propose` acknowledges before a packet's guards are checked.
    var proposed = seeded;
    proposed.sync_level = .propose;
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, proposed));
    const seed_floor = @import("common/data_raft_protocol.zig").batch_seed_preparation_protocol_version;
    try std.testing.expectEqual(seed_floor, try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, proposed));
    const escaped: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"\\u005fchunks\":{}}" }} };
    try std.testing.expectEqual(seed_floor, try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, escaped));
    const nested: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"other\":{\"_chunks\":{}}}" }} };
    try std.testing.expectEqual(try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, plain), try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, nested));
    var direct = seeded;
    direct.commit_requires = .direct_enrichments;
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, direct));
    var prepared = seeded;
    prepared.prepared_enrichments_json = "{}";
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, prepared));
    var vote = seeded;
    vote.transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1 } };
    try std.testing.expect(try Server.seedPreparationEligible(std.testing.allocator, vote));
    vote.transaction.?.prepare.source_purpose = @splat(2);
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, vote));
    vote.transaction = .{ .resolve = .{ .txn_id = @splat(1), .status = .committed, .commit_version = 1 } };
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, vote));
}

test "QuePaxa metadata history survives a linked owner restart" {
    const Store = @import("storage/metadata_raft_apply_client.zig").RaftApplyStore;
    const sm = @import("raft/state_machine/mod.zig");
    const metadata = @import("metadata/storage/mod.zig");
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/jobs", .{dir.sub_path});
    defer a.free(root);
    const group = 41;
    const key = "documents/agents:research:compiled";
    const row = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    const command = try metadata.encodeTransitionCommand(a, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = row } });
    defer a.free(command);
    const batch = try sm.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 1, .data = command }});
    defer a.free(batch);
    const destination = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/restored-jobs", .{dir.sub_path});
    defer a.free(destination);
    const prefix = @import("metadata/job_state.zig").digest(batch);
    for (0..2) |pass| {
        var store = try Store.init(a, .{ .root_dir = root });
        defer store.deinit();
        try store.enrollQuePaxaGroup(group);
        if (pass == 0) {
            const reserved = (try store.latestCheckpoint(group)).?;
            try std.testing.expectEqual(0, reserved.commit_index);
            try std.testing.expectEqual(@as([32]u8, @splat(0)), reserved.quepaxa_prefix.?);
            try std.testing.expectError(error.WrongApplicationHistory, store.applyStandaloneCommand(group, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = row } }));
            try store.applyQuePaxaEntry(group, 1, batch, @splat(0), prefix);
        }
        const cp = (try store.latestCheckpoint(group)).?;
        try std.testing.expectEqual(1, cp.commit_index);
        try std.testing.expectEqual(prefix, cp.quepaxa_prefix.?);
        try store.applyQuePaxaEntry(group, 1, batch, @splat(0), prefix);
        var foreign = prefix;
        foreign[0] ^= 1;
        try std.testing.expectError(error.WrongApplicationHistory, store.applyQuePaxaEntry(group, 1, batch, @splat(0), foreign));
        const persisted = (try store.getJobState(a, group, key)).?;
        defer a.free(persisted);
        try std.testing.expectEqualStrings(row, persisted);
        var restored = try Store.init(a, .{ .root_dir = destination });
        defer restored.deinit();
        const snapshot = try store.snapshotBuilder().buildSnapshot(a, group);
        defer a.free(snapshot);
        try restored.installQuePaxaSnapshot(a, group, 1, snapshot, null, prefix);
        const cut = (try restored.latestCheckpoint(group)).?;
        try std.testing.expectEqual(.snapshot, cut.input_kind);
        try std.testing.expectEqual(prefix, cut.quepaxa_prefix.?);
        try std.testing.expectError(error.WrongApplicationHistory, restored.snapshotBuilder().installSnapshot(a, group, 1, snapshot));
        const restored_row = (try restored.getJobState(a, group, key)).?;
        defer a.free(restored_row);
        try std.testing.expectEqualStrings(row, restored_row);
    }
}

test "QuePaxa scoped metadata voter publishes through the linked WAL and projection after restart" {
    const qp = @import("quepaxa");
    const storage = @import("storage/wal_runtime.zig");
    const metadata = @import("metadata/storage/mod.zig");
    const jobs = @import("metadata/quepaxa_jobs.zig");
    const transport = @import("raft/transport/mod.zig");
    const Log = qp.ReplicaLog(1, storage.WAL);
    const Voter = jobs.Voter(transport.QuePaxaPeer(Log));
    const Local = struct {
        fn unexpected(_: *anyopaque, _: std.mem.Allocator, _: transport.HttpRequest) !transport.HttpResponse {
            return error.UnexpectedRemotePeer;
        }
    };
    const io = std.testing.io;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const id = "0123456789abcdef0123456789abcdef".*;
    const cfg = Log.Config{ .node = 11, .group = 41, .members = .{11}, .epoch = 1, .ordered_membership = true, .application = jobs.history_application_id, .incarnation = id };
    const wal_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/voter/wal", .{tmp.sub_path}, 0);
    defer a.free(wal_path);
    const projection = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/voter/metadata", .{tmp.sub_path});
    defer a.free(projection);
    const key = "documents/agents:research:scoped-voter";
    const row = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    var original: @import("metadata/job_state.zig").WorkToken = undefined;
    for (0..2) |pass| {
        var genesis = try Voter.openDirectory(io, tmp.dir, "voter", cfg, if (pass == 0) .provision else .recover);
        defer genesis.deinit();
        var wal = try storage.WAL.open(wal_path.ptr, storage.WalOptions{ .backend = .lsm });
        defer wal.close();
        var log = try genesis.openLog(a, &wal);
        defer log.deinit();
        var store = try metadata.ApplyStore.init(a, .{ .root_dir = projection });
        defer store.deinit();
        var voter: Voter = undefined;
        try voter.init(a, &genesis, &log, &store, .{ .ptr = &wal, .vtable = &.{ .execute = Local.unexpected } }, .{ .key = @splat(37), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 });
        var router = transport.QuePaxaRouter(qp.wire){ .io = io, .alloc = a };
        defer router.deinit();
        const registration = try voter.mount(&genesis, &router);
        defer registration.unmount() catch unreachable;
        if (pass == 0) {
            try voter.jobs.provisionIncarnation(id);
            const persistence = voter.jobs.persistence();
            try std.testing.expectEqual(null, try persistence.get(a, key));
            try std.testing.expectError(error.NotLeader, persistence.get(a, "documents/pending"));
            try std.testing.expectError(error.NotLeader, persistence.scan(a, null));
            try std.testing.expectError(error.NotLeader, voter.jobs.workAuthority().acquire());
            _ = try voter.jobs.claim(0);
            original = try voter.jobs.workAuthority().acquire();
            try std.testing.expect(try voter.jobs.workAuthority().publish(original, key, null, row));
        } else {
            try std.testing.expectEqual(original, try voter.jobs.workAuthority().acquire());
            const value = (try voter.jobs.persistence().get(a, key)).?;
            defer a.free(value);
            try std.testing.expectEqualStrings(row, value);
            var wrong = original;
            wrong.incarnation = "22222222222222222222222222222222".*;
            try std.testing.expectError(error.NotLeader, voter.jobs.workAuthority().publish(wrong, key, null, row));
        }
        const cp = (try store.latestCheckpoint(cfg.group)).?;
        try std.testing.expectEqual(3, cp.commit_index);
        try std.testing.expectEqual(try log.prefixHash(3), cp.quepaxa_prefix.?);
    }
}

test "QuePaxa routed rows survive a linked owner restart" {
    const app = @import("data/runtime_root.zig");
    const mounted = @import("data/quepaxa_table.zig");
    const host = @import("raft/managed_host.zig");
    const qp = @import("quepaxa");
    const Wal = @import("antfly_local_sources").storage_wal.WAL;
    const sm = app.raft.state_machine;
    const Log = qp.ReplicaLog(1, Wal);
    const Peer = app.raft.transport.QuePaxaPeer(Log);
    const Router = app.raft.transport.QuePaxaRouter(qp.wire);
    const Probe = struct {
        fn run(router: *Router, req: app.raft.transport.HttpRequest) !void {
            var response = try router.executor().execute(std.testing.allocator, req);
            defer response.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u16, 200), response.status);
        }

        fn waitForAdmission(reg: Router.Registration, retiring: bool) !void {
            const router = reg.router;
            const start = std.Io.Clock.now(.awake, router.io);
            while (true) {
                {
                    router.mutex.lockUncancelable(router.io);
                    defer router.mutex.unlock(router.io);
                    const entry = router.entries.get(reg.route_id) orelse return error.PeerNotMounted;
                    if (entry.generation != reg.generation) return error.PeerNotMounted;
                    if (entry.active > 0 and entry.retiring == retiring) return;
                }
                if (start.durationTo(std.Io.Clock.now(.awake, router.io)).toMilliseconds() >= 5000) return error.PeerAdmissionTimeout;
                try router.io.sleep(.fromMilliseconds(1), .awake);
            }
        }
    };
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
    defer a.free(path);
    const binding = mounted.Binding{ .table = "docs", .table_id = 7, .metadata_group = 9, .metadata_incarnation = "11111111111111111111111111111111".* };
    const cfg = Log.Config{ .group = 77, .epoch = 1, .node = 1, .members = .{1}, .application = try binding.applicationId() };
    var return_binding = binding;
    return_binding.table = "returning";
    return_binding.table_id = 10;
    const return_group = 82;
    var tables = [_]app.metadata.table_manager.TableRecord{
        .{ .table_id = 7, .name = "docs", .placement_role = "data" },
        .{ .table_id = return_binding.table_id, .name = return_binding.table, .placement_role = "data" },
    };
    var second_cfg = cfg;
    second_cfg.group = 78;
    var second_layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, root, second_cfg.group, second_cfg.node);
    defer second_layout.deinit(a);
    try dir.dir.createDirPath(std.testing.io, "group-78");
    var ranges = [_]app.metadata.table_manager.RangeRecord{
        .{ .group_id = cfg.group, .table_id = 7, .start_key = "", .end_key = "t" },
        .{ .group_id = second_cfg.group, .table_id = 7, .start_key = "t", .end_key = null },
        .{ .group_id = return_group, .range_id = return_group, .table_id = return_binding.table_id, .start_key = "", .end_key = null },
    };
    var snapshot = app.metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 9, .metadata_epoch = 17, .metadata_incarnation = binding.metadata_incarnation, .metrics = .{} },
        .tables = &tables,
        .ranges = &ranges,
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    const CatalogStore = @import("storage/metadata_raft_apply_client.zig").RaftApplyStore;
    const Catalog = struct {
        store: *CatalogStore = undefined,
        snapshot: *app.metadata_api.AdminSnapshot,
        reject_publication: std.atomic.Value(bool) = .init(false),
        stale_catalog_incarnation: std.atomic.Value(bool) = .init(false),
        catalog_leader_lost: std.atomic.Value(bool) = .init(false),
        pause_next_capture: std.atomic.Value(bool) = .init(false),
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        fn admin(ptr: *anyopaque) !app.metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.snapshot.*;
        }
        fn free(_: *anyopaque, _: *app.metadata_api.AdminSnapshot) void {}
        fn status(ptr: *anyopaque) !app.metadata_api.MetadataStatus {
            return (try admin(ptr)).status;
        }
        // The routing fixture is immutable. Serve logical name, schema,
        // trigger and policy lookups from the compiled metadata projection.
        fn systemCatalog(ptr: *anyopaque, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, call: @import("system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const group = self.snapshot.status.metadata_group_id;
            try context.ensureActive();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const scratch = arena.allocator();
            return switch (call) {
                .resolve => |target| std.json.Stringify.valueAlloc(alloc, try self.store.resolveSystemCatalogIdentity(scratch, group, target), .{}),
                .write_validation => |name| self.store.tableWriteValidation(alloc, group, name),
                .resolve_many => |lookup| std.json.Stringify.valueAlloc(alloc, try self.store.resolveSystemCatalogIdentitiesWithContext(scratch, group, lookup, context), .{}),
                .query_definition => |name| std.json.Stringify.valueAlloc(alloc, try self.store.queryTableDefinition(scratch, group, name), .{}),
                .policy_publication_status => |id| if (context.row_policy_install_authority) self.store.sqlPolicyPublicationStatusJson(alloc, group, id) else error.Forbidden,
                else => error.UnexpectedCatalogRequest,
            };
        }
        fn validatePublication(ptr: *anyopaque, contract: app.metadata_api.CatalogPublicationContract) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return !self.reject_publication.load(.acquire) and contract.matches(self.snapshot);
        }
        const Routing = app.public_api.table_catalog.TestAdminRoutingAdapter(admin, free);
        fn point(ptr: *anyopaque, _: []const u8, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.pause_next_capture.swap(false, .acq_rel)) {
                self.entered.set(std.testing.io);
                try self.release.waitTimeout(std.testing.io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(20) } });
            }
            if (self.catalog_leader_lost.load(.acquire)) return error.NotLeader;
            var result = try Routing.routingSnapshot(ptr, deadline);
            if (self.stale_catalog_incarnation.load(.acquire)) {
                result.metadata_incarnation = "22222222222222222222222222222222".*;
                result.change_token = .fromSnapshot(result);
            }
            return result;
        }
        fn observedPoint(ptr: *anyopaque, _: []const u8, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            return Routing.routingSnapshot(ptr, deadline);
        }
        fn remote(_: *anyopaque, _: std.mem.Allocator, _: app.raft.transport.HttpRequest) !app.raft.transport.HttpResponse {
            return error.UnexpectedRemotePeer;
        }
    };
    var fixture = Catalog{ .snapshot = &snapshot };
    const catalog = app.public_api.table_catalog.CatalogSource{ .ptr = &fixture, .vtable = &.{
        .admin_snapshot = Catalog.admin,
        .free_admin_snapshot = Catalog.free,
        .routing_snapshot = Catalog.Routing.routingSnapshot,
        .linearizable_routing_snapshot = Catalog.Routing.routingSnapshot,
        .table_routing_snapshot = Catalog.observedPoint,
        .linearizable_table_routing_snapshot = Catalog.point,
        .validate_publication = Catalog.validatePublication,
        .free_routing_snapshot = Catalog.Routing.freeRoutingSnapshot,
    } };
    var version: ?u64 = null;
    for (0..2) |pass| {
        var wal = try Wal.open(path.ptr, .{ .backend = .lsm });
        defer wal.close();
        var log = if (pass == 0) try Log.create(a, &wal, cfg) else try Log.recover(a, &wal, cfg);
        defer log.deinit();
        var peer = Peer{ .alloc = a, .io = std.testing.io, .log = &log, .transport = .{ .ptr = &snapshot, .vtable = &.{ .execute = Catalog.remote } }, .config = .{ .key = @splat(71), .endpoints = .{""}, .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 } };
        var apply = try runtime.RaftTableApplyStateMachine.init(a, root, catalog, null);
        var bound = linked_owner_fixture.Bound.init(&apply.write_source) catch |err| {
            apply.deinit();
            return err;
        };
        defer bound.deinitOwner();
        defer apply.deinit();
        var catalog_store = try CatalogStore.init(a, .{ .root_dir = root, .context = bound.context.handle });
        defer catalog_store.deinit();
        fixture.store = &catalog_store;
        try bound.owner.startApplyControl(std.testing.io);
        if (pass == 0) {
            try catalog_store.applyStandaloneCommand(binding.metadata_group, .{ .initialize_metadata_incarnation = binding.metadata_incarnation });
            const create = @import("metadata/storage/raft_apply_contract.zig").SystemCatalogCommand{
                .expected_revision = 0,
                .mutation = .{ .action = .create, .kind = .table, .name = binding.table, .table_id = binding.table_id, .storage_name = binding.table },
                .topology = .{ .create = .{ .expected_transition_generation = 0, .table = tables[0], .ranges = ranges[0..2] } },
            };
            const bytes = try std.json.Stringify.valueAlloc(a, create, .{});
            defer a.free(bytes);
            try catalog_store.applyStandaloneCommand(binding.metadata_group, .{ .apply_system_catalog = bytes });
        }
        try std.testing.expectEqual(binding.metadata_incarnation, (try catalog_store.getMetadataIncarnation(binding.metadata_group)).?);
        const absent_placement = try catalog_store.quepaxaReplicaAdmissionJson(a, binding.metadata_group, .{
            .group_id = second_cfg.group,
            .node_id = cfg.node,
            .store_id = 11,
        });
        defer a.free(absent_placement);
        try std.testing.expectEqualStrings("null", absent_placement);
        apply.kernel_owner_source = bound.owner;
        var projection = try host.DataApplyStore.init(a, .{ .root_dir = root, .native_source_delegate = true, .context = bound.context.handle });
        defer projection.deinit();
        apply.topology_apply_store = &projection;
        projection.native_snapshot_delegate = apply.nativeSnapshotDelegate();
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = host.dataApplySnapshotBuilder(&projection), .delegate = apply.stateMachine() };
        var results = runtime.RaftTableApplyStateMachine.QuePaxaResults{ .table = &apply };
        defer results.deinit();
        var sink = try sm.QuePaxaCheckpointedApply.openWithResults(std.testing.io, dir.dir, &log, machine.stateMachine(), if (pass == 0) .create else .recover, results.observer());
        defer sink.deinit();
        var mount = mounted.Mount(Peer, sm.QuePaxaCheckpointedApply){ .binding = binding, .peer = &peer, .sink = &sink, .apply = &apply };
        var table_host = mounted.TableHost{ .alloc = a, .io = std.testing.io, .node = cfg.node, .metadata_group = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation };
        defer table_host.deinit();
        var peer_routes = Router{ .alloc = a, .io = std.testing.io };
        defer peer_routes.deinit();
        const probe = try Log.PeerProtocol.encode(a, &cfg.peerKey(peer.config.key), 1024, .{
            .from = cfg.node,
            .to = cfg.node,
            .slot = try log.slot(1),
            .message = .lookup,
        });
        defer a.free(probe);
        const peer_request = app.raft.transport.http_common.HttpRequest{ .method = .POST, .uri = app.raft.transport.Routes.quepaxa_peer, .body = probe };
        const collision = try peer_routes.mount(&peer);
        try std.testing.expectError(error.PeerAlreadyMounted, table_host.mountReplica(&peer_routes, &mount));
        try std.testing.expectError(error.ReadUnavailable, table_host.readSafetyBarrier().waitReadSafe(cfg.group, "incomplete-mount"));
        try std.testing.expect(!table_host.groups.contains(cfg.group));
        try collision.unmount();
        const Registration = mounted.TableHost.ReplicaRegistration(Router);
        var first_registration: ?Registration = try table_host.mountReplica(&peer_routes, &mount);
        defer if (first_registration) |reg| reg.unmount() catch unreachable;
        const Replica = @import("data/quepaxa_replica.zig").Replica(1);
        const local_root: @import("metadata/initial_placement.zig").Genesis.Member = .{
            .node_id = cfg.node,
            .store_id = 11,
            .root_incarnation = 123,
            .root_public_key = @splat(71),
        };
        var options: Replica.Options = .{
            .root = second_layout.root_dir,
            .mode = .recover,
            .admission_root = root,
            .authority = .{
                .catalog = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation },
                .assignment = .{
                    .genesis = .{ .table_id = binding.table_id, .group_id = second_cfg.group, .members = &.{local_root} },
                    .intent = .{
                        .record = .{ .group_id = second_cfg.group, .replica_id = 1, .local_node_id = cfg.node, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 1 },
                        .store_id = local_root.store_id,
                        .peer_node_ids = &second_cfg.members,
                    },
                },
                .local_root = local_root,
            },
            .binding = binding,
            .executor = peer.transport,
            .peer = peer.config,
            .apply = &apply,
            .projection = &projection,
        };
        options.peer.decoder_version = mounted.decoder_version;
        const private_replica = private_mount: {
            const hidden_group = 80;
            try dir.dir.createDirPath(std.testing.io, "group-80");
            var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, root, hidden_group, cfg.node);
            defer layout.deinit(a);
            const proof: @import("metadata/fk_generation_publication.zig").InitialPlacementProof = .{
                .plan_id = @splat(1),
                .plan_digest = @splat(2),
                .child_table_id = 8,
                .range_id = hidden_group,
            };
            const schema_json =
                \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"],"additionalProperties":false}}}}
            ;
            const local = @import("antfly_local_sources");
            var parsed_schema = try local.schema_mod.parseValidatedTableSchema(a, schema_json);
            defer parsed_schema.deinit(a);
            var compiled = try @import("metadata/fk_generation_publication.zig").compileCatalogWithCoverage(a, parsed_schema, proof.child_table_id, null, .legacy);
            defer compiled.deinit();
            var schema_json_digest: [32]u8 = undefined;
            var catalog_digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(schema_json, &schema_json_digest, .{});
            std.crypto.hash.Blake3.hash(compiled.value, &catalog_digest, .{});
            const private: @import("metadata/initial_placement.zig").PrivateInitial = .{
                .table_name = "private",
                .start_key = "",
                .end_key = "",
                .storage = .{},
                .bootstrap = .{
                    .plan_id = proof.plan_id,
                    .plan_digest = proof.plan_digest,
                    .namespace = .{ .table_id = proof.child_table_id, .shard_id = hidden_group, .range_id = hidden_group },
                    .schema_version = 1,
                    .schema_digest = compiled.catalog.schema_digest,
                    .public_schema_json_digest = schema_json_digest,
                    .catalog_digest = catalog_digest,
                },
            };
            var hidden = options;
            hidden.root = layout.root_dir;
            hidden.mode = .provision;
            hidden.binding.table = private.table_name;
            hidden.binding.table_id = proof.child_table_id;
            hidden.binding.fk_reservation = proof;
            hidden.authority.assignment.genesis.table_id = proof.child_table_id;
            hidden.authority.assignment.genesis.group_id = hidden_group;
            hidden.authority.assignment.genesis.fk_reservation = proof;
            hidden.authority.assignment.intent.record.group_id = hidden_group;
            hidden.authority.assignment.intent.record.initial_fk_root_generation = 1;
            hidden.authority.assignment.private_initial = private;
            var wrong = hidden;
            wrong.binding.fk_reservation.?.plan_digest[0] ^= 1;
            try std.testing.expectError(error.WrongReplicaPlacement, Replica.open(&table_host, &peer_routes, wrong));
            if (pass != 0) {
                wrong.authority.assignment.genesis.fk_reservation = wrong.binding.fk_reservation;
                wrong.authority.assignment.private_initial.?.bootstrap.plan_digest = wrong.binding.fk_reservation.?.plan_digest;
                try std.testing.expectError(error.ReplicaManifestMismatch, Replica.open(&table_host, &peer_routes, wrong));
            }

            const encoded = try std.json.Stringify.valueAlloc(a, private.bootstrap, .{});
            defer a.free(encoded);
            try bound.owner.primeInitialChildOwner(hidden_group, private.table_name, .{
                .lsm_root_generation = 0,
                .identity = .{ .table_id = proof.child_table_id, .shard_id = hidden_group, .range_id = hidden_group },
                .initial_range = .{ .start = "", .end = "" },
                .initial_child_bootstrap_json = encoded,
            });
            const replica = try Replica.open(&table_host, &peer_routes, hidden);
            errdefer replica.deinit();
            try std.testing.expect(table_host.groups.contains(hidden_group));
            try std.testing.expectEqual(try hidden.binding.applicationId(), replica.log.config.application);
            var preflight = (try bound.owner.lookupInitialChildPrivate(a, hidden_group, private.table_name, private.bootstrap, .{
                .relational_topology_json = "{\"mode\":\"initial_child_preflight\"}",
            })) orelse return error.MissingHiddenOwner;
            defer preflight.deinit(a);
            const hidden_record = try std.json.parseFromSlice(struct { has_schema: bool }, a, preflight.json, .{ .ignore_unknown_fields = true });
            defer hidden_record.deinit();
            try std.testing.expectEqual(pass != 0, hidden_record.value.has_schema);
            const incarnation = hidden.binding.metadata_incarnation;
            const prefix = try table_host.initialChild(a, hidden_group, private.table_name, incarnation, private.bootstrap, .{}, null);
            if (pass == 0) {
                try std.testing.expectEqual(@as(u64, 0), prefix);
                const fence: local.storage_db_relational_integrity_topology_contract.Fence = .{
                    .role = .child_generation_source,
                    .transition_id = proof.child_table_id,
                    .attempt = 1,
                    .peer_group_id = hidden_group,
                    .owner_group_id = hidden_group,
                    .namespace = private.bootstrap.namespace,
                    .catalog_digest = catalog_digest,
                };
                const provision: local.storage_db_relational_integrity_topology_contract.Command = .{
                    .action = .provision_initial_child,
                    .fence = fence,
                    .initial_child_provision = .{
                        .schema_json = schema_json,
                        .child_table_name = private.table_name,
                        .plan_id = proof.plan_id,
                        .plan_digest = proof.plan_digest,
                        .schema_digest = private.bootstrap.schema_digest,
                        .public_schema_json_digest = schema_json_digest,
                        .catalog_digest = catalog_digest,
                    },
                };
                const installed = try table_host.initialChild(a, hidden_group, private.table_name, incarnation, private.bootstrap, .{}, .{ .predecessor = prefix, .command = provision });
                try std.testing.expectEqual(@as(u64, 2), installed);
                try std.testing.expectError(error.GenerationAdmissionPending, table_host.initialChild(a, hidden_group, private.table_name, incarnation, private.bootstrap, .{}, .{ .predecessor = prefix, .command = provision }));
                const release: local.storage_db_relational_integrity_topology_contract.Command = .{
                    .action = .release_initial_child,
                    .fence = fence,
                    .initial_child_control = .{
                        .plan_id = proof.plan_id,
                        .plan_digest = proof.plan_digest,
                        .schema_version = private.bootstrap.schema_version,
                        .schema_digest = private.bootstrap.schema_digest,
                        .public_schema_json_digest = schema_json_digest,
                        .catalog_digest = catalog_digest,
                    },
                };
                const released = try table_host.initialChild(a, hidden_group, private.table_name, incarnation, private.bootstrap, .{}, .{ .predecessor = installed, .command = release });
                try std.testing.expectEqual(@as(u64, 3), released);
            } else {
                try std.testing.expectEqual(@as(u64, 3), prefix);
                var status = (try bound.owner.lookupInitialChildPrivate(a, hidden_group, private.table_name, private.bootstrap, .{
                    .relational_topology_json = "{\"mode\":\"initial_child_publication\"}",
                })) orelse return error.MissingHiddenOwner;
                defer status.deinit(a);
                const Record = local.storage_db_relational_initial_child_publication.Record;
                var publication = try std.json.parseFromSlice(Record, a, status.json, .{});
                defer publication.deinit();
                try std.testing.expectEqual(.released, publication.value.phase);
                try std.testing.expectEqual(@as(u64, 2), publication.value.provision_index);
                try std.testing.expectEqual(@as(u64, 3), publication.value.phase_index);
            }
            break :private_mount replica;
        };
        defer private_replica.deinit();
        if (pass == 0) {
            try std.testing.expectError(error.MissingReplicaLog, Replica.open(&table_host, &peer_routes, options));
            options.mode = .provision;
            var raft_layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, root, 79, cfg.node);
            defer raft_layout.deinit(a);
            var raft_options = options;
            raft_options.root = raft_layout.root_dir;
            raft_options.authority.assignment.genesis.group_id = 79;
            raft_options.authority.assignment.intent.record.group_id = 79;
            {
                var raft_state = try app.raft.storage.WalReplicaState.init(a, raft_layout, .{});
                defer raft_state.deinit();
                try std.testing.expectError(error.ReplicaAlreadyOpen, Replica.open(&table_host, &peer_routes, raft_options));
            }
            try std.testing.expectError(error.ReplicaDirectoryOccupied, Replica.open(&table_host, &peer_routes, raft_options));
        } else {
            var wrong = options;
            const missing_root = try std.fs.path.join(a, &.{ root, "missing-voter-78" });
            defer a.free(missing_root);
            wrong.root = missing_root;
            wrong.mode = .provision;
            try std.testing.expectError(error.MissingReplicaLog, Replica.open(&table_host, &peer_routes, wrong));
            wrong = options;
            wrong.authority.local_root.root_incarnation += 1;
            try std.testing.expectError(error.WrongReplicaRoot, Replica.open(&table_host, &peer_routes, wrong));
            wrong = options;
            wrong.binding.table_id += 1;
            wrong.authority.assignment.genesis.table_id += 1;
            try std.testing.expectError(error.ReplicaManifestMismatch, Replica.open(&table_host, &peer_routes, wrong));
            try std.testing.expectError(error.QuePaxaReplicaRoot, app.raft.storage.WalReplicaState.init(a, second_layout, .{}));
            try std.testing.expectError(error.QuePaxaReplicaRoot, app.raft.storage.PersistentReplicaState.init(a, second_layout));
            {
                const empty_root = try std.fs.path.join(a, &.{ root, "empty-projection" });
                defer a.free(empty_root);
                var empty = try host.DataApplyStore.init(a, .{ .root_dir = empty_root, .native_source_delegate = true, .context = bound.context.handle });
                defer empty.deinit();
                apply.topology_apply_store = &empty;
                defer apply.topology_apply_store = &projection;
                wrong = options;
                wrong.projection = &empty;
                try std.testing.expectError(error.ProjectionCheckpointMismatch, Replica.open(&table_host, &peer_routes, wrong));
            }
        }
        const second_replica = try Replica.open(&table_host, &peer_routes, options);
        defer second_replica.deinit();
        try std.testing.expectError(error.ReplicaAlreadyOpen, Replica.open(&table_host, &peer_routes, options));
        try std.testing.expectError(error.LsmRootWriterAlreadyOpen, app.raft.storage.WalReplicaState.init(a, second_layout, .{}));
        var recipient = app.public_api.ProvisionedTableWriteSource.initWithBackendRuntime(root, catalog, null);
        defer recipient.deinit();
        _ = recipient.withRaftBatcher(table_host.batcher());
        _ = bound.owner.withReadSafetyBarrier(table_host.readSafetyBarrier());
        var reads = app.public_api.ProvisionedTableReadSource.init(root, catalog, table_host.readSafetyBarrier());
        _ = reads.withLocalReadSource(bound.owner.readSource());
        const http = app.public_api.http_server;
        const service_key = "quepaxa-multishard-internal-test-key";
        var api = http.ApiHttpServer.init(a, .{ .routed_raft_batch_writer = table_host.forwardedWriter(), .internal_service_secret = service_key, .internal_service_issuer = "quepaxa-table-test" }, .{
            .ptr = &fixture,
            .routing = try catalog.routingSource(),
            .vtable = &.{ .status = Catalog.status, .system_catalog = Catalog.systemCatalog, .admin_snapshot = Catalog.admin, .free_admin_snapshot = Catalog.free },
        }, reads.source(), recipient.source());
        defer api.deinit();
        const execute = @import("api/http_test_runtime.zig").executeOnce;
        var private_read = try execute(a, &api, .{ .method = .GET, .uri = "/tables/private/documents/absent?consistency=read_index" });
        defer private_read.deinit(a);
        try std.testing.expectEqual(@as(u16, 404), private_read.status);
        if (pass == 0) {
            var inserted = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .body = "{\"inserts\":{\"abc\":{\"count\":8}},\"sync_level\":\"full_index\"}" });
            defer inserted.deinit(a);
            if (inserted.status != 201) std.debug.print("QuePaxa HTTP batch returned {d}: {s}\n", .{ inserted.status, inserted.body });
            try std.testing.expectEqual(@as(u16, 201), inserted.status);
        }
        {
            const increment = "{\"transforms\":[{\"key\":\"abc\",\"operations\":[{\"op\":\"$inc\",\"path\":\"count\",\"value\":1}]}],\"sync_level\":\"write\"}";
            const key = try std.fmt.allocPrint(a, "{d}:counter-715", .{cfg.group});
            defer a.free(key);
            const headers = &[_]app.raft.transport.RequestHeader{.{ .name = "Idempotency-Key", .value = key }};
            const before = log.committed;
            if (pass == 0) {
                const wrong_key = try std.fmt.allocPrint(a, "{d}:counter-715", .{second_cfg.group});
                defer a.free(wrong_key);
                var wrong_scope = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .headers = &.{.{ .name = "Idempotency-Key", .value = wrong_key }}, .body = increment });
                defer wrong_scope.deinit(a);
                try std.testing.expectEqual(@as(u16, 409), wrong_scope.status);
                try std.testing.expectEqual(before, log.committed);

                var first = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .headers = headers, .body = increment });
                defer first.deinit(a);
                try std.testing.expectEqual(@as(u16, 201), first.status);
            }
            const after = before + if (pass == 0) @as(u64, 1) else 0;
            var replay = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .headers = headers, .body = increment });
            defer replay.deinit(a);
            try std.testing.expectEqual(@as(u16, 201), replay.status);
            var conflict = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .headers = headers, .body = "{\"deletes\":[\"abc\"],\"sync_level\":\"write\"}" });
            defer conflict.deinit(a);
            try std.testing.expectEqual(@as(u16, 409), conflict.status);
            try std.testing.expectEqualStrings("Idempotency-Key was already used for a different batch", conflict.body);
            try std.testing.expectEqual(after, log.committed);
        }
        var fetched = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/abc?consistency=read_index" });
        defer fetched.deinit(a);
        try std.testing.expectEqual(@as(u16, 200), fetched.status);
        try std.testing.expectEqualStrings("{\"count\":9}", fetched.body);
        // Numeric route and owner IDs cannot authorize a write after the
        // authoritative metadata incarnation changes.
        var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, "docs", null)) orelse return error.TableNotFound;
        defer routing.deinit(a);
        const right_fence = routing.fenceForRoute(routing.resolveRouteForKey("zulu").?);
        try std.testing.expectEqual(second_cfg.group, right_fence.route.group_id);
        try std.testing.expectError(error.TopologyChanged, table_host.batcher().batchGroupRoutedWithCancellation(a, right_fence, "docs", .{ .deletes = &.{"abc"}, .source_producer = .ordinary }, .none));
        fixture.stale_catalog_incarnation.store(true, .release);
        try std.testing.expectError(error.TopologyChanged, mount.batcher().batchGroupRoutedWithCancellation(a, routing.fenceForRoute(routing.resolveRouteForKey("abc").?), "docs", .{ .deletes = &.{"abc"}, .source_producer = .ordinary }, .none));
        fixture.stale_catalog_incarnation.store(false, .release);
        try std.testing.expectError(error.UnknownGroup, mount.readSafetyBarrier().waitReadSafe(cfg.group + 1, "misrouted"));
        try std.testing.expectEqual(@as(u64, if (pass == 0) 3 else 4), try sink.appliedIndex(cfg.group));
        fixture.catalog_leader_lost.store(true, .release);
        // A raw NotLeader from this barrier would let a lease read serve the local row.
        try std.testing.expectError(error.CatalogRoutingUnavailable, bound.owner.readSource().lookupGroupLocal(a, cfg.group, binding.table, "abc", .{}, .leader_lease));
        fixture.catalog_leader_lost.store(false, .release);
        var record = (try bound.owner.readSource().lookupGroupLocal(a, cfg.group, binding.table, "abc", .{ .include_primary_digest = true }, .read_index)) orelse return error.MissingDocument;
        defer record.deinit(a);
        try std.testing.expectEqualStrings("{\"count\":9}", record.json);
        try std.testing.expect(record.version != 0);
        if (pass == 0) version = record.version else try std.testing.expectEqual(version.?, record.version);
        if (pass == 0) {
            // Park an admitted read inside the authoritative catalog check.
            // Removal must close admission without stalling the sibling shard.
            const io = std.testing.io;
            const barrier = table_host.readSafetyBarrier();
            fixture.pause_next_capture.store(true, .release);
            var reading = try io.concurrent(@TypeOf(barrier).waitReadSafe, .{ barrier, cfg.group, "during-unmount" });
            defer {
                fixture.release.set(io);
                reading.await(io) catch {};
            }
            try fixture.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } });
            const old = first_registration.?;
            var retiring = try io.concurrent(Registration.unmount, .{old});
            first_registration = null;
            defer {
                fixture.release.set(io);
                retiring.await(io) catch {};
            }
            const start = std.Io.Clock.now(.awake, io);
            while (barrier.waitReadSafe(cfg.group, "observe-drain")) |_| {
                if (start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 5000) return error.DrainNotStarted;
                try io.sleep(.fromMilliseconds(1), .awake);
            } else |err| try std.testing.expectEqual(error.ReadUnavailable, err);
            try std.testing.expectError(error.TableMountRetiring, old.unmount());
            try std.testing.expectError(error.TableAlreadyMounted, table_host.mount(&mount));
            var refused = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/abc?consistency=read_index" });
            defer refused.deinit(a);
            try std.testing.expectEqual(@as(u16, 503), refused.status);
            var refused_scan = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/documents", .content_type = "application/json", .body = "{}" });
            defer refused_scan.deinit(a);
            try std.testing.expectEqual(@as(u16, 503), refused_scan.status);
            try std.testing.expectError(error.PreDispatchDecisionAdmissionUnavailable, table_host.batcher().batchGroupRoutedWithCancellation(a, routing.fenceForRoute(routing.resolveRouteForKey("abc").?), "docs", .{ .deletes = &.{"abc"} }, .none));

            var listener = try @import("api/http_test_runtime.zig").Runtime.startOwned(a, &api);
            defer listener.deinit();
            const address = try listener.baseUri(a);
            defer a.free(address);
            var transport = app.raft.transport.StdHttpExecutor.init(a, .{});
            defer transport.deinit();
            var client = app.public_api.ApiHttpClient.init(a, transport.executor());
            _ = client.withInternalServiceAuth(service_key, "quepaxa-table-test");
            const encoded_right = try std.json.Stringify.valueAlloc(a, right_fence, .{});
            defer a.free(encoded_right);
            const left_fence = routing.fenceForRoute(routing.resolveRouteForKey("abc").?);
            const encoded_left = try std.json.Stringify.valueAlloc(a, left_fence, .{});
            defer a.free(encoded_left);
            const hop = app.public_api.internal_batch_forwarding.Context{ .remaining_ms = 3000, .forwards_remaining = 0, .campaign_allowed = false };
            const body = try @import("antfly_local_sources").api_internal_batch.encodeRoutedBatchRequest(a, .{ .writes = &.{.{ .key = "zulu", .value = "{\"count\":23}" }}, .source_producer = .ordinary, .sync_level = .write });
            defer a.free(body);
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, client.fetchGroupBatchWithForwarding(address, cfg.group, "docs", body, 3000, hop, null, encoded_left));
            try std.testing.expectError(error.UnknownGroup, client.fetchGroupBatchWithForwarding(address, second_cfg.group, "docs", body, 3000, null, null, null));
            var sibling = try client.fetchGroupBatchWithForwarding(address, second_cfg.group, "docs", body, 3000, hop, null, encoded_right);
            defer sibling.deinit(a);
            try std.testing.expectEqual(@as(u16, 201), sibling.status);
            try std.testing.expectEqual(@as(u64, 2), try second_replica.appliedIndex());
            try std.testing.expectEqual(@as(u64, 3), log.committed);
            // Hold a signed peer request inside this mount after its local
            // read completes. The group stays reserved throughout both drains.
            {
                peer.mutex.lockUncancelable(io);
                var inbound = io.concurrent(Probe.run, .{ &peer_routes, peer_request }) catch |err| {
                    peer.mutex.unlock(io);
                    return err;
                };
                var held = true;
                defer if (held) {
                    peer.mutex.unlock(io);
                    inbound.await(io) catch {};
                };
                try Probe.waitForAdmission(old.peer, false);
                fixture.release.set(io);
                try reading.await(io);
                try Probe.waitForAdmission(old.peer, true);
                try std.testing.expectError(error.TableMountRetiring, old.unmount());
                try std.testing.expectError(error.TableAlreadyMounted, table_host.mountReplica(&peer_routes, &mount));
                var draining = try peer_routes.executor().execute(a, peer_request);
                defer draining.deinit(a);
                try std.testing.expectEqual(@as(u16, 503), draining.status);
                try barrier.waitReadSafe(second_cfg.group, "during-peer-drain");
                peer.mutex.unlock(io);
                held = false;
                try inbound.await(io);
            }
            try retiring.await(io);
            // A recycled group number with a valid manifest for a different
            // table cannot take over delayed group-only reads.
            {
                var other_binding = binding;
                other_binding.table_id += 1;
                var other_cfg = cfg;
                other_cfg.application = try other_binding.applicationId();
                const other_path = try std.fmt.allocPrintSentinel(a, "{s}/replacement-wal", .{root}, 0);
                defer a.free(other_path);
                var other_wal = try Wal.open(other_path.ptr, .{ .backend = .lsm });
                defer other_wal.close();
                var other_log = try Log.create(a, &other_wal, other_cfg);
                defer other_log.deinit();
                var other_peer = Peer{ .alloc = a, .io = io, .log = &other_log, .transport = peer.transport, .config = peer.config };
                var other_mount = mounted.Mount(Peer, sm.QuePaxaCheckpointedApply){ .binding = other_binding, .peer = &other_peer, .sink = &sink, .apply = &apply };
                try std.testing.expectError(error.WrongTableApplication, table_host.mount(&other_mount));
            }
            {
                var offline = try peer_routes.executor().execute(a, peer_request);
                defer offline.deinit(a);
                try std.testing.expectEqual(@as(u16, 404), offline.status);
            }
            first_registration = try table_host.mountReplica(&peer_routes, &mount);
            try std.testing.expectError(error.TableNotMounted, old.unmount());
            var online = try peer_routes.executor().execute(a, peer_request);
            defer online.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), online.status);

            var pending = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .body = "{\"inserts\":{\"pending\":{\"count\":11}},\"sync_level\":\"propose\"}" });
            defer pending.deinit(a);
            try std.testing.expectEqual(@as(u16, 201), pending.status);
            try std.testing.expectEqual(@as(u64, 4), log.committed);
            try std.testing.expectEqual(@as(u64, 3), try sink.appliedIndex(cfg.group));
            mount.max_entries = 0;
            // Exhaust the local apply budget. Neither a stale row nor a
            // negative answer is admissible. Leave the new entry for reopen.
            for ([_][]const u8{ "abc", "pending", "absent" }) |key| {
                const uri = try std.fmt.allocPrint(a, "/tables/docs/documents/{s}?consistency=read_index", .{key});
                defer a.free(uri);
                var unavailable = try execute(a, &api, .{ .method = .GET, .uri = uri });
                defer unavailable.deinit(a);
                try std.testing.expectEqual(@as(u16, 503), unavailable.status);
            }
        } else {
            var recovered = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/pending?consistency=read_index" });
            defer recovered.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), recovered.status);
            try std.testing.expectEqualStrings("{\"count\":11}", recovered.body);
            var absent = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/absent?consistency=read_index" });
            defer absent.deinit(a);
            try std.testing.expectEqual(@as(u16, 404), absent.status);
            var both = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/documents", .content_type = "application/json", .body = "{\"fields\":[\"count\"]}" });
            defer both.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), both.status);
            var lines = std.mem.tokenizeScalar(u8, both.body, '\n');
            const Row = struct { _id: []const u8, count: u64 };
            for ([_]Row{ .{ ._id = "abc", .count = 9 }, .{ ._id = "pending", .count = 11 }, .{ ._id = "zulu", .count = 24 } }) |expected| {
                var row = try std.json.parseFromSlice(Row, a, lines.next() orelse return error.MissingDocument, .{});
                defer row.deinit();
                try std.testing.expectEqualDeep(expected, row.value);
            }
            try std.testing.expect(lines.next() == null);
        }
        var sibling_row = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/zulu?consistency=read_index" });
        defer sibling_row.deinit(a);
        try std.testing.expectEqual(@as(u16, 200), sibling_row.status);
        try std.testing.expectEqualStrings(if (pass == 0) "{\"count\":23}" else "{\"count\":24}", sibling_row.body);
        try std.testing.expectEqual(@as(u64, if (pass == 0) 2 else 4), try second_replica.appliedIndex());
        if (pass == 0) {
            try std.testing.expectError(error.ShardWorkChanged, second_replica.mount.acquireWork(.none));
            const token = try second_replica.mount.claimWork(0, .none);
            try std.testing.expectEqual(@as(u64, 3), token.generation);
            try std.testing.expectEqualDeep(token, try second_replica.mount.claimWork(0, .none));
            // Stop between the raw projection and native application. The
            // cold host must accept the one exact pending projection and
            // finish the still-unapplied write through its shared checkpoint.
            try table_host.batcher().batchGroupRoutedWithCancellation(a, right_fence, "docs", .{
                .writes = &.{.{ .key = "zulu", .value = "{\"count\":24}" }},
                .sync_level = .propose,
                .source_producer = .ordinary,
            }, .none);
            const decided = (try second_replica.log.next(a, 3)) orelse return error.MissingDecision;
            defer decided.content.deinit(a);
            const entry = @import("quepaxa/apply.zig").committedEntry(decided);
            const payload = try sm.encodeCommittedEntries(a, &.{entry});
            defer a.free(payload);
            try projection.applyBatch(second_cfg.group, entry.index, payload);
            try std.testing.expectEqual(@as(u64, 3), try second_replica.appliedIndex());
        } else {
            try second_replica.startFollowing();
            const suspended = try second_replica.mount.acquireWork(.none);
            try std.testing.expectEqual(@as(u64, 3), suspended.generation);
            const replacement = try second_replica.mount.claimWork(suspended.generation, .none);
            try std.testing.expect(replacement.generation > suspended.generation);
            const publish: app.db.types.BatchRequest = .{
                .writes = &.{.{ .key = "zulu", .value = "{\"count\":25}" }},
                .sync_level = .write,
                .source_producer = .ordinary,
            };
            try std.testing.expectError(error.ShardWorkChanged, second_replica.mount.batchOwned(a, right_fence, "docs", publish, .none, suspended));
            try std.testing.expectEqual(replacement.generation, try second_replica.appliedIndex());
            var unchanged = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/zulu?consistency=read_index" });
            defer unchanged.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), unchanged.status);
            try std.testing.expectEqualStrings("{\"count\":24}", unchanged.body);
            const Publisher = struct {
                fn run(replica: *Replica, alloc: std.mem.Allocator, route: app.metadata_api.CatalogRouteFence, batch: app.db.types.BatchRequest, token: mounted.WorkToken) !void {
                    try replica.mount.batchOwned(alloc, route, "docs", batch, .none, token);
                }
            };
            // Apply crosses the linked storage units. Exercise it from a
            // worker stack, as the hosted background publishers do.
            var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
            defer worker.deinit();
            const worker_io = worker.io();
            var publication = try worker_io.concurrent(Publisher.run, .{ second_replica, a, right_fence, publish, replacement });
            try publication.await(worker_io);
            var published = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/zulu?consistency=read_index" });
            defer published.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), published.status);
            try std.testing.expectEqualStrings("{\"count\":25}", published.body);

            // The routing-only fixture shards above use catalog partitions.
            // Provision a full-range owner whose physical checkpoint covers
            // the exact range advertised for this migration.
            try dir.dir.createDirPath(std.testing.io, "group-82");
            var return_layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, root, return_group, cfg.node);
            defer return_layout.deinit(a);
            var return_options = options;
            return_options.root = return_layout.root_dir;
            return_options.mode = .provision;
            return_options.binding = return_binding;
            return_options.authority.assignment.genesis.group_id = return_group;
            return_options.authority.assignment.genesis.table_id = return_binding.table_id;
            return_options.authority.assignment.intent.record.group_id = return_group;
            const returning_replica = try Replica.open(&table_host, &peer_routes, return_options);
            defer returning_replica.deinit();
            try returning_replica.startFollowing();
            var full = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, return_binding.table, null)) orelse return error.TableNotFound;
            defer full.deinit(a);
            const full_fence = full.fenceForRoute(full.resolveRouteForKey("zulu").?);
            const return_request: u128 = 420;
            var identified = try worker_io.concurrent(@TypeOf(table_host).batchIdentified, .{
                &table_host, a, full_fence, return_binding.table, publish, .none, return_request,
            });
            try identified.await(worker_io);

            // Export both native and projection state at the last command
            // before the terminal decision. Do not advance this signer while
            // it independently verifies the approved pre-seal image.
            returning_replica.follower.stop();
            const applied = try returning_replica.appliedIndex();
            const returns = @import("replication/return_export.zig");
            const migration: returns.Destination = .{
                .migration = 420,
                .group = return_group,
                .incarnation = "22222222222222222222222222222222".*,
                .voters = &.{cfg.node},
            };
            const limits: returns.Limits = .{ .entries = 64, .snapshot_bytes = 1024 * 1024 };
            var draft = try returning_replica.peer.draftRaftReturn(&returning_replica.checkpoint, migration, limits);
            defer draft.deinit();
            try std.testing.expect(@import("replication/native_snapshot_delegate.zig").isNative(draft.snapshot));
            try std.testing.expectEqual(applied + 1, draft.plan.cut);
            try std.testing.expect(@import("replication/handoff.zig").hasRequestDigests(draft.receipts));
            const Handoff = @import("replication/handoff.zig");
            const authorization: Handoff.Authorization = .{
                .verification_root = @splat(41),
                .plan_digest = try draft.plan.digest(),
            };
            const key = Handoff.voterKey(authorization.verification_root, return_group, cfg.node);
            try std.testing.expectError(error.ParentNotSealed, returning_replica.peer.attestRaftReturnImage(draft.plan, &returning_replica.checkpoint, draft.image(), draft.receipts, key));
            const entropy: std.Random.IoSource = .{ .io = std.testing.io };
            try std.testing.expectEqual(draft.plan.cut, try returning_replica.peer.sealForRaft(.{
                .cut = draft.plan.cut,
                .plan_digest = authorization.plan_digest,
            }, entropy.interface(), 32));
            try std.testing.expectEqual(applied, try returning_replica.appliedIndex());
            const seal = try returning_replica.peer.attestRaftReturnImage(draft.plan, &returning_replica.checkpoint, draft.image(), draft.receipts, key);
            try draft.plan.verifyImage(authorization, &.{seal}, draft.image(), draft.receipts);
            var crossed_manifest = draft.image();
            crossed_manifest.manifest = "different application provenance";
            try std.testing.expectError(error.ConflictingHandoff, draft.plan.verifyImage(authorization, &.{seal}, crossed_manifest, draft.receipts));
            const target_root = try std.fs.path.join(a, &.{ root, "returned-native" });
            defer a.free(target_root);
            const Receiver = struct {
                const raft_engine = @import("raft_engine");

                const Descriptor = struct {
                    store: *raft_engine.core.MemoryStorage,
                    peers: [1]u64,
                };

                fn describe(raw: *anyopaque, replica: app.raft.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
                    const descriptor: *Descriptor = @ptrCast(@alignCast(raw));
                    return .{
                        .group = .{
                            .group_id = replica.group_id,
                            .local_node_id = replica.local_node_id,
                            .raft_config = .{
                                .id = replica.local_node_id,
                                .group_id = replica.group_id,
                                .peers = &descriptor.peers,
                                .election_tick = 5,
                                .heartbeat_tick = 1,
                                .pre_vote = false,
                            },
                            .storage = descriptor.store.storage(),
                        },
                        .bootstrap = .persisted,
                    };
                }

                fn stage(target: []const u8, catalog_source: app.public_api.table_catalog.CatalogSource, node: u64, shard_binding: mounted.Binding, signed: *const returns.Draft, approval: Handoff.Authorization, seals: []const Handoff.Receipt, stage_attempt: usize, return_fence: app.metadata_api.CatalogRouteFence, replay_batch: app.db.types.BatchRequest) !void {
                    const io = std.testing.io;
                    var target_apply = try runtime.RaftTableApplyStateMachine.init(a, target, catalog_source, null);
                    var target_bound = linked_owner_fixture.Bound.init(&target_apply.write_source) catch |err| {
                        target_apply.deinit();
                        return err;
                    };
                    defer target_bound.deinitOwner();
                    defer target_apply.deinit();
                    try target_bound.owner.startApplyControl(io);
                    target_apply.kernel_owner_source = target_bound.owner;
                    const group = signed.plan.target_group;
                    const authorization_path = try std.fs.path.join(a, &.{ target, "return-authorizations.json" });
                    defer a.free(authorization_path);
                    if (stage_attempt < 3) {
                        var target_projection = try host.DataApplyStore.init(a, .{ .root_dir = target, .native_source_delegate = true, .context = target_bound.context.handle });
                        defer target_projection.deinit();
                        target_apply.topology_apply_store = &target_projection;
                        target_projection.native_snapshot_delegate = target_apply.nativeSnapshotDelegate();

                        const WalState = app.raft.storage.WalReplicaState;
                        var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, target, signed.plan.target_group, node);
                        defer layout.deinit(a);
                        if (stage_attempt == 0) {
                            const source_catalog: *Catalog = @ptrCast(@alignCast(catalog_source.ptr));
                            source_catalog.reject_publication.store(true, .release);
                            defer source_catalog.reject_publication.store(false, .release);
                            try std.testing.expectError(error.CatalogChanged, target_apply.stageNativeRaftReturn(node, shard_binding, signed.plan, approval, seals, signed.image(), signed.receipts));
                            try std.testing.expectError(error.RaftReplicaSealed, WalState.init(a, layout, .{}));
                            return;
                        }
                        try target_apply.stageNativeRaftReturn(node, shard_binding, signed.plan, approval, seals, signed.image(), signed.receipts);
                        const current = (try target_projection.latestBatch(signed.plan.target_group)) orelse return error.MissingHandoffOrigin;
                        try std.testing.expectEqual(signed.plan.cut, current.commit_index);
                        try target_projection.verifyRaftReturnReceipts(group, signed.plan.cut, approval.plan_digest, current.commit_index);
                        try std.testing.expectError(error.IncompleteHandoff, target_projection.verifyRaftReturnReceipts(group, signed.plan.cut, approval.plan_digest, current.commit_index + 1));
                        try std.testing.expectError(error.ConflictingHandoff, target_projection.verifyRaftReturnReceipts(group, signed.plan.cut, @splat(42), current.commit_index));
                        for (signed.receipts) |original| {
                            const digest = original.request_digest orelse continue;
                            const replayed = (try target_projection.raftReturnReceiptMatching(a, group, approval.plan_digest, original.request, .{ .logical = digest })) orelse return error.MissingHandoffOrigin;
                            defer replayed.deinit(a);
                            try std.testing.expectEqual(original.index, replayed.index);
                            try std.testing.expectEqualSlices(u8, original.outcome, replayed.outcome());
                            var different = digest;
                            different[0] ^= 1;
                            try std.testing.expectError(error.RequestConflict, target_projection.raftReturnReceiptMatching(a, group, approval.plan_digest, original.request, .{ .logical = different }));
                        }
                        var restored = (try target_bound.owner.readSource().lookupGroupLocal(a, signed.plan.target_group, shard_binding.table, "zulu", .{}, .read_index)) orelse return error.MissingDocument;
                        defer restored.deinit(a);
                        try std.testing.expectEqualStrings("{\"count\":25}", restored.json);

                        {
                            const builder = host.dataApplySnapshotBuilder(&target_projection);
                            const capture = (try builder.prepareSnapshot(signed.plan.target_group, signed.plan.cut)) orelse return error.IncompleteHandoff;
                            defer capture.deinit();
                            var materialized = try capture.materialize(a);
                            defer materialized.deinit(a);
                            try std.testing.expect(materialized == .artifact);
                            const bytes = try materialized.artifact.readAll(a);
                            defer a.free(bytes);
                            try @import("data/native_raft_return.zig").verifyProjection(a, signed.plan.target_group, signed.plan.cut, approval.plan_digest, bytes);
                        }

                        try std.testing.expectError(error.RaftReplicaSealed, WalState.init(a, layout, .{}));
                        const RawAdmission = struct {
                            pub fn verifyRaftReturn(_: @This(), _: u64, _: u64, _: [32]u8, _: u64) !void {
                                return error.WrongHandoffApplication;
                            }
                        };
                        try std.testing.expectError(error.ConflictingHandoff, WalState.initReturning(a, target, node, .{}, signed.plan, approval.plan_digest, RawAdmission{}));
                        const prepared = try @import("data/native_raft_return.zig").derive(a, signed.plan, approval.plan_digest, signed.image(), signed.receipts);
                        defer prepared.deinit(a);
                        const persisted = try @import("raft/storage/snapshot_payload_store.zig").readAlloc(a, io, layout.snapshot_dir, signed.plan.cut, prepared.term);
                        defer a.free(persisted);
                        try std.testing.expectEqualSlices(u8, prepared.image.bytes, persisted);

                        if (stage_attempt != 2) return;

                        const hex = std.fmt.bytesToHex(approval.plan_digest, .lower);
                        const json = try std.json.Stringify.valueAlloc(a, &.{.{ .plan = signed.plan, .authorized = &hex }}, .{});
                        defer a.free(json);
                        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = authorization_path, .data = json });
                    }
                    target_apply.topology_apply_store = null;

                    var dummy = raft_engine.core.MemoryStorage.init(a);
                    defer dummy.deinit();
                    var descriptor: Descriptor = .{ .store = &dummy, .peers = .{node} };
                    var managed = blk: {
                        var configured = try app.raft.return_admission.NativeAuthorizations.load(a, io, authorization_path);
                        defer configured.deinit();
                        break :blk try app.raft.ManagedHttpHostService.init(a, .{ .http = .{
                            .host = .{ .local_node_id = node, .replica_root_dir = target, .replica_state_backend = .wal },
                            .transport = .{ .snapshot = .{ .root_dir = target } },
                        } }, .{
                            .http = .{
                                .listener_disabled = true,
                                .host = .{
                                    .descriptor_factory = .{ .ptr = &descriptor, .vtable = &.{ .build_descriptor = describe } },
                                    .runtime_hooks = .{ .state_machine = target_apply.stateMachine() },
                                },
                            },
                            .data_apply_storage_context = target_bound.context.handle,
                            .native_snapshot_delegate = target_apply.nativeSnapshotDelegate(),
                            .native_raft_returns = configured.entries,
                        }, .{}, .{});
                    };
                    defer managed.deinit();
                    target_apply.topology_apply_store = managed.host.owned_data_store;
                    const raft_host = managed.host.http_host.host;
                    const target_record: app.raft.catalog.ReplicaRecord = .{ .group_id = group, .local_node_id = node, .replica_id = 1, .bootstrap_mode = .persisted };
                    if (stage_attempt == 2) {
                        const primary = try app.metadata.groupDbPathFromReplicaRoot(a, target, group);
                        defer a.free(primary);
                        const hidden = try std.fmt.allocPrint(a, "{s}.displaced", .{primary});
                        defer a.free(hidden);
                        const cwd = std.Io.Dir.cwd();
                        try cwd.rename(primary, cwd, hidden, io);
                        defer cwd.rename(hidden, cwd, primary, io) catch unreachable;
                        try std.testing.expectError(error.MissingHandoffOrigin, raft_host.ensureReplica(target_record));
                        try std.testing.expect(!raft_host.hasReplica(group));
                    }
                    _ = try raft_host.ensureReplica(target_record);
                    try raft_host.campaignGroup(group);
                    _ = try raft_host.runRound(1, 16);
                    const reader = raft_host.runtime_host.group(group) orelse return error.UnknownGroup;
                    const before = try reader.cfg.storage.lastIndex();
                    var server: runtime.DataServer = .{
                        .alloc = a,
                        .data_raft = &managed,
                        .provisioned_storage = app.public_api.ProvisionedGroupStorage.init(a),
                        .read_source = app.public_api.ProvisionedTableReadSource.init(target, catalog_source, app.raft.read_gate.unavailableReadSafetyBarrier()),
                        .write_source = app.public_api.ProvisionedTableWriteSource.init(target, catalog_source),
                        .status_source = undefined,
                        .api_server_cfg = .{},
                        .query_async_limit = .nothing,
                        .listener_cfg = undefined,
                    };
                    defer {
                        server.data_raft = null;
                        server.deinit();
                    }
                    try server.commitNativeReturnBatch(a, return_fence, shard_binding.table, replay_batch, .none, return_request);
                    var changed = replay_batch;
                    changed.writes = &.{.{ .key = "zulu", .value = "{\"count\":99}" }};
                    try std.testing.expectError(error.RequestConflict, server.commitNativeReturnBatch(a, return_fence, shard_binding.table, changed, .none, return_request));
                    try std.testing.expectError(error.IdentifiedBatchUnsupported, server.commitNativeReturnBatch(a, return_fence, shard_binding.table, replay_batch, .none, return_request + 1));
                    try std.testing.expectEqual(before, try reader.cfg.storage.lastIndex());
                    if (stage_attempt == 3) {
                        var reopened_row = (try target_bound.owner.readSource().lookupGroupLocal(a, group, shard_binding.table, "zulu", .{}, .read_index)) orelse return error.MissingDocument;
                        defer reopened_row.deinit(a);
                        try std.testing.expectEqualStrings("{\"count\":26}", reopened_row.json);
                        return;
                    }

                    const fresh: app.db.types.BatchRequest = .{
                        .writes = &.{.{ .key = "zulu", .value = "{\"count\":26}" }},
                        .sync_level = .write,
                        .source_producer = .ordinary,
                    };
                    const wall_ns: u64 = @intCast(@max(1, std.Io.Clock.real.now(io).nanoseconds));
                    var descriptor_owner = try target_bound.owner.loadDescriptorWithDeadline(a, group, shard_binding.table, target_apply.write_source.catalog.budget(null).nowNs() +| 5 * std.time.ns_per_s);
                    defer descriptor_owner.deinit(a);
                    const request = try runtime.DataServer.raftBatchRequestForActiveProtocol(fresh, mounted.row_protocol, wall_ns);
                    const fresh_entry = try runtime.DataServer.encodeAdmittedTableBatch(a, shard_binding.table, request, mounted.row_protocol, wall_ns, descriptor_owner.view());
                    defer a.free(fresh_entry);

                    const before_append = reader.raw_node.raft.log.lastIndex();
                    var forwarded_entries = [_]raft_engine.core.Entry{.{ .data = fresh_entry }};
                    try std.testing.expectError(error.ReturnRequestIdentityRequired, reader.raw_node.step(.{
                        .msg_type = .propose,
                        .from = node + 1,
                        .to = node,
                        .entries = &forwarded_entries,
                    }));
                    const old_identity = try @import("replication/request_identity.zig").addToBatch(a, @splat(61), fresh_entry);
                    defer a.free(old_identity);
                    try std.testing.expectError(error.ReturnRequestIdentityRequired, raft_host.proposeAccepted(group, old_identity));
                    try std.testing.expectError(error.IdentifiedBatchUnsupported, raft_host.proposeIdentified(group, .{ .request_id = return_request + 1, .bytes = fresh_entry }));
                    try std.testing.expectEqual(before_append, reader.raw_node.raft.log.lastIndex());

                    const accepted = try raft_host.proposeAccepted(group, fresh_entry);
                    try std.testing.expectEqual(before_append + 1, accepted.accepted_index);
                    const durable = managed.host.owned_wal_replica_provider.?.states.get(group) orelse return error.UnknownGroup;
                    const apply_started = std.Io.Clock.now(.awake, io);
                    while (durable.completedAppliedIndex() < accepted.accepted_index) {
                        _ = try raft_host.runRound(1, 16);
                        if (apply_started.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 5000)
                            return error.ReturnedWriteApplyTimeout;
                        try io.sleep(.fromMilliseconds(1), .awake);
                    }
                    try std.testing.expectEqual(accepted.accepted_index, (try managed.host.owned_data_store.?.latestBatch(group)).?.commit_index);
                    var updated_row = (try target_bound.owner.readSource().lookupGroupLocal(a, group, shard_binding.table, "zulu", .{}, .read_index)) orelse return error.MissingDocument;
                    defer updated_row.deinit(a);
                    try std.testing.expectEqualStrings("{\"count\":26}", updated_row.json);
                    try server.commitNativeReturnBatch(a, return_fence, shard_binding.table, replay_batch, .none, return_request);
                    try std.testing.expectEqual(accepted.accepted_index, try reader.cfg.storage.lastIndex());
                }
            };
            // Recreate every destination application and storage handle
            // before retrying the same stage and after the first new write.
            for (0..4) |stage_attempt| {
                var receiving = try worker_io.concurrent(Receiver.stage, .{ target_root, catalog, cfg.node, return_binding, &draft, authorization, &.{seal}, stage_attempt, full_fence, publish });
                try receiving.await(worker_io);
            }
            try std.testing.expectError(error.ConfigurationSealed, returning_replica.peer.submit(999, "put:stale=yes", entropy.interface(), 32));

            // Apply a source-only document retirement after the migration
            // checks. This sibling will no longer accept ordinary writes.
            const sources = @import("antfly_local_sources");
            const topology = sources.storage_db_relational_integrity_topology_contract;
            const FkRead = app.public_api.ProvisionedKernelOwnerSource.NativeFkRead;
            var identity_row = (try bound.owner.readSource().lookupGroupLocal(a, second_cfg.group, "docs", "", FkRead.identity.options(.{}), .read_index)) orelse return error.MissingDocument;
            defer identity_row.deinit(a);
            var identity = try std.json.parseFromSlice(topology.Identity, a, identity_row.json, .{});
            defer identity.deinit();
            var schema_digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(tables[0].schema_json, &schema_digest, .{});
            const physical_fence: topology.Fence = .{
                .transition_id = 17,
                .attempt = 1,
                .admission_epoch = identity.value.next_epoch,
                .role = .document_retirement_source,
                .owner_group_id = second_cfg.group,
                .peer_group_id = second_cfg.group,
                .namespace = identity.value.namespace,
                .catalog_digest = identity.value.catalog_digest,
            };
            const retirement: app.db.types.BatchRequest = .{ .relational_topology = .{
                .action = .begin,
                .sql_drop_control = true,
                .document_schema_digest = schema_digest,
                .fence = physical_fence,
            } };
            var retiring = try worker_io.concurrent(Publisher.run, .{ second_replica, a, right_fence, retirement, replacement });
            try retiring.await(worker_io);
            try std.testing.expectEqual(mounted.decoder_version, try projection.raftBatchProtocolVersionForRequest(second_cfg.group));
            var receipt_row = (try bound.owner.readSource().lookupGroupLocal(a, second_cfg.group, "docs", "", FkRead.publication.options(.{}), .read_index)) orelse return error.MissingDocument;
            defer receipt_row.deinit(a);
            var status = try std.json.parseFromSlice(sources.storage_db_relational_integrity_generation_admission.OwnerStatus, a, receipt_row.json, .{});
            defer status.deinit();
            try std.testing.expect(physical_fence.eql(status.value.fence.?));
            try std.testing.expect(status.value.source_fence_receipt != null);
        }
    }
}

test "QuePaxa shard work transfers between voters" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.run, .{ io, dir.dir, root });
    try scenario.await(io);
}

const QuePaxaWorkHandoff = struct {
    const app = @import("data/runtime_root.zig");
    const mounted = @import("data/quepaxa_table.zig");
    const replicas = @import("data/quepaxa_replica.zig");
    const Host = @import("data/quepaxa_shards.zig").Host;
    const Replica = Host.Replica;
    const backend = @import("antfly_local_sources").storage_background_runtime;
    const transport = app.raft.transport;
    const CatalogSource = app.public_api.table_catalog.CatalogSource;
    const Bound = @import("api/linked_owner_test_fixture.zig").Bound;
    const ApplyStore = @import("raft/managed_host.zig").DataApplyStore;
    const Member = @import("metadata/initial_placement.zig").Genesis.Member;
    const a = std.testing.allocator;
    const binding = mounted.Binding{ .table = "docs", .table_id = 7, .metadata_group = 9, .metadata_incarnation = "11111111111111111111111111111111".* };
    const group = 77;
    const return_request: u128 = 7701;
    const target_voters = [_]u64{ 4, 5, 6 };
    const Handoff = @import("replication/handoff.zig");
    const ReturnDraft = @import("replication/return_export.zig").Draft;
    const raft_engine = @import("raft_engine");
    const members = [_]Member{
        .{ .node_id = 1, .store_id = 11, .root_incarnation = 101, .root_public_key = @splat(51) },
        .{ .node_id = 2, .store_id = 12, .root_incarnation = 102, .root_public_key = @splat(52) },
        .{ .node_id = 3, .store_id = 13, .root_incarnation = 103, .root_public_key = @splat(53) },
    };

    const Network = struct {
        router: replicas.Router,
        isolated: std.atomic.Value(u64) = .init(0),

        const Port = struct {
            network: *Network,
            node: u64,

            fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const route = try @import("quepaxa").wire.routeHint(req.body);
                const isolated = self.network.isolated.load(.acquire);
                if (self.node == isolated or route.node == isolated) return error.ConnectionRefused;
                return self.network.router.executor().execute(alloc, req);
            }

            fn concurrent(_: *const anyopaque) bool {
                return true;
            }

            fn executor(self: *@This()) transport.RequestExecutor {
                return .{ .ptr = self, .vtable = &.{ .execute = execute, .supports_concurrent_requests = concurrent } };
            }
        };
    };

    const Catalog = struct {
        snapshot: app.metadata_api.AdminSnapshot,
        const Routing = app.public_api.table_catalog.TestAdminRoutingAdapter(admin, free);

        fn admin(ptr: *anyopaque) !app.metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.snapshot;
        }

        fn adminWithBudget(ptr: *anyopaque, budget: app.public_api.table_catalog.RoutingBudget) !app.metadata_api.AdminSnapshot {
            try budget.checkpoint();
            return admin(ptr);
        }

        fn free(_: *anyopaque, _: *app.metadata_api.AdminSnapshot) void {}

        fn point(ptr: *anyopaque, _: []const u8, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            return Routing.routingSnapshot(ptr, deadline);
        }

        fn validatePublication(ptr: *anyopaque, contract: app.metadata_api.CatalogPublicationContract) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return contract.matches(&self.snapshot);
        }

        fn source(self: *@This()) CatalogSource {
            return .{ .ptr = self, .vtable = &.{
                .admin_snapshot = admin,
                .admin_snapshot_with_budget = adminWithBudget,
                .free_admin_snapshot = free,
                .routing_snapshot = Routing.routingSnapshot,
                .linearizable_routing_snapshot = Routing.routingSnapshot,
                .table_routing_snapshot = point,
                .linearizable_table_routing_snapshot = point,
                .free_routing_snapshot = Routing.freeRoutingSnapshot,
                .validate_publication = validatePublication,
            } };
        }
    };

    const Voter = struct {
        root: []const u8,
        layout: app.raft.storage.ReplicaPathLayout,
        apply: runtime.RaftTableApplyStateMachine,
        bound: Bound,
        projection: ApplyStore,
        host: *Host,
        table_host: *mounted.TableHost,
        port: Network.Port,
        replica: *Replica,

        fn init(self: *@This(), io: std.Io, dir: std.Io.Dir, parent: []const u8, network: *Network, catalog: CatalogSource, index: usize) !void {
            const member = members[index];
            const relative = try std.fmt.allocPrint(a, "voter-{d}/group-{d}", .{ member.node_id, group });
            defer a.free(relative);
            try dir.createDirPath(io, relative);
            self.root = try std.fs.path.join(a, &.{ parent, std.fs.path.dirname(relative).? });
            errdefer a.free(self.root);
            self.layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, self.root, group, member.node_id);
            errdefer self.layout.deinit(a);
            self.apply = try runtime.RaftTableApplyStateMachine.init(a, self.root, catalog, null);
            errdefer self.apply.deinit();
            self.bound = try Bound.init(&self.apply.write_source);
            errdefer self.bound.deinitOwner();
            try self.bound.owner.startApplyControl(io);
            self.projection = try ApplyStore.init(a, .{ .root_dir = self.root, .native_source_delegate = true, .context = self.bound.context.handle });
            errdefer self.projection.deinit();
            self.apply.kernel_owner_source = self.bound.owner;
            self.apply.topology_apply_store = &self.projection;
            self.projection.native_snapshot_delegate = self.apply.nativeSnapshotDelegate();
            self.host = try Host.init(a, io, @splat(71));
            errdefer self.host.deinit();
            self.table_host = try self.host.bind(member.node_id, .{
                .metadata_group_id = binding.metadata_group,
                .metadata_incarnation = binding.metadata_incarnation,
            });
            try self.host.remember(group);
            self.port = .{ .network = network, .node = member.node_id };
            const options: Replica.Options = .{
                .root = self.layout.root_dir,
                .mode = .provision,
                .admission_root = self.root,
                .authority = .{
                    .catalog = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation },
                    .assignment = .{
                        .genesis = .{ .table_id = binding.table_id, .group_id = group, .members = &members },
                        .intent = .{
                            .record = .{ .group_id = group, .replica_id = index + 1, .local_node_id = member.node_id, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 1 },
                            .store_id = member.store_id,
                            .peer_node_ids = &.{ 1, 2, 3 },
                        },
                    },
                    .local_root = member,
                },
                .binding = binding,
                .executor = self.port.executor(),
                .peer = .{ .key = @splat(71), .endpoints = @splat(transport.Routes.quepaxa_peer), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 },
                .apply = &self.apply,
                .projection = &self.projection,
            };
            self.replica = try Replica.open(self.table_host, &network.router, options);
            self.host.publish(group, self.replica);
            _ = self.bound.owner.withReadSafetyBarrier(self.table_host.readSafetyBarrier());
        }

        fn deinit(self: *@This()) void {
            self.host.deinit();
            self.projection.deinit();
            self.apply.deinit();
            self.bound.deinitOwner();
            self.layout.deinit(a);
            a.free(self.root);
        }

        fn expectRow(self: *@This(), io: std.Io, expected: []const u8) !void {
            const start = std.Io.Clock.now(.awake, io);
            while (true) {
                const result = self.bound.owner.readSource().lookupGroupLocal(a, group, binding.table, "doc", .{}, .read_index) catch |err| switch (err) {
                    error.StorageReadTemporarilyUnavailable => {
                        if (start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() >= 5000) return err;
                        try io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                var row = result orelse return error.MissingDocument;
                defer row.deinit(a);
                return std.testing.expectEqualStrings(expected, row.json);
            }
        }
    };

    const Dispatcher = struct {
        runtime_value: backend.BackendRuntime,
        original_lane: backend.DurableJobLane,
        server: runtime.DataServer,
        pending: ?backend.Job = null,

        fn init(self: *Dispatcher, io: std.Io, voter: *Voter, catalog: CatalogSource) !void {
            self.* = undefined;
            self.pending = null;
            self.runtime_value = try backend.BackendRuntime.init(a, .{ .backend = .manual, .borrowed_io = .{ .general = io } });
            self.original_lane = self.runtime_value.durable_jobs;
            self.runtime_value.durable_jobs = .{ .ptr = self, .vtable = &.{ .submit = enqueue, .drain_owner = drain, .close_owner = drain, .poll = poll } };
            self.server = .{
                .alloc = a,
                .backend_runtime = &self.runtime_value,
                .quepaxa_shards = voter.host,
                .provisioned_storage = app.public_api.ProvisionedGroupStorage.init(a),
                .read_source = app.public_api.ProvisionedTableReadSource.init(voter.root, catalog, voter.table_host.readSafetyBarrier()),
                .write_source = app.public_api.ProvisionedTableWriteSource.init(voter.root, catalog),
                .status_source = undefined,
                .api_server_cfg = .{},
                .query_async_limit = .nothing,
                .listener_cfg = undefined,
            };
        }

        fn deinit(self: *Dispatcher) void {
            self.server.quepaxa_shards = null;
            self.server.deinit();
            self.runtime_value.durable_jobs = self.original_lane;
            self.runtime_value.deinit();
        }

        fn enqueue(ptr: *anyopaque, job: backend.Job) !void {
            const self: *Dispatcher = @ptrCast(@alignCast(ptr));
            if (self.pending != null) return error.ConcurrencyUnavailable;
            self.pending = job;
        }

        fn drain(ptr: *anyopaque, _: u64) void {
            const self: *Dispatcher = @ptrCast(@alignCast(ptr));
            if (self.pending) |job| job.deinit(job.ptr);
            self.pending = null;
        }

        fn poll(_: *anyopaque, _: usize) !usize {
            return 0;
        }

        fn run(self: *Dispatcher) !void {
            const job = self.pending orelse return error.MissingPublicationJob;
            self.pending = null;
            defer job.deinit(job.ptr);
            try job.run(job.ptr);
        }
    };

    fn batch(value: []const u8, write: *[1]app.db.types.BatchWrite) app.db.types.BatchRequest {
        write[0] = .{ .key = "doc", .value = value };
        return .{ .writes = write, .sync_level = .write, .source_producer = .ordinary };
    }

    fn run(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{.{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "", .end_key = null }};
        var catalog_fixture = Catalog{ .snapshot = .{
            .status = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .metadata_epoch = 17, .metrics = .{} },
            .tables = &tables,
            .ranges = &ranges,
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        } };
        const catalog = catalog_fixture.source();
        var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
        defer routing.deinit(a);
        const fence = routing.fenceForRoute(routing.resolveRouteForKey("doc").?);

        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.init(io, dir, root, &network, catalog, index);
            opened += 1;
        }
        const original = voters[0].table_host;
        const successor = voters[1].table_host;
        var original_dispatch: Dispatcher = undefined;
        try original_dispatch.init(io, &voters[0], catalog);
        defer original_dispatch.deinit();
        var successor_dispatch: Dispatcher = undefined;
        try successor_dispatch.init(io, &voters[1], catalog);
        defer successor_dispatch.deinit();
        const local = @import("antfly_local_sources");
        const catalog_value: local.storage_db_artifact_inventory.Catalogs = .{};
        const identity = fence.route.identity_namespace;
        const namespace = local.storage_db_online_source_contract.namespaceBytes(.{
            .table_id = identity.table_id,
            .shard_id = identity.shard_id,
            .range_id = identity.range_id,
        });
        const admit: app.db.types.BatchRequest = .{
            .artifact_catalog = .{
                .namespace = namespace,
                .binding = .{ .epoch = 1, .digest = catalog_value.digest(), .semantic_digest = try catalog_value.semanticDigest(a), .effect_protocol = 15 },
                .catalogs = catalog_value,
            },
            .sync_level = .write,
        };
        const proposal = try local.storage_db_artifact_catalog_proposal.encode(a, admit.artifact_catalog.?);
        defer a.free(proposal);
        // Admission makes the first assignment and holds it in the queued job.
        try original_dispatch.server.artifactPublicationPort().enqueue(group, namespace, proposal);
        var write: [1]app.db.types.BatchWrite = undefined;
        const suspended = try original.acquireWork(group, .none);
        const original_port = original_dispatch.server.artifactPublicationPort();
        const producer_before = (try original_port.acquire_work_fn.?(original_port.ptr, group)).?;
        try std.testing.expectEqual(suspended.encode(), producer_before);
        try original.batchOwned(a, fence, binding.table, batch("{\"count\":1}", &write), .none, suspended);

        const successor_port = successor_dispatch.server.artifactPublicationPort();
        const acquire_successor = successor_port.acquire_work_fn.?;
        try std.testing.expectError(error.NotLeader, acquire_successor(successor_port.ptr, group));
        network.isolated.store(members[0].node_id, .release);
        try std.testing.expectError(error.NotLeader, original_port.acquire_work_fn.?(original_port.ptr, group));
        try std.testing.expectError(error.NotLeader, acquire_successor(successor_port.ptr, group));

        const started = std.Io.Clock.now(.awake, io);
        const replacement = while (true) {
            const token = acquire_successor(successor_port.ptr, group) catch |err| switch (err) {
                error.NotLeader => {
                    if (started.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 8000) return error.WorkTakeoverTimedOut;
                    try io.sleep(.fromMilliseconds(100), .awake);
                    continue;
                },
                else => return err,
            };
            break mounted.WorkToken.decode(token orelse return error.MissingWorkAssignment);
        };
        try std.testing.expectEqual(members[1].node_id, replacement.node);
        try std.testing.expect(replacement.generation > suspended.generation);
        var forged = replacement;
        forged.decision ^= 1;
        try std.testing.expectError(error.ShardWorkChanged, successor.batchOwned(a, fence, binding.table, batch("{\"count\":99}", &write), .none, forged));
        const read = successor.readSafetyBarrier();
        const retained = try read.vtable.capture_frozen.?(read.ptr, group);
        try read.vtable.validate_frozen.?(read.ptr, group, retained, null, .none);
        try successor.batchOwned(a, fence, binding.table, batch("{\"count\":2}", &write), .none, replacement);
        try voters[2].expectRow(io, "{\"count\":2}");

        const captured = try read.vtable.capture_frozen.?(read.ptr, group);
        try std.testing.expectEqual(try voters[1].replica.appliedIndex(), captured.applied_index);
        try std.testing.expect(captured.applied_index > retained.applied_index);
        try read.validateRetainedProof(group, retained, null, .none);
        var wrong_mount = retained;
        wrong_mount.quepaxa.?.mount_generation += 1;
        try std.testing.expectError(error.SqlRelationOwnerChanged, read.validateRetainedProof(group, wrong_mount, null, .none));
        var wrong_prefix = retained;
        wrong_prefix.quepaxa.?.prefix[0] ^= 1;
        try std.testing.expectError(error.SqlRelationOwnerChanged, read.validateRetainedProof(group, wrong_prefix, null, .none));
        try read.vtable.validate_frozen.?(read.ptr, group, captured, null, .none);
        network.isolated.store(members[1].node_id, .release);
        try std.testing.expectError(error.ReadUnavailable, read.vtable.validate_frozen.?(read.ptr, group, captured, null, .none));
        try std.testing.expectError(error.ReadUnavailable, read.validateRetainedProof(group, retained, null, .none));

        network.isolated.store(0, .release);
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, batch("{\"count\":99}", &write), .none, suspended));
        try std.testing.expectEqualDeep(replacement, try successor.acquireWork(group, .none));

        const retirement: app.db.types.BatchRequest = .{ .relational_topology = .{
            .action = .begin,
            .sql_drop_control = true,
            .document_schema_digest = @splat(7),
            .fence = .{
                .transition_id = 77,
                .attempt = 1,
                .role = .document_retirement_source,
                .owner_group_id = group,
                .peer_group_id = group,
                .namespace = .{
                    .table_id = binding.table_id,
                    .shard_id = fence.route.identity_namespace.shard_id,
                    .range_id = fence.route.range_id,
                },
                .catalog_digest = @splat(8),
            },
        } };
        const before_retirement = try voters[1].replica.appliedIndex();
        try std.testing.expectError(error.ShardWorkChanged, successor.retireSqlDrop(a, fence, binding.table, retirement, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, retirement, .none, suspended));
        try std.testing.expectEqual(before_retirement, try voters[1].replica.appliedIndex());

        const before_artifact = try voters[1].replica.appliedIndex();
        try std.testing.expectError(error.UnsupportedTableCommand, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, admit, .none));
        var receipt: app.db.types.OrderedApplyReceipt = .{ .term = 99, .index = 99 };
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwnedObserved(a, fence, binding.table, admit, .none, suspended, &receipt));
        try std.testing.expectEqual(@as(u64, 0), receipt.index);
        var crossed = admit;
        crossed.artifact_catalog.?.namespace[0] ^= 1;
        try std.testing.expectError(error.IdentityNamespaceMismatch, successor.batchOwned(a, fence, binding.table, crossed, .none, replacement));
        try std.testing.expectError(error.ShardWorkChanged, original_dispatch.run());
        try std.testing.expectEqual(before_artifact, try voters[0].replica.appliedIndex());
        try std.testing.expectEqual(before_artifact, try voters[1].replica.appliedIndex());

        try successor_dispatch.server.artifactPublicationPort().enqueue(group, namespace, proposal);
        try successor_dispatch.run();
        try std.testing.expectEqual(before_artifact + 2, try voters[1].replica.appliedIndex());
        try std.testing.expectError(error.ReadUnavailable, read.vtable.validate_frozen.?(read.ptr, group, captured, null, .none));
        var activate: local.storage_db_artifact_publication.Command = .{
            .mode = .activate,
            .namespace = namespace,
            .authority_epoch = admit.artifact_catalog.?.binding.epoch,
            .catalog_digest = admit.artifact_catalog.?.binding.digest,
            .producer_name = "",
            .producer_generation = 0,
            .sources = &.{},
            .mutations = &.{},
            .publication_digest = @splat(0),
        };
        activate.publication_digest = activate.digest();
        const codec = local.storage_db_artifact_publication_transport_codec;
        const activated = try codec.encodeAlloc(a, activate);
        defer a.free(activated);
        var tracked: @import("storage/artifact_publication_dispatch.zig").Receipt = .{};
        defer tracked.release();
        try successor_port.enqueue_tracked_fn.?(successor_port.ptr, group, namespace, activated, &tracked);
        try successor_dispatch.run();
        const observed = tracked.observe() orelse return error.MissingPublicationReceipt;
        try std.testing.expectEqual(.ordered, observed.state);
        try std.testing.expectEqual(before_artifact + 3, observed.index);
        try std.testing.expectEqual(replacement.configuration, observed.term);

        // The producer proof scan is empty for this catalog. Stage its
        // validation page using the same codec as a large worker result.
        const upload = local.storage_db_artifact_publication_transport;
        var validation = activate;
        validation.mode = .validate_inputs;
        validation.validation = .{ .mutation_epoch = 0, .expected_cursor = "", .next_cursor = "", .at_end = true, .repair_documents = &.{} };
        validation.publication_digest = validation.digest();
        const payload = try codec.encodeAlloc(a, validation);
        defer a.free(payload);
        var rejected: @import("storage/artifact_publication_dispatch.zig").Receipt = .{};
        defer rejected.release();
        try original_port.enqueue_owned_fn.?(original_port.ptr, group, namespace, payload, producer_before, &rejected);
        try std.testing.expectError(error.ShardWorkChanged, original_dispatch.run());
        try std.testing.expect(rejected.abandoned());

        const producer_after = (try successor_port.acquire_work_fn.?(successor_port.ptr, group)).?;
        try std.testing.expectEqual(replacement.encode(), producer_after);
        var accepted: @import("storage/artifact_publication_dispatch.zig").Receipt = .{};
        defer accepted.release();
        try successor_port.enqueue_owned_fn.?(successor_port.ptr, group, namespace, payload, producer_after, &accepted);
        try successor_dispatch.run();
        const scoped = accepted.observe() orelse return error.MissingPublicationReceipt;
        try std.testing.expectEqual(.ordered, scoped.state);
        try std.testing.expectEqual(before_artifact + 4, scoped.index);
        const begin: upload.Request = .{
            .action = .begin,
            .namespace = namespace,
            .publication_digest = validation.publication_digest,
            .command_digest = validation.publication_digest,
            .encoded_len = @intCast(payload.len),
            .chunk_hashes = &.{upload.chunkDigest(0, payload)},
            .control = true,
        };
        try successor.batchOwned(a, fence, binding.table, .{ .artifact_publication_transport = begin, .sync_level = .write }, .none, replacement);
        const encoder = std.base64.standard.Encoder;
        const buffer = try a.alloc(u8, encoder.calcSize(payload.len));
        defer a.free(buffer);
        const chunk: upload.Request = .{
            .action = .chunk,
            .namespace = namespace,
            .publication_digest = validation.publication_digest,
            .manifest_root = begin.proposedManifest().root(),
            .chunk_base64 = encoder.encode(buffer, payload),
        };
        try successor.batchOwned(a, fence, binding.table, .{ .artifact_publication_transport = chunk, .sync_level = .write }, .none, replacement);
        const finalize: app.db.types.BatchRequest = .{ .artifact_publication_transport = .{
            .action = .finalize,
            .namespace = namespace,
            .publication_digest = validation.publication_digest,
            .manifest_root = chunk.manifest_root,
        }, .sync_level = .write };
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, finalize, .none, suspended));
        try successor.batchOwned(a, fence, binding.table, finalize, .none, replacement);
        try std.testing.expectEqual(before_artifact + 7, try voters[1].replica.appliedIndex());
        const identified = batch("{\"count\":2}", &write);
        try successor.batchIdentified(a, fence, binding.table, identified, .none, return_request);
        const command = try raft_batch.encodeIdentifiedRows(a, binding.table, identified);
        defer a.free(command);
        const applied = try voters[1].replica.appliedIndex();
        for (&voters) |*voter| {
            try voter.expectRow(io, "{\"count\":2}");
            try std.testing.expectEqual(applied, try voter.replica.appliedIndex());
        }

        for (&voters) |*voter| voter.replica.follower.stop();
        try verifyReturnQuorum(io, root, catalog, &voters, command);
    }

    fn verifyReturnQuorum(io: std.Io, root: []const u8, catalog: CatalogSource, voters: *[3]Voter, command: []const u8) !void {
        const source = voters[1].replica;
        var draft = try source.peer.draftRaftReturn(&source.checkpoint, .{
            .migration = 77,
            .group = group,
            .incarnation = "22222222222222222222222222222222".*,
            .voters = &target_voters,
            .image_source = members[1].node_id,
            .identified_rows = true,
        }, .{ .entries = 64, .snapshot_bytes = 4 << 20 });
        defer draft.deinit();
        try std.testing.expect(@import("replication/native_snapshot_delegate.zig").isNative(draft.snapshot));
        const auth: Handoff.Authorization = .{ .plan_digest = try draft.plan.digest(), .verification_root = @splat(41) };
        const entropy: std.Random.IoSource = .{ .io = io };
        try std.testing.expectEqual(draft.plan.cut, try source.peer.sealForRaft(.{
            .cut = draft.plan.cut,
            .plan_digest = auth.plan_digest,
        }, entropy.interface(), 32));

        const source_key = Handoff.voterKey(auth.verification_root, group, members[1].node_id);
        try std.testing.expectError(error.InvalidHandoffReceipt, source.peer.attestRaftReturnWitness(draft.plan, &source.checkpoint, draft.receipts, source_key));
        const producer = try source.peer.attestRaftReturnImage(draft.plan, &source.checkpoint, draft.image(), draft.receipts, source_key);
        var witnesses: [2]Handoff.Receipt = undefined;
        for ([_]usize{ 0, 2 }, &witnesses) |index, *receipt| {
            const witness = voters[index].replica;
            try std.testing.expect(try witness.peer.catchUp(1, draft.plan.cut));
            const key = Handoff.voterKey(auth.verification_root, group, members[index].node_id);
            try std.testing.expectError(error.MissingImageSourceAttestation, witness.peer.attestRaftReturnImage(draft.plan, &witness.checkpoint, draft.image(), draft.receipts, key));
            if (index == 2) try witness.peer.applyThrough(draft.plan.cut, &witness.checkpoint, 1);
            receipt.* = try witness.peer.attestRaftReturnWitness(draft.plan, &witness.checkpoint, draft.receipts, key);
        }
        try std.testing.expectError(error.MissingImageSourceAttestation, draft.plan.verifyImage(auth, &witnesses, draft.image(), draft.receipts));
        const quorum: []const Handoff.Receipt = &.{ producer, witnesses[1] };
        try draft.plan.verifyImage(auth, quorum, draft.image(), draft.receipts);

        var returned: [target_voters.len]ReturnedVoter = @splat(.{});
        defer for (&returned) |*voter| voter.deinit();
        for (&returned, target_voters) |*voter, node| {
            try voter.stage(io, root, catalog, node, &draft, auth, quorum);
            try voter.open(io, catalog, draft.plan, auth.plan_digest, true);
            try voter.expectRow("{\"count\":2}");
        }
        try connectReturned(&returned);
        try electReturned(&returned, 0);
        try returned[0].expectReplay(command, draft.plan.cut - 1);
        const delta: app.db.types.BatchRequest = .{
            .transforms = &.{.{ .key = "doc", .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }} }},
            .sync_level = .write,
            .source_producer = .ordinary,
        };
        var crossed = delta;
        crossed.transforms = &.{.{ .key = "doc", .operations = &.{.{ .op = .inc, .path = "count", .value_json = "100" }} }};
        const fresh_id = return_request + 1;
        _ = try returned[0].propose(io, "{\"count\":2}");
        const first = (try returned[0].proposeIdentified(io, fresh_id, delta)).accepted.accepted_index;
        const duplicate = (try returned[0].proposeIdentified(io, fresh_id, delta)).accepted.accepted_index;
        const conflict = (try returned[0].proposeIdentified(io, fresh_id, crossed)).accepted.accepted_index;
        try std.testing.expect(first < duplicate and duplicate < conflict);
        returned[0].machine.test_faults.identified_result_interrupted_once_at_index = first;
        try applyReturned(&returned, conflict);
        try std.testing.expectEqual(null, returned[0].machine.test_faults.identified_result_interrupted_once_at_index);
        for (&returned) |*voter| try voter.expectRow("{\"count\":3}");

        // Cold-start only the other two disks and elect a new leader.
        for (&returned) |*voter| voter.close();
        for (returned[1..]) |*voter| {
            try voter.open(io, catalog, draft.plan, auth.plan_digest, false);
            try voter.expectRow("{\"count\":3}");
        }
        try connectReturned(&returned);
        try electReturned(&returned, 1);
        try returned[1].expectReplay(command, draft.plan.cut - 1);
        const replay = try returned[1].proposeIdentified(io, fresh_id, delta);
        try std.testing.expectEqual(first, try replay.replayed.requireSuccess());
        try std.testing.expectError(error.RequestConflict, returned[1].proposeIdentified(io, fresh_id, crossed));
        const second = try verifyPublicReturnedBatch(io, returned[1..], catalog);
        for (returned[1..]) |*voter| try voter.expectRow("{\"count\":4}");

        // The former leader starts from its older disk and catches up over Raft.
        try returned[0].open(io, catalog, draft.plan, auth.plan_digest, false);
        try returned[0].expectRow("{\"count\":3}");
        try connectReturned(&returned);
        try applyReturned(&returned, second);
        for (&returned) |*voter| try voter.expectRow("{\"count\":4}");
    }

    fn returnedDataServer(voter: *ReturnedVoter, catalog: CatalogSource, backend_runtime: *backend.BackendRuntime, cfg: app.public_api.http_server.ApiHttpServerConfig) runtime.DataServer {
        return .{
            .alloc = a,
            .backend_runtime = backend_runtime,
            .data_raft = &voter.managed.?,
            .data_raft_apply = &voter.machine,
            .kernel_owner_source = voter.owner.owner,
            .provisioned_storage = app.public_api.ProvisionedGroupStorage.init(a),
            .read_source = app.public_api.ProvisionedTableReadSource.init(voter.root.?, catalog, app.raft.read_gate.alreadyReadSafeBarrier()),
            .write_source = app.public_api.ProvisionedTableWriteSource.init(voter.root.?, catalog),
            .status_source = undefined,
            .api_server_cfg = cfg,
            .query_async_limit = .nothing,
            .listener_cfg = undefined,
        };
    }

    fn deinitReturnedDataServer(server: *runtime.DataServer) void {
        server.data_raft = null;
        server.data_raft_apply = null;
        server.kernel_owner_source = null;
        server.deinit();
    }

    fn verifyPublicReturnedBatch(io: std.Io, voters: []ReturnedVoter, catalog: CatalogSource) !u64 {
        const leader = &voters[0];
        const follower = &voters[1];
        var backend_runtime = try backend.BackendRuntime.init(a, .{ .backend = .manual, .borrowed_io = .{ .general = io } });
        defer backend_runtime.deinit();
        const cfg: app.public_api.http_server.ApiHttpServerConfig = .{
            .internal_service_secret = "returned-raft-test-peer-service-key",
            .internal_service_issuer = "returned-raft",
        };
        var server = returnedDataServer(leader, catalog, &backend_runtime, cfg);
        defer deinitReturnedDataServer(&server);
        var ingress = returnedDataServer(follower, catalog, &backend_runtime, cfg);
        defer deinitReturnedDataServer(&ingress);
        _ = server.write_source.withRaftBatcher(server.localRaftBatcher());
        _ = server.read_source.withLocalReadSource(leader.owner.owner.readSource());
        _ = ingress.write_source.withRaftBatcher(ingress.localRaftBatcher());
        _ = ingress.read_source.withLocalReadSource(follower.owner.owner.readSource());
        const CatalogStore = @import("storage/metadata_raft_apply_client.zig").RaftApplyStore;
        const HttpCatalog = struct {
            catalog: CatalogSource,
            store: *CatalogStore,
            fn admin(ptr: *anyopaque) !app.metadata_api.AdminSnapshot {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                return Catalog.admin(self.catalog.ptr);
            }
            fn status(ptr: *anyopaque) !app.metadata_api.MetadataStatus {
                return (try admin(ptr)).status;
            }
            fn systemCatalog(ptr: *anyopaque, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, call: @import("system_catalog/server_call.zig").Call) ![]u8 {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try context.ensureActive();
                var arena = std.heap.ArenaAllocator.init(alloc);
                defer arena.deinit();
                return switch (call) {
                    .resolve => |target| std.json.Stringify.valueAlloc(alloc, try self.store.resolveSystemCatalogIdentity(arena.allocator(), binding.metadata_group, target), .{}),
                    .write_validation => |name| self.store.tableWriteValidation(alloc, binding.metadata_group, name),
                    .resolve_many => |lookup| std.json.Stringify.valueAlloc(alloc, try self.store.resolveSystemCatalogIdentitiesWithContext(arena.allocator(), binding.metadata_group, lookup, context), .{}),
                    .query_definition => |name| std.json.Stringify.valueAlloc(alloc, try self.store.queryTableDefinition(arena.allocator(), binding.metadata_group, name), .{}),
                    else => error.UnexpectedCatalogRequest,
                };
            }
        };
        const catalog_root = try std.fs.path.join(a, &.{ leader.root.?, "http-catalog" });
        defer a.free(catalog_root);
        try std.Io.Dir.cwd().createDirPath(io, catalog_root);
        var catalog_store = try CatalogStore.init(a, .{ .root_dir = catalog_root, .context = leader.owner.context.handle });
        defer catalog_store.deinit();
        try catalog_store.applyStandaloneCommand(binding.metadata_group, .{ .initialize_metadata_incarnation = binding.metadata_incarnation });
        const snapshot = try Catalog.admin(catalog.ptr);
        const create = @import("metadata/storage/raft_apply_contract.zig").SystemCatalogCommand{
            .expected_revision = 0,
            .mutation = .{ .action = .create, .kind = .table, .name = binding.table, .table_id = binding.table_id, .storage_name = binding.table },
            .topology = .{ .create = .{ .expected_transition_generation = 0, .table = snapshot.tables[0], .ranges = snapshot.ranges } },
        };
        const bytes = try std.json.Stringify.valueAlloc(a, create, .{});
        defer a.free(bytes);
        try catalog_store.applyStandaloneCommand(binding.metadata_group, .{ .apply_system_catalog = bytes });
        var http_catalog: HttpCatalog = .{ .catalog = catalog, .store = &catalog_store };
        const http = app.public_api.http_server;
        const source: http.StatusSource = .{
            .ptr = &http_catalog,
            .routing = try catalog.routingSource(),
            .vtable = &.{ .status = HttpCatalog.status, .admin_snapshot = HttpCatalog.admin, .free_admin_snapshot = Catalog.free, .system_catalog = HttpCatalog.systemCatalog },
        };
        var leader_cfg = cfg;
        leader_cfg.routed_raft_batch_writer = server.routedRaftBatchWriter();
        var leader_api = http.ApiHttpServer.init(a, leader_cfg, source, server.read_source.source(), server.write_source.source());
        defer leader_api.deinit();
        const http_test = @import("api/http_test_runtime.zig");
        var listener = try http_test.Runtime.startShared(a, io, &leader_api);
        defer listener.deinit();
        const leader_uri = try listener.baseUri(a);
        defer a.free(leader_uri);
        var stores = [_]app.metadata.StoreRecord{.{ .store_id = leader.node, .node_id = leader.node, .api_url = leader_uri }};
        var forwarding_snapshot = snapshot;
        forwarding_snapshot.stores = &stores;
        try ingress.installTestForwardingSnapshot(io, forwarding_snapshot);
        var api = http.ApiHttpServer.init(a, cfg, source, ingress.read_source.source(), ingress.write_source.source());
        defer api.deinit();

        // The identified route requires peer credentials, including when
        // the public API itself has authentication disabled.
        const unauthenticated_uri = try std.fmt.allocPrint(a, "{s}/internal/v1/groups/{d}/tables/docs/batch-identified-v1", .{ leader_uri, group });
        defer a.free(unauthenticated_uri);
        var executor = app.raft.transport.std_http_executor.StdHttpExecutor.init(a, .{});
        defer executor.deinit();
        var denied = try executor.executor().execute(a, .{ .method = .POST, .uri = unauthenticated_uri, .content_type = "application/json", .body = "{}" });
        defer denied.deinit(a);
        try std.testing.expectEqual(@as(u16, 401), denied.status);

        const key = try std.fmt.allocPrint(a, "{d}:fresh-after-return", .{group});
        defer a.free(key);
        const request: transport.HttpRequest = .{
            .method = .POST,
            .uri = "/tables/docs/batch",
            .content_type = "application/json",
            .headers = &.{.{ .name = "Idempotency-Key", .value = key }},
            .body = "{\"transforms\":[{\"key\":\"doc\",\"operations\":[{\"op\":\"$inc\",\"path\":\"count\",\"value\":1}]}],\"sync_level\":\"write\"}",
        };
        const execute = http_test.executeOnce;
        var driver = try io.concurrent(drivePublicReturned, .{ io, &server, &ingress, voters });
        var driver_running = true;
        defer if (driver_running) {
            _ = driver.cancel(io) catch {};
        };
        var written = try execute(a, &api, request);
        defer written.deinit(a);
        if (written.status != 201) std.debug.print("Returned Raft HTTP batch returned {d}: {s}\n", .{ written.status, written.body });
        try std.testing.expectEqual(@as(u16, 201), written.status);
        const committed = try lastReturnedIndex(io, &server, leader);
        var local_replay = try execute(a, &leader_api, request);
        defer local_replay.deinit(a);
        try std.testing.expectEqual(@as(u16, 201), local_replay.status);
        var replayed = try execute(a, &api, request);
        defer replayed.deinit(a);
        try std.testing.expectEqual(@as(u16, 201), replayed.status);
        var crossed = request;
        crossed.body = "{\"deletes\":[\"doc\"],\"sync_level\":\"write\"}";
        var conflict = try execute(a, &api, crossed);
        defer conflict.deinit(a);
        try std.testing.expectEqual(@as(u16, 409), conflict.status);
        try std.testing.expectEqual(committed, try lastReturnedIndex(io, &server, leader));
        driver_running = false;
        try driver.cancel(io);
        try applyReturned(voters, committed);
        return committed;
    }

    fn lastReturnedIndex(io: std.Io, server: *runtime.DataServer, leader: *ReturnedVoter) !u64 {
        while (!server.data_raft_mutex.tryLock()) try io.sleep(.fromMilliseconds(1), .awake);
        defer server.data_raft_mutex.unlock();
        return leader.durable().storage().lastIndex();
    }

    fn drivePublicReturned(io: std.Io, server: *runtime.DataServer, ingress: *runtime.DataServer, voters: []ReturnedVoter) !void {
        while (true) {
            if (server.data_raft_mutex.tryLock()) round: {
                defer server.data_raft_mutex.unlock();
                if (!ingress.data_raft_mutex.tryLock()) break :round;
                defer ingress.data_raft_mutex.unlock();
                const previous = io.swapCancelProtection(.blocked);
                defer _ = io.swapCancelProtection(previous);
                const leader = voters[0].host();
                if (leader.isLocalLeader(group)) try leader.runtime_host.tickGroup(group);
                try progressReturned(voters);
            }
            io.sleep(.fromMilliseconds(1), .awake) catch |err| switch (err) {
                error.Canceled => return,
            };
        }
    }

    const ReturnedVoter = struct {
        root: ?[]const u8 = null,
        catalog_path: ?[]const u8 = null,
        node: u64 = 0,
        machine: runtime.RaftTableApplyStateMachine = undefined,
        owner: Bound = undefined,
        fallback: raft_engine.core.MemoryStorage = undefined,
        managed: ?app.raft.ManagedHttpHostService = null,
        endpoint: ?[]const u8 = null,

        fn initApply(self: *@This(), io: std.Io, catalog: CatalogSource) !void {
            self.machine = try runtime.RaftTableApplyStateMachine.init(a, self.root.?, catalog, null);
            self.owner = Bound.init(&self.machine.write_source) catch |err| {
                self.machine.deinit();
                return err;
            };
            errdefer self.deinitApply();
            try self.owner.owner.startApplyControl(io);
            self.machine.kernel_owner_source = self.owner.owner;
        }

        fn deinitApply(self: *@This()) void {
            self.machine.deinit();
            self.owner.deinitOwner();
        }

        fn stage(self: *@This(), io: std.Io, root: []const u8, catalog: CatalogSource, node: u64, draft: *const ReturnDraft, auth: Handoff.Authorization, seals: []const Handoff.Receipt) !void {
            self.node = node;
            self.root = try std.fmt.allocPrint(a, "{s}/returned-{d}", .{ root, node });
            try std.Io.Dir.cwd().createDirPath(io, self.root.?);
            self.catalog_path = try std.fs.path.join(a, &.{ self.root.?, "catalog" });
            try self.initApply(io, catalog);
            defer self.deinitApply();
            var projection = try ApplyStore.init(a, .{ .root_dir = self.root.?, .native_source_delegate = true, .context = self.owner.context.handle });
            defer projection.deinit();
            self.machine.topology_apply_store = &projection;
            try self.machine.stageNativeRaftReturn(node, binding, draft.plan, auth, seals, draft.image(), draft.receipts);
        }

        fn describe(ptr: *anyopaque, record: app.raft.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = &target_voters,
                        .election_tick = 10,
                        .heartbeat_tick = 1,
                    },
                    .storage = self.fallback.storage(),
                },
                .initial_voters = &target_voters,
                .bootstrap = .persisted,
            };
        }

        fn open(self: *@This(), io: std.Io, catalog: CatalogSource, plan: Handoff.ReturnPlan, authorized: [32]u8, create: bool) !void {
            try self.initApply(io, catalog);
            errdefer self.deinitApply();
            self.fallback = raft_engine.core.MemoryStorage.init(a);
            errdefer self.fallback.deinit();
            self.managed = try app.raft.ManagedHttpHostService.init(a, .{ .http = .{
                .host = .{ .local_node_id = self.node, .replica_root_dir = self.root.?, .replica_catalog_path = self.catalog_path.?, .replica_state_backend = .wal },
                .transport = .{ .driver = .{ .async_send_worker_count = 0 }, .snapshot = .{ .root_dir = self.root.? } },
            } }, .{
                .http = .{ .host = .{
                    .io = io,
                    .descriptor_factory = .{ .ptr = self, .vtable = &.{ .build_descriptor = describe } },
                    .runtime_hooks = .{ .state_machine = self.machine.stateMachine() },
                } },
                .data_apply_storage_context = self.owner.context.handle,
                .native_snapshot_delegate = self.machine.nativeSnapshotDelegate(),
                .native_raft_returns = &.{.{ .plan = plan, .authorized = authorized }},
            }, .{}, .{});
            errdefer {
                self.managed.?.deinit();
                self.managed = null;
            }
            self.machine.topology_apply_store = self.managed.?.host.owned_data_store;
            if (create) _ = try self.host().ensureReplica(.{ .local_node_id = self.node, .group_id = group, .replica_id = self.node, .bootstrap_mode = .persisted });
            try std.testing.expect(self.host().hasReplica(group));
            try self.managed.?.start();
            self.endpoint = try self.managed.?.baseUri(a);
        }

        fn host(self: *@This()) *app.raft.Host {
            return self.managed.?.host.http_host.host;
        }

        fn durable(self: *@This()) *app.raft.storage.WalReplicaState {
            return self.managed.?.host.owned_wal_replica_provider.?.stateForGroup(group).?;
        }

        fn close(self: *@This()) void {
            if (self.managed) |*managed| {
                managed.deinit();
                self.managed = null;
                self.fallback.deinit();
                self.deinitApply();
            }
            if (self.endpoint) |uri| a.free(uri);
            self.endpoint = null;
        }

        fn deinit(self: *@This()) void {
            self.close();
            if (self.catalog_path) |path| a.free(path);
            if (self.root) |path| a.free(path);
        }

        fn expectRow(self: *@This(), expected: []const u8) !void {
            var row = (try self.owner.owner.readSource().lookupGroupLocal(a, group, binding.table, "doc", .{}, .read_index)) orelse return error.MissingDocument;
            defer row.deinit(a);
            try std.testing.expectEqualStrings(expected, row.json);
        }

        fn expectReplay(self: *@This(), canonical: []const u8, index: u64) !void {
            const before = try self.durable().storage().lastIndex();
            const replay = (try self.host().replayReturnedRequest(group, return_request, canonical)) orelse return error.MissingReturnReceipt;
            try std.testing.expectEqual(index, try replay.requireSuccess());
            var write: [1]app.db.types.BatchWrite = undefined;
            const changed = try raft_batch.encodeIdentifiedRows(a, binding.table, batch("{\"count\":99}", &write));
            defer a.free(changed);
            try std.testing.expectError(error.RequestConflict, self.host().replayReturnedRequest(group, return_request, changed));
            try std.testing.expectEqual(before, try self.durable().storage().lastIndex());
        }

        fn proposeIdentified(self: *@This(), io: std.Io, id: u128, req: app.db.types.BatchRequest) !app.raft.Host.IdentifiedProposal {
            const identity = @import("replication/request_identity.zig");
            const canonical = try raft_batch.encodeIdentifiedRows(a, binding.table, req);
            defer a.free(canonical);
            const admitted = try self.encodeRows(io, req);
            defer a.free(admitted);
            const entry = try identity.RaftRequest.encode(a, id, identity.digest(canonical), admitted);
            defer a.free(entry);
            return self.host().proposeIdentified(group, .{ .request_id = id, .bytes = entry });
        }

        fn propose(self: *@This(), io: std.Io, json: []const u8) !u64 {
            var write: [1]app.db.types.BatchWrite = undefined;
            const entry = try self.encodeRows(io, batch(json, &write));
            defer a.free(entry);
            return (try self.host().proposeAccepted(group, entry)).accepted_index;
        }

        fn encodeRows(self: *@This(), io: std.Io, req: app.db.types.BatchRequest) ![]u8 {
            const now: u64 = @intCast(@max(1, std.Io.Clock.real.now(io).nanoseconds));
            var descriptor = try self.owner.owner.loadDescriptorWithDeadline(a, group, binding.table, self.machine.write_source.catalog.budget(null).nowNs() +| 5 * std.time.ns_per_s);
            defer descriptor.deinit(a);
            const request = try runtime.DataServer.raftBatchRequestForActiveProtocol(req, mounted.row_protocol, now);
            return runtime.DataServer.encodeAdmittedTableBatch(a, binding.table, request, mounted.row_protocol, now, descriptor.view());
        }
    };

    fn connectReturned(voters: []ReturnedVoter) !void {
        for (voters) |*local| {
            const managed = if (local.managed) |*value| value else continue;
            for (voters) |*peer| {
                if (peer == local) continue;
                const uri = peer.endpoint orelse continue;
                _ = try managed.host.http_host.upsertResolvedPeerEndpoints(group, peer.node, &.{.{ .protocol = .http, .address = uri, .metadata = "" }});
            }
        }
    }

    fn progressReturned(voters: []ReturnedVoter) !void {
        for (voters) |*voter| {
            if (voter.managed) |*managed| _ = try managed.host.runProgressRoundBounded(32, 32);
        }
    }

    fn electReturned(voters: []ReturnedVoter, index: usize) !void {
        const candidate = voters[index].host();
        try candidate.campaignGroup(group);
        for (0..64) |_| {
            try progressReturned(voters);
            if (candidate.isLocalLeader(group)) return;
        }
        return error.RaftReturnElectionDidNotFinish;
    }

    fn applyReturned(voters: []ReturnedVoter, index: u64) !void {
        for (0..64) |_| {
            for (voters) |*voter| {
                if (voter.managed == null) continue;
                const host = voter.host();
                if (host.isLocalLeader(group)) try host.runtime_host.tickGroup(group);
            }
            try progressReturned(voters);
            for (voters) |*voter| {
                if (voter.managed != null and voter.durable().completedAppliedIndex() < index) break;
            } else return;
        }
        return error.RaftReturnApplyDidNotFinish;
    }
};
