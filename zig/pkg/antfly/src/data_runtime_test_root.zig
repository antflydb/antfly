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

test "QuePaxa routed rows survive a linked owner restart" {
    const app = @import("data/runtime_root.zig");
    const mounted = @import("data/quepaxa_table.zig");
    const host = @import("raft/managed_host.zig");
    const qp = @import("quepaxa");
    const Wal = @import("antfly_local_sources").storage_wal.WAL;
    const sm = app.raft.state_machine;
    const Log = qp.ReplicaLog(1, Wal);
    const Peer = app.raft.transport.QuePaxaPeer(Log);
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
    defer a.free(path);
    const binding = mounted.Binding{ .table = "docs", .table_id = 7, .metadata_group = 9, .metadata_incarnation = "11111111111111111111111111111111".* };
    const cfg = Log.Config{ .group = 77, .epoch = 1, .node = 1, .members = .{1}, .application = try binding.applicationId() };
    var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .placement_role = "data" }};
    var ranges = [_]app.metadata.table_manager.RangeRecord{.{ .group_id = 77, .table_id = 7, .start_key = "", .end_key = null }};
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
        stale_descriptor: std.atomic.Value(bool) = .init(false),
        catalog_leader_lost: std.atomic.Value(bool) = .init(false),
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
        const Routing = app.public_api.table_catalog.TestAdminRoutingAdapter(admin, free);
        fn point(ptr: *anyopaque, _: []const u8, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.catalog_leader_lost.load(.acquire)) return error.NotLeader;
            return Routing.routingSnapshot(ptr, deadline);
        }
        fn observedPoint(ptr: *anyopaque, _: []const u8, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var result = try Routing.routingSnapshot(ptr, deadline);
            if (self.stale_descriptor.load(.acquire)) {
                result.metadata_incarnation = "22222222222222222222222222222222".*;
                result.change_token = .fromSnapshot(result);
            }
            return result;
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
                .topology = .{ .create = .{ .expected_transition_generation = 0, .table = tables[0], .ranges = &ranges } },
            };
            const bytes = try std.json.Stringify.valueAlloc(a, create, .{});
            defer a.free(bytes);
            try catalog_store.applyStandaloneCommand(binding.metadata_group, .{ .apply_system_catalog = bytes });
        }
        try std.testing.expectEqual(binding.metadata_incarnation, (try catalog_store.getMetadataIncarnation(binding.metadata_group)).?);
        apply.kernel_owner_source = bound.owner;
        var projection = try host.DataApplyStore.init(a, .{ .root_dir = root, .native_source_delegate = true, .context = bound.context.handle });
        defer projection.deinit();
        apply.topology_apply_store = &projection;
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = host.dataApplySnapshotBuilder(&projection), .delegate = apply.stateMachine() };
        var results = runtime.RaftTableApplyStateMachine.QuePaxaResults{ .table = &apply };
        defer results.deinit();
        var sink = try sm.QuePaxaCheckpointedApply.openWithResults(std.testing.io, dir.dir, &log, machine.stateMachine(), if (pass == 0) .create else .recover, results.observer());
        defer sink.deinit();
        var mount = mounted.Mount(Peer, sm.QuePaxaCheckpointedApply){ .binding = binding, .peer = &peer, .sink = &sink, .apply = &apply };
        var recipient = app.public_api.ProvisionedTableWriteSource.initWithBackendRuntime(root, catalog, null);
        defer recipient.deinit();
        _ = recipient.withRaftBatcher(mount.batcher());
        _ = bound.owner.withReadSafetyBarrier(mount.readSafetyBarrier());
        var reads = app.public_api.ProvisionedTableReadSource.init(root, catalog, mount.readSafetyBarrier());
        _ = reads.withLocalReadSource(bound.owner.readSource());
        const http = app.public_api.http_server;
        var api = http.ApiHttpServer.init(a, .{}, .{
            .ptr = &fixture,
            .routing = try catalog.routingSource(),
            .vtable = &.{ .status = Catalog.status, .system_catalog = Catalog.systemCatalog, .admin_snapshot = Catalog.admin, .free_admin_snapshot = Catalog.free },
        }, reads.source(), recipient.source());
        defer api.deinit();
        const execute = @import("api/http_test_runtime.zig").executeOnce;
        if (pass == 0) {
            var inserted = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .body = "{\"inserts\":{\"abc\":{\"count\":9}},\"sync_level\":\"full_index\"}" });
            defer inserted.deinit(a);
            if (inserted.status != 201) std.debug.print("QuePaxa HTTP batch returned {d}: {s}\n", .{ inserted.status, inserted.body });
            try std.testing.expectEqual(@as(u16, 201), inserted.status);
        }
        var fetched = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/abc?consistency=read_index" });
        defer fetched.deinit(a);
        try std.testing.expectEqual(@as(u16, 200), fetched.status);
        try std.testing.expectEqualStrings("{\"count\":9}", fetched.body);
        // The route and numeric owner IDs still match. Only the eventual
        // descriptor is from a different metadata incarnation.
        var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, "docs", null)) orelse return error.TableNotFound;
        defer routing.deinit(a);
        fixture.stale_descriptor.store(true, .release);
        try std.testing.expectError(error.TopologyChanged, mount.batcher().batchGroupRoutedWithCancellation(a, routing.fenceForRoute(routing.resolveRouteForKey("abc").?), "docs", .{ .deletes = &.{"abc"}, .source_producer = .ordinary }, .none));
        fixture.stale_descriptor.store(false, .release);
        try std.testing.expectError(error.UnknownGroup, mount.readSafetyBarrier().waitReadSafe(cfg.group + 1, "misrouted"));
        try std.testing.expectEqual(@as(u64, if (pass == 0) 2 else 3), try sink.appliedIndex(cfg.group));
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
            var pending = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .body = "{\"inserts\":{\"pending\":{\"count\":11}},\"sync_level\":\"propose\"}" });
            defer pending.deinit(a);
            try std.testing.expectEqual(@as(u16, 201), pending.status);
            try std.testing.expectEqual(@as(u64, 3), log.committed);
            try std.testing.expectEqual(@as(u64, 2), try sink.appliedIndex(cfg.group));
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
        }
    }
}
