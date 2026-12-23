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
    _ = @import("quepaxa/follower.zig");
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

test "data runtime commit requirements fence new seed effects even after leader preparation" {
    const protocol = @import("common/data_raft_protocol.zig");
    const Request = @import("antfly_local_sources").storage_db_selected_root.db.types.BatchRequest;
    const Server = runtime.DataServer;
    const floor = protocol.batch_seed_effects_protocol_version;
    var req: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"legacy\":\"body\"}" }} };
    // Existing seeds and nested fields in a captured document stay at v77.
    req.prepared_enrichments_json =
        \\{"version":1,"mode":"seeds","writes":[{"version":2}]}
    ;
    try std.testing.expectEqual(protocol.batch_seed_preparation_protocol_version, try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, req));
    _ = try Server.raftBatchRequestForActiveProtocol(req, protocol.batch_seed_preparation_protocol_version, 1);
    for ([_][]const u8{
        \\{"request_digest":[1,2],"version":2,"mode":"seeds"}
        ,
        \\{"request_digest":[1,2],"version":2,"mode":"direct"}
        ,
    }, 0..) |packet, i| {
        req.commit_requires = if (i == 1) .direct_enrichments else null;
        req.prepared_enrichments_json = packet;
        try std.testing.expectEqual(floor, try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, req));
        try std.testing.expectError(error.UnsupportedRaftBatchProtocolVersion, Server.raftBatchRequestForActiveProtocol(req, floor - 1, 1));
        const admitted = try Server.raftBatchRequestForActiveProtocol(req, floor, 1);
        try std.testing.expectEqualStrings(packet, admitted.prepared_enrichments_json.?);
    }
}

test "data runtime commit requirements recognize bound seed markers in restore pages" {
    const a = std.testing.allocator;
    const protocol = @import("common/data_raft_protocol.zig");
    const sources = @import("antfly_local_sources");
    const key = try sources.storage_db_artifact_seed_chunks.assetKeyAlloc(a, "doc", "notes");
    defer a.free(key);
    const marker: [64]u8 = @splat(3);
    const Request = sources.storage_db_selected_root.db.types.BatchRequest;
    for ([_]usize{ 32, 64 }) |len| {
        const req: Request = .{ .restore_staging = .{ .import_page = .{
            .scope = @splat(1),
            .expected = @splat(2),
            .next = "",
            .timestamps = &.{},
            .artifact_page = true,
            .artifacts = &.{.{ .key = key, .value = marker[0..len] }},
        } } };
        const floor = try runtime.DataServer.requiredRaftBatchProtocolVersion(a, req);
        try std.testing.expectEqual(len == 64, floor == protocol.batch_seed_effects_protocol_version);
    }
}

test "document reader provenance catalog requires the v10 decoder on every replica" {
    const protocol = @import("common/data_raft_protocol.zig");
    const sources = @import("antfly_local_sources");
    const inventory = sources.storage_db_artifact_inventory;
    var request: sources.storage_db_selected_root.db.types.BatchRequest = .{ .artifact_catalog = .{
        .namespace = @splat(1),
        .catalogs = .{},
        .binding = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3), .effect_protocol = inventory.artifact_seed_protocol },
    } };
    try std.testing.expectEqual(protocol.batch_seed_preparation_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    request.artifact_catalog.?.binding.effect_protocol = inventory.document_reader_provenance_protocol;
    try std.testing.expectEqual(protocol.batch_document_reader_provenance_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
}

test "data runtime commit requirements prepare seeds only where a packet is safe" {
    const Request = @import("antfly_local_sources").storage_db_selected_root.db.types.BatchRequest;
    const Server = runtime.DataServer;
    const seeded: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"n\":1,\"_artifacts\":{\"notes\":{\"value\":\"x\"}}}" }} };
    const plain: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"n\":1}" }} };
    const a = std.testing.allocator;
    try std.testing.expectEqual(.explicit, (try Server.raftBatchRequirements(a, seeded)).seed_preparation);
    // A mapped table's plain write is a candidate; only its owner can tell.
    try std.testing.expectEqual(.check_mappings, (try Server.raftBatchRequirements(a, plain)).seed_preparation);
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, .{ .deletes = &.{"doc"} })).seed_preparation);
    inline for (.{ .write, .full_text, .enrichments, .full_index }) |level| {
        var leveled = seeded;
        leveled.sync_level = level;
        try std.testing.expectEqual(.explicit, (try Server.raftBatchRequirements(a, leveled)).seed_preparation);
    }
    // `propose` acknowledges before a packet's guards are checked.
    var proposed = seeded;
    proposed.sync_level = .propose;
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, proposed)).seed_preparation);
    const seed_floor = @import("common/data_raft_protocol.zig").batch_seed_preparation_protocol_version;
    try std.testing.expectEqual(seed_floor, try Server.requiredRaftBatchProtocolVersion(a, proposed));
    const escaped: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"\\u005fchunks\":{}}" }} };
    // Decoding an escaped key needs scratch space. Both decisions together
    // must fit in the allocation budget of a single scan.
    var scan = std.testing.FailingAllocator.init(a, .{});
    try std.testing.expect(try @import("antfly_local_sources").storage_db_artifact_seeds.documentHasSeedMember(scan.allocator(), escaped.writes[0].value));
    var budget = std.testing.FailingAllocator.init(a, .{ .fail_index = scan.alloc_index });
    const requirements = try Server.raftBatchRequirements(budget.allocator(), escaped);
    try std.testing.expectEqual(seed_floor, requirements.version);
    try std.testing.expectEqual(.explicit, requirements.seed_preparation);
    const nested: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"other\":{\"_chunks\":{}}}" }} };
    try std.testing.expectEqual(try Server.requiredRaftBatchProtocolVersion(a, plain), try Server.requiredRaftBatchProtocolVersion(a, nested));
    var direct = seeded;
    direct.commit_requires = .direct_enrichments;
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, direct)).seed_preparation);
    var prepared = seeded;
    prepared.prepared_enrichments_json = "{}";
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, prepared)).seed_preparation);
    var vote = seeded;
    vote.transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1 } };
    try std.testing.expectEqual(.explicit, (try Server.raftBatchRequirements(a, vote)).seed_preparation);
    vote.transaction.?.prepare.source_purpose = @splat(2);
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, vote)).seed_preparation);
    vote.transaction = .{ .resolve = .{ .txn_id = @splat(1), .status = .committed, .commit_version = 1 } };
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, vote)).seed_preparation);
}

test "QuePaxa holds a returned shard route until Raft publishes it" {
    const host = try @import("data/quepaxa_shards.zig").Host.init(std.testing.allocator, std.testing.io, @splat(1));
    defer host.deinit();
    const group = 7;
    const sibling = 8;

    try host.remember(group);
    try std.testing.expect(host.route(group) == .unavailable);
    try std.testing.expect(host.route(sibling) == .raft);

    // A retry must preserve the reservation until admission publishes.
    try host.remember(group);
    try std.testing.expect(host.route(group) == .unavailable);
    host.publishReturnedRoute(group);
    try std.testing.expect(host.route(group) == .raft);
    host.publishReturnedRoute(group);
    try std.testing.expect(host.route(group) == .raft);

    try host.remember(group);
    try std.testing.expect(host.route(group) == .unavailable);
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

test "QuePaxa orders scoped restore controls through a linked owner" {
    const app = @import("data/runtime_root.zig");
    const mounted = @import("data/quepaxa_table.zig");
    const host = @import("raft/managed_host.zig");
    const local = @import("antfly_local_sources");
    const staging = local.storage_db_restore_staging_contract;
    const Wal = local.storage_wal.WAL;
    const Log = @import("quepaxa").ReplicaLog(1, Wal);
    const Peer = app.raft.transport.QuePaxaPeer(Log);
    const sm = app.raft.state_machine;
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
    defer a.free(path);

    const tables = @import("api/tables.zig");
    var parsed_schema = try tables.parseValidatedTableSchema(a, "{}");
    defer parsed_schema.deinit(a);
    const schema = try tables.deriveRuntimeTableSchema(a, parsed_schema);
    defer local.storage_schema.freeSchema(a, schema);
    const encoded_schema = try local.storage_schema.serializeSchema(a, schema);
    defer a.free(encoded_schema);
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = .{ .table_id = 70, .shard_id = 701, .range_id = 701 },
        .target_namespace = .{ .table_id = 7, .shard_id = 77, .range_id = 77 },
        .target_schema_digest = staging.digest(encoded_schema),
    };
    const bootstrap: staging.OwnerBootstrap = .{
        .scope = scope,
        .table_name = "restore-target",
        .schema_json = "{}",
        .indexes_json = "{}",
        .byte_range = .{ .start = "", .end = "" },
    };
    const bootstrap_json = try std.json.Stringify.valueAlloc(a, bootstrap, .{});
    defer a.free(bootstrap_json);
    const binding: mounted.Binding = .{
        .table = bootstrap.table_name,
        .table_id = 7,
        .metadata_group = 9,
        .metadata_incarnation = @splat('1'),
        .restore_binding = try mounted.RestoreBinding.fromScope(scope),
    };
    var ordinary = binding;
    ordinary.restore_binding = null;
    try std.testing.expect(try ordinary.applicationId() != try binding.applicationId());
    var altered = binding;
    altered.restore_binding.?.scope_digest[0] ^= 1;
    try std.testing.expect(try altered.applicationId() != try binding.applicationId());

    const cfg = Log.Config{ .group = 77, .epoch = 1, .node = 1, .members = .{1}, .application = try binding.applicationId() };
    const descriptor: @import("storage/kernel_owner_descriptor.zig").Descriptor = .{
        .lsm_root_generation = @import("api/table_reads.zig").backend_current_root_generation,
        .identity = .{ .table_id = 7, .shard_id = 77, .range_id = 77 },
        .schema_json = "{}",
        .indexes_json = "{}",
        .restore_bootstrap_json = bootstrap_json,
    };
    const Transport = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: app.raft.transport.HttpRequest) !app.raft.transport.HttpResponse {
            return error.UnexpectedPeerRequest;
        }
    };
    var unused: u8 = 0;
    for (0..2) |pass| {
        var wal = try Wal.open(path.ptr, .{ .backend = .lsm });
        defer wal.close();
        var log = if (pass == 0) try Log.create(a, &wal, cfg) else try Log.recover(a, &wal, cfg);
        defer log.deinit();
        var peer = Peer{ .alloc = a, .io = std.testing.io, .log = &log, .transport = .{ .ptr = &unused, .vtable = &.{ .execute = Transport.execute } }, .config = .{ .key = @splat(71), .endpoints = .{""}, .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 } };
        var apply = try runtime.RaftTableApplyStateMachine.init(a, root, @import("api/table_catalog.zig").emptyCatalogSource(), null);
        var bound = linked_owner_fixture.Bound.init(&apply.write_source) catch |err| {
            apply.deinit();
            return err;
        };
        defer bound.deinitOwner();
        defer apply.deinit();
        try bound.owner.startApplyControl(std.testing.io);
        apply.kernel_owner_source = bound.owner;
        var local_descriptor = descriptor;
        local_descriptor.restore_cancel_recovery = pass != 0;
        try bound.owner.primeRestoreOwner(cfg.group, binding.table, local_descriptor);
        var projection = try host.DataApplyStore.init(a, .{ .root_dir = root, .native_source_delegate = true, .context = bound.context.handle });
        defer projection.deinit();
        apply.topology_apply_store = &projection;
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = host.dataApplySnapshotBuilder(&projection), .delegate = apply.quepaxaStateMachine() };
        var results = runtime.RaftTableApplyStateMachine.QuePaxaResults{ .table = &apply };
        defer results.deinit();
        var sink = try sm.QuePaxaCheckpointedApply.openWithResults(std.testing.io, dir.dir, &log, machine.stateMachine(), if (pass == 0) .create else .recover, results.observer());
        defer sink.deinit();
        var mount = mounted.Mount(Peer, sm.QuePaxaCheckpointedApply){ .binding = binding, .peer = &peer, .sink = &sink, .apply = &apply };
        var table_host = mounted.TableHost{ .alloc = a, .io = std.testing.io, .node = cfg.node, .metadata_group = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation };
        defer table_host.deinit();
        const registration = try table_host.mount(&mount);
        defer registration.unmount() catch unreachable;

        const begin: local.storage_db_types.BatchRequest = .{ .sync_level = .write, .restore_staging = .{ .begin = scope }, .restore_staging_scope = scope.digest(), .restore_staging_plan_id = scope.plan_id };
        if (pass == 0) {
            var forged = begin;
            forged.restore_staging_scope = @splat(99);
            try std.testing.expectError(error.RestoreStagingScopeChanged, table_host.restore(a, cfg.group, binding.table, .{ .batch = forged, .predecessor = 0 }, descriptor, .{}));
            forged = begin;
            forged.activate_range_tracking = true;
            try std.testing.expectError(error.InvalidRestoreStagingCommand, table_host.restore(a, cfg.group, binding.table, .{ .batch = forged, .predecessor = 0 }, descriptor, .{}));
            try std.testing.expectEqual(0, try sink.appliedIndex(cfg.group));
            const encoded = try local.api_internal_batch.encodeBatchRequest(a, begin);
            defer a.free(encoded);
            var prepared = try local.api_internal_batch.parseInternalBatchRequest(a, encoded);
            defer prepared.deinit(a);
            const begun = try table_host.restore(a, cfg.group, binding.table, .{ .batch = prepared.req, .predecessor = 0 }, descriptor, .{});
            try std.testing.expectEqual(2, begun);
            var cancel = begin;
            cancel.restore_staging = .{ .finish = .{ .scope = scope.digest(), .phase = .canceled } };
            try std.testing.expectError(error.RestoreStagingProgressChanged, table_host.restore(a, cfg.group, binding.table, .{ .batch = cancel, .predecessor = 0 }, descriptor, .{}));
            try std.testing.expectEqual(3, try table_host.restore(a, cfg.group, binding.table, .{ .batch = cancel, .predecessor = begun }, descriptor, .{}));
        }
        try std.testing.expectEqual(3, try sink.appliedIndex(cfg.group));
        try std.testing.expectEqual(3, try table_host.restore(a, cfg.group, binding.table, null, descriptor, .{}));
        local_descriptor.restore_cancel_recovery = true;
        const status = try bound.owner.restoreOwnerControl(a, cfg.group, binding.table, local_descriptor, .{ .scope = scope, .action = .status }, null, .{}, .{});
        try std.testing.expectEqual(.canceled, status.phase);
    }
}

test "QuePaxa routed rows survive a linked owner restart" {
    // This fixture invokes the linked native storage path directly while
    // another peer is inside checkpoint apply. Use the same stack budget
    // as the background publisher below, independent of the shell limit.
    var executor = std.Io.Threaded.init(std.testing.allocator, .{ .stack_size = 32 * 1024 * 1024 });
    defer executor.deinit();
    const io = executor.io();
    var fixture = try io.concurrent(runQuePaxaRoutedRestart, .{false});
    try fixture.await(io);
}

test "QuePaxa mounted baseline checks exact prefix and recovers a lost protocol response" {
    var executor = std.Io.Threaded.init(std.testing.allocator, .{ .stack_size = 32 * 1024 * 1024 });
    defer executor.deinit();
    const io = executor.io();
    var fixture = try io.concurrent(runQuePaxaRoutedRestart, .{true});
    try fixture.await(io);
}

fn runQuePaxaRoutedRestart(protocol_only: bool) !void {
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
    const cfg = Log.Config{ .group = 77, .epoch = 1, .ordered_membership = true, .incarnation = binding.metadata_incarnation, .node = 1, .members = .{1}, .application = try binding.applicationId() };
    var return_binding = binding;
    return_binding.table = "returning";
    return_binding.table_id = 10;
    const return_group = 82;
    const split_group = 85;
    var split_binding = binding;
    split_binding.table = "split_fixture";
    split_binding.table_id = 11;
    var tables = [_]app.metadata.table_manager.TableRecord{
        .{ .table_id = 7, .name = "docs", .placement_role = "data" },
        .{ .table_id = return_binding.table_id, .name = return_binding.table, .placement_role = "data" },
        .{ .table_id = split_binding.table_id, .name = split_binding.table, .placement_role = "data" },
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
        .{ .group_id = split_group, .range_id = split_group, .table_id = split_binding.table_id, .start_key = "", .end_key = null },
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
        fn linearizable(ptr: *anyopaque, context: @import("antfly_local_sources").api_operation.RequestContext) !?app.metadata_api.AdminSnapshot {
            try context.ensureActive();
            return try admin(ptr);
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
    var successor_cut: ?qp.membership.Anchor = null;
    // Only the test keeps this stale handle. The recovering owner must
    // derive the floor, membership and applied prefix from its own state.
    var before_restart: ?mounted.TableHost.BaselineCut = null;
    const passes: usize = if (protocol_only) 3 else 2;
    for (0..passes) |pass| {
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
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = host.dataApplySnapshotBuilder(&projection), .delegate = apply.quepaxaStateMachine() };
        var results = runtime.RaftTableApplyStateMachine.QuePaxaResults{ .table = &apply };
        defer results.deinit();
        try std.testing.expect(machine.delegate.?.vtable.apply_progress == null);
        const ApplyGate = struct {
            const engine = @import("raft_engine");
            delegate: sm.QuePaxaCheckpointedApply.Observer,
            armed: std.atomic.Value(bool) = .init(false),
            entered: std.Io.Event = .unset,
            release: std.Io.Event = .unset,
            index: u64 = 0,

            fn observer(self: *@This()) sm.QuePaxaCheckpointedApply.Observer {
                var wrapped = self.delegate;
                wrapped.ptr = self;
                wrapped.apply = observe;
                return wrapped;
            }

            fn observe(ptr: *anyopaque, composite: engine.runtime.storage_iface.StateMachine, group: u64, entry: engine.core.Entry) anyerror!sm.QuePaxaCheckpointedApply.Observation {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (self.armed.swap(false, .acq_rel)) {
                    self.index = entry.index;
                    self.entered.set(std.testing.io);
                    // Bound the stall even if a shared lock blocks the sibling.
                    try self.release.waitTimeout(std.testing.io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(20) } });
                }
                return self.delegate.apply(self.delegate.ptr, composite, group, entry);
            }
        };
        var gate = ApplyGate{ .delegate = results.observer() };
        var sink = try sm.QuePaxaCheckpointedApply.openWithResults(std.testing.io, dir.dir, &log, machine.stateMachine(), if (pass == 0) .create else .recover, gate.observer());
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
        const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
        const seed: [32]u8 = @splat(71);
        const key_pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
        const signer: signing.State = .{ .root_incarnation = 123, .seed = seed, .public_key = key_pair.public_key.toBytes() };
        const local_root: @import("metadata/initial_placement.zig").Genesis.Member = .{
            .node_id = cfg.node,
            .store_id = 11,
            .root_incarnation = signer.root_incarnation,
            .root_public_key = signer.public_key,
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
        {
            const successor_wal = @import("storage/wal_runtime.zig");
            const SuccessorWal = successor_wal.WAL;
            const SuccessorLog = qp.ReplicaLog(1, SuccessorWal);
            const SuccessorPeer = app.raft.transport.QuePaxaPeer(SuccessorLog);
            const successor_group = 83;
            const successor_root = try std.fs.path.join(a, &.{ root, "successor-83-epoch-2" });
            defer a.free(successor_root);
            // Keep the authorized cut across both passes, like a catalog
            // commitment. The predecessor is only accessible during transfer.
            var successor_options = options;
            successor_options.root = successor_root;
            successor_options.mode = if (pass == 0) .provision else .recover;
            successor_options.binding.metadata_group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
            successor_options.authority.catalog.metadata_group_id = successor_options.binding.metadata_group;
            successor_options.authority.assignment.genesis.group_id = successor_group;
            successor_options.authority.assignment.intent.record.group_id = successor_group;
            var successor_host: mounted.TableHost = .{
                .alloc = a,
                .io = std.testing.io,
                .node = cfg.node,
                .metadata_group = successor_options.binding.metadata_group,
                .metadata_incarnation = binding.metadata_incarnation,
            };
            defer successor_host.deinit();
            const plan: @import("metadata/quepaxa_successor_plan.zig").Plan = .{
                .metadata_group = successor_host.metadata_group,
                .metadata_incarnation = successor_host.metadata_incarnation,
                .table_id = binding.table_id,
                .group = successor_group,
                .application = try successor_options.binding.applicationId(),
                .predecessor_epoch = 1,
                .predecessor = &.{local_root},
                .successor = successor_options.authority.assignment.genesis.members,
            };
            if (pass == 0) {
                const old_path = try std.fmt.allocPrintSentinel(a, "{s}/predecessor-83", .{root}, 0);
                defer a.free(old_path);
                var old_wal = try SuccessorWal.open(old_path.ptr, successor_wal.WalOptions{ .backend = .lsm });
                defer old_wal.close();
                const old_config: SuccessorLog.Config = .{
                    .group = successor_group,
                    .node = cfg.node,
                    .members = cfg.members,
                    .epoch = plan.predecessor_epoch,
                    .ordered_membership = true,
                    .application = plan.application,
                    .incarnation = plan.metadata_incarnation,
                };
                var old_log = try SuccessorLog.create(a, &old_wal, old_config);
                defer old_log.deinit();
                var old = SuccessorPeer{
                    .alloc = a,
                    .io = std.testing.io,
                    .log = &old_log,
                    .transport = peer_routes.executor(),
                    .config = peer.config,
                };
                var rng = std.Random.DefaultPrng.init(83);
                try std.testing.expectEqual(1, try old.submit(983, "", rng.random(), 32));
                const last = try old.reconfigurePlanned(&cfg.members, try plan.digest(), rng.random(), 32);
                successor_cut = .{ .index = last, .hash = try old_log.prefixHash(last) };
                const registered = try peer_routes.mount(&old);
                defer registered.unmount() catch unreachable;
                const donor: SuccessorPeer.HandoffClient = .{
                    .group = successor_group,
                    .epoch = 1,
                    .donor = cfg.node,
                    .receiver = cfg.node,
                    .expected_incarnation = binding.metadata_incarnation,
                    .key = old_config.handoffKey(old.config.key, cfg.node),
                    .endpoint = app.raft.transport.Routes.quepaxa_peer,
                    .transport = peer_routes.executor(),
                    .max_bytes = 4096,
                    .timeout_ms = 2000,
                };
                // A valid placement for the same voter ID and store ID on a
                // different physical root cannot borrow the reserved plan.
                var wrong_root = successor_options;
                wrong_root.authority.local_root.root_incarnation += 1;
                wrong_root.authority.local_root.root_public_key[0] ^= 1;
                wrong_root.authority.assignment.genesis.members = &.{wrong_root.authority.local_root};
                try wrong_root.authority.requireLocalRoot(cfg.node);
                try std.testing.expectError(error.WrongReplicaPlacement, Replica.stageSuccessor(&successor_host, wrong_root, .{
                    .plan = plan,
                    .cut = successor_cut.?,
                    .predecessor = donor,
                    .max_replay_entries = 2,
                }));
                try std.testing.expectError(error.FileNotFound, dir.dir.access(std.testing.io, "successor-83-epoch-2", .{}));
                try std.testing.expectError(error.ApplyBudgetExhausted, Replica.openSuccessor(&successor_host, &peer_routes, successor_options, .{
                    .plan = plan,
                    .cut = successor_cut.?,
                    .predecessor = donor,
                    .max_replay_entries = 1,
                }));
                try std.testing.expect(!successor_host.groups.contains(successor_group));
                const prepared = try Replica.stageSuccessor(&successor_host, successor_options, .{
                    .plan = plan,
                    .cut = successor_cut.?,
                    .predecessor = donor,
                    .max_replay_entries = 1,
                });
                defer prepared.deinit();
                try std.testing.expectEqual(last, try prepared.appliedIndex());
                try std.testing.expect(!successor_host.groups.contains(successor_group));
                try std.testing.expectEqual(successor_cut.?, (try donor.handoffInfo(a)).anchor);
            }
            var wrong_plan = plan;
            var different_predecessor = local_root;
            different_predecessor.root_incarnation += 1;
            different_predecessor.root_public_key[0] ^= 1;
            wrong_plan.predecessor = &.{different_predecessor};
            try std.testing.expectError(error.WrongSuccessor, Replica.openSuccessor(&successor_host, &peer_routes, successor_options, .{
                .plan = wrong_plan,
                .cut = successor_cut.?,
                .max_replay_entries = 0,
            }));
            try std.testing.expect(!successor_host.groups.contains(successor_group));
            const readiness = @import("metadata/quepaxa_successor_plan.zig");
            const ready = try readiness.ReadyCut.init(plan, .{ .index = successor_cut.?.index, .hash = successor_cut.?.hash });
            successor_options.authority.assignment.intent.record.metadata_version = 2;
            successor_options.authority.assignment.successor = .{ .plan = plan, .ready = ready };
            try std.testing.expectError(error.WrongReplicaPlacement, Replica.open(&successor_host, &peer_routes, successor_options));
            var stale = successor_cut.?;
            stale.index += 1;
            try std.testing.expectError(error.WrongReplicaPlacement, Replica.stageSuccessor(&successor_host, successor_options, .{
                .plan = plan,
                .cut = stale,
                .max_replay_entries = 0,
            }));
            const successor = try Replica.stageSuccessor(&successor_host, successor_options, .{
                .plan = plan,
                .cut = successor_cut.?,
                .max_replay_entries = 0,
            });
            defer successor.deinit();
            const successor_route: qp.wire.Route = .{ .group = successor_group, .epoch = plan.predecessor_epoch + 1, .node = cfg.node };
            try std.testing.expect(!successor_host.groups.contains(successor_group));
            try std.testing.expect(!peer_routes.entries.contains(successor_route));
            try std.testing.expectError(error.ReplicaNotServing, successor.startFollowing());
            try std.testing.expectEqual(successor_cut.?.index, try successor.appliedIndex());
            try std.testing.expectEqual(@as(?u64, 1), try successor.log.receipt(983, Log.digest(983, "")));
            var other_root = signer;
            other_root.root_incarnation += 1;
            try std.testing.expectError(error.WrongReplicaRoot, successor.signSuccessorReadiness(other_root));
            const receipt = try successor.signSuccessorReadiness(signer);
            const evidence: readiness.Readiness = .{
                .ready = ready,
                .receipts = &.{receipt},
            };
            try evidence.verify(plan);
            {
                const occupied = try peer_routes.mount(&successor.peer);
                defer occupied.unmount() catch unreachable;
                try std.testing.expectError(error.PeerAlreadyMounted, successor.publishServing(&peer_routes));
                try std.testing.expect(!successor_host.groups.contains(successor_group));
            }
            try successor.publishServing(&peer_routes);
            try std.testing.expect(successor_host.groups.contains(successor_group));
            try std.testing.expect(peer_routes.entries.contains(successor_route));
            try std.testing.expectError(error.ReplicaAlreadyOpen, successor.publishServing(&peer_routes));
            if (pass == 0) {
                try dir.dir.access(std.testing.io, "quepaxa-data-admitted-83-epoch-2", .{});
                const lost_root = try std.fs.path.join(a, &.{ root, "lost-successor-83" });
                defer a.free(lost_root);
                var lost = successor_options;
                lost.root = lost_root;
                try std.testing.expectError(error.MissingReplicaLog, Replica.openSuccessor(&successor_host, &peer_routes, lost, .{
                    .plan = plan,
                    .cut = successor_cut.?,
                    .max_replay_entries = 0,
                }));
                try std.testing.expectError(error.FileNotFound, dir.dir.access(std.testing.io, "lost-successor-83", .{}));
            }
        }
        if (protocol_only and pass != 0) {
            const protocol = @import("common/data_raft_protocol.zig");
            options.peer.statement_profile = protocol.mounted_timeline_profile;
            options.peer.statement_install_format = protocol.statement_install_format;
            var predecessor = options;
            predecessor.peer.statement_profile = protocol.statement_v1_profile;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, Replica.open(&table_host, &peer_routes, predecessor));
            predecessor.peer.statement_profile = protocol.mounted_timeline_profile;
            predecessor.peer.decoder_version = protocol.mounted_timeline_batch_floor - 1;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, Replica.open(&table_host, &peer_routes, predecessor));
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

                // Park the real increment after decision but before application.
                // Its peer mutex must not serialize the other shard's write or read.
                const io = std.testing.io;
                const request = app.raft.transport.HttpRequest{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .headers = headers, .body = increment, .timeout_ms = 30_000 };
                gate.armed.store(true, .release);
                var writing = try io.concurrent(execute, .{ a, &api, request });
                var joined = false;
                defer if (!joined) {
                    gate.release.set(io);
                    if (writing.await(io)) |response| {
                        var abandoned = response;
                        abandoned.deinit(a);
                    } else |_| {}
                };
                try gate.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } });
                const parked = std.Io.Clock.now(.awake, io);
                try std.testing.expectEqual(before + 1, gate.index);
                var routes = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, "docs", null)) orelse return error.TableNotFound;
                defer routes.deinit(a);
                const sibling_fence = routes.fenceForRoute(routes.resolveRouteForKey("zulu").?);
                try std.testing.expectEqual(second_cfg.group, sibling_fence.route.group_id);
                try table_host.batcher().batchGroupRoutedWithCancellation(a, sibling_fence, "docs", .{
                    .writes = &.{.{ .key = "zulu", .value = "{\"count\":22}" }},
                    .sync_level = .write,
                    .source_producer = .ordinary,
                }, .none);
                try table_host.readSafetyBarrier().waitReadSafe(second_cfg.group, "during-sibling-apply");
                try std.testing.expectEqual(@as(u64, 2), try second_replica.appliedIndex());
                const elapsed = parked.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds();
                try std.testing.expect(elapsed < 10_000);
                try io.sleep(.fromMilliseconds(@intCast(10_000 - elapsed)), .awake);
                gate.release.set(io);
                joined = true;
                var first = try writing.await(io);
                defer first.deinit(a);
                try std.testing.expectEqual(@as(u16, 201), first.status);
                try std.testing.expectEqual(before + 1, try sink.appliedIndex(cfg.group));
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
        // Both peers share one table owner. Recovery needs an immutable
        // assignment per checkpoint, even before publishing the mount.
        const checkpoint = &second_replica.application_binding;
        const placement = try checkpoint.placementFor(second_cfg.group, second_cfg.epoch, right_fence);
        try std.testing.expectEqual(local_root.root_incarnation, placement.root);
        try std.testing.expectEqual(local_root.store_id, placement.store);
        try std.testing.expectEqual(second_cfg.node, placement.node);
        try std.testing.expectEqual(options.authority.assignment.intent.record.replica_id, placement.replica);
        try std.testing.expectEqual(options.authority.assignment.intent.record.metadata_version, placement.version);
        try std.testing.expectError(error.InvalidTimelineOwner, checkpoint.placementFor(cfg.group, cfg.epoch, right_fence));
        try std.testing.expectError(error.InvalidTimelineOwner, checkpoint.placementFor(second_cfg.group, second_cfg.epoch + 1, right_fence));
        if (protocol_only and pass != 0) {
            var descriptor = try bound.owner.loadDescriptorWithDeadline(a, second_cfg.group, binding.table, null);
            defer descriptor.deinit(a);
            const request = mounted.TableHost.StatementRead{
                .owner = bound.owner,
                .table = binding.table,
                .descriptor = descriptor,
                .fence = right_fence,
                .participant = null,
                .deadline_ns = std.math.maxInt(u64),
            };
            if (pass == 2) {
                const prior = before_restart.?;
                try std.testing.expectError(error.InvalidTableTransitionFence, table_host.observeBaseline(request));
                try std.testing.expectError(error.InvalidTableTransitionFence, table_host.observeDrainedBaseline(request, @splat(43)));
                const cold = try table_host.observeDrainedBaseline(request, @splat(41));
                try std.testing.expectEqual(@import("common/data_raft_protocol.zig").mounted_timeline_batch_floor, cold.batch_protocol);
                try std.testing.expectEqualDeep(prior.authority, cold.authority);
                try std.testing.expectEqualDeep(prior.hash, cold.hash);
                try std.testing.expectEqual(prior.index, cold.index);
                try std.testing.expectEqual(prior.primary_root, cold.primary_root);
                try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, cold));
                try std.testing.expectError(error.TopologyChanged, second_replica.mount.claimWork(6, .none));
                try std.testing.expectEqual(cold.index, second_replica.log.committed);
                return;
            }
            const recovered = try table_host.observeBaseline(request);
            const old = before_restart.?;
            try std.testing.expectEqual(@as(u64, 5), recovered.index);
            try std.testing.expectEqualDeep(old.hash, recovered.hash);
            try std.testing.expectEqualDeep(old.authority, recovered.authority);
            try std.testing.expectEqual(old.primary_root, recovered.primary_root);
            try std.testing.expectEqual(old.batch_protocol, recovered.batch_protocol);
            try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, old));
            try std.testing.expectEqualDeep(recovered, try table_host.ensureBaselineProtocol(request, recovered));
            try std.testing.expectEqual(recovered.index, try second_replica.appliedIndex());

            // Transfer work after recovery. The new holder must not
            // reinstall the barrier or accept its predecessor's handle.
            const holder = try second_replica.mount.claimWork(recovered.authority.work.generation, .none);
            try std.testing.expectEqual(recovered.index + 1, holder.generation);
            try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, recovered));
            const replaced = try table_host.observeBaseline(request);
            try std.testing.expectEqualDeep(holder, replaced.authority.work);
            try std.testing.expectEqualDeep(replaced, try table_host.ensureBaselineProtocol(request, replaced));
            try std.testing.expectEqual(holder.generation, try second_replica.appliedIndex());

            // Model a committed migration while the old route is still
            // visible. Both the work claim and a stale writer must stop
            // before consensus can choose another legacy entry.
            const drain = @import("data/statement_route.zig").Drain{
                .group = second_cfg.group,
                .table_id = binding.table_id,
                .logical = @splat(41),
                .preparation = @splat(42),
            };
            const bytes = try std.json.Stringify.valueAlloc(a, drain, .{});
            defer a.free(bytes);
            const entropy: std.Random.IoSource = .{ .io = std.testing.io };
            const drained = try second_replica.peer.submitAtPrefix(.{
                .config = second_replica.log.config,
                .cut = .{ .index = replaced.index, .hash = replaced.hash },
            }, 754, bytes, entropy.interface(), 128, &second_replica.checkpoint, 128);
            try std.testing.expectEqual(replaced.index + 1, drained.cut.index);
            const held = try projection.observeMergeMembership(a, second_cfg.group);
            try std.testing.expectEqualDeep(drain.logical, held.statement_drain.?);
            try std.testing.expectError(error.TopologyChanged, second_replica.mount.claimWork(holder.generation, .none));
            try std.testing.expectError(error.TopologyChanged, table_host.batcher().batchGroupRoutedWithCancellation(a, right_fence, "docs", .{
                .writes = &.{.{ .key = "zulu", .value = "{\"count\":25}" }},
                .sync_level = .write,
                .source_producer = .ordinary,
            }, .none));
            try std.testing.expectEqual(drained.cut.index, second_replica.log.committed);
            try std.testing.expectEqual(drained.cut.index, try second_replica.appliedIndex());
            before_restart = try table_host.observeDrainedBaseline(request, drain.logical);
            continue;
        }
        var wrong_metadata = right_fence;
        wrong_metadata.metadata_incarnation = @as([32]u8, @splat(94));
        try std.testing.expectError(error.InvalidTimelineOwner, checkpoint.placementFor(second_cfg.group, second_cfg.epoch, wrong_metadata));
        try std.testing.expectError(error.TopologyChanged, table_host.batcher().batchGroupRoutedWithCancellation(a, right_fence, "docs", .{ .deletes = &.{"abc"}, .source_producer = .ordinary }, .none));
        var activated = right_fence;
        activated.statement_timeline = try app.metadata.table_manager.TableRecord.StatementTimeline.derive(binding.metadata_incarnation, binding.table_id, 1);
        try std.testing.expectError(error.TopologyChanged, table_host.batcher().batchGroupRoutedWithCancellation(a, activated, "docs", .{ .deletes = &.{"zulu"}, .source_producer = .ordinary }, .none));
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
        // A valid quorum checkpoint cannot manufacture a native timeline
        // for this legacy placement, including after reopening its WAL.
        {
            var descriptor = try bound.owner.loadDescriptorWithDeadline(a, cfg.group, binding.table, null);
            defer descriptor.deinit(a);
            var left = routing.fenceForRoute(routing.resolveRouteForKey("abc").?);
            left.statement_timeline = activated.statement_timeline;
            const before = try peer.captureFrozenPrefix(&sink);
            try std.testing.expectError(error.MissingTimelineBaseline, table_host.observeStatement(.{
                .owner = bound.owner,
                .table = binding.table,
                .descriptor = descriptor,
                .fence = left,
                .participant = null,
                .deadline_ns = std.math.maxInt(u64),
            }));
            try std.testing.expectEqualDeep(before, try peer.captureFrozenPrefix(&sink));
        }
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
            try std.testing.expectEqual(@as(u64, 3), try second_replica.appliedIndex());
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
        try std.testing.expectEqual(@as(u64, if (pass == 0) 3 else 5), try second_replica.appliedIndex());
        if (pass == 0) {
            try std.testing.expectError(error.ShardWorkChanged, second_replica.mount.acquireWork(.none));
            const token = try second_replica.mount.claimWork(0, .none);
            try std.testing.expectEqual(@as(u64, 4), token.generation);
            try std.testing.expectEqualDeep(token, try second_replica.mount.claimWork(0, .none));
            {
                const timeline_protocol = @import("common/data_raft_protocol.zig");
                var descriptor = try bound.owner.loadDescriptorWithDeadline(a, second_cfg.group, binding.table, null);
                defer descriptor.deinit(a);
                var request = mounted.TableHost.StatementRead{
                    .owner = bound.owner,
                    .table = binding.table,
                    .descriptor = descriptor,
                    .fence = right_fence,
                    .participant = null,
                    .deadline_ns = std.math.maxInt(u64),
                };
                try std.testing.expectError(error.ApplicationDecoderUnavailable, table_host.observeBaseline(request));
                second_replica.peer.config.statement_profile = timeline_protocol.mounted_timeline_profile;
                try std.testing.expectError(error.ApplicationDecoderUnavailable, table_host.observeBaseline(request));
                second_replica.peer.config.statement_install_format = timeline_protocol.statement_install_format;
                second_replica.peer.config.statement_profile = timeline_protocol.statement_v1_profile;
                try std.testing.expectError(error.ApplicationDecoderUnavailable, table_host.observeBaseline(request));
                second_replica.peer.config.statement_profile = timeline_protocol.mounted_timeline_profile;
                second_replica.peer.config.decoder_version = timeline_protocol.mounted_timeline_batch_floor - 1;
                try std.testing.expectError(error.ApplicationDecoderUnavailable, table_host.observeBaseline(request));
                second_replica.peer.config.decoder_version = mounted.decoder_version;
                const cut = try table_host.observeBaseline(request);
                try std.testing.expectEqualDeep(placement, cut.placement);
                try std.testing.expectEqualDeep(token, cut.authority.work);
                try std.testing.expectEqualDeep(try second_cfg.enrollmentIdentity(), cut.enrollment);
                try std.testing.expectEqual(@as(u64, 4), cut.index);
                try std.testing.expect(cut.predecessor < cut.index);
                try std.testing.expectEqual(cut.index, try second_replica.appliedIndex());
                if (protocol_only) {
                    var stale = cut;
                    stale.mount_generation +%= 1;
                    try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, stale));
                    stale = cut;
                    stale.hash[0] ^= 1;
                    try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, stale));
                    try std.testing.expectEqual(cut.index, try second_replica.appliedIndex());
                    stale = cut;
                    stale.batch_protocol = timeline_protocol.mounted_timeline_batch_floor;
                    try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, stale));
                    const advanced = try table_host.ensureBaselineProtocol(request, cut);
                    try std.testing.expectEqual(timeline_protocol.mounted_timeline_batch_floor, advanced.batch_protocol);
                    try std.testing.expectEqual(cut.index + 1, advanced.index);
                    try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, cut));
                    const recovered = try table_host.observeBaseline(request);
                    try std.testing.expectEqualDeep(advanced, try table_host.ensureBaselineProtocol(request, recovered));
                    try std.testing.expectEqual(advanced.index, try second_replica.appliedIndex());
                    before_restart = advanced;
                    continue;
                }
                request.fence = wrong_metadata;
                try std.testing.expectError(error.InvalidTimelineOwner, table_host.observeBaseline(request));
                request.fence = activated;
                try std.testing.expectError(error.InvalidTimelineOwner, table_host.observeBaseline(request));
            }
            // Stop between the raw projection and native application. The
            // cold host must accept the one exact pending projection and
            // finish the still-unapplied write through its shared checkpoint.
            try table_host.batcher().batchGroupRoutedWithCancellation(a, right_fence, "docs", .{
                .writes = &.{.{ .key = "zulu", .value = "{\"count\":24}" }},
                .sync_level = .propose,
                .source_producer = .ordinary,
            }, .none);
            const decided = (try second_replica.log.next(a, 4)) orelse return error.MissingDecision;
            defer decided.content.deinit(a);
            const entry = @import("quepaxa/apply.zig").committedEntry(decided);
            const payload = try sm.encodeCommittedEntries(a, &.{entry});
            defer a.free(payload);
            try projection.applyBatch(second_cfg.group, entry.index, payload);
            try std.testing.expectEqual(@as(u64, 4), try second_replica.appliedIndex());
        } else {
            try second_replica.startFollowing();
            const suspended = try second_replica.mount.acquireWork(.none);
            try std.testing.expectEqual(@as(u64, 4), suspended.generation);
            // Recover an unobserved claim reply across reopen and a later
            // row. The previous generation identifies the original claim.
            try std.testing.expectEqualDeep(suspended, try second_replica.mount.claimWork(0, .none));
            try std.testing.expectEqual(@as(u64, 5), try second_replica.appliedIndex());
            const replacement = try second_replica.mount.claimWork(suspended.generation, .none);
            try std.testing.expectEqual(@as(u64, 6), replacement.generation);
            try std.testing.expectEqualDeep(replacement, try second_replica.mount.claimWork(suspended.generation, .none));
            try std.testing.expectError(error.ShardWorkChanged, second_replica.mount.claimWork(0, .none));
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
                    try replica.mount.batchOwned(alloc, route, replica.mount.binding.table, batch, .none, token);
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

            {
                try dir.dir.createDirPath(std.testing.io, "group-85");
                var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, root, split_group, cfg.node);
                defer layout.deinit(a);
                var split_options = options;
                split_options.root = layout.root_dir;
                split_options.mode = .provision;
                split_options.binding = split_binding;
                split_options.authority.assignment.genesis.group_id = split_group;
                split_options.authority.assignment.genesis.table_id = split_binding.table_id;
                split_options.authority.assignment.intent.record.group_id = split_group;
                split_options.split_authority = .{
                    .ptr = &fixture,
                    .vtable = &.{ .status = Catalog.status, .free_admin_snapshot = Catalog.free, .linearizable_snapshot = Catalog.linearizable },
                };
                const initial_split_replica = try Replica.open(&table_host, &peer_routes, split_options);
                var initial_alive = true;
                defer if (initial_alive) initial_split_replica.deinit();
                try initial_split_replica.startFollowing();
                var full = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, split_binding.table, null)) orelse return error.TableNotFound;
                defer full.deinit(a);
                const route = full.fenceForRoute(full.resolveRouteForKey("middle").?);
                const assigned = try initial_split_replica.mount.claimWork(0, .none);
                const owner = try initial_split_replica.mount.claimWork(assigned.generation, .none);
                var initial_write = try worker_io.concurrent(Publisher.run, .{ initial_split_replica, a, route, publish, owner });
                try initial_write.await(worker_io);
                var records = [_]app.metadata.SplitTransitionRecord{.{
                    .transition_id = 145,
                    .attempt_epoch = 1,
                    .source_group_id = split_group,
                    .destination_group_id = 86,
                    .split_key = "middle",
                    .table_contract = .{
                        .table_id = split_binding.table_id,
                        .table_name = split_binding.table,
                        .indexes_json = "{}",
                        .source_identity = .{ .shard_id = split_group, .range_id = split_group },
                        .target_identity = .{ .shard_id = split_group, .range_id = split_group },
                    },
                }};
                snapshot.split_transitions = &records;
                defer snapshot.split_transitions = &.{};
                const Split = struct {
                    fn submit(table: *mounted.TableHost, alloc: std.mem.Allocator, fence: app.metadata_api.CatalogRouteFence, command: app.db.types.SplitTransitionMutation, token: mounted.WorkToken) !void {
                        try table.batchOwned(alloc, fence, "split_fixture", .{ .split_transition = command }, .none, token);
                    }
                };
                var prepare: app.db.types.SplitTransitionMutation = .{
                    .kind = .prepare,
                    .transition_id = records[0].transition_id,
                    .attempt_epoch = records[0].attempt_epoch,
                    .destination_group_id = records[0].destination_group_id,
                    .split_key = records[0].split_key.?,
                };
                try std.testing.expectError(error.UnsupportedTableCommand, table_host.batcher().batchGroupRoutedWithCancellation(a, route, split_binding.table, .{ .split_transition = prepare }, .none));
                try std.testing.expectError(error.ShardWorkChanged, Split.submit(&table_host, a, route, prepare, assigned));
                var wrong = prepare;
                wrong.destination_group_id += 1;
                try std.testing.expectError(error.TopologyChanged, Split.submit(&table_host, a, route, wrong, owner));
                var start_split = prepare;
                start_split.kind = .start;
                try std.testing.expectError(error.SplitInProgress, Split.submit(&table_host, a, route, start_split, owner));
                var rollback = prepare;
                rollback.kind = .rollback;
                records[0].phase = .rolling_back;
                try std.testing.expectError(error.SplitInProgress, Split.submit(&table_host, a, route, rollback, owner));

                var cancel = prepare;
                cancel.kind = .cancel;
                const prior_index = try initial_split_replica.appliedIndex();
                const protocol = @import("common/data_raft_protocol.zig");
                // Use the old advertised decoder to prove that admission is
                // closed until this membership can activate cancellation.
                initial_split_replica.peer.config.decoder_version = protocol.batch_document_retirement_protocol_version;
                try std.testing.expectError(error.ApplicationDecoderUnavailable, Split.submit(&table_host, a, route, cancel, owner));
                try std.testing.expectEqual(prior_index, try initial_split_replica.appliedIndex());
                try std.testing.expectEqual(mounted.row_protocol, try projection.raftBatchProtocolVersionForRequest(split_group));
                initial_split_replica.peer.config.decoder_version = mounted.decoder_version;
                var canceling = try worker_io.concurrent(Split.submit, .{ &table_host, a, route, cancel, owner });
                try canceling.await(worker_io);
                const canceled_index = try initial_split_replica.appliedIndex();
                try std.testing.expectEqual(prior_index + 2, canceled_index);
                try std.testing.expectEqual(protocol.batch_split_cancel_protocol_version, try projection.raftBatchProtocolVersionForRequest(split_group));
                try Split.submit(&table_host, a, route, cancel, owner);
                try std.testing.expectEqual(canceled_index, try initial_split_replica.appliedIndex());

                initial_alive = false;
                initial_split_replica.deinit();
                split_options.mode = .recover;
                const split_replica = try Replica.open(&table_host, &peer_routes, split_options);
                defer split_replica.deinit();
                try split_replica.startFollowing();
                try std.testing.expectEqual(canceled_index, try split_replica.appliedIndex());
                try std.testing.expectEqualDeep(owner, try split_replica.mount.acquireWork(.none));
                var canceled = try projection.observeSplitControl(a, split_group);
                defer canceled.deinit(a);
                try std.testing.expect(canceled.state == null);
                try std.testing.expectEqual(.rolled_back, canceled.terminal.?.outcome);
                try std.testing.expectEqual(cancel.attempt_epoch, canceled.terminal.?.attempt_epoch);
                try std.testing.expectEqualStrings(cancel.split_key, canceled.terminal.?.split_key);
                var existing = (try bound.owner.readSource().lookupGroupLocal(a, split_group, split_binding.table, "zulu", .{}, .read_index)) orelse return error.MissingDocument;
                defer existing.deinit(a);
                try std.testing.expectEqualStrings("{\"count\":25}", existing.json);
                // A delayed source command authorized before cancellation
                // cannot recreate state even if a reader still has that cut.
                records[0].phase = .prepare;
                try Split.submit(&table_host, a, route, prepare, owner);
                try Split.submit(&table_host, a, route, start_split, owner);
                try std.testing.expectEqual(canceled_index, try split_replica.appliedIndex());

                var fill = try worker_io.concurrent(Publisher.run, .{ split_replica, a, route, app.db.types.BatchRequest{
                    .writes = &.{ .{ .key = "left", .value = "{\"count\":1}" }, .{ .key = "omega", .value = "{\"count\":2}" } },
                    .source_producer = .ordinary,
                }, owner });
                try fill.await(worker_io);
                records[0].attempt_epoch += 1;
                records[0].transition_id += 1;
                prepare.attempt_epoch = records[0].attempt_epoch;
                prepare.transition_id = records[0].transition_id;
                start_split = prepare;
                start_split.kind = .start;
                rollback = prepare;
                rollback.kind = .rollback;
                var preparing = try worker_io.concurrent(Split.submit, .{ &table_host, a, route, prepare, owner });
                try preparing.await(worker_io);
                var prepared = try projection.observeSplitControl(a, split_group);
                defer prepared.deinit(a);
                try std.testing.expectEqual(.prepare, prepared.state.?.phase);
                const prepare_index = try split_replica.appliedIndex();
                try Split.submit(&table_host, a, route, prepare, owner);
                try std.testing.expectEqual(prepare_index, try split_replica.appliedIndex());

                records[0].phase = .bootstrap_peer;
                var starting = try worker_io.concurrent(Split.submit, .{ &table_host, a, route, start_split, owner });
                try starting.await(worker_io);
                var started = try projection.observeSplitControl(a, split_group);
                defer started.deinit(a);
                try std.testing.expectEqual(.splitting, started.state.?.phase);
                try std.testing.expectError(error.TopologyChanged, table_host.batcher().batchGroupRoutedWithCancellation(a, route, split_binding.table, publish, .none));

                var first_read = try worker_io.concurrent(mounted.TableHost.splitSourcePage, .{ &table_host, a, route, records[0], null, @as(usize, 1), .{}, owner });
                var first_page = try first_read.await(worker_io);
                defer first_page.deinit(a);
                try std.testing.expectEqual(try split_replica.appliedIndex(), first_page.index);
                try std.testing.expectEqualStrings("middle", first_page.handoff.byte_range.start);
                try std.testing.expectEqual(records[0].destination_group_id, first_page.handoff.split_state.new_shard_id);
                try std.testing.expectEqual(@as(usize, 1), first_page.rows.entries.len);
                try std.testing.expectEqualStrings("omega", first_page.rows.entries[0].key);
                try std.testing.expect(!first_page.rows.exhausted);
                const cursor: mounted.SplitSourceCursor = .{ .index = first_page.index, .after_key = first_page.rows.entries[0].key };
                try std.testing.expectError(error.InvalidBatchRequest, table_host.splitSourcePage(a, route, records[0], .{ .index = first_page.index, .after_key = "left" }, 1, .{}, owner));
                var next_read = try worker_io.concurrent(mounted.TableHost.splitSourcePage, .{ &table_host, a, route, records[0], @as(?mounted.SplitSourceCursor, cursor), @as(usize, 1), .{}, owner });
                var next_page = try next_read.await(worker_io);
                defer next_page.deinit(a);
                try std.testing.expectEqual(first_page.index, next_page.index);
                try std.testing.expectEqual(first_page.handoff.base_delta_sequence, next_page.handoff.base_delta_sequence);
                try std.testing.expectEqual(@as(usize, 1), next_page.rows.entries.len);
                try std.testing.expectEqualStrings("zulu", next_page.rows.entries[0].key);
                const end_cursor: mounted.SplitSourceCursor = .{ .index = next_page.index, .after_key = next_page.rows.entries[0].key };
                var end_read = try worker_io.concurrent(mounted.TableHost.splitSourcePage, .{ &table_host, a, route, records[0], @as(?mounted.SplitSourceCursor, end_cursor), @as(usize, 1), .{}, owner });
                var end_page = try end_read.await(worker_io);
                defer end_page.deinit(a);
                try std.testing.expectEqual(@as(usize, 0), end_page.rows.entries.len);
                try std.testing.expect(end_page.rows.exhausted);
                const later_owner = try split_replica.mount.claimWork(owner.generation, .none);
                try std.testing.expectError(error.ShardWorkChanged, table_host.splitSourcePage(a, route, records[0], cursor, 1, .{}, owner));
                try std.testing.expectError(error.PrefixChanged, table_host.splitSourcePage(a, route, records[0], cursor, 1, .{}, later_owner));

                records[0].phase = .rolling_back;
                var rolling = try worker_io.concurrent(Split.submit, .{ &table_host, a, route, rollback, later_owner });
                try rolling.await(worker_io);
                var rolled_back = try projection.observeSplitControl(a, split_group);
                defer rolled_back.deinit(a);
                try std.testing.expect(rolled_back.state == null);
                try std.testing.expectEqual(.rolled_back, rolled_back.terminal.?.outcome);
                const rollback_index = try split_replica.appliedIndex();
                try Split.submit(&table_host, a, route, rollback, later_owner);
                try std.testing.expectEqual(rollback_index, try split_replica.appliedIndex());
                try std.testing.expectError(error.TopologyChanged, Split.submit(&table_host, a, route, prepare, later_owner));
                var resumed = try worker_io.concurrent(Publisher.run, .{ split_replica, a, route, publish, later_owner });
                try resumed.await(worker_io);
                try std.testing.expectEqual(rollback_index + 1, try split_replica.appliedIndex());
            }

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

                const Stage = enum {
                    reject_publication,
                    stage_image,
                    resume_checkpoint,
                    open_checkpoint,
                    reopen_after_write,
                };

                fn stage(target: []const u8, catalog_source: app.public_api.table_catalog.CatalogSource, node: u64, shard_binding: mounted.Binding, signed: *const returns.Draft, approval: Handoff.Authorization, seals: []const Handoff.Receipt, phase: Stage, return_fence: app.metadata_api.CatalogRouteFence, replay_batch: app.db.types.BatchRequest) !void {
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
                    if (phase != .reopen_after_write) {
                        var target_projection = try host.DataApplyStore.init(a, .{ .root_dir = target, .native_source_delegate = true, .context = target_bound.context.handle });
                        defer target_projection.deinit();
                        target_apply.topology_apply_store = &target_projection;
                        target_projection.native_snapshot_delegate = target_apply.nativeSnapshotDelegate();

                        const WalState = app.raft.storage.WalReplicaState;
                        var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, target, signed.plan.target_group, node);
                        defer layout.deinit(a);
                        if (phase == .reject_publication) {
                            const source_catalog: *Catalog = @ptrCast(@alignCast(catalog_source.ptr));
                            source_catalog.reject_publication.store(true, .release);
                            defer source_catalog.reject_publication.store(false, .release);
                            try std.testing.expectError(error.CatalogChanged, target_apply.stageNativeRaftReturn(node, shard_binding, signed.plan, approval, seals, signed.image(), signed.receipts));
                            try std.testing.expectError(error.RaftReplicaSealed, WalState.init(a, layout, .{}));
                            return;
                        }
                        const snapshot_store = @import("raft/storage/snapshot_payload_store.zig");
                        const prepared = try @import("data/native_raft_return.zig").derive(a, signed.plan, approval.plan_digest, signed.image(), signed.receipts);
                        defer prepared.deinit(a);
                        if (phase == .stage_image) {
                            // Persist the native image and sidecar, leaving only
                            // the plan guard in the WAL at this restart boundary.
                            const Bundle = @import("data/native_raft_return.zig").Bundle;
                            const bundle_path = try std.fs.path.join(a, &.{ target, "signed-return" });
                            defer a.free(bundle_path);
                            const cwd = std.Io.Dir.cwd();
                            try cwd.createDirPath(io, bundle_path);
                            var bundle_dir = try cwd.openDir(io, bundle_path, .{});
                            defer bundle_dir.close(io);
                            const envelope = try std.json.Stringify.valueAlloc(a, Bundle.Metadata{
                                .target_group = group,
                                .seals = seals,
                                .receipts = signed.receipts,
                            }, .{});
                            defer a.free(envelope);
                            try bundle_dir.writeFile(io, .{ .sub_path = "return.json", .data = envelope });
                            try bundle_dir.writeFile(io, .{ .sub_path = "snapshot.bin", .data = signed.image().bytes });
                            if (signed.image().manifest.len != 0)
                                try bundle_dir.writeFile(io, .{ .sub_path = "snapshot-manifest.bin", .data = signed.image().manifest });
                            var bundle = try Bundle.open(a, io, bundle_path);
                            defer bundle.deinit();
                            try std.testing.expectEqual(group, bundle.metadata.target_group);
                            try signed.plan.verifyImage(approval, bundle.metadata.seals, bundle.image, bundle.metadata.receipts);

                            try target_apply.write_source.installNativeRaftSnapshotGroupLocal(a, target_projection.handle.?, group, signed.plan.cut, prepared.image.bytes);
                            _ = try snapshot_store.writeArtifactWithReceipt(a, io, layout.snapshot_dir, signed.plan.cut, prepared.term, prepared.image);
                            return;
                        }
                        if (phase == .resume_checkpoint) {
                            try std.testing.expectError(error.RaftReplicaSealed, WalState.init(a, layout, .{}));
                            try std.testing.expectError(error.IncompleteHandoff, WalState.initReturningImage(
                                a,
                                target,
                                node,
                                .{},
                                signed.plan,
                                approval.plan_digest,
                                @import("data/raft_return_writer.zig").nativeApplication(&target_projection),
                            ));
                            const staged_payload = try snapshot_store.validateWithReceipt(a, io, layout.snapshot_dir, signed.plan.cut, prepared.term);
                            try std.testing.expect(staged_payload.matchesImage(prepared.image.bytes, prepared.image.manifest));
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
                        const persisted = try snapshot_store.readAlloc(a, io, layout.snapshot_dir, signed.plan.cut, prepared.term);
                        defer a.free(persisted);
                        try std.testing.expectEqualSlices(u8, prepared.image.bytes, persisted);

                        if (phase != .open_checkpoint) return;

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
                    if (phase == .open_checkpoint) {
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
                    if (phase == .reopen_after_write) {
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
            for ([_]Receiver.Stage{ .reject_publication, .stage_image, .resume_checkpoint, .open_checkpoint, .reopen_after_write }) |phase| {
                var receiving = try worker_io.concurrent(Receiver.stage, .{ target_root, catalog, cfg.node, return_binding, &draft, authorization, &.{seal}, phase, full_fence, publish });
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
            try std.testing.expectEqual(@import("common/data_raft_protocol.zig").batch_document_retirement_protocol_version, try projection.raftBatchProtocolVersionForRequest(second_cfg.group));
            var receipt_row = (try bound.owner.readSource().lookupGroupLocal(a, second_cfg.group, "docs", "", FkRead.publication.options(.{}), .read_index)) orelse return error.MissingDocument;
            defer receipt_row.deinit(a);
            var status = try std.json.parseFromSlice(sources.storage_db_relational_integrity_generation_admission.OwnerStatus, a, receipt_row.json, .{});
            defer status.deinit();
            try std.testing.expect(physical_fence.eql(status.value.fence.?));
            try std.testing.expect(status.value.source_fence_receipt != null);
        }
    }
}

test "QuePaxa two mounted groups recover a decision after coordinator replacement" {
    try runMountedRecovery(false);
}

test "QuePaxa two mounted groups expire an orphaned prepare after coordinator replacement" {
    try runMountedRecovery(true);
}

fn runMountedRecovery(expire: bool) !void {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.recoverGroups, .{ io, dir.dir, root, expire });
    try scenario.await(io);
}

test "QuePaxa shard work transfers between voters after a durable statement drain" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.run, .{ io, dir.dir, root, true });
    try scenario.await(io);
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
    if (@import("antfly_platform").env.getenvSlice("ANTFLY_TEST_NATIVE_RETURN_FIXTURE")) |fixture| {
        var scenario = try io.concurrent(QuePaxaWorkHandoff.prepareLiveFixtureRoots, .{ io, fixture });
        return scenario.await(io);
    }
    var scenario = try io.concurrent(QuePaxaWorkHandoff.run, .{ io, dir.dir, root, false });
    try scenario.await(io);
}

test "QuePaxa online merge rejects a receiver mutation from a previous worker" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runMergeReceiver, .{ io, dir.dir, root });
    try scenario.await(io);
}

test "QuePaxa online merge reopens a retained donor and fences release" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runRetainedMergeDonor, .{ io, dir.dir, root });
    try scenario.await(io);
}

test "QuePaxa split destination voters keep data private across reopen" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runHiddenSplit, .{ io, dir.dir, root });
    try scenario.await(io);
}

test "QuePaxa hosted split source uses fenced transition actions" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runHostedSplitSource, .{ io, dir.dir, root });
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
        revision: u64 = 0,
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

        fn decisionAdmission(ptr: *anyopaque, req: app.metadata_api.DecisionAdmissionRequest, budget: app.public_api.table_catalog.RoutingBudget) !app.metadata_api.DecisionAdmission {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try budget.checkpoint();
            var routes = try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, self.source(), req.table_name, budget.deadline_ns) orelse return error.TableNotFound;
            defer routes.deinit(a);
            try app.public_api.table_catalog.validateTransactionTopologyStableSnapshot(&self.snapshot, self.snapshot.tables[0]);
            const route = for (routes.ranges) |range| {
                if (req.route_check) |check| if (check.route.group_id != range.group_id) continue;
                break routes.routeForRange(range);
            } else return error.TopologyChanged;
            const current = routes.fenceForRoute(route);
            return .{
                .stable = current.table_id == req.table_id and (if (req.route_check) |check| check.matches(current.topology_epoch, current.statement_timeline, route) else true),
                .route_checked = req.route_check != null,
                .metadata_group_id = current.metadata_group_id,
                .metadata_incarnation = current.metadata_incarnation,
                .catalog_revision = self.revision,
            };
        }

        fn point(ptr: *anyopaque, _: []const u8, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var snapshot = try Routing.routingSnapshot(ptr, deadline);
            snapshot.catalog_revision = self.revision;
            return snapshot;
        }

        fn validatePublication(ptr: *anyopaque, contract: app.metadata_api.CatalogPublicationContract) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return contract.matches(&self.snapshot);
        }

        fn status(ptr: *anyopaque) !app.metadata_api.MetadataStatus {
            return (try admin(ptr)).status;
        }

        fn linearizable(ptr: *anyopaque, context: app.public_api.operation.RequestContext) !?app.metadata_api.AdminSnapshot {
            try context.ensureActive();
            return try admin(ptr);
        }

        fn splitAuthority(self: *@This()) @import("api/http_server.zig").StatusSource {
            return .{ .ptr = self, .vtable = &.{ .status = status, .free_admin_snapshot = free, .linearizable_snapshot = linearizable } };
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
                .decision_admission = decisionAdmission,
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
            return self.initScoped(io, dir, parent, network, catalog, index, null, null);
        }

        fn initScoped(self: *@This(), io: std.Io, dir: std.Io.Dir, parent: []const u8, network: *Network, catalog: CatalogSource, index: usize, split: ?mounted.SplitBinding, split_authority: ?@import("api/http_server.zig").StatusSource) !void {
            return self.initWithSplitPublication(io, dir, parent, network, catalog, index, split, split_authority, null);
        }

        fn initWithSplitPublication(self: *@This(), io: std.Io, dir: std.Io.Dir, parent: []const u8, network: *Network, catalog: CatalogSource, index: usize, split: ?mounted.SplitBinding, split_authority: ?@import("api/http_server.zig").StatusSource, publication: ?@import("metadata/quepaxa_split_cutover.zig").Publication) !void {
            const member = members[index];
            const local_group = if (split) |scope| scope.destination_group else group;
            const relative = try std.fmt.allocPrint(a, "voter-{d}/group-{d}", .{ member.node_id, local_group });
            defer a.free(relative);
            try dir.createDirPath(io, relative);
            self.root = try std.fs.path.join(a, &.{ parent, std.fs.path.dirname(relative).? });
            errdefer a.free(self.root);
            self.layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, self.root, local_group, member.node_id);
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
            self.port = .{ .network = network, .node = member.node_id };
            self.replica = try self.mountGroup(network, index, local_group, self.layout.root_dir, split, split_authority, publication);
            _ = self.bound.owner.withReadSafetyBarrier(self.table_host.readSafetyBarrier());
        }

        fn mountGroup(self: *@This(), network: *Network, index: usize, local_group: u64, path: []const u8, split: ?mounted.SplitBinding, split_authority: ?@import("api/http_server.zig").StatusSource, publication: ?@import("metadata/quepaxa_split_cutover.zig").Publication) !*Replica {
            const member = members[index];
            var replica_binding = binding;
            replica_binding.split_binding = split;
            try self.host.remember(local_group);
            const options: Replica.Options = .{
                .root = path,
                .mode = .provision,
                .admission_root = self.root,
                .authority = .{
                    .catalog = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation },
                    .assignment = .{
                        .genesis = .{ .table_id = binding.table_id, .group_id = local_group, .members = &members, .split_reservation = if (split) |scope| scope.reservation else null },
                        .split_owner = if (split) |scope| .{
                            .table_name = binding.table,
                            .start_key = "doc:m",
                            .end_key = "",
                            .identity = .{ .shard_id = scope.reservation.source_group_id, .range_id = scope.reservation.source_group_id },
                            .publication = publication,
                        } else null,
                        .intent = .{
                            .record = .{ .group_id = local_group, .replica_id = index + 1, .local_node_id = member.node_id, .bootstrap_mode = .quepaxa_genesis, .metadata_version = 1 },
                            .store_id = member.store_id,
                            .peer_node_ids = &.{ 1, 2, 3 },
                        },
                    },
                    .local_root = member,
                },
                .binding = replica_binding,
                .executor = self.port.executor(),
                .peer = .{ .key = @splat(71), .endpoints = @splat(transport.Routes.quepaxa_peer), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000, .statement_profile = @import("common/data_raft_protocol.zig").mounted_timeline_profile, .statement_install_format = @import("common/data_raft_protocol.zig").statement_install_format, .decoder_version = mounted.decoder_version },
                .apply = &self.apply,
                .projection = &self.projection,
                .split_authority = split_authority,
            };
            const opened = try Replica.open(self.table_host, &network.router, options);
            self.host.publish(local_group, opened, null);
            return opened;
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
            return self.expectRowInGroup(io, group, "doc", expected);
        }

        fn expectRowInGroup(self: *@This(), io: std.Io, group_id: u64, key: []const u8, expected: []const u8) !void {
            const start = std.Io.Clock.now(.awake, io);
            while (true) {
                const result = self.bound.owner.readSource().lookupGroupLocal(a, group_id, binding.table, key, .{}, .read_index) catch |err| switch (err) {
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

    fn runHostedSplitSource(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        const destination_group = 78;
        var ranges = [_]app.metadata.table_manager.RangeRecord{
            .{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "" },
            .{ .group_id = destination_group, .range_id = destination_group, .table_id = binding.table_id, .start_key = "doc:m", .doc_identity_shard_id = group, .doc_identity_range_id = group },
        };
        var transitions = [_]app.metadata.SplitTransitionRecord{.{
            .transition_id = 98,
            .attempt_epoch = 1,
            .source_group_id = group,
            .destination_group_id = destination_group,
            .split_key = "doc:m",
            .table_contract = .{
                .table_id = binding.table_id,
                .table_name = binding.table,
                .indexes_json = "{}",
                .source_identity = .{ .shard_id = group, .range_id = group },
                .target_identity = .{ .shard_id = group, .range_id = group },
            },
        }};
        var catalog_fixture = Catalog{ .snapshot = .{
            .status = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .metrics = .{} },
            .tables = &tables,
            .ranges = ranges[0..1],
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &transitions,
            .merge_transitions = &.{},
        } };
        const catalog = catalog_fixture.source();
        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.initScoped(io, dir, root, &network, catalog, index, null, catalog_fixture.splitAuthority());
            opened += 1;
        }
        var dispatcher: Dispatcher = undefined;
        try dispatcher.init(io, &voters[0], catalog);
        defer dispatcher.deinit();
        dispatcher.server.status_source = catalog_fixture.splitAuthority();
        const ops = dispatcher.server.localShardOperationAdapter();
        const record = &transitions[0];
        const before = try ops.observeSplit(record.*);
        try std.testing.expect(before.source_local_leader);
        try std.testing.expectEqual(@as(?app.shard.SplitPhase, null), before.status.source_split_phase);
        const token = try voters[0].table_host.acquireWork(group, .none);
        {
            var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
            defer routing.deinit(a);
            try voters[0].table_host.batcher().batchGroupRoutedWithCancellation(a, routing.fenceForRoute(routing.resolveRouteForKey("doc:z").?), binding.table, .{
                .writes = &.{ .{ .key = "doc:a", .value = "{}" }, .{ .key = "doc:z", .value = "{\"count\":7}" } },
            }, .none);
        }

        const source_voters: [3]u64 = .{ members[0].node_id, members[1].node_id, members[2].node_id };
        try std.testing.expectEqual(@as(?[3]u64, source_voters), voters[0].host.publicVoters(group, 1));
        try std.testing.expectEqual(@as(?[3]u64, null), voters[0].host.publicVoters(group, 2));
        const planning_db = dispatcher.server.localShardDbAdapter();
        const median = (try planning_db.fetchMedianKey(a, group)) orelse return error.MissingSplitKey;
        defer a.free(median);
        try std.testing.expect(std.mem.eql(u8, median, "doc:a") or std.mem.eql(u8, median, "doc:z"));
        network.isolated.store(members[0].node_id, .release);
        try std.testing.expectError(error.ReadUnavailable, planning_db.fetchMedianKey(a, group));
        network.isolated.store(0, .release);

        var prepare: app.metadata.TransitionAction = .{ .prepare_split_source = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .source_group_id = group,
            .destination_group_id = record.destination_group_id,
            .split_key = "forged",
            .table_contract = record.table_contract,
        } };
        try std.testing.expectError(error.TopologyChanged, ops.execute(prepare));
        prepare.prepare_split_source.split_key = record.split_key.?;
        try ops.execute(prepare);
        const prepared = try ops.observeSplit(record.*);
        try std.testing.expectEqual(@as(?app.shard.SplitPhase, .prepare), prepared.status.source_split_phase);

        record.phase = .bootstrap_peer;
        try ops.execute(.{ .start_split_source = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .source_group_id = group,
            .destination_group_id = record.destination_group_id,
            .table_contract = record.table_contract,
        } });
        const started = try ops.observeSplit(record.*);
        try std.testing.expectEqual(@as(?app.shard.SplitPhase, .splitting), started.status.source_split_phase);

        // The source has no private destination mount. Send the entire
        // baseline through the signed HTTP listener on another data voter.
        try dir.createDirPath(io, "destination");
        const destination_dir = try dir.openDir(io, "destination", .{});
        defer destination_dir.close(io);
        const destination_root = try std.fs.path.join(a, &.{ root, "destination" });
        defer a.free(destination_root);
        const split: mounted.SplitBinding = .{
            .destination_group = record.destination_group_id,
            .reservation = @import("metadata/initial_placement.zig").SplitReservation.fromRecord(record.*),
        };
        var destinations: [3]Voter = undefined;
        var mounted_count: usize = 0;
        defer for (destinations[0..mounted_count]) |*voter| voter.deinit();
        for (&destinations, 0..) |*voter, index| {
            try voter.initScoped(io, destination_dir, destination_root, &network, catalog, index, split, catalog_fixture.splitAuthority());
            mounted_count += 1;
        }
        var receiver: Dispatcher = undefined;
        try receiver.init(io, &destinations[1], catalog);
        defer receiver.deinit();
        const secret = "quepaxa-hosted-split-transfer-test-key";
        const issuer = "quepaxa-split-tests";
        const CaptureImport = struct {
            server: *runtime.DataServer,
            lose_delta_response: std.atomic.Value(bool) = .init(false),

            fn apply(ptr: *anyopaque, alloc: std.mem.Allocator, destination: u64, request: @import("replication/split_import.zig").Request, context: app.public_api.operation.RequestContext) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try runtime.DataServer.acceptQuePaxaSplitImport(self.server, alloc, destination, request, context);
                if (request.replication.operation == .delta and self.lose_delta_response.swap(false, .acq_rel)) return error.GroupLeaderUnavailable;
            }
        };
        const cutover = @import("metadata/quepaxa_split_cutover.zig");
        const root_signing = @import("antfly_local_sources").storage_db_root_signing_identity;
        const destination_signer = try root_signing.loadOrCreate(a, io, destinations[1].root);
        receiver.server.status_source = catalog_fixture.splitAuthority();
        receiver.server.store_registration = .{ .node_id = members[1].node_id, .store_id = members[1].store_id };
        var importer: CaptureImport = .{ .server = &receiver.server };
        var api = app.public_api.http_server.ApiHttpServer.init(a, .{
            .internal_service_secret = secret,
            .internal_service_issuer = issuer,
            .internal_service_accept_legacy_unauthenticated = true,
            .split_import = .{ .ptr = &importer, .apply = CaptureImport.apply },
            .split_cutover_receipt = .{ .ptr = &receiver.server, .capture = runtime.DataServer.captureQuePaxaSplitCutoverReceipt },
        }, catalog_fixture.splitAuthority(), null, null);
        defer api.deinit();
        const http_test = @import("api/http_test_runtime.zig");
        var listener = try http_test.Runtime.startShared(a, io, &api);
        defer listener.deinit();
        const destination_uri = try listener.baseUri(a);
        defer a.free(destination_uri);
        var stores = [_]app.metadata.StoreRecord{.{
            .node_id = members[1].node_id,
            .store_id = members[1].store_id,
            .api_url = destination_uri,
            .replica_root_incarnation = destination_signer.root_incarnation,
            .replica_root_public_key = destination_signer.public_key,
        }};
        var intents = [_]app.raft.PlacementIntent{.{
            .record = .{ .group_id = split.destination_group, .replica_id = 2, .local_node_id = members[1].node_id, .metadata_version = 1, .bootstrap_mode = .quepaxa_genesis },
            .store_id = members[1].store_id,
            .peer_node_ids = &.{ 1, 2, 3 },
        }};
        catalog_fixture.snapshot.stores = &stores;
        catalog_fixture.snapshot.placement_intents = &intents;
        defer {
            catalog_fixture.snapshot.stores = &.{};
            catalog_fixture.snapshot.placement_intents = &.{};
        }
        const path = try std.fmt.allocPrint(a, "/internal/v1/groups/{d}{s}", .{ split.destination_group, @import("replication/split_import.zig").suffix });
        defer a.free(path);
        var unauthorized = try http_test.executeOnce(a, &api, .{ .method = .POST, .uri = path, .content_type = "application/json", .body = "{}" });
        defer unauthorized.deinit(a);
        try std.testing.expectEqual(@as(u16, 401), unauthorized.status);
        var executor = app.common.http.IoHttpExecutor.init(a, io, .{});
        defer executor.deinit();
        var client = app.public_api.ApiHttpClient.init(a, executor.executor());
        const initial_receipt: cutover.Request = .{
            .scope = .{
                .metadata_group = binding.metadata_group,
                .metadata_incarnation = binding.metadata_incarnation,
                .table_id = binding.table_id,
                .reservation = split.reservation,
                .destination_group = split.destination_group,
                .sequence = 0,
            },
            .role = .destination,
        };
        try std.testing.expectError(error.Forbidden, client.fetchSplitCutoverReceipt(destination_uri, initial_receipt, .{}));
        _ = client.withInternalServiceAuth(secret, issuer);
        record.phase = .finalizing;
        try std.testing.expectError(error.SplitBootstrapIncomplete, client.fetchSplitCutoverReceipt(destination_uri, initial_receipt, .{}));
        record.phase = .bootstrap_peer;

        dispatcher.server.api_server_cfg.internal_service_secret = secret;
        dispatcher.server.api_server_cfg.internal_service_issuer = issuer;
        dispatcher.server.kernel_owner_source = voters[0].bound.owner;
        defer dispatcher.server.kernel_owner_source = null;
        try ops.execute(.{ .bootstrap_split_destination = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .source_group_id = group,
            .destination_group_id = record.destination_group_id,
            .table_contract = record.table_contract,
        } });
        try dispatcher.run();
        const imported = try ops.observeSplit(record.*);
        try std.testing.expect(imported.status.bootstrapped);
        try std.testing.expectEqual(imported.status.source_delta_sequence, imported.status.dest_delta_sequence);
        try expectPrivateSplitRow(&destinations[1], record.table_contract, tables[0].storage, "{\"count\":7}");

        // Inject an already-admitted, ordered write after the baseline cut.
        // The public source still suspends fresh row admission during splits.
        var descriptor = try voters[0].bound.owner.loadDescriptor(a, group, binding.table);
        defer descriptor.deinit(a);
        const now: u64 = @intCast(@max(1, std.Io.Clock.real.now(io).nanoseconds));
        const ordered_rows = try runtime.DataServer.raftBatchRequestForActiveProtocol(.{
            .writes = &.{.{ .key = "doc:z", .value = "{\"count\":8}" }},
            .sync_level = .write,
        }, mounted.row_protocol, now);
        const command = try runtime.DataServer.encodeAdmittedTableBatch(a, binding.table, ordered_rows, mounted.row_protocol, now, descriptor.view());
        defer a.free(command);
        const entropy: std.Random.IoSource = .{ .io = io };
        const random = entropy.interface();
        const sequence = try voters[0].replica.peer.submitResult(random.int(u128) | 1, command, random, 128, &voters[0].replica.checkpoint, 128);
        const behind = try ops.observeSplit(record.*);
        try std.testing.expectEqual(sequence, behind.status.source_delta_sequence);
        try std.testing.expectEqual(imported.status.dest_delta_sequence, behind.status.dest_delta_sequence);
        const finalize: app.metadata.TransitionAction = .{ .finalize_split_source = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .source_group_id = group,
            .destination_group_id = record.destination_group_id,
            .table_contract = record.table_contract,
        } };
        // Even a catalog already in finalizing cannot retire the source
        // while the durable acknowledgement is behind a committed delta.
        record.phase = .finalizing;
        try std.testing.expectError(error.SplitSourceProjectionNotReady, ops.execute(finalize));
        // The committed finalizing phase still permits replaying a late delta.
        const catch_up: app.metadata.TransitionAction = .{ .catch_up_split_destination = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .source_group_id = group,
            .destination_group_id = record.destination_group_id,
            .table_contract = record.table_contract,
        } };
        importer.lose_delta_response.store(true, .release);
        try ops.execute(catch_up);
        try std.testing.expectError(error.GroupLeaderUnavailable, dispatcher.run());
        // Destination committed, but the lost HTTP reply cannot advance the
        // source acknowledgement. The exact delta must be retryable.
        try expectPrivateSplitRow(&destinations[1], record.table_contract, tables[0].storage, "{\"count\":8}");
        const uncertain = try ops.observeSplit(record.*);
        try std.testing.expectEqual(imported.status.dest_delta_sequence, uncertain.status.dest_delta_sequence);
        try ops.execute(catch_up);
        try dispatcher.run();
        const caught_up = try ops.observeSplit(record.*);
        try std.testing.expectEqual(sequence, caught_up.status.dest_delta_sequence);
        try std.testing.expect(caught_up.status.cutover_ready);
        try expectPrivateSplitRow(&destinations[1], record.table_contract, tables[0].storage, "{\"count\":8}");

        network.isolated.store(members[0].node_id, .release);
        _ = try voters[1].table_host.claimWork(group, token.generation, .none);
        var successor: Dispatcher = undefined;
        try successor.init(io, &voters[1], catalog);
        defer successor.deinit();
        successor.server.status_source = catalog_fixture.splitAuthority();
        const recovered = successor.server.localShardOperationAdapter();
        const rollback: app.metadata.TransitionAction = .{ .rollback_split = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .source_group_id = group,
            .destination_group_id = record.destination_group_id,
            .table_contract = record.table_contract,
        } };
        record.phase = .replay_deltas;
        try std.testing.expectError(error.TopologyChanged, recovered.execute(finalize));
        record.phase = .finalizing;
        try std.testing.expectError(error.GroupLeaderUnavailable, ops.execute(finalize));
        var source_request = initial_receipt;
        source_request.role = .source;
        source_request.scope.sequence = sequence;
        const source_signer = try root_signing.loadOrCreate(a, io, voters[1].root);
        var source_member = members[1];
        source_member.root_incarnation = source_signer.root_incarnation;
        source_member.root_public_key = source_signer.public_key;
        try std.testing.expectError(error.SplitSourceProjectionNotReady, voters[1].table_host.attestSplitCutover(
            a,
            source_request,
            record.*,
            tables[0].storage,
            source_member,
            source_signer,
            .{},
        ));
        try recovered.execute(finalize);
        const finalized = try recovered.observeSplit(record.*);
        try std.testing.expectEqual(.finalized, finalized.status.phase);
        try std.testing.expectEqual(sequence, finalized.status.source_delta_sequence);
        try std.testing.expectEqual(sequence, finalized.status.dest_delta_sequence);
        const finalized_index = try voters[1].replica.appliedIndex();
        try recovered.execute(finalize);
        try std.testing.expectEqual(finalized_index, try voters[1].replica.appliedIndex());

        var request = initial_receipt;
        request.scope.sequence = finalized.status.dest_delta_sequence;
        const first = try client.fetchSplitCutoverReceipt(destination_uri, request, .{});
        const destination_member: Member = .{
            .node_id = members[1].node_id,
            .store_id = members[1].store_id,
            .root_incarnation = destination_signer.root_incarnation,
            .root_public_key = destination_signer.public_key,
        };
        try first.receipt.verify(request.scope, .destination, first.cut, destination_member);
        var wrong = request;
        wrong.scope.sequence -= 1;
        try std.testing.expectError(error.SplitBootstrapIncomplete, client.fetchSplitCutoverReceipt(destination_uri, wrong, .{}));
        wrong = request;
        wrong.expected_cut = first.cut;
        wrong.expected_cut.?.digest[0] ^= 1;
        try std.testing.expectError(error.PrefixChanged, client.fetchSplitCutoverReceipt(destination_uri, wrong, .{}));

        var source_cut: ?cutover.Cut = null;
        for (&destinations, &voters, members, 0..) |*destination_voter, *source_voter, logical_member, i| {
            if (i == 0) continue; // Both groups lost the preferred proposer.
            for ([_]cutover.Role{ .destination, .source }) |role| {
                const voter = if (role == .destination) destination_voter else source_voter;
                const signer = try root_signing.loadOrCreate(a, io, voter.root);
                var enrolled = logical_member;
                enrolled.root_incarnation = signer.root_incarnation;
                enrolled.root_public_key = signer.public_key;
                request.role = role;
                request.expected_cut = if (role == .destination) first.cut else source_cut;
                const observed = try voter.table_host.attestSplitCutover(a, request, record.*, tables[0].storage, enrolled, signer, .{});
                try observed.receipt.verify(request.scope, role, observed.cut, enrolled);
                if (role == .source) {
                    try std.testing.expectEqual(finalized_index, observed.cut.index);
                    source_cut = observed.cut;
                }
            }
        }

        const source_read = voters[1].table_host.readSafetyBarrier();
        try std.testing.expectError(error.TopologyChanged, source_read.waitReadSafe(group, "old split range"));
        {
            var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
            defer routing.deinit(a);
            const fence = routing.fenceForRoute(routing.resolveRouteForKey("doc:a").?);
            try std.testing.expectError(error.TopologyChanged, voters[1].table_host.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, .{
                .writes = &.{.{ .key = "doc:a", .value = "{\"wrong\":true}" }},
            }, .none));
        }
        record.phase = .rolling_back;
        record.rollback_reason = "late rollback";
        try std.testing.expectError(error.ConflictingSplitTransition, recovered.execute(rollback));
        try std.testing.expectEqual(finalized_index, try voters[1].replica.appliedIndex());

        // The metadata cut publishes both ranges. Public service depends
        // on each destination independently verifying the durable cut.
        record.phase = .finalized;
        record.rollback_reason = null;
        ranges[0].end_key = "doc:m";
        catalog_fixture.snapshot.ranges = &ranges;
        try source_read.waitReadSafe(group, "shortened split range");
        var left = (try voters[1].bound.owner.readSource().lookupGroupLocal(a, group, binding.table, "doc:a", .{}, .read_index)) orelse return error.MissingDocument;
        defer left.deinit(a);
        try std.testing.expectEqualStrings("{}", left.json);
        const publication: cutover.Publication = .{ .cut = first.cut, .sequence = finalized.status.dest_delta_sequence };
        const owner: @import("metadata/initial_placement.zig").SplitOwner = .{
            .table_name = binding.table,
            .start_key = "doc:m",
            .end_key = "",
            .identity = record.table_contract.target_identity,
            .publication = publication,
        };
        const destination_replica = destinations[1].replica;
        const destination_application = destination_replica.peer.log.config.application;
        try std.testing.expect(destinations[1].host.route(destination_group) == .unavailable);
        try std.testing.expectEqual(@as(?[3]u64, null), destinations[1].host.publicVoters(destination_group, 1));
        var forged = owner;
        forged.publication.?.cut.digest[0] ^= 1;
        try std.testing.expectError(error.InvalidQuePaxaSplitCutover, destination_replica.mount.publishSplitDestination(a, forged, tables[0]));
        forged = owner;
        forged.publication.?.sequence -= 1;
        try std.testing.expectError(error.SplitBootstrapIncomplete, destination_replica.mount.publishSplitDestination(a, forged, tables[0]));
        try std.testing.expect(destinations[1].host.route(destination_group) == .unavailable);
        try destination_replica.mount.publishSplitDestination(a, owner, tables[0]);
        try std.testing.expect(destinations[1].host.route(destination_group) == .mounted);
        try std.testing.expectEqual(@as(?[3]u64, source_voters), destinations[1].host.publicVoters(destination_group, 1));

        var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
        defer routing.deinit(a);
        const right_fence = routing.fenceForRoute(routing.resolveRouteForKey("doc:z").?);
        try std.testing.expectEqual(destination_group, right_fence.route.group_id);
        try destinations[1].table_host.readSafetyBarrier().waitReadSafe(destination_group, "published split destination");
        try destinations[1].table_host.batcher().batchGroupRoutedWithCancellation(a, right_fence, binding.table, .{
            .writes = &.{.{ .key = "doc:z", .value = "{\"count\":9}" }},
            .sync_level = .write,
        }, .none);

        destinations[2].deinit();
        mounted_count -= 1;
        try destinations[2].initWithSplitPublication(io, destination_dir, destination_root, &network, catalog, 2, split, catalog_fixture.splitAuthority(), publication);
        mounted_count += 1;
        try std.testing.expectEqual(destination_application, destinations[2].replica.peer.log.config.application);
        try std.testing.expect(destinations[2].host.route(destination_group) == .unavailable);
        try destinations[2].replica.mount.publishSplitDestination(a, owner, tables[0]);
        try std.testing.expect(destinations[2].host.route(destination_group) == .mounted);
        try destinations[2].expectRowInGroup(io, destination_group, "doc:z", "{\"count\":9}");
    }

    fn runMergeReceiver(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        const donor = 76;
        const transition = 97;
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{
            .{ .group_id = donor, .range_id = donor, .table_id = binding.table_id, .start_key = "", .end_key = "doc:m" },
            .{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "doc:m", .end_key = null },
        };
        var placements: [members.len]app.raft.PlacementIntent = undefined;
        for (members, &placements) |member, *placement| {
            placement.* = .{ .store_id = member.store_id, .record = .{
                .group_id = group,
                .replica_id = member.node_id,
                .local_node_id = member.node_id,
                .metadata_version = 1,
                .bootstrap_mode = .quepaxa_genesis,
            } };
        }
        const state: @import("metadata/online_merge.zig").State = .{
            .phase = .cancel_receiver,
            .scope = .{
                .fence = .{
                    .transition_id = transition,
                    .role = .merge_source,
                    .owner_group_id = donor,
                    .peer_group_id = group,
                    .namespace = .{ .table_id = binding.table_id, .shard_id = donor, .range_id = donor },
                    .attempt = 1,
                    .admission_epoch = 1,
                    .catalog_digest = @splat(23),
                },
                .receiver_namespace = .{ .table_id = binding.table_id, .shard_id = group, .range_id = group },
                .consumer_epoch = 1,
                .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
            },
        };
        var merges = [_]app.metadata.MergeTransitionRecord{.{
            .online = state,
            .transition_id = transition,
            .donor_group_id = donor,
            .receiver_group_id = group,
            .allow_doc_identity_reassignment = true,
            .rollback_reason = "requested",
            .table_contract = .{
                .table_id = binding.table_id,
                .table_name = binding.table,
                .indexes_json = "{}",
                .source_identity = .{ .shard_id = donor, .range_id = donor },
                .target_identity = .{ .shard_id = group, .range_id = group },
            },
        }};
        var catalog_fixture = Catalog{ .snapshot = .{
            .status = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .metadata_epoch = 17, .metrics = .{} },
            .tables = &tables,
            .ranges = &ranges,
            .stores = &.{},
            .placement_intents = &placements,
            .split_transitions = &.{},
            .merge_transitions = &merges,
        } };
        const catalog = catalog_fixture.source();
        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.initScoped(io, dir, root, &network, catalog, index, null, catalog_fixture.splitAuthority());
            opened += 1;
        }
        var former: Dispatcher = undefined;
        try former.init(io, &voters[0], catalog);
        defer former.deinit();
        var current: Dispatcher = undefined;
        try current.init(io, &voters[1], catalog);
        defer current.deinit();
        former.server.kernel_owner_source = voters[0].bound.owner;
        current.server.kernel_owner_source = voters[1].bound.owner;
        defer {
            former.server.kernel_owner_source = null;
            current.server.kernel_owner_source = null;
        }
        const read = struct {
            fn run(server: *runtime.DataServer, token: mounted.WorkToken, expected: @import("replication/online_merge_write.zig").Admission, context: app.public_api.operation.RequestContext) ![]u8 {
                const port = server.onlineMergeReadPort();
                return port.execute(a, group, binding.table, .{
                    .scope = expected.state.scope,
                    .operation = .{ .status = .receiver },
                }, .{ .placement = expected.placement, .token = token.encode() }, context);
            }
        }.run;
        const send = struct {
            fn run(server: *runtime.DataServer, req: app.db.types.BatchRequest, token: mounted.WorkToken, expected: @import("replication/online_merge_write.zig").Admission) !void {
                const body = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(a, req);
                defer a.free(body);
                const port = server.onlineMergeWritePort();
                return port.apply(port.ptr, a, group, binding.table, .{
                    .owner = .{ .placement = expected.placement, .token = token.encode() },
                    .expected = expected.state,
                    .cancel = expected.cancel,
                    .batch_json = body,
                }, .{});
            }
        }.run;
        var admission: @import("replication/online_merge_write.zig").Admission = .{
            .state = state,
            .cancel = true,
            .placement = .{
                .metadata_group = binding.metadata_group,
                .metadata_incarnation = binding.metadata_incarnation,
                .table_id = binding.table_id,
                .node = members[0].node_id,
                .placement_version = 1,
            },
        };
        var batch_request: app.db.types.BatchRequest = .{
            .merge_replication = .{
                .transition_id = transition,
                .donor_group_id = donor,
                .receiver_group_id = group,
                .identity_namespace = state.scope.receiver_namespace,
            },
            .merge_checkpoint = .{
                .kind = .accept,
                .transition_id = transition,
                .donor_group_id = donor,
                .receiver_group_id = group,
                .receiver_base_start = "doc:m",
                .receiver_base_end = "",
                .merged_start = "",
                .merged_end = "",
            },
        };
        const suspended = try voters[0].table_host.claimWork(group, 0, .none);
        const replacement = try voters[1].table_host.claimWork(group, suspended.generation, .none);
        try std.testing.expectError(error.ShardWorkChanged, send(&former.server, batch_request, suspended, admission));
        try std.testing.expectError(error.OnlineSourceScopeChanged, read(&former.server, suspended, admission, .{}));

        admission.placement.node = members[1].node_id;
        admission.state.revision += 1;
        try std.testing.expectError(error.OnlineMergeRevisionChanged, send(&current.server, batch_request, replacement, admission));
        admission.state = state;
        batch_request.merge_checkpoint.?.merged_start = "wrong";
        try std.testing.expectError(error.TopologyChanged, send(&current.server, batch_request, replacement, admission));
        batch_request.merge_checkpoint.?.merged_start = "";
        try send(&current.server, batch_request, replacement, admission);
        var accepted = (try voters[1].projection.currentMergeReceiverState(a, group)) orelse return error.MissingMergeReceipt;
        defer accepted.deinit(a);
        try std.testing.expectEqual(@as(u64, transition), accepted.transition_id);
        try std.testing.expectEqual(.accepting, accepted.phase);

        const status_json = try read(&current.server, replacement, admission, .{});
        defer a.free(status_json);
        const contract = @import("api/online_merge_io.zig").contract;
        const status = try std.json.parseFromSlice(contract.ReceiverStatus, a, status_json, .{});
        defer status.deinit();
        try std.testing.expectEqualDeep(state.scope, status.value.scope);
        try std.testing.expectEqual(.accepting, status.value.state.?.phase);

        var routes = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
        defer routes.deinit(a);
        const public_fence = routes.fenceForRoute(routes.resolveRouteForKey("doc:z").?);
        const receiver = voters[1].table_host;
        const writer = receiver.batcher();
        const put: app.db.types.BatchRequest = .{ .writes = &.{
            .{ .key = "doc:m", .value = "{\"count\":0}" },
            .{ .key = "doc:z", .value = "{\"count\":1}" },
        } };
        try writer.batchGroupRoutedWithCancellation(a, public_fence, binding.table, put, .none);
        const increment: app.db.types.BatchRequest = .{ .transforms = &.{.{
            .key = "doc:z",
            .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }},
        }} };
        const row_request_id = 1201;
        try receiver.batchIdentified(a, public_fence, binding.table, increment, .none, row_request_id);
        try receiver.batchIdentified(a, public_fence, binding.table, increment, .none, row_request_id);
        try writer.batchGroupRoutedWithCancellation(a, public_fence, binding.table, .{ .deletes = &.{"doc:m"} }, .none);
        try std.testing.expectError(error.TopologyChanged, writer.batchGroupRoutedWithCancellation(a, public_fence, binding.table, .{
            .writes = &.{.{ .key = "doc:a", .value = "{\"count\":99}" }},
        }, .none));

        voters[2].deinit();
        opened -= 1;
        try voters[2].initScoped(io, dir, root, &network, catalog, 2, null, catalog_fixture.splitAuthority());
        opened += 1;
        try voters[2].expectRowInGroup(io, group, "doc:z", "{\"count\":2}");
        const absent = try voters[2].bound.owner.readSource().lookupGroupLocal(a, group, binding.table, "doc:m", .{}, .read_index);
        if (absent) |present| {
            var unexpected = present;
            defer unexpected.deinit(a);
            return error.MergeReceiverDeleteLost;
        }

        network.isolated.store(members[1].node_id, .release);
        const expired = read(&current.server, replacement, admission, .{
            .deadline_ns = @import("antfly_platform").time.monotonicNs() + 300 * std.time.ns_per_ms,
        });
        network.isolated.store(0, .release);
        if (expired) |inconsistent| {
            a.free(inconsistent);
            return error.ReadPassedWithoutQuorum;
        } else |err| switch (err) {
            error.ReadUnavailable, error.DeadlineExceeded => {},
            else => return err,
        }

        batch_request.merge_checkpoint.?.kind = .rollback;
        try send(&current.server, batch_request, replacement, admission);
        var cancelled = (try voters[1].projection.currentMergeReceiverState(a, group)) orelse return error.MissingMergeReceipt;
        defer cancelled.deinit(a);
        try std.testing.expectEqual(.rolled_back, cancelled.phase);

        try receiver.batchIdentified(a, public_fence, binding.table, increment, .none, row_request_id);
        try writer.batchGroupRoutedWithCancellation(a, public_fence, binding.table, increment, .none);
        try voters[2].expectRowInGroup(io, group, "doc:z", "{\"count\":3}");
    }

    fn runRetainedMergeDonor(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        const receiver = 78;
        const transition = 99;
        const merge_write = @import("replication/online_merge_write.zig");
        const merge_io = @import("api/online_merge_io.zig").contract;
        const Online = @import("metadata/online_merge.zig");
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{
            .{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "", .end_key = "doc:m" },
            .{ .group_id = receiver, .range_id = receiver, .table_id = binding.table_id, .start_key = "doc:m" },
        };
        var placements: [members.len]app.raft.PlacementIntent = undefined;
        for (members, &placements, 1..) |member, *placement_row, index| {
            placement_row.* = .{ .store_id = member.store_id, .record = .{
                .group_id = group,
                .replica_id = index,
                .local_node_id = member.node_id,
                .metadata_version = 1,
                .bootstrap_mode = .quepaxa_genesis,
            } };
        }
        const namespace: @FieldType(merge_io.AdmissionFacts, "namespace") = .{ .table_id = binding.table_id, .shard_id = group, .range_id = group };
        const peer_namespace: @TypeOf(namespace) = .{ .table_id = binding.table_id, .shard_id = receiver, .range_id = receiver };
        var records = [_]app.metadata.MergeTransitionRecord{.{
            .transition_id = transition,
            .donor_group_id = group,
            .receiver_group_id = receiver,
            .allow_doc_identity_reassignment = true,
            .table_contract = .{
                .table_id = binding.table_id,
                .table_name = binding.table,
                .schema_json = "{}",
                .indexes_json = "{}",
                .source_identity = .{ .shard_id = group, .range_id = group },
                .target_identity = .{ .shard_id = receiver, .range_id = receiver },
            },
        }};
        var catalog_fixture = Catalog{ .snapshot = .{
            .status = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .metadata_epoch = 17, .metrics = .{} },
            .tables = &tables,
            .ranges = &ranges,
            .stores = &.{},
            .placement_intents = &placements,
            .split_transitions = &.{},
            .merge_transitions = &records,
        } };
        const catalog = catalog_fixture.source();
        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: [3]bool = @splat(false);
        defer for (&voters, opened) |*voter, live| {
            if (live) voter.deinit();
        };
        for (&voters, 0..) |*voter, index| {
            try voter.initScoped(io, dir, root, &network, catalog, index, null, catalog_fixture.splitAuthority());
            opened[index] = true;
        }
        const suspended = try voters[0].table_host.claimWork(group, 0, .none);
        {
            var routes = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
            defer routes.deinit(a);
            const fence = routes.fenceForRoute(routes.resolveRouteForKey("doc:a").?);
            try voters[0].table_host.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, .{
                .writes = &.{.{ .key = "doc:a", .value = "{}" }},
            }, .none);
        }
        try voters[1].expectRowInGroup(io, group, "doc:a", "{}");
        var former: Dispatcher = undefined;
        try former.init(io, &voters[0], catalog);
        defer former.deinit();
        former.server.status_source = catalog_fixture.splitAuthority();
        former.server.kernel_owner_source = voters[0].bound.owner;
        defer former.server.kernel_owner_source = null;

        const reader = former.server.onlineMergeReadPort();
        const placement: @import("replication/shard_work_routing.zig").Request = .{
            .metadata_group = binding.metadata_group,
            .metadata_incarnation = binding.metadata_incarnation,
            .table_id = binding.table_id,
            .node = members[0].node_id,
            .placement_version = 1,
        };
        const bare_scope: @FieldType(Online.State, "scope") = .{
            .fence = .{
                .transition_id = transition,
                .owner_group_id = group,
                .peer_group_id = receiver,
                .role = .merge_source,
                .namespace = namespace,
                .attempt = 0,
                .admission_epoch = 0,
                .catalog_digest = @splat(0),
            },
            .receiver_namespace = peer_namespace,
            .consumer_epoch = 0,
            .copy_attempt = .{ .donor_term = 0, .sequence = 0 },
        };
        const facts_json = try reader.execute(a, group, binding.table, .{ .scope = bare_scope, .operation = .{ .admission = .donor } }, .{ .placement = placement, .token = suspended.encode() }, .{});
        defer a.free(facts_json);
        const facts = try std.json.parseFromSlice(merge_io.AdmissionFacts, a, facts_json, .{});
        defer facts.deinit();
        try std.testing.expect(facts.value.eligible);
        var scope = bare_scope;
        scope.fence.attempt = 1;
        scope.fence.admission_epoch = facts.value.next_topology_epoch;
        scope.fence.catalog_digest = facts.value.catalog_digest;
        scope.consumer_epoch = facts.value.next_consumer_epoch;
        scope.copy_attempt = .{ .donor_term = facts.value.donor_term, .sequence = facts.value.next_copy_sequence };
        var state: Online.State = .{ .scope = scope, .artifact_catalog = facts.value.artifact_catalog };
        const Batch = struct {
            fn apply(server: *runtime.DataServer, req: app.db.types.BatchRequest, token: mounted.WorkToken, admission: merge_write.Admission) !void {
                const body = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(a, req);
                defer a.free(body);
                const writer = server.onlineMergeWritePort();
                try writer.apply(writer.ptr, a, group, binding.table, .{
                    .owner = .{ .placement = admission.placement, .token = token.encode() },
                    .expected = admission.state,
                    .cancel = admission.cancel,
                    .batch_json = body,
                }, .{});
            }
        };
        const assignment: @import("replication/shard_work_routing.zig").Assignment = .{
            .placement = placement,
            .token = suspended.encode(),
        };
        const inventory_json = try reader.execute(a, group, binding.table, .{
            .scope = bare_scope,
            .operation = .{ .artifact_catalog = .donor },
        }, assignment, .{});
        defer a.free(inventory_json);
        const InventoryCommand = @import("antfly_local_sources").storage_db_artifact_inventory.Command;
        const inventory = try std.json.parseFromSlice(InventoryCommand, a, inventory_json, .{});
        defer inventory.deinit();
        try std.testing.expectEqual(state.artifact_catalog.?, inventory.value.binding);

        records[0].online = state;
        try Batch.apply(&former.server, .{
            .artifact_catalog = inventory.value,
            .online_source = .{ .admit = .{ .scope = scope, .artifact_catalog = state.artifact_catalog } },
        }, suspended, .{ .placement = placement, .state = state, .cancel = false });

        state.phase = .publish;
        state.revision += 1;
        records[0].online = state;
        const certificate = try voters[0].bound.owner.prepareOnlineSourcePublication(a, group, binding.table, scope, .{});
        try Batch.apply(&former.server, .{
            .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } },
        }, suspended, .{ .placement = placement, .state = state, .cancel = false });

        state.certificate = certificate;
        state.acknowledged = certificate.cut.retained_start;
        state.phase = .freeze;
        state.revision += 1;
        records[0].online = state;
        try Batch.apply(&former.server, .{
            .relational_topology = .{ .fence = scope.fence, .action = .begin },
        }, suspended, .{ .placement = placement, .state = state, .cancel = false });
        try Batch.apply(&former.server, .{
            .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = certificate.cut.retained_start } },
        }, suspended, .{ .placement = placement, .state = state, .cancel = false });

        const frozen_json = try reader.execute(a, group, binding.table, .{
            .scope = scope,
            .operation = .{ .status = .donor },
        }, assignment, .{});
        defer a.free(frozen_json);
        const frozen = try std.json.parseFromSlice(merge_io.SourceStatus, a, frozen_json, .{});
        defer frozen.deinit();
        const cut = frozen.value.progress orelse return error.OnlineMergeReceiptMismatch;
        try std.testing.expectEqual(.fenced, cut.phase);

        // Reopen the second voter from the same WAL after removing its public range.
        state.phase = .release;
        state.revision += 1;
        state.final_sequence = cut.through_sequence;
        state.final_applied_index = cut.applied_index;
        state.final_cut_digest = cut.cut_digest;
        records[0].online = state;
        const donor_range = ranges[0];
        ranges[1].start_key = "";
        catalog_fixture.snapshot.ranges = ranges[1..];
        voters[0].host.retainMerge(group, transition);
        voters[1].deinit();
        opened[1] = false;
        try voters[1].initScoped(io, dir, root, &network, catalog, 1, null, catalog_fixture.splitAuthority());
        opened[1] = true;
        try voters[1].bound.owner.prepareRetainedOnlineMergeOwner(io, tables[0], donor_range);
        voters[1].host.retainMerge(group, transition);
        try std.testing.expect(voters[1].host.route(group) == .unavailable);
        try std.testing.expect(voters[1].host.publicVoters(group, 1) == null);

        var current: Dispatcher = undefined;
        try current.init(io, &voters[1], catalog);
        defer current.deinit();
        current.server.status_source = catalog_fixture.splitAuthority();
        current.server.kernel_owner_source = voters[1].bound.owner;
        defer current.server.kernel_owner_source = null;
        var retained_placement = placement;
        retained_placement.retained_merge = transition;
        retained_placement.node = members[1].node_id;
        const replacement = try voters[1].table_host.claimWork(group, suspended.generation, .none);
        try std.testing.expectEqual(replacement.encode(), try runtime.DataServer.resolveQuePaxaShardWork(&current.server, group, retained_placement, .{}));
        var public_placement = retained_placement;
        public_placement.retained_merge = null;
        try std.testing.expectError(error.GroupLeaderUnavailable, runtime.DataServer.resolveQuePaxaShardWork(&current.server, group, public_placement, .{}));
        var previous_placement = retained_placement;
        previous_placement.node = members[0].node_id;
        const release: app.db.types.BatchRequest = .{ .online_source = .{ .release = scope } };
        try std.testing.expectError(error.ShardWorkChanged, Batch.apply(&former.server, release, suspended, .{ .placement = previous_placement, .state = state, .cancel = false }));
        const admission: merge_write.Admission = .{ .placement = retained_placement, .state = state, .cancel = false };
        try std.testing.expectError(error.InvalidOnlineMergeCommand, Batch.apply(&current.server, .{ .writes = &.{.{ .key = "doc:a", .value = "{}" }} }, replacement, admission));
        try Batch.apply(&current.server, release, replacement, admission);
        const response = try current.server.onlineMergeReadPort().execute(a, group, binding.table, .{ .scope = scope, .operation = .{ .status = .donor } }, .{
            .placement = retained_placement,
            .token = replacement.encode(),
        }, .{});
        defer a.free(response);
        const status = try std.json.parseFromSlice(merge_io.SourceStatus, a, response, .{});
        defer status.deinit();
        try std.testing.expectEqual(.released, status.value.progress.?.phase);

        state.phase = .complete;
        state.revision += 1;
        records[0].online = state;
        records[0].phase = .finalized;
        try std.testing.expectError(error.OnlineMergeRevisionChanged, Batch.apply(&current.server, release, replacement, admission));
    }

    fn runHiddenSplit(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        const split: mounted.SplitBinding = .{
            .destination_group = group,
            .reservation = .{ .transition_id = 98, .attempt_epoch = 1, .source_group_id = 76 },
        };
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{.{ .group_id = split.reservation.source_group_id, .table_id = binding.table_id, .start_key = "" }};
        var transitions = [_]app.metadata.SplitTransitionRecord{.{
            .transition_id = split.reservation.transition_id,
            .attempt_epoch = split.reservation.attempt_epoch,
            .source_group_id = split.reservation.source_group_id,
            .destination_group_id = group,
            .phase = .bootstrap_peer,
            .split_key = "doc:m",
            .table_contract = .{
                .table_id = binding.table_id,
                .table_name = binding.table,
                .indexes_json = "{}",
                .source_identity = .{ .shard_id = split.reservation.source_group_id, .range_id = split.reservation.source_group_id },
                .target_identity = .{ .shard_id = split.reservation.source_group_id, .range_id = split.reservation.source_group_id },
            },
        }};
        var catalog_fixture = Catalog{ .snapshot = .{
            .status = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .metrics = .{} },
            .tables = &tables,
            .ranges = &ranges,
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &transitions,
            .merge_transitions = &.{},
        } };
        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.initScoped(io, dir, root, &network, catalog_fixture.source(), index, split, catalog_fixture.splitAuthority());
            opened += 1;
            try std.testing.expect(voter.host.route(group) == .unavailable);
            try std.testing.expectEqual(@as(?u64, 1), voter.host.mountedPlacementVersion(group));
            try std.testing.expectEqualDeep(split.reservation, voter.host.mountedSplitReservation(group).?);
        }

        const fence: app.metadata_api.CatalogRouteFence = .{
            .metadata_group_id = binding.metadata_group,
            .metadata_incarnation = binding.metadata_incarnation,
            .catalog_revision = 0,
            .table_id = binding.table_id,
            .topology_epoch = 1,
            .route = .{ .group_id = group, .range_id = split.reservation.source_group_id, .identity_namespace = .{ .table_id = binding.table_id, .shard_id = split.reservation.source_group_id, .range_id = split.reservation.source_group_id } },
        };
        const original = try voters[0].table_host.claimWork(group, 0, .none);
        try std.testing.expect(original.generation > 0);
        const request: app.db.types.BatchRequest = .{ .writes = &.{.{ .key = "doc:z", .value = "{}" }}, .source_producer = .ordinary };
        try std.testing.expectError(error.UnsupportedTableCommand, voters[0].table_host.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, request, .none));
        try std.testing.expectError(error.UnsupportedTableCommand, voters[0].table_host.batchOwned(a, fence, binding.table, request, .none, original));
        const read = voters[0].table_host.readSafetyBarrier();
        try std.testing.expectError(error.ReadUnavailable, read.waitReadSafe(group, "hidden-destination"));
        try std.testing.expectError(error.ReadUnavailable, read.vtable.capture_frozen.?(read.ptr, group));
        try std.testing.expectEqual(original.generation, try voters[0].replica.appliedIndex());

        const baseline: app.db.types.SplitReplicationContext = .{
            .transition_id = split.reservation.transition_id,
            .attempt_epoch = split.reservation.attempt_epoch,
            .source_group_id = split.reservation.source_group_id,
            .destination_group_id = group,
            .identity_namespace = .{
                .table_id = binding.table_id,
                .shard_id = split.reservation.source_group_id,
                .range_id = split.reservation.source_group_id,
            },
            .bootstrap_sequence = 4,
        };
        var checkpoint = baseline;
        checkpoint.operation = .checkpoint;
        checkpoint.sequence = baseline.bootstrap_sequence.?;
        var checkpoint_batch: app.db.types.BatchRequest = .{ .sync_level = .write, .split_replication = checkpoint, .split_checkpoint = .{
            .kind = .destination_begin,
            .transition_id = baseline.transition_id,
            .attempt_epoch = baseline.attempt_epoch,
            .source_group_id = baseline.source_group_id,
            .destination_group_id = group,
            .range_start = "doc:m",
            .delta_sequence = checkpoint.sequence,
        } };
        const host = voters[0].table_host;
        var chunk: app.db.types.BatchRequest = .{ .sync_level = .write, .split_replication = baseline, .writes = &.{.{ .key = "doc:z", .value = "{\"count\":1}" }} };
        try std.testing.expectError(error.SplitBootstrapIncomplete, host.importSplit(a, group, chunk, .{}, original));
        _ = try host.importSplit(a, group, checkpoint_batch, .{}, original);
        var outside = chunk;
        outside.writes = &.{.{ .key = "doc:a", .value = "{}" }};
        try std.testing.expectError(error.InvalidBatchRequest, host.importSplit(a, group, outside, .{}, original));
        _ = try host.importSplit(a, group, chunk, .{}, original);

        voters[2].deinit();
        opened -= 1;
        var stale = split;
        stale.reservation.attempt_epoch += 1;
        try std.testing.expectError(error.ReplicaManifestMismatch, voters[2].initScoped(io, dir, root, &network, catalog_fixture.source(), 2, stale, catalog_fixture.splitAuthority()));
        try voters[2].initScoped(io, dir, root, &network, catalog_fixture.source(), 2, split, catalog_fixture.splitAuthority());
        opened += 1;
        network.isolated.store(1, .release);
        const recovered = try voters[2].table_host.claimWork(group, original.generation, .none);
        try std.testing.expect(recovered.generation > original.generation);
        try std.testing.expect(voters[2].host.route(group) == .unavailable);
        try std.testing.expectError(error.ReadUnavailable, voters[2].table_host.readSafetyBarrier().waitReadSafe(group, "hidden-destination-reopened"));
        checkpoint_batch.split_checkpoint.?.kind = .destination_complete;
        const successor = voters[2].table_host;
        try std.testing.expectError(error.ShardWorkChanged, successor.importSplit(a, group, checkpoint_batch, .{}, original));
        _ = try successor.importSplit(a, group, checkpoint_batch, .{}, recovered);
        // Late retries of the baseline cannot overwrite the completed image.
        chunk.writes = &.{.{ .key = "doc:z", .value = "{\"count\":99}" }};
        _ = try successor.importSplit(a, group, chunk, .{}, recovered);
        try expectPrivateSplitRow(&voters[2], transitions[0].table_contract, tables[0].storage, "{\"count\":1}");

        transitions[0].phase = .replay_deltas;
        var delta = chunk;
        delta.writes = &.{.{ .key = "doc:z", .value = "{\"count\":2}" }};
        delta.split_replication.?.operation = .delta;
        delta.split_replication.?.bootstrap_sequence = null;
        delta.split_replication.?.sequence = 7;
        delta.split_replication.?.previous_sequence = 6;
        try std.testing.expectError(error.SplitReplicationSequenceGap, successor.importSplit(a, group, delta, .{}, recovered));
        try expectPrivateSplitRow(&voters[2], transitions[0].table_contract, tables[0].storage, "{\"count\":1}");
        delta.split_replication.?.previous_sequence = baseline.bootstrap_sequence;
        _ = try successor.importSplit(a, group, delta, .{}, recovered);
        delta.writes = &.{.{ .key = "doc:z", .value = "{\"count\":98}" }};
        _ = try successor.importSplit(a, group, delta, .{}, recovered);

        try expectPrivateSplitRow(&voters[2], transitions[0].table_contract, tables[0].storage, "{\"count\":2}");
        transitions[0].rollback_reason = "revoked";
        try std.testing.expectError(error.TopologyChanged, successor.importSplit(a, group, delta, .{}, recovered));
        voters[2].host.retire(group);
        try std.testing.expectEqual(@as(?u64, null), voters[2].host.mountedPlacementVersion(group));
        try std.testing.expectError(error.TableNotMounted, voters[2].table_host.acquireWork(group, .none));
    }

    fn expectPrivateSplitRow(voter: *Voter, contract: app.metadata.TransitionTableContract, storage: @import("antfly_local_sources").common_table_storage.Settings, expected: []const u8) !void {
        const owners = voter.bound.owner;
        const destination = voter.replica.peer.log.config.group;
        var descriptor = try owners.loadSplitDestinationDescriptor(a, destination, contract, storage);
        defer descriptor.deinit(a);
        var lease = try owners.leaseTransitionOwner(destination, binding.table, descriptor.view());
        defer lease.deinit();
        var row = try lease.lease.entry.owner.lookupJson(binding.table, "{\"key\":\"doc:z\"}");
        defer row.deinit();
        try std.testing.expectEqualStrings(expected, row.bytes());
    }

    // The linked storage worker owns the scan. Hold its copied hint at
    // the queue boundary until the replacement dispatcher is available.
    const RecoveryInbox = struct {
        const source = @import("api/transaction_recovery_source.zig");
        const Hint = @import("data/statement_entry.zig").ParticipantProbe;
        ready: std.atomic.Value(bool) = .init(false),
        pending: Delivery = .{},
        terminal: Delivery = .{},
        legacy_calls: std.atomic.Value(u32) = .init(0),
        callbacks: source.Source.VTable = undefined,

        const Delivery = struct {
            claimed: std.atomic.Value(bool) = .init(false),
            received: std.atomic.Value(bool) = .init(false),
            decision: Hint = undefined,
            id: [16]u8 = undefined,
            lineage: [16]u8 = undefined,
            domain: [16]u8 = undefined,
            retry_cut: u64 = 0,

            fn wait(self: *const @This(), io: std.Io) !void {
                const start = std.Io.Clock.now(.awake, io);
                while (!self.received.load(.acquire)) {
                    if (start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() > 5000) return error.RecoveryScanTimeout;
                    try io.sleep(.fromMilliseconds(10), .awake);
                }
            }
        };
        fn options(_: *anyopaque) source.Options {
            return .{ .enabled = true, .replicated_metadata = true, .interval_ms = 25 };
        }

        fn unavailable(ptr: *anyopaque, _: u64, _: []const u8) !?*source.Source.Scope {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.legacy_calls.fetchAdd(1, .monotonic);
            return null;
        }

        fn submit(ptr: *anyopaque, table: []const u8, id: [16]u8, lineage: [16]u8, domain: [16]u8, decision: Hint, retry_cut: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.ready.load(.acquire) or !std.mem.eql(u8, table, binding.table)) return;
            const slot = switch (decision.phase) {
                .prepared => &self.pending,
                .committed, .aborted => &self.terminal,
                else => return,
            };
            if (slot.claimed.swap(true, .acq_rel)) return;
            slot.id = id;
            slot.lineage = lineage;
            slot.domain = domain;
            slot.decision = decision;
            slot.retry_cut = retry_cut;
            slot.received.store(true, .release);
        }

        fn attach(self: *@This(), voter: *Voter) void {
            var recovery = voter.apply.write_source.transactionRecoverySource();
            self.callbacks = recovery.vtable.*;
            self.callbacks.options = options;
            recovery.vtable = &self.callbacks;
            recovery.scope_port = .{ .ptr = self, .open = unavailable };
            _ = voter.bound.owner.withTransactionRecoverySource(recovery);
            _ = voter.bound.owner.withTimelineRecovery(.{ .ptr = self, .submit = submit });
        }
    };

    fn recoverGroups(io: std.Io, dir: std.Io.Dir, root: []const u8, expire: bool) !void {
        var inbox = RecoveryInbox{};
        const local = @import("antfly_local_sources");
        const activation = @import("metadata/storage/statement_activation.zig");
        const groups = [_]u64{ group, group + 1 };
        const keys = [_][]const u8{ "doc", "z" };
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{
            .{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "", .end_key = "m" },
            .{ .group_id = groups[1], .range_id = groups[1], .table_id = binding.table_id, .start_key = "m", .end_key = null },
        };
        var fixture = Catalog{ .revision = 17, .snapshot = .{
            .status = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .metadata_epoch = 17, .metrics = .{} },
            .tables = &tables,
            .ranges = &ranges,
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        } };
        const catalog = fixture.source();
        var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
        defer routing.deinit(a);
        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.init(io, dir, root, &network, catalog, index);
            opened += 1;
            const relative = try std.fmt.allocPrint(a, "voter-{d}/group-{d}", .{ members[index].node_id, groups[1] });
            defer a.free(relative);
            try dir.createDirPath(io, relative);
            var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, voter.root, groups[1], members[index].node_id);
            defer layout.deinit(a);
            _ = try voter.mountGroup(&network, index, groups[1], layout.root_dir, null, null, null);
            if (index == 1) inbox.attach(voter);
        }
        var stage: []const u8 = "baseline";
        errdefer std.log.err("two-group recovery failed at {s}", .{stage});
        const host = voters[0].table_host;
        var reads: [2]mounted.TableHost.StatementRead = undefined;
        var loaded: usize = 0;
        defer for (reads[0..loaded]) |*read| read.descriptor.deinit(a);
        var cuts: [2]mounted.TableHost.BaselineCut = undefined;
        var routes: [2]activation.Range = undefined;
        for (groups, 0..) |g, i| {
            const fence = routing.fenceForRoute(routing.resolveRouteForKey(keys[i]).?);
            const claim = try host.acquireAvailableWork(g, .none);
            var row = [_]app.db.types.BatchWrite{.{ .key = keys[i], .value = "{\"count\":1}" }};
            try host.batchOwned(a, fence, binding.table, .{ .writes = &row, .sync_level = .write, .source_producer = .ordinary }, .none, claim);
            const owner = voters[0].bound.owner;
            reads[i] = .{ .owner = owner, .table = binding.table, .descriptor = try owner.loadDescriptorWithDeadline(a, g, binding.table, null), .fence = fence, .participant = null, .deadline_ns = std.math.maxInt(u64) };
            loaded += 1;
            const cut = try host.ensureBaselineProtocol(reads[i], try host.observeBaseline(reads[i]));
            cuts[i] = cut;
            const ns = fence.route.identity_namespace;
            routes[i] = .{ .group = g, .shard = ns.shard_id, .range = ns.range_id, .bounds = local.storage_statement_read_fence.RankedRead.rangeDigest(ranges[i].start_key, ranges[i].end_key orelse ""), .primary_root = cut.primary_root, .placement = cut.placement, .quepaxa = cut.config };
        }
        const plan = activation.Intent{ .metadata_group = binding.metadata_group, .incarnation = binding.metadata_incarnation, .table = binding.table_id, .generation = 2, .definition = @splat(9), .baseline = 1, .ranges = &routes };
        const digest = try plan.digest(a);
        stage = "drain";
        for (&reads, 0..) |*read, i| cuts[i] = try host.drainBaseline(read.*, cuts[i], plan, digest);
        stage = "install";
        for (&reads, 0..) |*read, i| {
            read.fence = try routing.preparedFence(binding.table, routing.resolveRouteForKey(keys[i]).?, try plan.timeline(), .{});
            _ = try host.installBaseline(read.*, cuts[i], plan, digest);
        }
        tables[0].statement_timeline = try plan.timeline();
        fixture.revision += 1;
        const now = @as(u64, @intCast(std.Io.Clock.now(.real, io).nanoseconds)) - 9 * std.time.ns_per_day;
        const txn: [16]u8 = @splat(71);
        const names = [_][]const u8{
            try local.api_local_transaction_contract.participantIdForGroup(a, binding.table, groups[0]),
            try local.api_local_transaction_contract.participantIdForGroup(a, binding.table, groups[1]),
        };
        defer for (names) |name| a.free(name);
        {
            var first: Dispatcher = undefined;
            try first.init(io, &voters[0], catalog);
            defer first.deinit();
            first.server.kernel_owner_source = voters[0].bound.owner;
            defer first.server.kernel_owner_source = null;
            const writer = first.server.localRaftBatcher();
            const forwarded = first.server.routedRaftBatchWriter();
            const hop = app.public_api.internal_batch_forwarding.Context{ .remaining_ms = 5000, .forwards_remaining = 0, .campaign_allowed = false };
            for (groups, 0..) |g, i| {
                const fence = reads[i].fence;
                stage = "begin";
                const begin = app.db.types.BatchRequest{ .sync_level = .write, .transaction = .{ .begin = .{ .ordinary_producer = true, .txn_id = txn, .begin_timestamp = now - 2, .created_at_ns = now - 1, .topology_epoch = fence.topology_epoch, .participants = &names } } };
                if (i == 0) {
                    try writer.batchGroupLocalWithPreDecisionContext(a, g, binding.table, begin, .{ .route_fence = fence });
                } else {
                    try std.testing.expectError(error.TopologyChanged, forwarded.write(a, .{ .catalog = reads[0].fence }, g, binding.table, begin, hop, .{}));
                    _ = (try forwarded.write(a, .{ .catalog = fence }, g, binding.table, begin, hop, .{})) orelse return error.MissingBegin;
                }
                stage = "prepare";
                var row = [_]app.db.types.BatchWrite{.{ .key = keys[i], .value = "{\"count\":2}" }};
                const prepare = app.db.types.BatchRequest{ .sync_level = .write, .source_producer = .ordinary, .writes = &row, .transaction = .{ .prepare = .{ .ordinary_producer = true, .txn_id = txn, .topology_epoch = fence.topology_epoch } } };
                if (i == 0) {
                    try writer.batchGroupLocalWithPreDecisionContext(a, g, binding.table, prepare, .{ .route_fence = fence });
                } else {
                    _ = (try forwarded.write(a, .transaction, g, binding.table, prepare, hop, .{})) orelse return error.MissingPrepare;
                }
                try voters[0].expectRowInGroup(io, g, keys[i], "{\"count\":1}");
            }
            if (!expire) {
                stage = "decision";
                try writer.batchGroupRoutedWithCancellation(a, reads[0].fence, binding.table, .{ .sync_level = .write, .transaction = .{ .resolve = .{ .txn_id = txn, .status = .committed, .commit_version = now } } }, .none);
            }
        }
        // The coordinator is gone before phase two reaches group 78.
        network.isolated.store(members[0].node_id, .release);
        stage = "cold observation";
        const replacement = voters[1].table_host;
        for (&reads, 0..) |*read, i| {
            const owner = voters[1].bound.owner;
            const descriptor = try owner.loadDescriptorWithDeadline(a, groups[i], binding.table, null);
            read.descriptor.deinit(a);
            read.descriptor = descriptor;
            read.owner = owner;
            read.participant = txn;
            const observed = try replacement.observeStatement(read.*);
            try std.testing.expect(if (i == 0 and !expire) observed.observed.participant.?.phase == .committed else observed.observed.participant.?.phase == .prepared);
        }
        stage = "remount";
        const stale = try replacement.observeStatement(reads[0]);
        const replica = voters[1].replica;
        try replica.registration.?.unmount();
        replica.registration = null;
        replica.registration = try replacement.mountReplica(&network.router, &replica.mount);
        try std.testing.expectError(error.SqlRelationOwnerChanged, replacement.readSafetyBarrier().validateRetainedProof(group, stale.proof, null, .none));
        try std.testing.expectError(error.SqlRelationOwnerChanged, replacement.submitStatement(reads[0], stale, .{ .close = 1 }));
        const decision = (try replacement.observeStatement(reads[0])).observed;
        var cold: Dispatcher = undefined;
        try cold.init(io, &voters[1], catalog);
        defer cold.deinit();
        cold.server.kernel_owner_source = voters[1].bound.owner;
        defer cold.server.kernel_owner_source = null;
        stage = "linked recovery scan";
        inbox.ready.store(true, .release);
        const port = cold.server.timelineRecoveryPort();
        if (expire) {
            stage = "expired prepare";
            const pending = &inbox.pending;
            try pending.wait(io);
            try std.testing.expectEqualDeep(txn, pending.id);
            try std.testing.expectEqual(0, pending.retry_cut);
            try port.submit(port.ptr, binding.table, pending.id, pending.lineage, pending.domain, pending.decision, pending.retry_cut);
            try cold.run();
            stage = "abort rediscovery";
        }
        const terminal = &inbox.terminal;
        try terminal.wait(io);
        try std.testing.expectEqual(0, inbox.legacy_calls.load(.acquire));
        try std.testing.expectEqualDeep(txn, terminal.id);
        try std.testing.expectEqualDeep(decision.progress.progress.owner.lineage, terminal.lineage);
        try std.testing.expectEqualDeep(decision.progress.binding.domain().?, terminal.domain);
        stage = "delivery";

        // Suppress GC on the first delivery so we can interrupt it at
        // retirement and exercise the authenticated remote cleanup path.
        try std.testing.expect(terminal.retry_cut > now);
        try port.submit(port.ptr, binding.table, terminal.id, terminal.lineage, terminal.domain, terminal.decision, 0);
        try cold.run();
        stage = "retirement";
        for (reads, 0..) |read, i| {
            const final = (try replacement.observeStatement(read)).observed.participant.?;
            try std.testing.expect(final.retired != 0);
            try std.testing.expect(if (expire) final.phase == .aborted else final.phase == .committed);
            try std.testing.expectEqualDeep(terminal.decision.logical, final.logical);
            try voters[1].expectRowInGroup(io, groups[i], keys[i], if (expire) "{\"count\":1}" else "{\"count\":2}");
        }
        if (expire) return;
        stage = "remote purge";
        const cleanup_writer = cold.server.routedRaftBatchWriter();
        const cleanup_hop = app.public_api.internal_batch_forwarding.Context{ .remaining_ms = 5000, .forwards_remaining = 0, .campaign_allowed = false };
        const cleanup = app.db.types.BatchRequest{ .sync_level = .write, .transaction = .{ .cleanup = .{ .txn_id = txn, .cutoff_timestamp = terminal.retry_cut, .retained_cutoff_timestamp = terminal.retry_cut } } };
        try std.testing.expectError(error.ShardWorkChanged, cleanup_writer.write(a, .transaction, groups[1], binding.table, cleanup, cleanup_hop, .{}));
        try std.testing.expectError(error.ShardWorkChanged, cleanup_writer.write(a, .{ .catalog = reads[0].fence }, groups[0], binding.table, cleanup, cleanup_hop, .{}));
        _ = (try cleanup_writer.write(a, .{ .catalog = reads[1].fence }, groups[1], binding.table, cleanup, cleanup_hop, .{})) orelse return error.MissingCleanup;
        try std.testing.expectEqual(.absent, (try replacement.observeStatement(reads[1])).observed.participant.?.phase);
        stage = "coordinator purge";
        const retired = (try replacement.observeStatement(reads[0])).observed.participant.?;
        try port.submit(port.ptr, binding.table, terminal.id, terminal.lineage, terminal.domain, retired, terminal.retry_cut);
        try cold.run();
        try std.testing.expectEqual(.absent, (try replacement.observeStatement(reads[0])).observed.participant.?.phase);
    }
    fn run(io: std.Io, dir: std.Io.Dir, root: []const u8, drain_only: bool) !void {
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{.{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "", .end_key = null }};
        // Ordered installation requires a versioned point projection.
        var catalog_fixture = Catalog{ .revision = if (drain_only) 17 else 0, .snapshot = .{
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
        if (drain_only) {
            // An empty table can reach migration before any foreground
            // write or maintenance job has established a work assignment.
            var descriptor = try voters[0].bound.owner.loadDescriptorWithDeadline(a, group, binding.table, null);
            defer descriptor.deinit(a);
            const cold = mounted.TableHost.StatementRead{
                .owner = voters[0].bound.owner,
                .table = binding.table,
                .descriptor = descriptor,
                .fence = fence,
                .participant = null,
                .deadline_ns = std.math.maxInt(u64),
            };
            try std.testing.expectError(error.ShardWorkChanged, original.observeBaseline(cold));
            try std.testing.expectError(error.ShardWorkChanged, original.acquireWork(group, .none));
            const keys = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(16));
            const signer = local.storage_db_root_signing_identity.State{ .root_incarnation = members[0].root_incarnation, .seed = @splat(16), .public_key = keys.public_key.toBytes() };
            const proof = try original.inspectLegacyOwner(cold, @splat(42), signer);
            const current = try original.observeBaseline(cold);
            try proof.verifyPrefix(@splat(42), binding.table_id, group, signer.public_key, current.config);
            try std.testing.expectEqual(current.index, proof.quepaxa.?.index);
            try std.testing.expectEqual(current.hash, proof.quepaxa.?.hash);
        }
        // Admission retains the current assignment in the queued job.
        try original_dispatch.server.artifactPublicationPort().enqueue(group, namespace, proposal);
        var write: [1]app.db.types.BatchWrite = undefined;
        const suspended = try original.acquireWork(group, .none);
        const original_port = original_dispatch.server.artifactPublicationPort();
        const producer_before = (try original_port.acquire_work_fn.?(original_port.ptr, group)).?;
        try std.testing.expectEqual(suspended.encode(), producer_before);
        try original.batchOwned(a, fence, binding.table, batch("{\"count\":1}", &write), .none, suspended);

        if (drain_only) {
            var descriptor = try voters[0].bound.owner.loadDescriptorWithDeadline(a, group, binding.table, null);
            defer descriptor.deinit(a);
            var request = mounted.TableHost.StatementRead{
                .owner = voters[0].bound.owner,
                .table = binding.table,
                .descriptor = descriptor,
                .fence = fence,
                .participant = null,
                .deadline_ns = std.math.maxInt(u64),
            };
            const cut = try original.ensureBaselineProtocol(request, try original.observeBaseline(request));
            const activation = @import("metadata/storage/statement_activation.zig");
            const route = activation.Range{
                .group = group,
                .shard = identity.shard_id,
                .range = identity.range_id,
                .bounds = local.storage_statement_read_fence.RankedRead.rangeDigest(ranges[0].start_key, ranges[0].end_key orelse ""),
                .primary_root = cut.primary_root,
                .placement = cut.placement,
                .quepaxa = cut.config,
            };
            const plan = activation.Intent{
                .metadata_group = binding.metadata_group,
                .incarnation = binding.metadata_incarnation,
                .table = binding.table_id,
                .generation = 2,
                .definition = @splat(9),
                .baseline = 1,
                .ranges = &.{route},
            };
            const digest = try plan.digest(a);
            try std.testing.expectError(error.InvalidTableTransitionFence, original.drainBaseline(request, cut, plan, @splat(42)));
            var wrong = cut;
            wrong.config.epoch += 1;
            try std.testing.expectError(error.InvalidTimelineOwner, original.drainBaseline(request, wrong, plan, digest));
            wrong = cut;
            wrong.hash[0] ^= 1;
            try std.testing.expectError(error.PrefixChanged, original.drainBaseline(request, wrong, plan, digest));
            try std.testing.expectEqual(cut.index, try voters[0].replica.appliedIndex());
            const initial_keys = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(16));
            const initial_signer = local.storage_db_root_signing_identity.State{ .root_incarnation = cut.placement.root, .seed = @splat(16), .public_key = initial_keys.public_key.toBytes() };
            try std.testing.expectEqual(.legacy, try original.baselinePhase(group));
            const probe = try original.inspectLegacyOwner(request, plan.logicalDigest(), initial_signer);
            try probe.verifyPrefix(plan.logicalDigest(), plan.table, group, initial_signer.public_key, cut.config);
            try std.testing.expect(!probe.drained);
            try std.testing.expectError(error.InvalidTableTransitionFence, original.prepareDrain(request, plan, @splat(42), initial_signer));
            // Simulate an accepted preparation whose selected voter lost
            // work ownership before drain. No slot may be consumed until
            // metadata accepts a replacement and sends a fresh request.
            var prior = route;
            prior.placement = .{ .node = members[1].node_id, .store = members[1].store_id, .root = members[1].root_incarnation, .replica = 2, .version = 1 };
            prior.primary_root +%= 1;
            var abandoned = plan;
            abandoned.ranges = &.{prior};
            const abandoned_digest = try abandoned.digest(a);
            const alternate = try original.prepareDrain(request, abandoned, abandoned_digest, initial_signer);
            try std.testing.expect(alternate.replacement and !alternate.drained);
            try std.testing.expectEqual(.legacy, try original.baselinePhase(group));
            try std.testing.expectEqual(cut.index, try voters[0].replica.appliedIndex());
            const rebound_plan = try alternate.successor(a, abandoned, group, initial_signer.public_key);
            defer a.free(rebound_plan.ranges);
            try std.testing.expectEqualDeep(route, rebound_plan.ranges[0]);
            try std.testing.expectError(error.InvalidTimelineOwner, alternate.successor(a, plan, group, initial_signer.public_key));
            const drained = try original.prepareDrain(request, plan, digest, initial_signer);
            try drained.verifyPrefix(digest, plan.table, group, initial_signer.public_key, cut.config);
            try std.testing.expect(drained.drained);
            try std.testing.expectEqual(.drained, try original.baselinePhase(group));
            const committed = try original.observeDrainedBaseline(request, plan.logicalDigest());
            try std.testing.expectEqual(cut.index + 1, committed.index);
            try std.testing.expectEqualDeep(plan.logicalDigest(), committed.authority.drain);
            network.isolated.store(members[0].node_id, .release);
            var local_descriptor = try voters[1].bound.owner.loadDescriptorWithDeadline(a, group, binding.table, null);
            defer local_descriptor.deinit(a);
            request.owner = voters[1].bound.owner;
            request.descriptor = local_descriptor;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, successor.observeBaseline(request));
            const recovered = try successor.observeDrainedBaseline(request, plan.logicalDigest());
            try std.testing.expectEqual(committed.index, recovered.index);
            try std.testing.expectEqualDeep(committed.hash, recovered.hash);
            try std.testing.expectEqual(members[1].node_id, recovered.placement.node);
            try std.testing.expectError(error.PrefixChanged, successor.ensureBaselineProtocol(request, recovered));
            try std.testing.expectEqual(committed.index, try voters[1].replica.appliedIndex());
            // Require a new signed quorum observation from the surviving
            // member before constructing a replacement preparation.
            const keys = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(17));
            const signer = local.storage_db_root_signing_identity.State{ .root_incarnation = recovered.placement.root, .seed = @splat(17), .public_key = keys.public_key.toBytes() };
            try std.testing.expectError(error.InvalidTableTransitionFence, successor.proveDrainedOwner(request, plan, @splat(42), signer));
            const proof = try successor.proveDrainedOwner(request, plan, digest, signer);
            {
                const Projection = @import("metadata/storage/raft_apply_contract.zig").CatalogProjectionRequest;
                const check = Projection{ .statement_mounted_owner = .{
                    .table = plan.table,
                    .shard = group,
                    .challenge = digest,
                    .proof = proof,
                } };
                const wire = try std.json.Stringify.valueAlloc(a, check, .{});
                defer a.free(wire);
                var decoded = try std.json.parseFromSlice(Projection, a, wire, .{});
                defer decoded.deinit();
                try std.testing.expectEqualDeep(check, decoded.value);
                const received = decoded.value.statement_mounted_owner;
                try received.proof.verifyPrefix(received.challenge, received.table, received.shard, signer.public_key, proof.config().?);
            }
            try std.testing.expectEqualDeep(recovered.hash, proof.quepaxa.?.hash);
            try std.testing.expectEqual(committed.index, proof.quepaxa.?.index);
            const unsealed = try activation.OwnerProof.signPrefix(digest, plan.table, group, recovered.placement, recovered.primary_root, proof.quepaxa.?, signer, false);
            try std.testing.expectError(error.InvalidTimelineOwner, unsealed.successor(a, plan, group, signer.public_key));
            var modified = proof;
            modified.quepaxa.?.hash[0] ^= 1;
            try std.testing.expectError(error.InvalidTimelineOwner, modified.successor(a, plan, group, signer.public_key));
            const rebound = try proof.successor(a, plan, group, signer.public_key);
            defer a.free(rebound.ranges);
            const replacement_route = rebound.ranges[0];
            try std.testing.expectEqualDeep(recovered.placement, replacement_route.placement);
            try std.testing.expectEqual(recovered.primary_root, replacement_route.primary_root);
            try std.testing.expect(rebound.sameCut(plan));
            try std.testing.expectEqual(committed.index, try voters[1].replica.appliedIndex());
            const accepted = try rebound.digest(a);
            request.fence = try routing.preparedFence(binding.table, routing.resolveRouteForKey("doc").?, try rebound.timeline(), .{});
            try std.testing.expectError(error.InvalidTimelineOwner, successor.installBaseline(request, recovered, plan, digest));
            try std.testing.expectError(error.ApplicationDecoderUnavailable, successor.installBaseline(request, recovered, rebound, accepted));
            try std.testing.expectEqual(committed.index, try voters[1].replica.appliedIndex());
            network.isolated.store(0, .release);
            try std.testing.expectEqual(17, request.fence.catalog_revision);
            const verifier = request.owner.statementVerifier(group, binding.table, request.descriptor, request.deadline_ns);
            try std.testing.expectError(error.InvalidTimelineOwner, verifier.verifyUninstalledRange((try rebound.timeline()).lineage, @splat(8), recovered.primary_root));
            try std.testing.expectError(error.InvalidTableTransitionFence, successor.deliverBaseline(request, rebound, digest, signer));
            try std.testing.expectError(error.InvalidTimelineOwner, successor.deliverBaseline(request, plan, digest, signer));
            try std.testing.expectEqual(committed.index, try voters[1].replica.appliedIndex());
            const delivered = try successor.deliverBaseline(request, rebound, accepted, signer);
            try std.testing.expectEqual(.installed, try successor.baselinePhase(group));
            const installed = try successor.observeStatement(request);
            try std.testing.expectEqual(committed.index + 1, installed.proof.applied_index);
            try std.testing.expectEqualDeep(installed.proof, (try successor.observeStatement(request)).proof);
            try std.testing.expectEqual(recovered.primary_root, installed.observed.progress.binding.root);
            // Simulate recovery from the previous owner selection after
            // installation. The surviving replica can prove the logical
            // cut but cannot acknowledge on behalf of the old placement.
            try std.testing.expectError(error.InvalidTimelineOwner, successor.recoverBaseline(request, plan, digest, signer));
            try std.testing.expectError(error.InvalidTableTransitionFence, successor.proveInstalledOwner(request, plan, accepted, signer));
            const installed_owner = try successor.proveInstalledOwner(request, plan, digest, signer);
            try std.testing.expectEqual(installed.proof.applied_index, installed_owner.quepaxa.?.index);
            try std.testing.expectEqualDeep(installed.proof.quepaxa.?.prefix, installed_owner.quepaxa.?.hash);
            const after_install = try installed_owner.successor(a, plan, group, signer.public_key);
            defer a.free(after_install.ranges);
            try std.testing.expectEqualDeep(accepted, try after_install.digest(a));
            try std.testing.expectEqual(installed.proof.applied_index, try voters[1].replica.appliedIndex());
            const ack = try successor.recoverBaseline(request, rebound, accepted, signer);
            try std.testing.expectEqualDeep(delivered, ack);
            try std.testing.expectEqualDeep(delivered, try successor.deliverBaseline(request, rebound, accepted, signer));
            try ack.verifyPrefix(accepted, replacement_route, signer.public_key, .{
                .config = recovered.config,
                .index = installed.proof.applied_index,
                .hash = installed.proof.quepaxa.?.prefix,
            });
            try std.testing.expectEqualDeep(ack, try successor.recoverBaseline(request, rebound, accepted, signer));
            var foreign = signer;
            foreign.root_incarnation += 1;
            try std.testing.expectError(error.InvalidTimelineOwner, successor.recoverBaseline(request, rebound, accepted, foreign));
            try std.testing.expectError(error.InvalidTimelinePosition, successor.installBaseline(request, recovered, rebound, accepted));
            try std.testing.expectEqual(installed.proof.applied_index, try voters[1].replica.appliedIndex());

            const action = mounted.TableHost.StatementAction{ .mutation = .{
                .rows = batch("{\"count\":2}", &write),
                .clock = .{ .lineage = (try rebound.timeline()).lineage, .physical = 1234 },
                .request_id = 4551,
            } };
            // Local installation alone cannot open public writes.
            try std.testing.expectError(error.TopologyChanged, successor.submitStatement(request, installed, action));
            try std.testing.expectEqual(installed.proof.applied_index, try voters[1].replica.appliedIndex());
            tables[0].statement_timeline = try rebound.timeline();
            catalog_fixture.revision += 1;
            var stale = installed;
            stale.proof.quepaxa.?.mount_generation += 1;
            try std.testing.expectError(error.SqlRelationOwnerChanged, successor.submitStatement(request, stale, action));
            stale = installed;
            stale.proof.quepaxa.?.prefix[0] ^= 1;
            try std.testing.expectError(error.PrefixChanged, successor.submitStatement(request, stale, action));
            const written = try successor.submitStatement(request, installed, action);
            try std.testing.expectEqual(installed.proof.applied_index + 1, written);
            try std.testing.expectError(error.PrefixChanged, successor.submitStatement(request, installed, action));
            const mutated = try successor.observeStatement(request);
            try std.testing.expectEqual(written, mutated.proof.applied_index);
            try voters[1].expectRow(io, "{\"count\":2}");
            const closed = try successor.submitStatement(request, mutated, .{ .close = 1235 });
            try std.testing.expectEqual(written + 1, closed);
            const advanced = try successor.observeStatement(request);
            try std.testing.expectEqual(closed, advanced.observed.progress.progress.position.index);
            try std.testing.expectEqual(local.storage_statement_read_fence.timeline.Time.tick(1235), advanced.observed.progress.progress.closed);
            try std.testing.expectError(error.ReadUnavailable, successor.submitStatement(request, advanced, .{ .close = 1235 }));
            // An identified retry after a close uses the original command
            // result without assigning a second timestamp or slot.
            var retry = action;
            retry.mutation.clock.physical += 10;
            try std.testing.expectEqual(written, try successor.submitStatement(request, advanced, retry));
            retry.mutation.rows = batch("{\"count\":3}", &write);
            try std.testing.expectError(error.RequestConflict, successor.submitStatement(request, advanced, retry));
            try std.testing.expectEqual(closed, try voters[1].replica.appliedIndex());
            const server = &successor_dispatch.server;
            const prior_owner = server.kernel_owner_source;
            server.kernel_owner_source = request.owner;
            defer server.kernel_owner_source = prior_owner;
            const writer = server.localRaftBatcher();
            var canceled = std.atomic.Value(bool).init(true);
            const routed = batch("{\"count\":4}", &write);
            try std.testing.expectError(error.Canceled, writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, routed, .fromAtomic(&canceled)));
            try std.testing.expectEqual(closed, try voters[1].replica.appliedIndex());
            try writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, routed, .none);
            try voters[1].expectRow(io, "{\"count\":4}");
            const identified = batch("{\"count\":5}", &write);
            for (0..2) |_| try writer.batchGroupIdentified(a, request.fence, binding.table, identified, .none, 4552);
            try voters[1].expectRow(io, "{\"count\":5}");
            try std.testing.expectEqual(closed + 2, try voters[1].replica.appliedIndex());
            const active_cut = try successor.observeStatement(request);
            const last_ns: u64 = @intCast(@backingInt(active_cut.observed.progress.progress.closed) >> 64);
            const next_second = (last_ns / std.time.ns_per_s + 1) * std.time.ns_per_s;
            try server.closeStatementRangeForTest(binding.table_id, binding.table, group, last_ns);
            try std.testing.expectEqual(closed + 2, try voters[1].replica.appliedIndex());
            for (0..2) |_| try server.closeStatementRangeForTest(binding.table_id, binding.table, group, next_second);
            const idle = try successor.observeStatement(request);
            try std.testing.expectEqual(closed + 3, idle.proof.applied_index);
            try std.testing.expectEqual(local.storage_statement_read_fence.timeline.Time.tick(next_second), idle.observed.progress.progress.closed);

            // Lose the reply after recording a single-participant commit.
            // Replace the coordinator and reconstruct completion from storage.
            const txn_id: [16]u8 = @splat(83);
            const name = try local.api_local_transaction_contract.participantIdForGroup(a, binding.table, group);
            defer a.free(name);
            var begin = app.db.types.BatchRequest{
                .sync_level = .write,
                .transaction = .{ .begin = .{
                    .txn_id = txn_id,
                    .begin_timestamp = 11,
                    .created_at_ns = 12,
                    .topology_epoch = request.fence.topology_epoch,
                    .participants = &.{name},
                } },
            };
            try std.testing.expectError(error.InvalidSourceAdmission, writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, begin, .none));
            try std.testing.expectEqual(idle.proof.applied_index, try voters[1].replica.appliedIndex());
            begin.transaction.?.begin.ordinary_producer = true;
            writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, begin, .none) catch |err| {
                std.log.err("mounted begin failed {s}", .{@errorName(err)});
                return err;
            };
            var prepared = batch("{\"count\":6}", &write);
            prepared.transaction = .{ .prepare = .{ .ordinary_producer = true, .txn_id = txn_id, .topology_epoch = request.fence.topology_epoch } };
            writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, prepared, .none) catch |err| {
                std.log.err("mounted prepare failed {s}", .{@errorName(err)});
                return err;
            };
            try voters[1].expectRow(io, "{\"count\":5}");
            writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, .{
                .sync_level = .write,
                .transaction = .{ .resolve = .{ .txn_id = txn_id, .status = .committed, .commit_version = 21 } },
            }, .none) catch |err| {
                std.log.err("mounted commit failed {s}", .{@errorName(err)});
                return err;
            };
            var cold_dispatch: Dispatcher = undefined;
            try cold_dispatch.init(io, &voters[1], catalog);
            defer cold_dispatch.deinit();
            cold_dispatch.server.kernel_owner_source = request.owner;
            defer cold_dispatch.server.kernel_owner_source = null;
            var probe_request = request;
            probe_request.participant = txn_id;
            const durable = try successor.observeStatement(probe_request);
            const hint = durable.observed.participant.?;
            try std.testing.expect(hint.phase == .committed and hint.retired == 0);
            const progress = durable.observed.progress;
            const port = cold_dispatch.server.timelineRecoveryPort();
            try port.submit(port.ptr, binding.table, txn_id, progress.progress.owner.lineage, progress.binding.domain().?, hint, 0);
            try cold_dispatch.run();
            const retired = try successor.observeStatement(probe_request);
            try std.testing.expect(retired.observed.participant.?.retired != 0);
            try std.testing.expectEqual(durable.proof.applied_index + 2, retired.proof.applied_index);
            try voters[1].expectRow(io, "{\"count\":6}");
            return;
        }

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
        const cleanup: app.db.types.BatchRequest = .{ .sync_level = .write, .transaction = .{ .cleanup = .{
            .txn_id = @splat(22),
            .cutoff_timestamp = 100,
            .retained_cutoff_timestamp = 100,
        } } };
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, cleanup, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, cleanup, .none, suspended));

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

        try std.testing.expectEqual(.sealed, try source.peer.followOnce(1, &source.checkpoint, 2));
        try std.testing.expectEqual(draft.plan.cut - 1, try source.checkpoint.appliedIndex(group));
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

        try verifyForwardNativeInstall(io, root, catalog, draft.image(), draft.plan.cut - 1);
        const data_binary = @import("antfly_platform").env.getenvSlice("ANTFLY_TEST_NATIVE_RETURN_DATA_BINARY");
        if (data_binary) |binary| {
            try writeCliReturnFixture(io, root, catalog, &draft, auth, quorum);
            try runCliReturnFixture(io, binary, root, auth, "stage");
            try verifyCliReadiness(io, root, draft.plan, auth.plan_digest);
        }
        var returned: [target_voters.len]ReturnedVoter = @splat(.{});
        defer for (&returned) |*voter| voter.deinit();
        for (&returned, target_voters) |*voter, node| {
            try voter.initRoot(io, root, node);
            if (data_binary == null) try voter.stage(io, catalog, node, &draft, auth, quorum);
            try voter.open(io, catalog, draft.plan, auth.plan_digest, true);
            try voter.expectRow("{\"count\":2}");
        }
        if (data_binary) |binary| try runCliReturnFixture(io, binary, root, auth, "locked");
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
        if (data_binary) |binary| {
            for (&returned) |*voter| voter.close();
            try runCliReturnFixture(io, binary, root, auth, "stale");
            try runCliReturnFixture(io, binary, root, auth, "resume");
            for (returned[1..]) |*voter| {
                try voter.open(io, catalog, draft.plan, auth.plan_digest, false);
                try voter.expectRow("{\"count\":4}");
            }
            try connectReturned(&returned);
            try electReturned(&returned, 1);
            try returned[1].expectReplay(command, draft.plan.cut - 1);
        }
    }

    fn verifyForwardNativeInstall(io: std.Io, root: []const u8, catalog: CatalogSource, image: @import("replication/return_image.zig").Image, cut: u64) !void {
        const qp = @import("quepaxa");
        const store_wal = @import("storage/wal_runtime.zig");
        const Log = qp.ReplicaLog(3, store_wal.WAL);
        const Genesis = @import("quepaxa/genesis.zig").Genesis(Log);
        const plan: Handoff.Plan = .{
            .migration = 177,
            .group = group,
            .term = 2,
            .index = cut,
            .application = try binding.applicationId(),
            .snapshot_sha256 = try image.digest(),
            .source_voters = &.{ 41, 42, 43 },
            .target_voters = &.{ 31, 32, 33 },
            .native = .{
                .metadata_group = binding.metadata_group,
                .metadata_incarnation = binding.metadata_incarnation,
                .table_id = binding.table_id,
                .table_name = binding.table,
                .image_source = 41,
            },
        };
        const auth: Handoff.Authorization = .{ .plan_digest = try plan.digest(), .verification_root = @splat(51) };
        var seals: [3]Handoff.Receipt = undefined;
        for (plan.source_voters, &seals) |node, *seal| seal.* = try plan.receipt(node, Handoff.voterKey(auth.verification_root, group, node));
        const bundle: replicas.RaftImportBundle = .{ .plan = plan, .authorization = auth, .seals = &seals, .image = image };
        var target: ReturnedVoter = .{};
        try target.initRoot(io, root, 31);
        defer target.deinit();
        for (0..4) |pass| {
            try target.initApply(io, catalog);
            defer target.deinitApply();
            var projection = try ApplyStore.init(a, .{ .root_dir = target.root.?, .native_source_delegate = true, .context = target.owner.context.handle });
            defer projection.deinit();
            target.machine.topology_apply_store = &projection;
            if (pass < 2) {
                try Replica.stageRaftImport(a, io, target.node, &target.machine, bundle);
                try target.expectRow("{\"count\":2}");
                try std.testing.expectError(error.ConflictingHandoff, projection.verifyNativeRaftImport(group, cut, @splat(0x66)));
                try std.testing.expectEqual(cut, (try projection.latestBatch(group)).?.commit_index);
                continue;
            }
            // Reopen the real staged WAL and storage owners, then apply a
            // normal QuePaxa command above the imported application cut.
            const cfg = try plan.nativeLogConfig(Log, target.node, auth, &seals, image);
            var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, target.root.?, group, target.node);
            defer layout.deinit(a);
            const parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(layout.root_dir).?, .{});
            defer parent.close(io);
            var genesis = try Genesis.open(io, parent, std.fs.path.basename(layout.root_dir), cfg, .recover);
            defer genesis.deinit();
            try std.testing.expect(!genesis.pending);
            const wal_path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{layout.root_dir}, 0);
            defer a.free(wal_path);
            var journal = try store_wal.WAL.open(wal_path.ptr, store_wal.WalOptions{ .backend = .lsm });
            defer journal.close();
            var log = try genesis.openLog(a, &journal);
            defer log.deinit();
            var results: runtime.RaftTableApplyStateMachine.QuePaxaResults = .{ .table = &target.machine };
            defer results.deinit();
            var machine: app.raft.state_machine.DataStateMachine = .{
                .alloc = a,
                .applied_sink = app.raft.state_machine.noopAppliedIndexSink(),
                .snapshot_builder = @import("raft/managed_host.zig").dataApplySnapshotBuilderWithHistory(&projection, .retain),
                .delegate = target.machine.quepaxaStateMachine(),
            };
            var checkpoint = try genesis.openApplication(&log, machine.stateMachine(), results.observer());
            defer checkpoint.deinit();
            if (pass == 3) {
                try std.testing.expectEqual(cut + 1, try checkpoint.appliedIndex(group));
                try projection.verifyNativeRaftImport(group, cut, auth.plan_digest);
                try target.expectRow("{\"count\":3}");
                continue;
            }
            try std.testing.expectEqual(cut, try checkpoint.appliedIndex(group));
            var write: [1]app.db.types.BatchWrite = undefined;
            const bytes = try target.encodeRows(io, batch("{\"count\":3}", &write));
            defer a.free(bytes);
            const value = Log.digest(1, bytes);
            try log.retain(value, 1, bytes);
            try log.learnFrom(target.node, try log.slot(cut + 1), value);
            const started = std.Io.Clock.now(.awake, io);
            while (true) {
                const progressed = log.applyOne(a, &checkpoint) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        if (started.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() >= 5000)
                            return err;
                        try io.sleep(.fromMilliseconds(10), .awake);
                        continue;
                    },
                    else => return err,
                };
                try std.testing.expect(progressed);
                break;
            }
            try std.testing.expectEqual(cut + 1, try (try checkpoint.commandResult(group, cut + 1, value, try log.prefixHash(cut + 1))).requireSuccess());
            try projection.verifyNativeRaftImport(group, cut, auth.plan_digest);
            try target.expectRow("{\"count\":3}");
        }
    }

    fn writeCliReturnFixture(io: std.Io, root: []const u8, catalog: CatalogSource, draft: *const ReturnDraft, auth: Handoff.Authorization, seals: []const Handoff.Receipt) !void {
        const bundle_path = try std.fs.path.join(a, &.{ root, "return-cli" });
        defer a.free(bundle_path);
        const cwd = std.Io.Dir.cwd();
        try cwd.createDirPath(io, bundle_path);
        const bundle_dir = try cwd.openDir(io, bundle_path, .{});
        defer bundle_dir.close(io);
        try writeReturnBundle(io, bundle_dir, draft, auth, seals);

        var placement: [target_voters.len]app.raft.PlacementIntent = undefined;
        for (target_voters, &placement) |node, *intent| {
            intent.* = .{
                .store_id = node + 100,
                .record = .{
                    .group_id = group,
                    .local_node_id = node,
                    .replica_id = node,
                    .bootstrap_mode = .native_raft_return,
                    .native_return_plan = auth.plan_digest,
                },
                .peer_node_ids = &target_voters,
            };
        }
        var borrowed = try catalog.adminSnapshot();
        defer catalog.freeAdminSnapshot(&borrowed);
        var snapshot = borrowed;
        snapshot.placement_intents = &placement;
        const json = try std.json.Stringify.valueAlloc(a, snapshot, .{});
        defer a.free(json);
        try bundle_dir.writeFile(io, .{ .sub_path = "catalog.json", .data = json });

        // The destination is enrolled, but routing still names only the source.
        var source_placement: [members.len]app.raft.PlacementIntent = undefined;
        for (members, &source_placement, 1..) |member, *intent, replica_id| {
            intent.* = .{
                .store_id = member.store_id,
                .record = .{
                    .group_id = group,
                    .local_node_id = member.node_id,
                    .replica_id = replica_id,
                    .bootstrap_mode = .quepaxa_genesis,
                    .metadata_version = 1,
                },
                .peer_node_ids = draft.plan.source_voters,
            };
        }
        var stores: [target_voters.len]app.metadata.StoreRecord = undefined;
        var nodes: [target_voters.len]app.metadata.NodeRecord = undefined;
        const root_signing = @import("antfly_local_sources").storage_db_root_signing_identity;
        for (target_voters, &stores, &nodes) |node, *store, *record| {
            const destination = try std.fmt.allocPrint(a, "{s}/returned-{d}", .{ root, node });
            defer a.free(destination);
            try cwd.createDirPath(io, destination);
            const disk = try root_signing.loadOrCreate(a, io, destination);
            store.* = .{
                .node_id = node,
                .store_id = node + 100,
                .role = borrowed.tables[0].placement_role,
                .replica_root_incarnation = disk.root_incarnation,
                .replica_root_public_key = disk.public_key,
            };
            record.* = .{ .node_id = node };
        }
        snapshot.nodes = &nodes;
        snapshot.stores = &stores;
        snapshot.placement_intents = &source_placement;
        const source_json = try std.json.Stringify.valueAlloc(a, snapshot, .{});
        defer a.free(source_json);
        try bundle_dir.writeFile(io, .{ .sub_path = "source-catalog.json", .data = source_json });
    }

    fn writeReturnBundle(io: std.Io, bundle_dir: std.Io.Dir, draft: *const ReturnDraft, auth: Handoff.Authorization, seals: []const Handoff.Receipt) !void {
        const Bundle = @import("data/native_raft_return.zig").Bundle;
        const metadata = try std.json.Stringify.valueAlloc(a, Bundle.Metadata{
            .target_group = draft.plan.target_group,
            .seals = seals,
            .receipts = draft.receipts,
        }, .{});
        defer a.free(metadata);
        try bundle_dir.writeFile(io, .{ .sub_path = "return.json", .data = metadata });
        try bundle_dir.writeFile(io, .{ .sub_path = "snapshot.bin", .data = draft.image().bytes });
        if (draft.image().manifest.len != 0)
            try bundle_dir.writeFile(io, .{ .sub_path = "snapshot-manifest.bin", .data = draft.image().manifest });

        const digest = std.fmt.bytesToHex(auth.plan_digest, .lower);
        const approvals = try std.json.Stringify.valueAlloc(a, &.{.{ .plan = draft.plan, .authorized = &digest }}, .{});
        defer a.free(approvals);
        try bundle_dir.writeFile(io, .{ .sub_path = "approved.json", .data = approvals });
    }

    fn prepareLiveFixtureRoots(io: std.Io, root: []const u8) !void {
        const dir = try std.Io.Dir.cwd().openDir(io, root, .{});
        defer dir.close(io);
        const Root = struct { node: u64, incarnation: u128, public_key: [32]u8 };
        var roots: [6]Root = undefined;
        const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
        for (&roots, 11..) |*item, node| {
            const relative = try std.fmt.allocPrint(a, "voter-{d}", .{node});
            defer a.free(relative);
            try dir.createDirPath(io, relative);
            const path = try std.fs.path.join(a, &.{ root, relative });
            defer a.free(path);
            const state = try signing.loadOrCreate(a, io, path);
            item.* = .{ .node = @intCast(node), .incarnation = state.root_incarnation, .public_key = state.public_key };
        }
        const encoded = try std.json.Stringify.valueAlloc(a, &roots, .{});
        defer a.free(encoded);
        try dir.writeFile(io, .{ .sub_path = "roots.json", .data = encoded });
    }

    fn verifyCliReadiness(io: std.Io, root: []const u8, plan: Handoff.ReturnPlan, digest: [32]u8) !void {
        const readiness = @import("replication/return_readiness.zig");
        const bundle = try std.fs.path.join(a, &.{ root, "return-cli" });
        defer a.free(bundle);
        const dir = try std.Io.Dir.cwd().openDir(io, bundle, .{});
        defer dir.close(io);
        const encoded = try dir.readFileAlloc(io, "readiness.json", a, .limited(64 * 1024));
        defer a.free(encoded);
        const parsed = try std.json.parseFromSlice([]const readiness.Receipt, a, encoded, .{});
        defer parsed.deinit();
        const expected: readiness.Scope = .{
            .metadata_group = binding.metadata_group,
            .metadata_incarnation = binding.metadata_incarnation,
            .table_id = binding.table_id,
            .target_group = group,
            .plan_digest = digest,
        };
        const root_signing = @import("antfly_local_sources").storage_db_root_signing_identity;
        var enrolled: [target_voters.len]readiness.Destination = undefined;
        for (target_voters, &enrolled) |node, *destination| {
            const path = try std.fmt.allocPrint(a, "{s}/returned-{d}", .{ root, node });
            defer a.free(path);
            const disk = try root_signing.load(a, io, path);
            destination.* = .{
                .node_id = node,
                .store_id = node + 100,
                .root_incarnation = disk.root_incarnation,
                .public_key = disk.public_key,
            };
        }
        try std.testing.expectEqual(target_voters.len, parsed.value.len);
        try readiness.verifyAll(plan, expected, &enrolled, parsed.value);
        try std.testing.expectError(error.IncompleteReturnReadiness, readiness.verifyAll(plan, expected, &enrolled, parsed.value[1..]));
        var crossed: [target_voters.len]readiness.Receipt = parsed.value[0..target_voters.len].*;
        crossed[1] = crossed[0];
        try std.testing.expectError(error.ConflictingReturnReadiness, readiness.verifyAll(plan, expected, &enrolled, &crossed));
        crossed[1] = parsed.value[1];
        crossed[1].signature[0] ^= 1;
        try std.testing.expectError(error.InvalidReturnReadinessSignature, readiness.verifyAll(plan, expected, &enrolled, &crossed));
    }

    fn runCliReturnFixture(io: std.Io, binary: []const u8, root: []const u8, auth: Handoff.Authorization, phase: []const u8) !void {
        const key = std.fmt.bytesToHex(auth.verification_root, .lower);
        var child = try std.process.spawn(io, .{
            .argv = &.{ "python3", "bench/consensus/native_raft_return_stage.py", binary, root, &key, phase },
            .stdin = .ignore,
            .stdout = .inherit,
            .stderr = .inherit,
        });
        try std.testing.expectEqual(std.process.Child.Term{ .exited = 0 }, try child.wait(io));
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

        fn initRoot(self: *@This(), io: std.Io, root: []const u8, node: u64) !void {
            self.node = node;
            self.root = try std.fmt.allocPrint(a, "{s}/returned-{d}", .{ root, node });
            try std.Io.Dir.cwd().createDirPath(io, self.root.?);
            self.catalog_path = try std.fs.path.join(a, &.{ self.root.?, "catalog" });
        }

        fn stage(self: *@This(), io: std.Io, catalog: CatalogSource, node: u64, draft: *const ReturnDraft, auth: Handoff.Authorization, seals: []const Handoff.Receipt) !void {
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
            if (create) {
                var record: app.raft.ReplicaRecord = .{
                    .local_node_id = self.node,
                    .group_id = group,
                    .replica_id = self.node,
                    .bootstrap_mode = .native_raft_return,
                    .native_return_plan = @as([32]u8, @splat(93)),
                };
                try std.testing.expectError(error.ReplicaAdmissionRejected, self.host().ensureReplica(record));
                try std.testing.expect(!self.host().hasReplica(group));
                record.native_return_plan = authorized;
                _ = try self.host().ensureReplica(record);
            }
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

test "OCR recovery catalog requires every replica to decode duf11" {
    const protocol = @import("common/data_raft_protocol.zig");
    const sources = @import("antfly_local_sources");
    const inventory = sources.storage_db_artifact_inventory;
    var request: sources.storage_db_selected_root.db.types.BatchRequest = .{ .artifact_catalog = .{
        .namespace = @splat(1),
        .catalogs = .{},
        .binding = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3), .effect_protocol = inventory.document_reader_provenance_protocol },
    } };
    try std.testing.expect((try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request)) < protocol.batch_ocr_recovery_protocol_version);
    request.artifact_catalog.?.binding.effect_protocol = inventory.ocr_recovery_protocol;
    try std.testing.expectEqual(protocol.batch_ocr_recovery_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    const a = std.testing.allocator;
    const catalog = @import("antfly_local_sources").storage_db_catalog_enrichment_catalog;
    const recipe =
        \\{"type":"document_extraction","config":{"ocr":{"mode":"visual_descriptions"}}}
    ;
    const raw = try catalog.serializeCatalog(a, &.{.{ .name = "pictures", .kind = .asset, .source_field = "pdf", .producer_json = recipe }});
    defer a.free(raw);
    const catalogs: inventory.Catalogs = .{ .enrichments = raw };
    var cache = inventory.SemanticDigestCache{};
    const previous = request.artifact_catalog.?.binding;
    try std.testing.expectEqual(inventory.visual_description_protocol, try catalogs.effectProtocolFor(a, previous, 15));
    try std.testing.expectEqual(inventory.visual_description_protocol, try cache.effectProtocolFor(a, catalogs, previous, 15));
    try std.testing.expectEqual(inventory.visual_description_protocol, try cache.effectProtocolFor(std.testing.failing_allocator, catalogs, previous, 15));
    request.artifact_catalog.?.binding.effect_protocol = inventory.visual_description_protocol;
    try std.testing.expect(request.artifact_catalog.?.binding.valid());
    try std.testing.expectEqual(protocol.batch_visual_description_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    const selected =
        \\{"type":"document_extraction","config":{"ocr":{"mode":"visual_descriptions","caption_selection":"all"}}}
    ;
    const mixed = try catalog.serializeCatalog(a, &.{ .{ .name = "pictures", .kind = .asset, .source_field = "pdf", .producer_json = recipe }, .{ .name = "all_pictures", .kind = .asset, .source_field = "pdf", .producer_json = selected } });
    defer a.free(mixed);
    const next: inventory.Catalogs = .{ .enrichments = mixed };
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, next, previous, 15);
    try std.testing.expectEqual(inventory.caption_selection_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_caption_selection_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    const routed =
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":true}}}
    ;
    const both = try catalog.serializeCatalog(a, &.{ .{ .name = "pictures", .kind = .asset, .source_field = "pdf", .producer_json = selected }, .{ .name = "literal", .kind = .asset, .source_field = "pdf", .producer_json = routed } });
    defer a.free(both);
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, .{ .enrichments = both }, previous, 15);
    try std.testing.expectEqual(inventory.content_aware_ocr_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_content_aware_ocr_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
}
