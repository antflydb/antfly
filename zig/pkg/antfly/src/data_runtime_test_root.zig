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
    _ = @import("replication/return_export.zig");
    _ = @import("replication/handoff.zig");
    _ = @import("data/native_return_lineage.zig");
    _ = @import("data/runtime_status_group_index_test.zig");
    _ = @import("quepaxa/follower.zig");
    _ = @import("quepaxa/handoff_client.zig");
    _ = @import("quepaxa/results.zig");
    _ = @import("data/quepaxa_table.zig");
    _ = @import("data/statement_recovery.zig");
    _ = @import("data/quepaxa_replica.zig");
    _ = @import("data/quepaxa_successor_admission.zig");
    _ = @import("data/quepaxa_placement_retry.zig");
    _ = @import("data/quepaxa_work_probe.zig");
    _ = @import("data/quepaxa_shards.zig");
    _ = raft_batch;
    _ = runtime_status;
    _ = indexes;
    _ = table_writes;
    _ = private_provisioning;
    _ = @import("data/managed_replica.zig");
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

test "data runtime reports committed visibility when the storage owner is unavailable" {
    const VisibilityWait = @import("data/visibility_wait.zig").VisibilityWait;
    var wait: VisibilityWait = .{ .clock = .{}, .cancellation = .none };
    try std.testing.expectEqual(@as(anyerror, error.EnrichmentRetryInProgress), wait.classify(error.StorageKernelOwnerTransitionRequired));
    try std.testing.expectEqual(@as(anyerror, error.EnrichmentRetryInProgress), wait.classify(error.StorageOwnerAdmissionPending));
    try std.testing.expectEqual(@as(anyerror, error.EnrichmentWorkerFailed), wait.classify(error.Corrupted));
    wait.clock.deadline_ns = 0;
    try std.testing.expectEqual(@as(anyerror, error.EnrichmentWaitTimeout), wait.classify(error.Cancelled));
}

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

test "data runtime commit requirements share exact prepare admission without lowering a higher mutation floor" {
    const Request = @import("antfly_local_sources").storage_db_types.BatchRequest;
    const protocol = @import("common/data_raft_protocol.zig");
    const a = std.testing.allocator;
    var request: Request = .{ .transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1 } } };
    const ordinary = try runtime.DataServer.sharedBatchRequirements(a, request);
    try std.testing.expectEqual(ordinary.version, ordinary.envelopeVersion());
    request.transaction.?.prepare.completion_owner = .{
        .metadata_group_id = 2,
        .metadata_incarnation = @splat('a'),
        .namespace = @splat(3),
        .table_binding = @splat(4),
        .root_generation = 1,
        .group_id = 5,
        .topology_epoch = 1,
    };
    const shared = try runtime.DataServer.sharedBatchRequirements(a, request);
    const raft = try runtime.DataServer.raftBatchRequirements(a, request);
    try std.testing.expect(shared.exact_prepare);
    try std.testing.expectEqual(@max(shared.version, protocol.batch_exact_prepare_protocol_version), shared.envelopeVersion());
    try std.testing.expectEqual(shared.envelopeVersion(), raft.envelopeVersion());
    var newer = shared;
    newer.version = protocol.batch_seed_effects_protocol_version;
    try std.testing.expectEqual(newer.version, newer.envelopeVersion());
}

test "data runtime commit requirements keep predicate-only statement votes at the negotiated revision" {
    const sources = @import("antfly_local_sources");
    const Request = sources.storage_db_types.BatchRequest;
    const protocol = @import("common/data_raft_protocol.zig");
    const a = std.testing.allocator;
    const guard: Request = .{
        .timestamp_ns = 17,
        .transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1, .ordinary_producer = true } },
        .predicates = &.{.{ .key = "guard", .expected_version = 9007199254740993 }},
    };
    // PREPARE carries its producer inside the transaction. A second
    // producer on the outer batch is malformed even when both agree.
    var duplicate = guard;
    duplicate.source_producer = .ordinary;
    try std.testing.expectError(error.InvalidBatchRequest, sources.api_internal_batch.encodeRoutedBatchRequest(a, duplicate));
    const wire = try sources.api_internal_batch.encodeRoutedBatchRequest(a, guard);
    defer a.free(wire);
    var relayed = try sources.api_internal_batch.parseInternalBatchRequest(a, wire);
    defer relayed.deinit(a);
    try std.testing.expect(relayed.req.transaction.?.prepare.ordinary_producer);
    try std.testing.expectEqual(.unlabelled, relayed.req.source_producer);
    for ([_]Request{ guard, relayed.req }) |request| {
        const admitted = try runtime.DataServer.raftBatchRequestForActiveProtocol(request, protocol.statement_version, 20);
        try std.testing.expectEqual(.revision_v1, admitted.document_version_scheme);
        try std.testing.expectEqualDeep(guard.predicates, admitted.predicates);
    }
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
    // Replaying a statement may project the same update to another
    // range. Its input has to be frozen even without an artifact mapping.
    var increment: Request = .{
        .sync_level = .write,
        .transforms = &.{.{ .key = "doc", .operations = &.{.{ .op = .set, .path = "counter", .value_json = "1" }} }},
    };
    try std.testing.expect(!(try Server.sharedBatchRequirements(a, plain)).needsStatementPacket(plain));
    try std.testing.expect((try Server.sharedBatchRequirements(a, increment)).needsStatementPacket(increment));
    try std.testing.expect((try Server.raftBatchRequirements(a, increment)).needsStatementPacket(increment));
    increment.sync_level = .propose;
    try std.testing.expect(!(try Server.sharedBatchRequirements(a, increment)).needsStatementPacket(increment));
    increment.sync_level = .write;
    increment.prepared_enrichments_json = "{}";
    try std.testing.expect(!(try Server.sharedBatchRequirements(a, increment)).needsStatementPacket(increment));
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
    try std.testing.expectEqual(.vote, (try Server.raftBatchRequirements(a, vote)).seed_preparation);
    var conditional = plain;
    conditional.transaction = vote.transaction;
    conditional.predicates = &.{.{ .key = "doc", .expected_version = 1 }};
    try std.testing.expect((try Server.sharedBatchRequirements(a, conditional)).needsStatementPacket(conditional));
    var signed = plain;
    signed.transaction = vote.transaction;
    signed.transaction.?.prepare.ordinary_producer = true;
    signed.schema_version = 1;
    signed.row_policy_principal_proof = "principal";
    signed.row_policy_database = "default";
    signed.row_policy_admitted_at_seconds = 1;
    try std.testing.expectEqual(.required, (try Server.sharedBatchRequirements(a, signed)).packet(signed, true));
    try std.testing.expectEqual(.required, (try Server.raftBatchRequirements(a, signed)).packet(signed, true));
    signed.transaction = null;
    try std.testing.expect(!(try Server.sharedBatchRequirements(a, signed)).needsStatementPacket(signed));
    var repair: Request = .{
        .transaction = vote.transaction,
        .transforms = &.{.{ .key = "doc", .operations = &.{.{ .op = .set, .path = "_artifacts.pages", .value_json = "{}" }} }},
        .predicates = &.{.{ .key = "doc", .expected_version = 1 }},
    };
    try std.testing.expectEqual(.vote, (try Server.sharedBatchRequirements(a, repair)).seed_preparation);
    try std.testing.expectEqual(.vote, (try Server.raftBatchRequirements(a, repair)).seed_preparation);
    repair.prepared_enrichments_json = "{\"version\":1,\"mode\":\"seeds\"}";
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, repair)).seed_preparation);
    vote.transaction.?.prepare.source_purpose = @splat(2);
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, vote)).seed_preparation);
    vote.transaction = .{ .resolve = .{ .txn_id = @splat(1), .status = .committed, .commit_version = 1 } };
    try std.testing.expectEqual(.none, (try Server.raftBatchRequirements(a, vote)).seed_preparation);
}

test "QuePaxa holds a returned shard route until Raft publishes it" {
    const host = try @import("data/quepaxa_shards.zig").Host.init(std.testing.allocator, std.testing.io, @splat(1));
    defer host.deinit();
    try std.testing.expectEqual(host.peerConfig().max_frame_bytes, host.executor.cfg.max_response_bytes);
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

test "QuePaxa graph receipt decoder activation survives a linked catalog restart" {
    try checkCatalogDecoderRestart(.graph);
}

test "QuePaxa journaled CREATE enrolls timeline support before submission and reuses it after restart" {
    try checkCatalogDecoderRestart(.reservation);
    try checkCatalogDecoderRestart(.journaled);
}

fn checkCatalogDecoderRestart(comptime scenario: enum { graph, reservation, journaled }) !void {
    const qp = @import("quepaxa");
    const storage = @import("storage/wal_runtime.zig");
    const metadata = @import("metadata/storage/mod.zig");
    const catalog = @import("metadata/quepaxa_catalog.zig");
    const protocol = @import("metadata/topology_protocol.zig");
    const transport = @import("raft/transport/mod.zig");
    const Log = qp.ReplicaLog(1, storage.WAL);
    const Voter = catalog.Voter(transport.QuePaxaPeer(Log));
    const Local = struct {
        fn unexpected(_: *anyopaque, _: std.mem.Allocator, _: transport.HttpRequest) !transport.HttpResponse {
            return error.UnexpectedRemotePeer;
        }
    };
    const io = std.testing.io;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const group = 41;
    const incarnation = "0123456789abcdef0123456789abcdef".*;
    const cfg = Log.Config{ .node = 11, .group = group, .members = .{11}, .epoch = 1, .ordered_membership = true, .application = catalog.application_id, .incarnation = incarnation };
    const wal_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/catalog-voter/wal", .{tmp.sub_path}, 0);
    defer a.free(wal_path);
    const projection = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog-voter/metadata", .{tmp.sub_path});
    defer a.free(projection);
    for (0..2) |pass| {
        var genesis = try Voter.openDirectory(io, tmp.dir, "catalog-voter", cfg, if (pass == 0) .provision else .recover);
        defer genesis.deinit();
        var wal = try storage.WAL.open(wal_path.ptr, storage.WalOptions{ .backend = .lsm });
        defer wal.close();
        var log = try genesis.openLog(a, &wal);
        defer log.deinit();
        var store = try metadata.ApplyStore.init(a, .{ .root_dir = projection });
        defer store.deinit();
        var voter: Voter = undefined;
        try voter.init(a, &genesis, &log, &store, .{ .ptr = &wal, .vtable = &.{ .execute = Local.unexpected } }, .{
            .key = @splat(37),
            .max_frame_bytes = 1 << 20,
            .request_timeout_ms = 2000,
            .decoder_version = if (scenario != .graph) protocol.statement_version else protocol.graph_request_receipt_version,
        });
        defer voter.deinit();
        var router = transport.QuePaxaRouter(qp.wire){ .io = io, .alloc = a };
        defer router.deinit();
        const registration = try voter.mount(&genesis, &router);
        defer registration.unmount() catch unreachable;
        try voter.catalog.activate();

        if (scenario != .graph) {
            const topology = metadata.raft_apply_store.TableTopologyMutation{ .create = .{
                .expected_transition_generation = 0,
                .table = .{ .table_id = 7, .name = "events", .min_ranges = 1, .requires_statement_timeline = true },
                .ranges = &.{.{ .table_id = 7, .group_id = 301, .range_id = 301, .start_key = "" }},
            } };
            const envelope: metadata.raft_apply_store.SystemCatalogCommand = .{
                .expected_revision = 0,
                .mutation = .{ .kind = .table, .action = .create, .name = "events", .table_id = 7, .storage_name = "events" },
                .topology = topology,
            };
            const payload = try std.json.Stringify.valueAlloc(a, envelope, .{});
            defer a.free(payload);
            const nested = metadata.TransitionCommand{ .apply_system_catalog = payload };
            if (scenario == .journaled and pass == 1) {
                // The journal nonce is drawn after the current-cut check, decoder
                // quorum and encoding, immediately before slot-bound submission.
                // Give that slot to a real competing request on the same voter.
                const Race = struct {
                    owner: *Voter,
                    cut: catalog.ReadCut,
                    prior: bool,
                    winner: anyerror!catalog.CommittedReceipt = error.MissingJournalNonce,

                    threadlocal var armed: ?*@This() = null;

                    fn draw(_: ?*anyopaque, bytes: []u8) void {
                        std.testing.io.random(bytes);
                        if (bytes.len != @sizeOf(u64)) return;
                        const race = armed orelse return;
                        armed = null; // The competing proposal also uses random I/O.
                        race.winner = race.owner.catalog.proposeAfter(race.cut, if (race.prior) 52 else 51, .{
                            .compare_and_set_job_state = .{
                                .key = if (race.prior) "race-second" else "race-first",
                                .expected_hash = "",
                                .value = "winner",
                            },
                        });
                    }
                };
                var hooks = voter.peer.io.vtable.*;
                hooks.random = Race.draw;
                const original = voter.peer.io.vtable;
                defer voter.peer.io.vtable = original;
                voter.peer.io.vtable = &hooks;
                for ([_]bool{ false, true }) |prior| {
                    var race = Race{ .owner = &voter, .cut = try voter.catalog.readCut(), .prior = prior };
                    Race.armed = &race;
                    defer Race.armed = null;
                    var attempted = prior;
                    try std.testing.expectError(error.PrefixChanged, voter.catalog.proposeJournaledAfterObserved(race.cut, nested, &attempted));
                    try std.testing.expectEqual(prior, attempted);
                    const winner = try race.winner;
                    try std.testing.expectEqual(race.cut.index + 1, winner.index);
                    try std.testing.expectEqual(winner.index, log.committed);
                    _ = try voter.catalog.waitForApplied(winner);
                }
            }
            const before = try voter.catalog.readCut();
            var submitted = false;
            voter.peer.config.decoder_version = protocol.statement_version - 1;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, voter.catalog.proposeJournaledAfterObserved(before, nested, &submitted));
            try std.testing.expectError(error.ApplicationDecoderUnavailable, voter.catalog.proposeAfterObserved(null, before, 49, nested, &submitted));
            try std.testing.expect(!submitted);
            try std.testing.expectEqual(before.index, log.committed);
            voter.peer.config.decoder_version = protocol.statement_version;
            var after: u64 = 0;
            try std.testing.expect(try store.nextFreshStatement(group, &after, .{}) == null);
            if (pass == 0) {
                try std.testing.expectError(error.PrefixChanged, voter.catalog.proposeJournaledAfterObserved(before, nested, &submitted));
                try std.testing.expect(!submitted);
                try std.testing.expectEqual(before.index + 1, log.committed);
                try std.testing.expect(try store.nextFreshStatement(group, &after, .{}) == null);
            } else {
                const direct = metadata.TransitionCommand{ .apply_table_topology = topology };
                const created = if (scenario == .journaled)
                    try voter.catalog.proposeJournaledAfterObserved(before, nested, &submitted)
                else
                    try voter.catalog.proposeAfter(before, 49, direct);
                _ = try voter.catalog.waitForApplied(created);
                try std.testing.expectEqual(before.index + 1, created.index);
                try std.testing.expectEqual(scenario == .journaled, submitted);
                // A journaled proposal needs a new cut. An identified replay
                // against the original cut must return its original receipt.
                submitted = false;
                try std.testing.expectError(error.PrefixChanged, voter.catalog.proposeJournaledAfterObserved(before, nested, &submitted));
                try std.testing.expect(!submitted);
                if (scenario == .reservation) {
                    try std.testing.expectEqualDeep(created, try voter.catalog.proposeAfter(before, 49, direct));
                    try std.testing.expectError(error.PrefixChanged, voter.catalog.proposeAfterObserved(null, before, 50, direct, &submitted));
                    try std.testing.expect(!submitted);
                    submitted = true;
                    try std.testing.expectError(error.PrefixChanged, voter.catalog.proposeAfterObserved(null, before, 50, direct, &submitted));
                    try std.testing.expect(submitted);
                }
                try std.testing.expectEqual(created.index, log.committed);
                try std.testing.expectEqual(@as(?u64, 7), try store.nextFreshStatement(group, &after, .{}));
                try std.testing.expect(try store.nextFreshStatement(group, &after, .{}) == null);
            }
            continue;
        }

        const required = voter.catalog.topologyActivation(protocol.graph_request_receipt_version);
        if (pass == 0) {
            const encoded = try std.json.Stringify.valueAlloc(a, required, .{});
            defer a.free(encoded);
            const command: metadata.TransitionCommand = .{ .activate_topology_protocol = encoded };
            const cut = try voter.catalog.readCut();
            voter.peer.config.decoder_version = protocol.quepaxa_unpublished_fk_cancel_version;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, voter.catalog.proposeAfter(cut, 41, command));
            try std.testing.expectEqual(cut.index, log.committed);
            voter.peer.config.decoder_version = protocol.graph_request_receipt_version;
            const receipt = try voter.catalog.proposeAfter(cut, 41, command);
            _ = try voter.catalog.waitForApplied(receipt);
        }
        try std.testing.expectEqualDeep(required, (try store.topologyActivation(group)).?);
        const changed = try voter.catalog.proposeAfter(try voter.catalog.readCut(), 42 + pass, .{ .compare_and_set_job_state = .{
            .key = if (pass == 0) "catalog-graph-receipt-first-job" else "catalog-graph-receipt-second-job",
            .expected_hash = "",
            .value = "{}",
        } });
        _ = try voter.catalog.waitForApplied(changed);
        if (pass == 0) {
            const snapshot = try voter.catalog.exportSnapshot(a);
            defer a.free(snapshot);
            const cold_root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/catalog-recovered", .{tmp.sub_path});
            defer a.free(cold_root);
            var cold = try metadata.ApplyStore.init(a, .{ .root_dir = cold_root });
            defer cold.deinit();
            const compact_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/catalog-recovered/wal", .{tmp.sub_path}, 0);
            defer a.free(compact_path);
            const compacted = blk: {
                var candidate = try storage.WAL.open(compact_path.ptr, storage.WalOptions{ .backend = .lsm });
                defer candidate.close();
                break :blk try voter.catalog.stageCompactedWal(&candidate, snapshot);
            };
            try std.testing.expectEqual(wal.lastLsn(), compacted.source_lsn);
            var compact_wal = try storage.WAL.open(compact_path.ptr, storage.WalOptions{ .backend = .lsm });
            defer compact_wal.close();
            var compact_log = try Log.recoverCompactedVoter(a, &compact_wal, cfg, compacted.cut, compacted.compaction);
            defer compact_log.deinit();
            var compact_peer: @TypeOf(voter.peer) = .{
                .alloc = a,
                .io = io,
                .log = &compact_log,
                .transport = voter.peer.transport,
                .config = voter.peer.config,
            };
            var recovery = try catalog.Group(@TypeOf(voter.peer)).open(&compact_peer, &cold, .enroll);

            snapshot[0] ^= 1;
            try std.testing.expectError(error.InvalidMetadataSnapshot, recovery.installSnapshot(snapshot));
            snapshot[0] ^= 1;
            try std.testing.expectEqual(@as(u64, 0), (try cold.latestCheckpoint(group)).?.commit_index);
            try recovery.installSnapshot(snapshot);
            try recovery.installSnapshot(snapshot);
            try compact_log.confirmCompactedApplication(compacted.compaction.snapshot);
            try std.testing.expectEqualDeep(required, (try cold.topologyActivation(group)).?);
            try std.testing.expectEqualDeep(try voter.catalog.readCut(), try recovery.readCut());
            const replayed = try recovery.waitForApplied(changed);
            try std.testing.expectEqual(changed.index, replayed.applied_index);
        }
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

test "QuePaxa catalog sessions enforce decoder and owner fences across encrypted restart" {
    const qp = @import("quepaxa");
    const storage = @import("storage/wal_runtime.zig");
    const metadata = @import("metadata/storage/mod.zig");
    const catalog = @import("metadata/quepaxa_catalog.zig");
    const protocol = @import("metadata/topology_protocol.zig");
    const record = @import("metadata/transaction_session_record.zig");
    const keys = @import("quepaxa/replica_wal.zig");
    const transport = @import("raft/transport/mod.zig");
    const Log = qp.ReplicaLog(1, storage.WAL);
    const Voter = catalog.Voter(transport.QuePaxaPeer(Log));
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
    const cfg = Log.Config{ .node = 11, .group = 41, .members = .{11}, .epoch = 1, .ordered_membership = true, .application = catalog.application_id, .incarnation = id };
    const wal_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/voter/wal", .{tmp.sub_path}, 0);
    defer a.free(wal_path);
    const projection = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/voter/metadata", .{tmp.sub_path});
    defer a.free(projection);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const ring = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(ring);
    const key = record.session_prefix ++ "catalog";
    const row = record.bound_session_header ++ "\"receipt\":\"committed\"}";
    var generation: u64 = 0;
    const transactions = @import("api/transactions.zig");
    var abandoned: transactions.SessionInfo = undefined;
    var retained: transactions.SessionInfo = undefined;
    for (0..3) |pass| {
        var genesis = try Voter.openDirectory(io, tmp.dir, "voter", cfg, if (pass == 0) .provision else .recover);
        defer genesis.deinit();
        var wal_owner: [192]u8 = undefined;
        var projection_owner: [192]u8 = undefined;
        var wal_options: storage.WalOptions = .{ .backend = .lsm };
        try keys.bindJournal(&wal_options, &wal_owner, cfg, .wal, ring, if (genesis.pending) .provision else .recover);
        try std.testing.expectEqual(pass == 0, wal_options.directory_keyring.?.create_if_missing);
        var wal = try storage.WAL.open(wal_path.ptr, wal_options);
        defer wal.close();
        var log = try genesis.openLog(a, &wal);
        defer log.deinit();
        var store = try metadata.ApplyStore.init(a, .{ .root_dir = projection, .directory_keyring = .{
            .owner = try keys.directoryOwner(&projection_owner, .metadata, cfg),
            .keyring_path = ring,
            .create_if_missing = genesis.pending,
        } });
        defer store.deinit();
        var voter: Voter = undefined;
        try voter.init(a, &genesis, &log, &store, .{ .ptr = &wal, .vtable = &.{ .execute = Local.unexpected } }, .{ .key = @splat(37), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000, .decoder_version = protocol.consensus_proof_version });
        var router = transport.QuePaxaRouter(qp.wire){ .io = io, .alloc = a };
        defer router.deinit();
        const registration = try voter.mount(&genesis, &router);
        defer registration.unmount() catch unreachable;
        const group = &voter.catalog;
        try group.activate();
        const sessions = @import("metadata/transaction_session_store.zig");
        const session_host = @import("metadata/quepaxa_sessions.zig").host(group);
        var adapter: sessions.Store = .{ .host = session_host, .group = cfg.group };
        var logical = adapter.runtime(a);
        defer logical.deinit();
        if (pass == 0) {
            const owner = try group.claimWork(0);
            const before = try group.readWorkCut(owner);
            const planning = @import("metadata/quepaxa_catalog_http.zig");
            var plan_cut: ?catalog.ReadCut = null;
            {
                var snapshot = try planning.captureWorkSnapshot(group, owner, .{}, &plan_cut);
                defer planning.catalogSource(group).freeAdminSnapshot(&snapshot);
                try std.testing.expectEqual(before, plan_cut.?);
                try std.testing.expectEqual(cfg.group, snapshot.status.metadata_group_id);
            }
            {
                var txn = try logical.beginWrite();
                defer txn.abort();
                try txn.put(key, row);
                try std.testing.expectError(error.SessionWriteUnavailableBeforeProposal, txn.commit());
            }
            try std.testing.expectEqual(before.index, try group.readBarrier());
            const activation = try std.json.Stringify.valueAlloc(a, group.topologyActivation(protocol.transaction_sessions_version), .{});
            defer a.free(activation);
            const activated = try group.proposeAfter(before, 100, .{ .activate_topology_protocol = activation });
            _ = try group.waitForApplied(activated);
            const unfenced = try record.encode(a, .{ .changes = &.{.{ .key = key, .expected = null, .value = row }} });
            defer a.free(unfenced);
            try std.testing.expectError(error.NotLeader, group.propose(101, .{ .apply_transaction_sessions = unfenced }));
            // A restored catalog can assign the same node and generation.
            // Even an otherwise valid compare from the old root must fail.
            var previous = owner;
            previous.incarnation[0] ^= 1;
            const owned = session_host.owned.?;
            try std.testing.expect(!try owned.current(session_host.ptr, previous, .{}));
            plan_cut = null;
            try std.testing.expectError(error.NotLeader, planning.captureWorkSnapshot(group, previous, .{}, &plan_cut));
            try std.testing.expect(plan_cut == null);
            var submitted = false;
            try std.testing.expectError(error.NotLeader, owned.compare(session_host.ptr, unfenced, previous, &submitted, .{}));
            try std.testing.expect(!submitted);
            // Hold the quorum mutex past each deadline. The outer watchdog
            // releases it even if a regression leaves the caller blocked.
            {
                const Probe = struct {
                    fn run(host: sessions.Host, bytes: []const u8, expected: @TypeOf(owner), done: *std.Io.Event) !void {
                        defer done.set(std.testing.io);
                        const clock = @import("antfly_platform").time;
                        const budget = 50 * std.time.ns_per_ms;
                        const source = host.owned.?;
                        try std.testing.expectError(error.DeadlineExceeded, source.current(host.ptr, expected, .{ .deadline_ns = clock.monotonicNs() + budget }));
                        try std.testing.expectError(error.DeadlineExceeded, source.open(host.ptr, std.testing.allocator, .{ .deadline_ns = clock.monotonicNs() + budget }));
                        var sent = false;
                        try std.testing.expectError(error.DeadlineExceeded, source.compare(host.ptr, bytes, expected, &sent, .{ .deadline_ns = clock.monotonicNs() + budget }));
                        try std.testing.expect(!sent);
                    }
                };
                var done: std.Io.Event = .unset;
                try group.peer.mutex.lock(io);
                var probe = io.concurrent(Probe.run, .{ session_host, unfenced, owner, &done }) catch |err| {
                    group.peer.mutex.unlock(io);
                    return err;
                };
                const result = done.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(3) } });
                group.peer.mutex.unlock(io);
                try probe.await(io);
                try result;
                try std.testing.expectEqual(activated.index, try group.readBarrier());
            }
            // Changing the work generation does not change the consensus epoch.
            // A writer holding the old generation must not submit a session.
            {
                var txn = try logical.beginWrite();
                defer txn.abort();
                try txn.put(key, row);
                generation = (try group.claimWork(owner.generation)).generation;
                try std.testing.expect(generation != owner.generation);
                try std.testing.expectError(error.SessionWriteNotLeaderBeforeProposal, txn.commit());
                try std.testing.expectError(error.NotLeader, planning.captureWorkSnapshot(group, owner, .{}, &plan_cut));
                try std.testing.expect(plan_cut == null);
                const current = try group.acquireWork();
                var snapshot = try planning.captureWorkSnapshot(group, current, .{}, &plan_cut);
                defer planning.catalogSource(group).freeAdminSnapshot(&snapshot);
                try std.testing.expectEqual(try group.readWorkCut(current), plan_cut.?);
                try std.testing.expect(plan_cut.?.index > before.index);
            }
            // Independent adapter gates simulate two snapshots of one owner.
            // Only the projection's ordered compare can reject the stale write.
            var parallel: sessions.Store = .{ .host = session_host, .group = cfg.group };
            var other = parallel.runtime(a);
            defer other.deinit();
            var stale = try other.beginWrite();
            defer stale.abort();
            try std.testing.expectEqual(@as(u64, 0), try stale.countPrefix(record.session_prefix));
            try stale.put("stale", "must not publish");
            {
                var txn = try logical.beginWrite();
                errdefer txn.abort();
                try txn.put(key, row);
                try txn.commit();
            }
            try std.testing.expectError(error.SessionLeaseLost, stale.commit());
        }
        try std.testing.expectEqual(generation, (try group.acquireWork()).generation);
        var durable = transactions.DurableSessionStore.initRuntime(a, &logical);
        const leases = transactions.SessionLeaseStore.initFromDurable(&durable);
        // Include the original CAS row in the catalog capacity.
        var registry = transactions.SessionRegistry.initWithOptions(&durable, leases, 15 * std.time.ns_per_s, 64, 3, 16 << 20);
        registry.durable_scope = .cluster_shared;
        defer registry.deinit(a);
        if (pass == 0) {
            // Leave both sessions open on disk. The next issuer starts with
            // an empty cache and must use the replicated expiry index.
            abandoned = try registry.begin(a, .{}, cfg.node);
            retained = try registry.begin(a, .{}, cfg.node);
            try std.testing.expect(retained.begin_timestamp > abandoned.begin_timestamp);
            try std.testing.expectError(error.SessionLimitExceeded, registry.begin(a, .{}, cfg.node));
        } else {
            if (pass == 1) {
                generation = (try group.claimWork(generation)).generation;
                try std.testing.expectEqual(@as(usize, 1), try registry.cleanupExpired(a, retained.begin_timestamp));
            }
            try std.testing.expectEqual(@as(usize, 0), try registry.cleanupExpired(a, retained.begin_timestamp));
            try std.testing.expect(try durable.load(abandoned.txn_id) == null);
            try std.testing.expect(try leases.load(a, abandoned.txn_id) == null);
            var live = (try durable.load(retained.txn_id)).?;
            defer live.deinit(a);
            try std.testing.expectEqual(retained.txn_id, live.txn_id);
        }
        var live_lease = (try leases.load(a, retained.txn_id)).?;
        defer @import("antfly_local_sources").storage_db_lease.deinitRecord(a, &live_lease);
        var read = try logical.beginRead();
        defer read.abort();
        try std.testing.expectEqualStrings(row, try read.get(key));
        try std.testing.expectError(error.NotFound, read.get("stale"));
        const remaining: u64 = if (pass == 0) 2 else 1;
        try std.testing.expectEqual(remaining + 1, try read.countPrefix(record.session_prefix));
        try std.testing.expectEqual(remaining + 1, std.mem.readInt(u64, (try read.get(record.count_key))[0..8], .little));
        try std.testing.expectEqual(remaining, try read.countPrefix("\x00\x00__api_txn_session_expiry__:"));
        const cp = (try store.latestCheckpoint(cfg.group)).?;
        try std.testing.expectEqual(try log.prefixHash(cp.commit_index), cp.quepaxa_prefix.?);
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

    const cfg = Log.Config{ .group = 77, .epoch = 1, .node = 1, .members = .{1}, .ordered_membership = true, .incarnation = binding.metadata_incarnation, .application = try binding.applicationId() };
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
            const mutation: mounted.RestoreMutation = .{ .batch = prepared.req, .predecessor = 0 };
            try std.testing.expectError(error.ApplicationDecoderUnavailable, peer.requireLocalDecoderVersion(mounted.decoder_version));
            try std.testing.expectError(error.ApplicationDecoderUnavailable, table_host.restore(a, cfg.group, binding.table, mutation, descriptor, .{}));
            try std.testing.expectEqual(0, log.committed);
            try std.testing.expectEqual(0, try sink.appliedIndex(cfg.group));
            peer.config.decoder_version = mounted.decoder_version;
            try peer.requireLocalDecoderVersion(mounted.decoder_version);
            const begun = try table_host.restore(a, cfg.group, binding.table, mutation, descriptor, .{});
            try std.testing.expectEqual(2, begun);
            var progress: staging.Progress = .{ .scope = scope, .source_generation_proofs_complete = true };
            const previous_progress = try progress.encode(a);
            defer a.free(previous_progress);
            progress.phase = .imported;
            const imported_progress = try progress.encode(a);
            defer a.free(imported_progress);
            var finish_import = begin;
            finish_import.restore_staging = .{ .import_page = .{
                .scope = scope.digest(),
                .expected = staging.digest(previous_progress),
                .next = imported_progress,
                .timestamps = &.{},
            } };
            const imported = try table_host.restore(a, cfg.group, binding.table, .{ .batch = finish_import, .predecessor = begun }, descriptor, .{});
            try std.testing.expectEqual(3, imported);

            const participant = try local.api_local_transaction_contract.participantIdForGroupScoped(a, binding.table, cfg.group, scope.digest(), scope.plan_id);
            defer a.free(participant);
            const validation_begin: local.storage_db_types.BatchRequest = .{
                .restore_staging_scope = scope.digest(),
                .restore_staging_plan_id = scope.plan_id,
                .transaction = .{ .begin = .{
                    .txn_id = @splat(17),
                    .begin_timestamp = 100,
                    .created_at_ns = 100,
                    .topology_epoch = 1,
                    .participants = &.{participant},
                } },
            };
            var unrelated = validation_begin;
            unrelated.deletes = &.{"ordinary-row"};
            try std.testing.expectError(error.InvalidOnlineMergeCommand, table_host.restore(a, cfg.group, binding.table, .{ .batch = unrelated, .predecessor = imported }, descriptor, .{}));
            const validation_index = try table_host.restore(a, cfg.group, binding.table, .{ .batch = validation_begin, .predecessor = imported }, descriptor, .{});
            try std.testing.expectEqual(4, validation_index);
            var abort_validation = validation_begin;
            abort_validation.sync_level = .propose;
            abort_validation.transaction = .{ .resolve = .{ .txn_id = @splat(17), .status = .aborted, .commit_version = 0 } };
            const paused = try table_host.claimWork(cfg.group, 0, .none);
            const current = try table_host.claimWork(cfg.group, paused.generation, .none);
            const prefix = try table_host.restore(a, cfg.group, binding.table, null, descriptor, .{});
            try std.testing.expectEqual(validation_index + 2, prefix);
            try std.testing.expectError(error.ShardWorkChanged, table_host.restore(a, cfg.group, binding.table, .{ .batch = abort_validation, .predecessor = prefix, .recovery_work = paused }, descriptor, .{}));
            try std.testing.expectError(error.RestoreStagingProgressChanged, table_host.restore(a, cfg.group, binding.table, .{ .batch = abort_validation, .predecessor = validation_index, .recovery_work = current }, descriptor, .{}));
            try std.testing.expectError(error.InvalidRestoreStagingCommand, table_host.restore(a, cfg.group, binding.table, .{ .batch = validation_begin, .predecessor = prefix, .recovery_work = current }, descriptor, .{}));
            const resolved = try table_host.restore(a, cfg.group, binding.table, .{ .batch = abort_validation, .predecessor = prefix, .recovery_work = current }, descriptor, .{});
            try std.testing.expectEqual(7, resolved);

            var cancel = begin;
            cancel.restore_staging = .{ .finish = .{ .scope = scope.digest(), .phase = .canceled } };
            try std.testing.expectError(error.RestoreStagingProgressChanged, table_host.restore(a, cfg.group, binding.table, .{ .batch = cancel, .predecessor = 0 }, descriptor, .{}));
            try std.testing.expectEqual(8, try table_host.restore(a, cfg.group, binding.table, .{ .batch = cancel, .predecessor = resolved }, descriptor, .{}));
        }
        try std.testing.expectEqual(8, try sink.appliedIndex(cfg.group));
        try std.testing.expectEqual(8, try table_host.restore(a, cfg.group, binding.table, null, descriptor, .{}));
        local_descriptor.restore_cancel_recovery = true;
        const status = try bound.owner.restoreOwnerControl(a, cfg.group, binding.table, local_descriptor, .{ .scope = scope, .action = .status }, null, .{}, .{});
        try std.testing.expectEqual(.canceled, status.phase);
    }
}

const MountedApplyGate = struct {
    const sm = @import("raft/state_machine/mod.zig");
    const engine = @import("raft_engine");
    io: std.Io,
    delegate: sm.QuePaxaCheckpointedApply.Observer,
    pause: enum { before_storage, before_checkpoint },
    cursor: ?*const sm.QuePaxaCheckpointedApply = null,
    completed: u64 = 0,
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
        const hold = self.armed.swap(false, .acq_rel);
        if (hold and self.pause == .before_storage) try self.park(group, entry.index);
        const outcome = try self.delegate.apply(self.delegate.ptr, composite, group, entry);
        if (hold and self.pause == .before_checkpoint) try self.park(group, entry.index);
        return outcome;
    }

    fn park(self: *@This(), group: u64, index: u64) !void {
        // Read the cursor under the peer apply lock. The test thread
        // may only inspect the copy published by the entry event.
        self.completed = try self.cursor.?.appliedIndex(group);
        self.index = index;
        self.entered.set(self.io);
        try self.release.waitTimeout(self.io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(20) } });
    }
};

fn expectSlotBoundDecision(replica: anytype, index: u64) !void {
    const peer = &replica.peer;
    try peer.mutex.lock(peer.io);
    defer peer.mutex.unlock(peer.io);
    const decision = try replica.log.committedPosition(index);
    try std.testing.expect(try replica.log.matchesCommittedSlotBound(index, decision.value));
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
    var restart_phase: []const u8 = "open";
    errdefer std.debug.print("QuePaxa routed restart failed during {s}\n", .{restart_phase});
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
        observed_calls: std.atomic.Value(usize) = .init(0),
        authoritative_calls: std.atomic.Value(usize) = .init(0),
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
                .native_primary_point_route => |request| if (std.mem.eql(u8, request.table, "private")) alloc.dupe(u8, "null") else error.UnexpectedCatalogRequest,
                else => error.UnexpectedCatalogRequest,
            };
        }
        fn validatePublication(ptr: *anyopaque, contract: app.metadata_api.CatalogPublicationContract) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return !self.reject_publication.load(.acquire) and contract.matches(self.snapshot);
        }
        const Routing = app.public_api.table_catalog.TestAdminRoutingAdapter(admin, free);
        fn point(ptr: *anyopaque, table_name: []const u8, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.authoritative_calls.fetchAdd(1, .monotonic);
            if (self.pause_next_capture.swap(false, .acq_rel)) {
                self.entered.set(std.testing.io);
                try self.release.waitTimeout(std.testing.io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(20) } });
            }
            if (self.catalog_leader_lost.load(.acquire)) return error.NotLeader;
            var result = try Routing.routingSnapshot(ptr, deadline);
            // TestAdminRoutingAdapter has no authoritative revision. This
            // fixture owns the proposal gate, including after a cold return.
            if (std.mem.eql(u8, table_name, "returning")) result.catalog_revision = 11;
            if (self.stale_catalog_incarnation.load(.acquire))
                result.metadata_incarnation = "22222222222222222222222222222222".*;
            result.change_token = .fromSnapshot(result);
            return result;
        }
        fn observed(ptr: *anyopaque, deadline: ?u64) !app.metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.observed_calls.fetchAdd(1, .monotonic);
            return Routing.routingSnapshot(ptr, deadline);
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
        .routing_snapshot = Catalog.observed,
        .linearizable_routing_snapshot = Catalog.Routing.routingSnapshot,
        .table_routing_snapshot = Catalog.observedPoint,
        .linearizable_table_routing_snapshot = Catalog.point,
        .validate_publication = Catalog.validatePublication,
        .free_routing_snapshot = Catalog.Routing.freeRoutingSnapshot,
    } };
    var version: ?u64 = null;
    var successor_cut: ?qp.membership.Anchor = null;
    var retained_statement: ?@import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.FrozenProof = null;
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
        const expired_entropy: std.Random.IoSource = .{ .io = peer.io };
        const before_expired = log.committed;
        const before_lsn = wal.lastLsn();
        try std.testing.expectError(error.ProposalNotStarted, peer.submitSlotBoundAfterUntil(before_expired, 1, "expired", expired_entropy.interface(), 1, 0));
        if (before_expired != 0) {
            var prefix = blk: {
                try peer.mutex.lock(peer.io);
                defer peer.mutex.unlock(peer.io);
                break :blk try peer.appliedPrefixLocked(before_expired);
            };
            try std.testing.expectError(error.ProposalNotStarted, peer.chooseSlotBoundAtPrefixUntil(prefix, 3, "expired", expired_entropy.interface(), 1, 0));
            try std.testing.expectError(error.ProposalNotStarted, peer.chooseAtPrefixUntil(prefix, 4, "expired", expired_entropy.interface(), 1, 0));
            prefix.cut.hash[0] ^= 1;
            try std.testing.expectError(error.PrefixChanged, peer.chooseSlotBoundAtPrefixUntil(prefix, 5, "stale", expired_entropy.interface(), 1, null));
        }
        {
            try peer.mutex.lock(peer.io);
            defer peer.mutex.unlock(peer.io);
            var blocked = try peer.io.concurrent(Peer.submitSlotBoundAfterUntil, .{
                &peer, before_expired, 2, "canceled", expired_entropy.interface(), 1, std.math.maxInt(u64),
            });
            try std.testing.expectError(error.ProposalNotStarted, blocked.cancel(peer.io));
        }
        try std.testing.expectEqual(before_expired, log.committed);
        try std.testing.expectEqual(before_lsn, wal.lastLsn());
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
        // Exercise both sides of the real linked storage call using the two
        // existing restart runs. In the second window native apply has returned,
        // but the outcome journal and checkpoint still belong to the old prefix.
        var gate = MountedApplyGate{ .io = std.testing.io, .delegate = results.observer(), .pause = if (protocol_only) .before_storage else .before_checkpoint };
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
        // The first two checks admit the wrapper and mounted proof. Expire
        // on the caller's first checkpoint after launching the proof task.
        const ReadExpiry = struct {
            checks: usize = 0,
            fn check(ptr: *const anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
                self.checks += 1;
                if (self.checks == 3) return error.DeadlineExceeded;
            }
        };
        var expiry: ReadExpiry = .{};
        try std.testing.expectError(error.DeadlineExceeded, mount.readSafetyBarrier().waitReadSafeControlled(cfg.group, "scoped-expiry", .{
            .cancellation = .{ .ptr = &expiry, .check_fn = ReadExpiry.check },
        }));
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
            {
                const io = std.testing.io;
                const voter_dir = try std.Io.Dir.cwd().openDir(io, options.root, .{});
                defer voter_dir.close(io);
                const ready = @import("replication/replica_root.zig").ready_name;
                try std.Io.Dir.renamePreserve(voter_dir, "wal", voter_dir, "parked-wal", io);
                try std.testing.expectError(error.MissingReplicaLog, Replica.open(&table_host, &peer_routes, options));
                try std.Io.Dir.renamePreserve(voter_dir, ready, voter_dir, "parked-ready", io);
                try std.testing.expectError(error.InvalidReplicaEnrollment, Replica.open(&table_host, &peer_routes, options));
                try std.testing.expectError(error.FileNotFound, voter_dir.access(io, "wal", .{}));
                try std.Io.Dir.renamePreserve(voter_dir, "parked-ready", voter_dir, ready, io);
                try std.Io.Dir.renamePreserve(voter_dir, "parked-wal", voter_dir, "wal", io);
            }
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
            // Keep a distinct local route for the surviving statement owner.
            // Only the first pass witnesses the ordered handoff in process.
            var survivor = mounted.TableHost{
                .alloc = a,
                .io = std.testing.io,
                .node = cfg.node,
                .metadata_group = successor_host.metadata_group,
                .metadata_incarnation = successor_host.metadata_incarnation,
            };
            defer survivor.deinit();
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
                try dir.dir.createDir(std.testing.io, "statement-before-83", .default_dir);
                const statement_dir = try dir.dir.openDir(std.testing.io, "statement-before-83", .{});
                defer statement_dir.close(std.testing.io);
                var statement_machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink() };
                var statement_sink = try sm.QuePaxaCheckpointedApply.open(std.testing.io, statement_dir, &old_log, statement_machine.stateMachine(), .create);
                defer statement_sink.deinit();
                var predecessor_mount = mounted.Mount(SuccessorPeer, sm.QuePaxaCheckpointedApply){ .binding = successor_options.binding, .peer = &old, .sink = &statement_sink, .apply = &apply };
                const mounted_before = try survivor.mount(&predecessor_mount);
                var active_before = true;
                defer if (active_before) mounted_before.unmount() catch unreachable;
                try std.testing.expectEqual(1, try old.submit(983, "", rng.random(), 32));
                try old.applyThrough(1, &statement_sink, 1);
                const original_reads = survivor.readSafetyBarrier();
                retained_statement = try original_reads.captureFrozen(successor_group);
                try original_reads.vtable.validate_frozen.?(original_reads.ptr, successor_group, retained_statement.?, null, .none);
                const last = try old.reconfigurePlanned(&cfg.members, try plan.digest(), rng.random(), 32);
                successor_cut = .{ .index = last, .hash = try old_log.prefixHash(last) };
                try mounted_before.unmountSealed(old_config, successor_cut.?);
                active_before = false;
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
                // A zero-budget inspection cannot apply the remaining seal or
                // publish this partially replayed voter.
                try std.testing.expectError(error.ApplyBudgetExhausted, Replica.stageSuccessor(&successor_host, successor_options, .{
                    .plan = plan,
                    .cut = successor_cut.?,
                    .predecessor = donor,
                    .max_replay_entries = 0,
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
            const successor_pq = try @import("metadata/consensus_proof_fixture.zig").signer(signer);
            try std.testing.expectError(error.WrongReplicaRoot, successor.signSuccessorReadiness(other_root, &successor_pq));
            var other_pq = successor_pq;
            other_pq.root_incarnation += 1;
            try std.testing.expectError(error.WrongReplicaRoot, successor.signSuccessorReadiness(signer, &other_pq));
            const receipt = try successor.signSuccessorReadiness(signer, &successor_pq);
            const wire = try std.json.Stringify.valueAlloc(a, receipt, .{});
            defer a.free(wire);
            try std.testing.expect(wire.len <= readiness.ReadyReceipt.max_response_bytes);
            const decoded = try std.json.parseFromSlice(readiness.ReadyReceipt, a, wire, .{});
            defer decoded.deinit();
            try decoded.value.verify(ready, local_root);
            var invalid = receipt;
            invalid.proof.signature[0] ^= 1;
            try std.testing.expectError(error.InvalidSuccessorReadiness, invalid.verify(ready, local_root));
            invalid = receipt;
            invalid.proof.mldsa87[0] = '!';
            try std.testing.expectError(error.InvalidSuccessorReadiness, invalid.verify(ready, local_root));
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
            const historical = retained_statement.?;
            try std.testing.expectError(error.SqlRelationOwnerChanged, successor_host.validateRetainedStatement(successor_group, historical, null, .none));
            {
                const resumed = try survivor.mount(&successor.mount);
                defer resumed.unmount() catch unreachable;
                const reads = survivor.readSafetyBarrier();
                try std.testing.expectError(error.SqlRelationOwnerChanged, reads.validateRetainedProof(successor_group, historical, null, .none));
                try std.testing.expectError(error.ReadUnavailable, reads.vtable.validate_frozen.?(reads.ptr, successor_group, historical, null, .none));
                try std.testing.expectError(error.SqlRelationOwnerChanged, reads.vtable.published_prefix.?(reads.ptr, successor_group, historical));
                if (pass == 0) {
                    try survivor.validateRetainedStatement(successor_group, historical, null, .none);
                    for (0..6) |fault| {
                        var invalid_cut = historical;
                        switch (fault) {
                            0 => invalid_cut.quepaxa.?.prefix[0] ^= 1,
                            1 => invalid_cut.quepaxa.?.mount_generation +%= 2,
                            2 => invalid_cut.quepaxa.?.configuration += 1,
                            3 => invalid_cut.quepaxa.?.incarnation[0] ^= 1,
                            4 => invalid_cut.applied_index = 0,
                            else => invalid_cut.applied_index = successor_cut.?.index,
                        }
                        try std.testing.expectError(error.SqlRelationOwnerChanged, survivor.validateRetainedStatement(successor_group, invalid_cut, null, .none));
                    }
                    var bad_seal = successor_cut.?;
                    bad_seal.hash[0] ^= 1;
                    var check_rng = std.Random.DefaultPrng.init(84);
                    try std.testing.expectError(error.SqlRelationOwnerChanged, successor.peer.validateRetainedPrefixAt(&successor.checkpoint, .{
                        .index = historical.applied_index,
                        .hash = historical.quepaxa.?.prefix,
                    }, bad_seal, check_rng.random(), 1, 64));
                } else try std.testing.expectError(error.SqlRelationOwnerChanged, survivor.validateRetainedStatement(successor_group, historical, null, .none));
            }
            {
                // An ordinary reopen of exactly the same successor log has
                // no authority to inherit the predecessor's reader again.
                const reopened = try survivor.mount(&successor.mount);
                defer reopened.unmount() catch unreachable;
                try std.testing.expectError(error.SqlRelationOwnerChanged, survivor.validateRetainedStatement(successor_group, historical, null, .none));
            }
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
            options.peer.statement_decoder = protocol.statement_decoder_version;
            var predecessor = options;
            predecessor.peer.statement_decoder = protocol.statement_version;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, Replica.open(&table_host, &peer_routes, predecessor));
            predecessor.peer.statement_decoder = protocol.statement_decoder_version;
            predecessor.peer.decoder_version = protocol.statement_version - 1;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, Replica.open(&table_host, &peer_routes, predecessor));
        }
        restart_phase = "reopen both mounts";
        var second_replica = try Replica.open(&table_host, &peer_routes, options);
        var second_serving = true;
        defer if (second_serving) second_replica.deinit();
        try std.testing.expectError(error.ReplicaAlreadyOpen, Replica.open(&table_host, &peer_routes, options));
        try std.testing.expectError(error.LsmRootWriterAlreadyOpen, app.raft.storage.WalReplicaState.init(a, second_layout, .{}));
        var recipient = app.public_api.ProvisionedTableWriteSource.initWithBackendRuntime(root, catalog, null);
        defer recipient.deinit();
        _ = recipient.withReplicatedBatcher(table_host.batcher());
        _ = bound.owner.withReadSafetyBarrier(table_host.readSafetyBarrier());
        var reads = app.public_api.ProvisionedTableReadSource.init(root, catalog, table_host.readSafetyBarrier());
        _ = reads.withLocalReadSource(bound.owner.readSource());
        const http = app.public_api.http_server;
        const service_key = "quepaxa-multishard-internal-test-key";
        const IssuePort = struct {
            fn issue(ptr: *anyopaque, group: u64, table: []const u8, request: app.public_api.operation.RequestContext) !app.public_api.operation.ShardWriteIdentity {
                const shard_host: *mounted.TableHost = @ptrCast(@alignCast(ptr));
                const key = try shard_host.issueWindowedKey(group, table, request);
                return .{ .group = key.group, .id = key.request, .windowed_incarnation = key.incarnation };
            }
        };
        var api = http.ApiHttpServer.init(a, .{
            .routed_raft_batch_writer = table_host.forwardedWriter(),
            .internal_service_secret = service_key,
            .internal_service_issuer = "quepaxa-table-test",
            .windowed_batch_key_issuer = .{ .ptr = &table_host, .issue_fn = IssuePort.issue },
            .local_windowed_batch_key_issuer = .{ .ptr = &table_host, .issue_fn = IssuePort.issue },
        }, .{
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
            var inserted = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .body = "{\"inserts\":{\"abc\":{\"count\":5}},\"sync_level\":\"full_index\"}" });
            defer inserted.deinit(a);
            if (inserted.status != 201) std.debug.print("QuePaxa HTTP batch returned {d}: {s}\n", .{ inserted.status, inserted.body });
            try std.testing.expectEqual(@as(u16, 201), inserted.status);
            // The queue sends repeated counter transforms in one ordered
            // command. The second must see the first postimage, including
            // after reopening the owner and replaying the identified +1.
            const prior = log.committed;
            var chained = try execute(a, &api, .{
                .method = .POST,
                .uri = "/tables/docs/batch",
                .content_type = "application/json",
                .body =
                \\{"transforms":[{"key":"abc","operations":[{"op":"$inc","path":"count","value":1}]},{"key":"abc","operations":[{"op":"$inc","path":"count","value":2}]}],"sync_level":"write"}
                ,
            });
            defer chained.deinit(a);
            try std.testing.expectEqual(@as(u16, 201), chained.status);
            try std.testing.expectEqual(prior + 1, log.committed);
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

                // Neither a decision nor a completed storage callback alone
                // authorizes publication. The sibling shares this table owner.
                const io = std.testing.io;
                const parked_reads = table_host.readSafetyBarrier();
                const observe_prefix = parked_reads.vtable.published_prefix.?;
                const prior_prefix = try observe_prefix(parked_reads.ptr, cfg.group, null);
                try std.testing.expectEqual(before, prior_prefix.applied_index);
                gate.cursor = &sink;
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
                try std.testing.expectEqual(before, gate.completed);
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
                const sibling_prefix = try observe_prefix(parked_reads.ptr, second_cfg.group, null);
                try std.testing.expectEqual(@as(u64, 2), sibling_prefix.applied_index);
                {
                    var visible = (try bound.owner.readSource().lookupGroupLocal(a, second_cfg.group, binding.table, "zulu", .{}, .read_index)) orelse return error.MissingDocument;
                    defer visible.deinit(a);
                    try std.testing.expectEqualStrings("{\"count\":22}", visible.json);
                }
                // A reader may retain the previous prefix or encounter the
                // busy apply lock. It must never observe the unfinished entry.
                if (observe_prefix(parked_reads.ptr, cfg.group, null)) |published| {
                    try std.testing.expectEqualDeep(prior_prefix, published);
                } else |err| switch (err) {
                    error.ReadUnavailable, error.PublishedPrefixBusy => {},
                    else => return err,
                }
                const elapsed = parked.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds();
                try std.testing.expect(elapsed < 10_000);
                try io.sleep(.fromMilliseconds(@intCast(10_000 - elapsed)), .awake);
                gate.release.set(io);
                joined = true;
                var first = try writing.await(io);
                defer first.deinit(a);
                try std.testing.expectEqual(@as(u16, 201), first.status);
                try std.testing.expectEqual(before + 1, try sink.appliedIndex(cfg.group));
                const committed_prefix = try observe_prefix(parked_reads.ptr, cfg.group, null);
                try std.testing.expectEqual(gate.index, committed_prefix.applied_index);
                try std.testing.expectEqualDeep(prior_prefix, try observe_prefix(parked_reads.ptr, cfg.group, prior_prefix));
                try std.testing.expectEqualDeep(sibling_prefix, try observe_prefix(parked_reads.ptr, second_cfg.group, null));
                const flight = @import("antfly_local_sources").api_query_contract.operation_trace.flight;
                var recent: flight.Snapshot = undefined;
                try std.testing.expect(flight.recorder().snapshot(.recent, &recent));
                for (recent.items()) |sample| {
                    if (sample.op != .consensus_apply or sample.shard != cfg.group or sample.rows_or_index != gate.index) continue;
                    if (sample.wall_ns < 9 * std.time.ns_per_s) continue;
                    try std.testing.expectEqual(flight.Outcome.ok, sample.outcome);
                    if (sample.cpu_ns) |cpu| try std.testing.expect(cpu < sample.wall_ns / 2);
                    break;
                } else return error.MissingParkedApplySample;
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
        restart_phase = "catalog fencing";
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
                try std.testing.expectEqual(@import("common/data_raft_protocol.zig").statement_version, cold.batch_protocol);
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
                .decoder = @import("common/data_raft_protocol.zig").statement_version,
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
        restart_phase = "routed write admission";
        // The rejected write reaches the proposal gate, but no apply work.
        // It must use one authoritative capture without a full catalog lookup.
        const observed_before = fixture.observed_calls.load(.monotonic);
        const authoritative_before = fixture.authoritative_calls.load(.monotonic);
        fixture.stale_catalog_incarnation.store(true, .release);
        try std.testing.expectError(error.TopologyChanged, mount.batcher().batchGroupRoutedWithCancellation(a, routing.fenceForRoute(routing.resolveRouteForKey("abc").?), "docs", .{ .deletes = &.{"abc"}, .source_producer = .ordinary }, .none));
        fixture.stale_catalog_incarnation.store(false, .release);
        try std.testing.expectEqual(observed_before, fixture.observed_calls.load(.monotonic));
        try std.testing.expectEqual(authoritative_before + 1, fixture.authoritative_calls.load(.monotonic));
        try std.testing.expectError(error.UnknownGroup, mount.readSafetyBarrier().waitReadSafe(cfg.group + 1, "misrouted"));
        // Activation, insert, chained transforms and the identified increment.
        // The second pass also recovers three later decisions.
        try std.testing.expectEqual(@as(u64, if (pass == 0) 4 else 7), try sink.appliedIndex(cfg.group));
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

        const claim_fence = routing.fenceForRoute(routing.resolveRouteForKey("claimed").?);
        const ClaimChecks = struct {
            fn submit(allocator: std.mem.Allocator, client: *app.public_api.ApiHttpClient, address: []const u8, fence: app.metadata_api.CatalogRouteFence, table: []const u8, req: app.db.types.BatchRequest, id: u128, intent: app.db.types.mutation_admission.Intent) !app.db.types.mutation_admission.Claim {
                const fence_json = try std.json.Stringify.valueAlloc(allocator, fence, .{});
                defer allocator.free(fence_json);
                const body = try @import("antfly_local_sources").api_internal_batch.encodeRoutedBatchRequest(allocator, req);
                defer allocator.free(body);
                var order = app.db.types.mutation_admission.Submission{ .id = id, .intent = intent };
                var response = try client.fetchGroupBatchWithIdentity(address, fence.route.group_id, table, body, 3000, .{
                    .remaining_ms = 3000,
                    .forwards_remaining = 0,
                    .campaign_allowed = false,
                }, null, fence_json, .{ .id = id, .submission = &order });
                defer response.deinit(allocator);
                return order.completed();
            }
            fn run(mounted_host: *mounted.TableHost, alloc: std.mem.Allocator, client: *app.public_api.ApiHttpClient, address: []const u8, fence: app.metadata_api.CatalogRouteFence, table: *app.metadata.table_manager.TableRecord, replica_log: *Log, first: bool) !u64 {
                const ordinary = app.db.types.BatchRequest{ .deletes = &.{"absent"}, .sync_level = .write };
                const reserved_batch = app.db.types.BatchRequest{ .writes = &.{.{ .key = "claimed", .value = "{\"count\":41}" }}, .sync_level = .write };
                const ordinary_id = 701;
                const reserved_id = 702;
                const before_claim = replica_log.committed;
                if (first) {
                    try mounted_host.batchIdentified(alloc, fence, table.name, ordinary, .none, ordinary_id);
                    try std.testing.expectError(error.GraphConstraintNotReady, submit(alloc, client, address, fence, table.name, reserved_batch, reserved_id, .reserve_graph));
                    try std.testing.expectEqual(before_claim + 1, replica_log.committed);
                    table.routing_has_dag = true;
                }
                const after_ordinary = replica_log.committed;
                if (first) {
                    try mounted_host.batchIdentified(alloc, fence, table.name, ordinary, .none, ordinary_id);
                    try std.testing.expectError(error.TopologyChanged, mounted_host.batchIdentified(alloc, fence, table.name, reserved_batch, .none, reserved_id));
                    try std.testing.expectError(error.TopologyChanged, submit(alloc, client, address, fence, table.name, reserved_batch, reserved_id, .rows));
                }
                try std.testing.expectEqual(.ordinary_applied, try submit(alloc, client, address, fence, table.name, ordinary, ordinary_id, .reserve_graph));
                try std.testing.expectEqual(after_ordinary, replica_log.committed);
                try std.testing.expectEqual(.graph_reserved, try submit(alloc, client, address, fence, table.name, reserved_batch, reserved_id, .reserve_graph));
                table.routing_has_dag = false;
                const after_claim = after_ordinary + if (first) @as(u64, 1) else 0;
                try std.testing.expectEqual(after_claim, replica_log.committed);
                try std.testing.expectEqual(.graph_reserved, try submit(alloc, client, address, fence, table.name, reserved_batch, reserved_id, .rows));
                try std.testing.expectEqual(.graph_reserved, try submit(alloc, client, address, fence, table.name, reserved_batch, reserved_id, .reserve_graph));
                try std.testing.expectError(error.TopologyChanged, mounted_host.batchIdentified(alloc, fence, table.name, reserved_batch, .none, reserved_id));
                try std.testing.expectError(error.RequestConflict, submit(alloc, client, address, fence, table.name, ordinary, reserved_id, .reserve_graph));
                try std.testing.expectError(error.RequestConflict, mounted_host.batchIdentified(alloc, fence, table.name, ordinary, .none, reserved_id));
                try std.testing.expectEqual(after_claim, replica_log.committed);
                return after_claim;
            }
        };
        const after_claim = claim: {
            // These calls cross the linked storage boundary, as they do on
            // the production runtime's request workers.
            var workers = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
            defer workers.deinit();
            const io = workers.io();
            var listener = try @import("api/http_test_runtime.zig").Runtime.startOwned(a, &api);
            defer listener.deinit();
            const address = try listener.baseUri(a);
            defer a.free(address);
            var transport = app.raft.transport.StdHttpExecutor.init(a, .{});
            defer transport.deinit();
            var client = app.public_api.ApiHttpClient.init(a, transport.executor());
            const unauthorized_batch: app.db.types.BatchRequest = .{ .deletes = &.{"claimed"}, .sync_level = .write };
            const before = log.committed;
            _ = client.withInternalServiceAuth("wrong-quepaxa-internal-test-key", "quepaxa-table-test");
            try std.testing.expectError(error.Unauthorized, ClaimChecks.submit(a, &client, address, claim_fence, "docs", unauthorized_batch, 703, .reserve_graph));
            try std.testing.expectEqual(before, log.committed);
            _ = client.withInternalServiceAuth(service_key, "quepaxa-table-test");
            var verification = try io.concurrent(ClaimChecks.run, .{ &table_host, a, &client, address, claim_fence, &tables[0], &log, pass == 0 });
            break :claim try verification.await(io);
        };
        try std.testing.expect((try bound.owner.readSource().lookupGroupLocal(a, cfg.group, binding.table, "claimed", .{}, .read_index)) == null);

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
            const scheduled = try table_host.deferWork(cfg.group);
            try std.testing.expectError(error.ShardWorkChanged, table_host.acquireAvailableWorkAt(second_cfg.group, .none, scheduled));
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
            try std.testing.expectEqual(after_claim, log.committed);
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
            try std.testing.expectError(error.TableNotMounted, table_host.deferWork(cfg.group));
            first_registration = try table_host.mountReplica(&peer_routes, &mount);
            // The same group, table, peer and WAL reopened. A queued native
            // observation cannot claim the new mount's worker assignment.
            const reopened = try table_host.deferWork(cfg.group);
            try std.testing.expect(reopened.generation > scheduled.generation);
            try std.testing.expectError(error.ShardWorkChanged, table_host.acquireAvailableWorkAt(cfg.group, .none, scheduled));
            try std.testing.expectEqual(after_claim, log.committed);
            try std.testing.expectError(error.TableNotMounted, old.unmount());
            var online = try peer_routes.executor().execute(a, peer_request);
            defer online.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), online.status);

            var pending = try execute(a, &api, .{ .method = .POST, .uri = "/tables/docs/batch", .content_type = "application/json", .body = "{\"inserts\":{\"pending\":{\"count\":11}},\"sync_level\":\"propose\"}" });
            defer pending.deinit(a);
            try std.testing.expectEqual(@as(u16, 201), pending.status);
            try std.testing.expectEqual(after_claim + 1, log.committed);
            try std.testing.expectEqual(after_claim, try sink.appliedIndex(cfg.group));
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
            // Simulate an uncertain WAL append. None of the work admission
            // paths may grant the last applied owner or clear the latch.
            // Reopen below must still replay the pending committed row.
            log.store.poisoned = true;
            mount.max_entries = 8;
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, table_host.acquireWork(cfg.group, .none));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, table_host.acquireContextWork(cfg.group, .none));
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, table_host.acquireAvailableWorkAt(cfg.group, .none, reopened));
            try std.testing.expect(log.store.poisoned);
            try std.testing.expectEqual(after_claim, try sink.appliedIndex(cfg.group));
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
            try std.testing.expect(try second_replica.log.matchesCommittedSlotBound(token.generation, token.decision));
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
                second_replica.peer.config.statement_decoder = timeline_protocol.statement_version;
                try std.testing.expectError(error.ApplicationDecoderUnavailable, table_host.observeBaseline(request));
                second_replica.peer.config.statement_decoder = timeline_protocol.statement_decoder_version;
                second_replica.peer.config.decoder_version = timeline_protocol.statement_version - 1;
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
                    stale.batch_protocol = timeline_protocol.statement_version;
                    try std.testing.expectError(error.PrefixChanged, table_host.ensureBaselineProtocol(request, stale));
                    const advanced = try table_host.ensureBaselineProtocol(request, cut);
                    try std.testing.expectEqual(timeline_protocol.statement_version, advanced.batch_protocol);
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
            restart_phase = "interrupt storage apply";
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
            restart_phase = "checkpoint and restart";
            // The restart above replays the deliberately incomplete native
            // apply. Compact only after both projections reach that cut.
            second_replica.deinit();
            second_serving = false;
            {
                var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
                defer worker.deinit();
                const io = worker.io();
                var compaction = try io.concurrent(Replica.compactOffline, .{ &table_host, options });
                try compaction.await(io);
                const voter_wal = @import("quepaxa/voter_wal.zig");
                const replica_dir = try std.Io.Dir.cwd().openDir(io, options.root, .{});
                defer replica_dir.close(io);
                const selected = (try voter_wal.Generation.read(io, replica_dir)) orelse return error.MissingVoterWalGeneration;
                try std.testing.expectEqual(@as(u64, 5), selected.snapshot.index);
                const generation_dir = try selected.openDir(io, replica_dir);
                defer generation_dir.close(io);
                try std.Io.Dir.renamePreserve(generation_dir, voter_wal.wal_name, generation_dir, "wal-parked", io);
                try std.testing.expectError(error.MissingReplicaLog, Replica.open(&table_host, &peer_routes, options));
                try std.testing.expectError(error.FileNotFound, generation_dir.access(io, voter_wal.wal_name, .{}));
                try std.testing.expectError(error.ReadUnavailable, table_host.readSafetyBarrier().waitReadSafe(second_cfg.group, "missing-compaction-journal"));
                try std.Io.Dir.renamePreserve(generation_dir, "wal-parked", generation_dir, voter_wal.wal_name, io);
                const parked = "snapshot-parked";
                try std.Io.Dir.renamePreserve(generation_dir, voter_wal.snapshot_name, generation_dir, parked, io);
                try std.testing.expectError(error.MissingReplicaLog, Replica.open(&table_host, &peer_routes, options));
                try replica_dir.access(io, voter_wal.wal_name, .{});
                try std.testing.expectError(error.ReadUnavailable, table_host.readSafetyBarrier().waitReadSafe(second_cfg.group, "missing-compaction-snapshot"));
                try std.Io.Dir.renamePreserve(generation_dir, parked, generation_dir, voter_wal.snapshot_name, io);
            }
            second_replica = try Replica.open(&table_host, &peer_routes, options);
            second_serving = true;
            try std.testing.expectError(error.FileNotFound, second_replica.genesis.dir.access(std.testing.io, "wal", .{}));
            try std.testing.expectEqual(@as(u64, 5), second_replica.log.compacted_snapshot.?.index);
            restart_phase = "lease recovery";
            try second_replica.startFollowing();
            const suspended = try second_replica.mount.acquireWork(.none);
            try std.testing.expectEqual(@as(u64, 4), suspended.generation);
            try std.testing.expect(try second_replica.log.matchesCommittedSlotBound(suspended.generation, suspended.decision));
            try std.testing.expect(table_host.stillAssigned(suspended));
            restart_phase = "claim and replay";
            // Recover an unobserved claim reply across reopen and a later
            // row. The previous generation identifies the original claim.
            try std.testing.expectEqualDeep(suspended, try second_replica.mount.claimWork(0, .none));
            try std.testing.expectEqual(@as(u64, 5), try second_replica.appliedIndex());
            const replacement = try second_replica.mount.claimWork(suspended.generation, .none);
            try std.testing.expect(!table_host.stillAssigned(suspended));
            try std.testing.expect(table_host.stillAssigned(replacement));
            try std.testing.expect(replacement.generation > suspended.generation);
            try std.testing.expectEqual(@as(u64, 6), replacement.generation);
            try std.testing.expectEqualDeep(replacement, try second_replica.mount.claimWork(suspended.generation, .none));
            try std.testing.expectError(error.ShardWorkChanged, second_replica.mount.claimWork(0, .none));
            // A request routed before handoff must not schedule a local
            // replay after losing the assignment. No DB should be opened.
            {
                const Lost = struct {
                    const port = @import("storage/artifact_publication_dispatch.zig");
                    fn acquire(_: *anyopaque, _: u64, _: port.Cancellation) !?port.WorkToken {
                        return error.NotLeader;
                    }
                    fn enqueue(_: *anyopaque, _: u64, _: port.Namespace, _: []const u8) !void {
                        unreachable;
                    }
                };
                recipient.artifact_work = .{ .ptr = &recipient, .enqueue_fn = Lost.enqueue, .acquire_work_fn = Lost.acquire };
                defer recipient.artifact_work = null;
                // Only a single-document refusal before submission allows
                // the gateway to rediscover ownership and retry. A range may
                // span multiple attempts and retains its pending outcome.
                try std.testing.expectError(error.ArtifactReplayNotSubmitted, recipient.source().reprocessDocumentArtifactGroupLocal(a, second_cfg.group, "docs", "zulu", "resolved"));
                try std.testing.expectError(error.ArtifactPublicationPending, recipient.source().reprocessDocumentArtifactRangeGroupLocal(a, second_cfg.group, "docs", "resolved", .{}));
            }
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
            restart_phase = "background publication";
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
            try expectSlotBoundDecision(second_replica, try second_replica.appliedIndex());
            var published = try execute(a, &api, .{ .method = .GET, .uri = "/tables/docs/documents/zulu?consistency=read_index" });
            defer published.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), published.status);
            try std.testing.expectEqualStrings("{\"count\":25}", published.body);

            restart_phase = "windowed request replay";
            const Windowed = struct {
                fn verify(shard_host: *mounted.TableHost, alloc: std.mem.Allocator, route: app.metadata_api.CatalogRouteFence, replica: *Replica, client: *app.public_api.ApiHttpClient, address: []const u8, server: *http.ApiHttpServer) !void {
                    const before = try replica.appliedIndex();
                    const request: qp.WindowedKey = .{
                        .group = replica.log.config.group,
                        .incarnation = replica.log.config.incarnation.?,
                        .request = @TypeOf(replica.log).windowedRequest(before, 41),
                    };
                    const batch: app.db.types.BatchRequest = .{ .deletes = &.{"z-windowed-absent"}, .sync_level = .write };
                    try shard_host.batcher().batchGroupIdentified(alloc, route, "docs", batch, .none, .{
                        .group = request.group,
                        .id = request.request,
                        .windowed_incarnation = request.incarnation,
                    });
                    try std.testing.expectError(error.TopologyChanged, shard_host.batcher().batchGroupIdentified(alloc, route, "docs", batch, .none, .{
                        .group = request.group + 1,
                        .id = request.request,
                        .windowed_incarnation = request.incarnation,
                    }));
                    const fence_json = try std.json.Stringify.valueAlloc(alloc, route, .{});
                    defer alloc.free(fence_json);
                    const body = try @import("antfly_local_sources").api_internal_batch.encodeRoutedBatchRequest(alloc, batch);
                    defer alloc.free(body);
                    const hop = app.public_api.internal_batch_forwarding.Context{ .remaining_ms = 3000, .forwards_remaining = 0, .campaign_allowed = false };
                    var replay = try client.fetchGroupBatchWithIdentity(address, request.group, "docs", body, 3000, hop, null, fence_json, .{
                        .id = request.request,
                        .windowed_scope = .{ .group = request.group, .incarnation = request.incarnation },
                    });
                    defer replay.deinit(alloc);
                    try std.testing.expectEqual(@as(u16, 201), replay.status);
                    var different = batch;
                    different.deletes = &.{"zulu"};
                    try std.testing.expectError(error.RequestConflict, shard_host.batchWindowed(alloc, route, "docs", different, .none, request));
                    var stale = request;
                    stale.incarnation[0] ^= 1;
                    try std.testing.expectError(error.WrongRequestScope, client.fetchGroupBatchWithIdentity(address, request.group, "docs", body, 3000, hop, null, fence_json, .{
                        .id = stale.request,
                        .windowed_scope = .{ .group = stale.group, .incarnation = stale.incarnation },
                    }));
                    const future = @TypeOf(replica.log).windowedRequest(before + 10, 42);
                    try std.testing.expectError(error.RequestFromFuture, client.fetchGroupBatchWithIdentity(address, request.group, "docs", body, 3000, hop, null, fence_json, .{
                        .id = future,
                        .windowed_scope = .{ .group = request.group, .incarnation = request.incarnation },
                    }));
                    try std.testing.expectEqual(before + 1, try replica.appliedIndex());
                    var cancellation = app.raft.transport.http_common.RequestCancellation.fromToken(.none);
                    _ = client.withInternalServiceAuth("invalid-windowed-issuer-key", "quepaxa-table-test");
                    try std.testing.expectError(error.Unauthorized, client.fetchGroupWindowedBatchKey(address, request.group, "docs", 3000, &cancellation));
                    _ = client.withInternalServiceAuth(service_key, "quepaxa-table-test");
                    const remote_key = try client.fetchGroupWindowedBatchKey(address, request.group, "docs", 3000, &cancellation);
                    try std.testing.expectEqual(request.group, remote_key.group);
                    try std.testing.expectEqual(request.incarnation, remote_key.windowed_incarnation.?);
                    try std.testing.expectEqual(before + 1, @as(u64, @truncate(remote_key.id >> 64)));
                    try std.testing.expectEqual(before + 1, try replica.appliedIndex());
                    const issue = try std.fmt.allocPrint(alloc, "issue:{d}", .{request.group});
                    defer alloc.free(issue);
                    const uri = "/tables/docs/batch";
                    const public_body = "{\"deletes\":[\"z-windowed-public-absent\"],\"sync_level\":\"write\"}";
                    var issued = try execute(alloc, server, .{ .method = .POST, .uri = uri, .content_type = "application/json", .body = public_body, .headers = &.{.{ .name = "Idempotency-Key", .value = issue }} });
                    defer issued.deinit(alloc);
                    try std.testing.expectEqual(@as(u16, 200), issued.status);
                    try std.testing.expectEqual(before + 1, try replica.appliedIndex());
                    const key = try std.json.parseFromSlice(struct { idempotency_key: []const u8 }, alloc, issued.body, .{});
                    defer key.deinit();
                    for (0..2) |_| {
                        var mutation = try execute(alloc, server, .{ .method = .POST, .uri = uri, .content_type = "application/json", .body = public_body, .headers = &.{.{ .name = "Idempotency-Key", .value = key.value.idempotency_key }} });
                        defer mutation.deinit(alloc);
                        try std.testing.expectEqual(@as(u16, 201), mutation.status);
                    }
                    try std.testing.expectEqual(before + 2, try replica.appliedIndex());
                    try replica.peer.mutex.lock(replica.peer.io);
                    defer replica.peer.mutex.unlock(replica.peer.io);
                    try std.testing.expectEqual(before + 2, replica.log.committed);
                }
            };
            {
                var listener = try @import("api/http_test_runtime.zig").Runtime.startOwned(a, &api);
                defer listener.deinit();
                const address = try listener.baseUri(a);
                defer a.free(address);
                var transport = app.raft.transport.StdHttpExecutor.init(a, .{});
                defer transport.deinit();
                var client = app.public_api.ApiHttpClient.init(a, transport.executor());
                _ = client.withInternalServiceAuth(service_key, "quepaxa-table-test");
                var windowed_check = try worker_io.concurrent(Windowed.verify, .{ &table_host, a, right_fence, second_replica, &client, address, &api });
                try windowed_check.await(worker_io);
            }

            {
                restart_phase = "split and rollback";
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
                try std.testing.expectError(error.StorageReadTemporarilyUnavailable, Split.submit(&table_host, a, route, cancel, owner));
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
            restart_phase = "return receipt submission";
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
            try std.testing.expect(full_fence.catalog_revision != 0);
            const return_request: u128 = 420;
            var identified = try worker_io.concurrent(@TypeOf(table_host).batchIdentified, .{
                &table_host, a, full_fence, return_binding.table, publish, .none, return_request,
            });
            try identified.await(worker_io);

            restart_phase = "return snapshot";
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

                fn stage(target: []const u8, catalog_source: app.public_api.table_catalog.CatalogSource, node: u64, journal: app.raft.storage.WalReplicaStateConfig, shard_binding: mounted.Binding, signed: *const returns.Draft, approval: Handoff.Authorization, seals: []const Handoff.Receipt, phase: Stage, return_fence: app.metadata_api.CatalogRouteFence, replay_batch: app.db.types.BatchRequest) !void {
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
                        if (comptime @hasField(host.DataApplyStore, "snapshot_transfer_configured")) {
                            if (phase == .reject_publication or phase == .stage_image) {
                                // Test the fresh and guard-only paths. Neither a
                                // transfer requirement nor a primary-only owner
                                // permits the signed clear image to resume.
                                for ([_]bool{ false, true }) |transfer| {
                                    target_projection.snapshot_transfer_configured = transfer;
                                    defer target_projection.snapshot_transfer_configured = false;
                                    target_bound.owner.raft_directory_keys = !transfer;
                                    defer target_bound.owner.raft_directory_keys = false;
                                    try std.testing.expectError(error.UnsupportedRaftReturnHost, target_apply.stageNativeRaftReturn(node, journal, shard_binding, signed.plan, approval, seals, signed.image(), signed.receipts, null));
                                }
                                if (phase == .reject_publication)
                                    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, layout.root_dir, .{}));
                            }
                        }
                        if (phase == .reject_publication) {
                            // The first controller probe can provision a fresh
                            // WAL, but it cannot admit it before a staged cut.
                            try std.testing.expectError(error.IncompleteHandoff, WalState.probeNativeReturnStaging(
                                a,
                                target,
                                node,
                                journal,
                                signed.plan,
                                approval.plan_digest,
                                @import("data/raft_return_writer.zig").nativeApplication(&target_projection),
                            ));
                            if (journal.wal.directory_keyring != null)
                                try std.testing.expectError(error.LsmDirectoryKeyRequired, WalState.init(a, layout, .{}));
                            const source_catalog: *Catalog = @ptrCast(@alignCast(catalog_source.ptr));
                            source_catalog.reject_publication.store(true, .release);
                            defer source_catalog.reject_publication.store(false, .release);
                            try std.testing.expectError(error.CatalogChanged, target_apply.stageNativeRaftReturn(node, journal, shard_binding, signed.plan, approval, seals, signed.image(), signed.receipts, null));
                            try std.testing.expectError(error.RaftReplicaSealed, WalState.init(a, layout, journal));
                            return;
                        }
                        const snapshot_store = @import("raft/storage/snapshot_payload_store.zig");
                        const prepared = try @import("data/native_raft_return.zig").derive(a, signed.plan, approval.plan_digest, signed.image(), signed.receipts);
                        defer prepared.deinit(a);
                        // Model a crash between publishing the sidecar and
                        // updating the guarded journal, using the same owner.
                        const directory: snapshot_store.Directory = .{
                            .io = io,
                            .path = layout.snapshot_dir,
                            .keyring = if (journal.wal.directory_keyring) |keys| .{
                                .owner = keys.owner,
                                .keyring_path = keys.keyring_path,
                                .wrapping_key_id = keys.wrapping_key_id,
                            } else null,
                        };
                        const position: snapshot_store.SnapshotIdentity = .{ .index = signed.plan.cut, .term = prepared.term };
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
                            // Reject missing or crossed approval before opening even
                            // the first snapshot member. It does not exist yet.
                            try std.testing.expectError(error.RaftReturnAuthorizationRequired, Bundle.open(a, io, bundle_path, &.{}));
                            var crossed = approval.plan_digest;
                            crossed[0] ^= 1;
                            try std.testing.expectError(error.ConflictingHandoff, Bundle.open(a, io, bundle_path, &.{.{ .plan = signed.plan, .authorized = crossed }}));
                            try bundle_dir.writeFile(io, .{ .sub_path = "snapshot.bin", .data = signed.image().bytes });
                            if (signed.image().manifest.len != 0)
                                try bundle_dir.writeFile(io, .{ .sub_path = "snapshot-manifest.bin", .data = signed.image().manifest });
                            var bundle = try Bundle.open(a, io, bundle_path, &.{.{ .plan = signed.plan, .authorized = approval.plan_digest }});
                            defer bundle.deinit();
                            try std.testing.expectEqual(group, bundle.metadata.target_group);
                            try signed.plan.verifyImage(approval, bundle.metadata.seals, bundle.image, bundle.metadata.receipts);

                            try target_apply.write_source.installNativeRaftSnapshotGroupLocal(a, target_projection.handle.?, group, signed.plan.cut, prepared.image.bytes);
                            _ = try directory.publish(a, position, prepared.image);
                            return;
                        }
                        if (phase == .resume_checkpoint) {
                            if (directory.keyring != null) {
                                try std.testing.expectError(error.LsmDirectoryKeyRequired, target_apply.stageNativeRaftReturn(node, .{}, shard_binding, signed.plan, approval, seals, signed.image(), signed.receipts, null));
                                try std.testing.expectError(error.UnsupportedSnapshotPayloadVersion, snapshot_store.validateWithReceipt(a, io, layout.snapshot_dir, signed.plan.cut, prepared.term));
                            }
                            try std.testing.expectError(error.RaftReplicaSealed, WalState.init(a, layout, journal));
                            try std.testing.expectError(error.IncompleteHandoff, WalState.initReturningImage(
                                a,
                                target,
                                node,
                                journal,
                                signed.plan,
                                approval.plan_digest,
                                @import("data/raft_return_writer.zig").nativeApplication(&target_projection),
                            ));
                            const staged_payload = try directory.verify(a, position, null);
                            try std.testing.expect(staged_payload.matchesImage(prepared.image.bytes, prepared.image.manifest));
                        }

                        try target_apply.stageNativeRaftReturn(node, journal, shard_binding, signed.plan, approval, seals, signed.image(), signed.receipts, null);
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

                        try std.testing.expectError(error.RaftReplicaSealed, WalState.init(a, layout, journal));
                        const RawAdmission = struct {
                            pub fn verifyRaftReturn(_: @This(), _: u64, _: u64, _: [32]u8, _: u64) !void {
                                return error.WrongHandoffApplication;
                            }
                        };
                        try std.testing.expectError(error.ConflictingHandoff, WalState.initReturning(a, target, node, journal, signed.plan, approval.plan_digest, RawAdmission{}));
                        const persisted = try directory.read(a, position);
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
                        break :blk try app.raft.ManagedHttpHostService.init(a, .{
                            .wal_replica_state = journal,
                            .http = .{
                                .host = .{ .local_node_id = node, .replica_root_dir = target, .replica_state_backend = .wal },
                                .transport = .{ .snapshot = .{ .root_dir = target } },
                            },
                        }, .{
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
                    const admitted_state = managed.host.owned_wal_replica_provider.?.stateForGroup(group).?;
                    try std.testing.expectEqual(journal.wal.directory_keyring != null, admitted_state.managed_wal);
                    const published_return = try admitted_state.publishedSnapshotReceipt(admitted_state.durable_snapshot);
                    try std.testing.expectEqual(signed.plan.cut, published_return.identity.index);
                    try std.testing.expectEqualDeep(published_return, try admitted_state.snapshotDirectory().verify(a, published_return.identity, null));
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
                    // Even a correct historical digest cannot answer from a
                    // projection older than the caller's placement fence.
                    var newer = return_fence;
                    newer.catalog_revision += 1;
                    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, server.replicatedBatcher().batchGroupIdentified(a, newer, shard_binding.table, replay_batch, .none, .{ .group = group, .id = return_request }));
                    try std.testing.expectEqual(before, try reader.cfg.storage.lastIndex());
                    try server.replicatedBatcher().batchGroupIdentified(a, return_fence, shard_binding.table, replay_batch, .none, .{ .group = group, .id = return_request });
                    var changed = replay_batch;
                    changed.writes = &.{.{ .key = "zulu", .value = "{\"count\":99}" }};
                    try std.testing.expectError(error.RequestConflict, server.replicatedBatcher().batchGroupIdentified(a, return_fence, shard_binding.table, changed, .none, .{ .group = group, .id = return_request }));
                    try std.testing.expectError(error.IdentifiedBatchUnsupported, server.replicatedBatcher().batchGroupIdentified(a, return_fence, shard_binding.table, replay_batch, .none, .{ .group = group, .id = return_request + 1 }));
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
                    try server.replicatedBatcher().batchGroupIdentified(a, return_fence, shard_binding.table, replay_batch, .none, .{ .group = group, .id = return_request });
                    try std.testing.expectEqual(accepted.accepted_index, try reader.cfg.storage.lastIndex());
                }
            };
            restart_phase = "install returned application";
            // Exercise the same approved application image with and without
            // an independent per-node WAL. Recreate the destination owners
            // after each interruption and after the first new write.
            try dir.dir.writeFile(std.testing.io, .{ .sub_path = "return-wal.json", .data =
                \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
            });
            const journal_path = try dir.dir.realPathFileAlloc(std.testing.io, "return-wal.json", a);
            defer a.free(journal_path);
            const plain: app.raft.storage.WalReplicaStateConfig = .{};
            var journal_owner: @import("storage/replica_protection.zig").OwnerBuffer = undefined;
            const keyed = try plain.forNode(.{ .root_incarnation = 73, .keyring_path = journal_path }, &journal_owner, draft.plan.target_group, cfg.node, .provision);
            for ([_]app.raft.storage.WalReplicaStateConfig{ plain, keyed }) |journal| {
                const target_root = try std.fs.path.join(a, &.{ root, if (journal.wal.directory_keyring == null) "returned-native" else "returned-native-keyed" });
                defer a.free(target_root);
                for ([_]Receiver.Stage{ .reject_publication, .stage_image, .resume_checkpoint, .open_checkpoint, .reopen_after_write }) |phase| {
                    var receiving = try worker_io.concurrent(Receiver.stage, .{ target_root, catalog, cfg.node, journal, return_binding, &draft, authorization, &.{seal}, phase, full_fence, publish });
                    try receiving.await(worker_io);
                }
            }
            try std.testing.expectError(error.ConfigurationSealed, returning_replica.peer.submit(999, "put:stale=yes", entropy.interface(), 32));

            restart_phase = "document retirement";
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

            restart_phase = "successor seal";
            // Seal after publishing more decisions to the compacted WAL.
            // The original WAL lacks the terminal entry and cannot donate
            // the history required by the successor.
            second_replica.follower.stop();
            const planned_digest: [32]u8 = @splat(42);
            const archived_index = second_replica.log.compacted_snapshot.?.index;
            const seal_index = try second_replica.peer.reconfigurePlanned(&second_cfg.members, planned_digest, entropy.interface(), 32);
            const seal_cut = (try second_replica.log.handoffInfo(a)).anchor;
            try std.testing.expectEqual(seal_index, seal_cut.index);
            const config = second_replica.log.config;
            const peer_config = options.peer;
            const archives = @import("data/quepaxa_history_archives.zig");
            const Archive = archives.Archive(Replica);
            const catalog_identity = options.authority.catalog;
            var live_name: [48]u8 = undefined;
            const live = (try Archive.publish(a, std.testing.io, root, second_replica, catalog_identity, &live_name, .mounted)) orelse return error.MissingHistoryArchive;
            {
                const archive = (try Archive.open(a, std.testing.io, root, live, config.node, catalog_identity, peer_config, options.executor)) orelse return error.MissingHistoryArchive;
                defer archive.deinit(a);
                try std.testing.expectEqual(seal_cut, (try archive.log.handoffInfo(a)).anchor);
                try std.testing.expectEqual(archived_index, archive.log.compacted_snapshot.?.index);
            }
            second_replica.deinit();
            second_serving = false;

            const cold_root = try std.fs.path.join(a, &.{ root, "cold-archive" });
            defer a.free(cold_root);
            var cold_name: [48]u8 = undefined;
            const io = std.testing.io;
            try std.testing.expectError(error.WrongPredecessorHistory, Archive.publishRetired(a, io, cold_root, options.root, catalog_identity, config, seal_cut, @splat(43), peer_config, options.executor, &cold_name));
            const cold = (try Archive.publishRetired(a, io, cold_root, options.root, catalog_identity, config, seal_cut, planned_digest, peer_config, options.executor, &cold_name)) orelse return error.MissingHistoryArchive;
            const archive = (try Archive.open(a, io, cold_root, cold, config.node, catalog_identity, peer_config, options.executor)) orelse return error.MissingHistoryArchive;
            defer archive.deinit(a);
            try std.testing.expectEqual(seal_cut, (try archive.log.handoffInfo(a)).anchor);
            try std.testing.expectEqual(archived_index, archive.log.compacted_snapshot.?.index);
            try std.testing.expectError(error.ConfigurationSealed, archive.log.readUpperBound());
            // This archive contains an authenticated plaintext image.
            // A protected donor cannot release the original recovery files
            // on the strength of that package.
            {
                const policy = archive.native_policy;
                defer archive.native_policy = policy;
                archive.native_policy = .require_protected;
                try std.testing.expectError(error.InvalidApplicationSnapshot, archive.reclaimOriginalRecoveryFiles(a, options.root));
            }
            try archive.reclaimOriginalRecoveryFiles(a, options.root);
            try archive.reclaimOriginalRecoveryFiles(a, options.root);
            const replica_dir = try std.Io.Dir.cwd().openDir(io, options.root, .{});
            defer replica_dir.close(io);
            const voter_wal = @import("quepaxa/voter_wal.zig");
            const generation = (try voter_wal.Generation.read(io, replica_dir)) orelse return error.MissingVoterWalGeneration;
            if (@import("builtin").os.tag != .windows) {
                const stat = try replica_dir.statFile(io, voter_wal.selected_name, .{ .follow_symlinks = false });
                try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
            }
            const selected = try generation.openDir(io, replica_dir);
            defer selected.close(io);
            try std.testing.expectError(error.FileNotFound, selected.access(io, voter_wal.snapshot_name, .{}));
            // Even an unrelated WAL directory cannot override the selector.
            try replica_dir.createDir(io, "wal", .default_dir);
            try std.testing.expectError(error.MissingReplicaLog, Replica.open(&table_host, &peer_routes, options));
            try std.testing.expectEqual(@as(?[]const u8, null), try Archive.publishRetired(a, io, cold_root, options.root, catalog_identity, config, seal_cut, planned_digest, peer_config, options.executor, &cold_name));
        }
    }
}

test "QuePaxa two mounted groups recover a decision after coordinator replacement" {
    try runMountedRecovery(.decision);
}

test "QuePaxa two mounted groups expire an orphaned prepare after coordinator replacement" {
    try runMountedRecovery(.expired);
}

test "QuePaxa two mounted groups isolate a withheld storage completion" {
    try runMountedRecovery(.isolation);
}

const MountedRecovery = enum { decision, expired, isolation };

fn runMountedRecovery(mode: MountedRecovery) !void {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.recoverGroups, .{ io, dir.dir, root, mode });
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

test "QuePaxa shard work transfers between voters preserve committed context support" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runContextActivation, .{ io, dir.dir, root });
    try scenario.await(io);
}

test "QuePaxa index owner controls require current shard work" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runIndexOwnerControl, .{ io, dir.dir, root });
    try scenario.await(io);
}

test "QuePaxa data voter resumes selected snapshot after interrupted native install" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runVoterSnapshotCatchUp, .{ io, dir.dir, root, null });
    try scenario.await(io);
}

test "QuePaxa data voter resumes selected snapshot after interrupted protected staging" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const root = try dir.dir.realPathFileAlloc(io, ".", scratch);
    const keys = try QuePaxaWorkHandoff.SnapshotKeyrings.init(scratch, io, dir.dir);
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runVoterSnapshotCatchUp, .{ io, dir.dir, root, keys });
    try scenario.await(io);
}

test "QuePaxa online merge proof adoption stays isolated through proposal and replay" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    const Request = sources.storage_db_selected_root.db.types.BatchRequest;
    const writes = @import("replication/online_merge_write.zig");
    const Server = runtime.DataServer;
    const scope: sources.storage_db_online_source_contract.Scope = .{
        .fence = .{
            .transition_id = 97,
            .role = .merge_source,
            .owner_group_id = 76,
            .peer_group_id = 77,
            .namespace = .{ .table_id = 1, .shard_id = 76, .range_id = 76 },
            .attempt = 1,
            .admission_epoch = 1,
            .catalog_digest = @splat(23),
        },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 77, .range_id = 77 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    const catalog: sources.storage_db_artifact_inventory.Binding = .{ .epoch = 1, .digest = @splat(7), .semantic_digest = @splat(8), .effect_protocol = 17 };
    // A zero-length final tail still has imported artifact proofs to adopt.
    const state: @import("metadata/online_merge.zig").State = .{
        .version = 2,
        .revision = 6,
        .phase = .final_tail,
        .scope = scope,
        .artifact_catalog = catalog,
        .receiver_artifact_catalog = catalog,
        .certificate = .{
            .cut = .{ .namespace = scope.fence.namespace, .applied_index = 31, .retained_start = 0 },
            .objects = 20,
            .content_bytes = 100,
            .schema_manifest_digest = @splat(2),
            .ordered_content_digest = @splat(3),
            .provenance_required = true,
        },
        .final_sequence = 0,
        .final_applied_index = 34,
        .final_cut_digest = sources.storage_db_online_source_contract.finalCutDigest(scope, 0, 34),
    };
    const request: Request = .{ .merge_proof_adoption = .{
        .transition_id = scope.fence.transition_id,
        .attempt = scope.copy_attempt,
        .source_pin = (try state.sourceIdentity()).pin_digest,
        .proof_digest = @splat(11),
        .record_digest = @splat(12),
    } };
    const body = try sources.api_internal_batch.encodeBatchRequest(a, request);
    defer a.free(body);
    var parsed = try sources.api_internal_batch.parseInternalBatchRequest(a, body);
    defer parsed.deinit(a);
    try writes.validate(parsed.req, state, scope.fence.peer_group_id);
    const floor = try Server.requiredRaftBatchProtocolVersion(a, parsed.req);
    for ([_]u16{ floor, raft_batch.protocol_version }) |active| {
        var admitted = try Server.raftBatchRequestForActiveProtocol(parsed.req, active, 999);
        try std.testing.expectEqual(@as(u64, 0), admitted.timestamp_ns);
        // The QuePaxa owner negotiates document revisions after admission.
        admitted.document_version_scheme = parsed.req.admittedDocumentVersionScheme(true);
        const payload = try Server.encodeAdmittedTableBatch(a, "docs", admitted, active, 999, null);
        defer a.free(payload);
        var replay = try raft_batch.decode(a, payload);
        defer replay.deinit(a);
        try writes.validate(replay.batch.req, state, scope.fence.peer_group_id);
        try std.testing.expectEqualDeep(request.merge_proof_adoption, replay.batch.req.merge_proof_adoption);
    }

    // Never erase an authored timestamp to turn an invalid control into a
    // valid one. Row writes still receive the proposal timestamp.
    var invalid = parsed.req;
    invalid.timestamp_ns = 7;
    const rejected = try Server.raftBatchRequestForActiveProtocol(invalid, raft_batch.protocol_version, 999);
    try std.testing.expectError(error.InvalidBatchRequest, Server.encodeAdmittedTableBatch(a, "docs", rejected, raft_batch.protocol_version, 999, null));
    const row = try Server.raftBatchRequestForActiveProtocol(.{ .writes = &.{.{ .key = "a", .value = "{}" }} }, raft_batch.protocol_version, 999);
    try std.testing.expectEqual(@as(u64, 999), row.timestamp_ns);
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

test "QuePaxa successor publishes a retained cross-shard commit after coordinator loss" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runCompletionOwnerLoss, .{ io, dir.dir, root });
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

test "QuePaxa rewrite donor writes require both current work assignments" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{dir.sub_path});
    defer a.free(root);
    var worker = std.Io.Threaded.init(a, .{ .stack_size = 32 * 1024 * 1024 });
    defer worker.deinit();
    const io = worker.io();
    var scenario = try io.concurrent(QuePaxaWorkHandoff.runRewriteDonor, .{ io, dir.dir, root });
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

    const SnapshotKeyrings = struct {
        transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring,
        disks: [3][]const u8,

        fn init(scratch: std.mem.Allocator, io: std.Io, dir: std.Io.Dir) !SnapshotKeyrings {
            return .{
                .transfer = .{ .scope = @splat(19), .keyring_path = try ring(scratch, io, dir, "wire", 0xaa) },
                .disks = .{
                    try ring(scratch, io, dir, "donor", 0xbb),
                    try ring(scratch, io, dir, "peer", 0xcc),
                    try ring(scratch, io, dir, "receiver", 0xdd),
                },
            };
        }

        fn ring(scratch: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, comptime id: []const u8, byte: u8) ![]const u8 {
            const key = std.fmt.bytesToHex(@as([32]u8, @splat(byte)), .lower);
            const entry = .{ .id = id, .key = @as([]const u8, &key) };
            const raw = try std.json.Stringify.valueAlloc(scratch, .{ .active = id, .keys = &[_]@TypeOf(entry){entry} }, .{});
            try dir.writeFile(io, .{ .sub_path = id ++ ".json", .data = raw });
            return dir.realPathFileAlloc(io, id ++ ".json", scratch);
        }
    };

    const Network = struct {
        router: replicas.Router,
        keyrings: ?SnapshotKeyrings = null,
        isolated: std.atomic.Value(u64) = .init(0),
        hold_snapshot: std.atomic.Value(bool) = .init(false),
        measure_probes: std.atomic.Value(bool) = .init(false),
        read_probes: std.atomic.Value(u32) = .init(0),
        snapshot_key: [32]u8 = undefined,
        snapshot_entered: std.atomic.Value(bool) = .init(false),
        release_snapshot: std.Io.Event = .unset,

        const Port = struct {
            network: *Network,
            node: u64,

            fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: transport.HttpRequest) !transport.HttpResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const route = try @import("quepaxa").wire.routeHint(req.body);
                const isolated = self.network.isolated.load(.acquire);
                if (self.node == isolated or route.node == isolated) return error.ConnectionRefused;
                const hold = self.network.hold_snapshot.load(.acquire);
                const measure = self.network.measure_probes.load(.acquire);
                if (hold or measure) {
                    const Wire = @import("quepaxa").wire.Protocol(3);
                    const frame = try Wire.decode(&self.network.snapshot_key, 1 << 20, req.body);
                    if (measure and frame.message == .read_probe) _ = self.network.read_probes.fetchAdd(1, .monotonic);
                    if (hold and frame.message == .voter_snapshot_chunk) {
                        self.network.snapshot_entered.store(true, .release);
                        try self.network.release_snapshot.wait(self.network.router.io);
                    }
                }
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
            if (network.keyrings) |keys| try @import("storage/kernel_owner_client.zig").Context.configureTableDirectoryKeys(self.bound.context.handle, self.root, keys.disks[index]);
            try self.bound.owner.startApplyControl(io);
            const cfg: @import("raft/managed_host.zig").DataApplyStoreConfig = .{
                .root_dir = self.root,
                .native_source_delegate = true,
                .context = self.bound.context.handle,
            };
            self.projection = if (network.keyrings) |keys|
                try ApplyStore.initNodeWithSnapshot(a, cfg, keys.disks[index], keys.transfer)
            else
                try ApplyStore.init(a, cfg);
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
            try self.host.remember(local_group);
            self.port = .{ .network = network, .node = member.node_id };
            self.replica = try self.openReplica(network, self.layout.root_dir, local_group, index, split, split_authority, publication);
            _ = self.bound.owner.withReadSafetyBarrier(self.table_host.readSafetyBarrier());
        }

        fn addGroup(self: *@This(), io: std.Io, network: *Network, local_group: u64, index: usize) !void {
            var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, self.root, local_group, members[index].node_id);
            defer layout.deinit(a);
            try std.Io.Dir.cwd().createDirPath(io, layout.root_dir);
            try self.host.remember(local_group);
            _ = try self.openReplica(network, layout.root_dir, local_group, index, null, null, null);
        }

        fn openReplica(self: *@This(), network: *Network, path: []const u8, local_group: u64, index: usize, split: ?mounted.SplitBinding, split_authority: ?@import("api/http_server.zig").StatusSource, publication: ?@import("metadata/quepaxa_split_cutover.zig").Publication) !*Replica {
            const options = self.replicaOptions(path, local_group, index, split, split_authority, publication);
            const replica = try Replica.open(self.table_host, &network.router, options);
            self.host.publish(local_group, .{ .three = replica }, null);
            return replica;
        }

        fn replicaOptions(self: *@This(), path: []const u8, local_group: u64, index: usize, split: ?mounted.SplitBinding, split_authority: ?@import("api/http_server.zig").StatusSource, publication: ?@import("metadata/quepaxa_split_cutover.zig").Publication) Replica.Options {
            const member = members[index];
            var replica_binding = binding;
            replica_binding.split_binding = split;
            return .{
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
                .peer = .{ .key = @splat(71), .endpoints = @splat(transport.Routes.quepaxa_peer), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000, .statement_decoder = @import("common/data_raft_protocol.zig").statement_decoder_version, .decoder_version = mounted.decoder_version },
                .apply = &self.apply,
                .projection = &self.projection,
                .split_authority = split_authority,
            };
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
        io: std.Io,
        pending_mutex: std.Io.Mutex = .init,
        pending: ?backend.Job = null,

        fn init(self: *Dispatcher, io: std.Io, voter: *Voter, catalog: CatalogSource) !void {
            self.* = undefined;
            self.io = io;
            self.pending_mutex = .init;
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
                .write_source = app.public_api.ProvisionedTableWriteSource.initWithBackendRuntime(voter.root, catalog, &self.runtime_value),
                .status_source = undefined,
                .api_server_cfg = .{},
                .query_async_limit = .nothing,
                .listener_cfg = undefined,
            };
        }

        fn attachHistoryOwner(self: *Dispatcher, voter: *Voter) void {
            self.server.data_raft_apply = &voter.apply;
            self.server.kernel_owner_source = voter.bound.owner;
            voter.bound.owner.online_source_authority = .raft;
        }

        fn deinit(self: *Dispatcher) void {
            self.server.quepaxa_shards = null;
            self.server.deinit();
            self.runtime_value.durable_jobs = self.original_lane;
            self.runtime_value.deinit();
        }

        fn enqueue(ptr: *anyopaque, job: backend.Job) !void {
            const self: *Dispatcher = @ptrCast(@alignCast(ptr));
            self.pending_mutex.lockUncancelable(self.io);
            defer self.pending_mutex.unlock(self.io);
            if (self.pending != null) return error.ConcurrencyUnavailable;
            self.pending = job;
        }

        fn drain(ptr: *anyopaque, _: u64) void {
            const self: *Dispatcher = @ptrCast(@alignCast(ptr));
            if (self.takeJob()) |job| job.deinit(job.ptr);
        }

        fn poll(_: *anyopaque, _: usize) !usize {
            return 0;
        }

        fn takeJob(self: *Dispatcher) ?backend.Job {
            self.pending_mutex.lockUncancelable(self.io);
            defer self.pending_mutex.unlock(self.io);
            const job = self.pending;
            self.pending = null;
            return job;
        }

        fn run(self: *Dispatcher) !void {
            try runJob(self.takeJob() orelse return error.MissingPublicationJob);
        }

        fn runDiscoveredJob(self: *Dispatcher, deadline: std.Io.Timestamp) !void {
            while (std.Io.Clock.now(.awake, self.io).nanoseconds < deadline.nanoseconds) {
                if (self.takeJob()) |job| return runJob(job);
                try self.io.sleep(.fromMilliseconds(10), .awake);
            }
            return error.MissingDiscoveredRecoveryJob;
        }

        fn runJob(job: backend.Job) !void {
            defer job.deinit(job.ptr);
            try job.run(job.ptr);
        }
    };

    fn batch(value: []const u8, write: *[1]app.db.types.BatchWrite) app.db.types.BatchRequest {
        write[0] = .{ .key = "doc", .value = value };
        return .{ .writes = write, .sync_level = .write, .source_producer = .ordinary };
    }

    fn runVoterSnapshotCatchUp(original_io: std.Io, dir: std.Io.Dir, root: []const u8, keyrings: ?SnapshotKeyrings) !void {
        const SelectorFault = @import("quepaxa/selector_fault.zig");
        var vtable: std.Io.VTable = undefined;
        const io = SelectorFault.wrap(original_io, &vtable);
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
        var network = Network{ .router = .{ .alloc = a, .io = io }, .keyrings = keyrings };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.init(io, dir, root, &network, catalog, index);
            opened += 1;
        }
        const donor = &voters[0];
        const lagging = &voters[2];
        var donor_options = donor.replicaOptions(donor.layout.root_dir, group, 0, null, null, null);
        donor_options.mode = .recover;
        var lagging_options = lagging.replicaOptions(lagging.layout.root_dir, group, 2, null, null, null);
        lagging_options.mode = .recover;
        const initial: app.db.types.BatchRequest = .{ .writes = &.{.{ .key = "doc", .value = "{\"count\":1}" }}, .sync_level = .write };
        try donor.table_host.batchIdentified(a, fence, binding.table, initial, .none, 41);
        // Activate the portable decoder with all voters still serving.
        if (keyrings != null) _ = try donor.replica.prepareProtectedCompaction(.{});
        try lagging.expectRow(io, "{\"count\":1}");
        const old_index = (try lagging.projection.latestBatch(group)).?.commit_index;
        lagging.host.retire(group);
        const Generation = @import("quepaxa/voter_wal.zig").Generation;
        const lagging_root = try std.Io.Dir.cwd().openDir(io, lagging_options.root, .{});
        defer lagging_root.close(io);
        const abandoned = try Generation.stageSnapshotInstall(io, lagging_root, .{ .index = old_index, .hash = @splat(1) });
        const after: app.db.types.BatchRequest = .{ .writes = &.{.{ .key = "doc", .value = "{\"count\":2}" }}, .sync_level = .write };
        try donor.table_host.batchIdentified(a, fence, binding.table, after, .none, 42);
        const snapshot_row: app.db.types.BatchRequest = .{ .writes = &.{.{ .key = "doc", .value = "{\"count\":3}" }}, .sync_level = .write };
        try donor.table_host.batchIdentified(a, fence, binding.table, snapshot_row, .none, 43);
        const cut = try donor.replica.appliedIndex();
        try std.testing.expect(cut > old_index + 1);
        donor.host.retire(group);
        try Replica.compactOffline(donor.table_host, donor_options);
        donor.replica = try Replica.open(donor.table_host, &network.router, donor_options);
        donor.host.publish(group, .{ .three = donor.replica }, null);

        // Make the compacted donor the only source while the follower
        // discovers that its first missing command has been pruned.
        network.isolated.store(members[1].node_id, .release);
        lagging.replica = try Replica.open(lagging.table_host, &network.router, lagging_options);
        try std.testing.expectError(error.FileNotFound, lagging_root.access(io, &abandoned.name(), .{}));
        lagging.host.publish(group, .{ .three = lagging.replica }, null);
        try lagging.host.scheduleFollowing(.{ .three = lagging.replica });
        const late_command = "payload retained while the snapshot stage was live";
        const late_value = @TypeOf(lagging.replica.log).digest(57, late_command);
        const Attempt = enum { superseded, interrupted, publish };
        for ([_]Attempt{ .superseded, .interrupted, .publish }) |attempt| {
            const superseded = attempt == .superseded;
            const hint_deadline = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromSeconds(5) });
            while (!lagging.replica.hasSnapshotHint()) {
                if (std.Io.Clock.Timestamp.now(io, .awake).compare(.gte, hint_deadline)) return error.MissingSnapshotHint;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
            if (superseded) {
                network.snapshot_key = donor.replica.log.config.peerKey(donor_options.peer.key);
                network.hold_snapshot.store(true, .release);
            }
            {
                defer network.release_snapshot.set(io);
                try lagging.host.scheduleSnapshotRepair(group, lagging_options);
                try std.testing.expectEqual(lagging.replica, lagging.host.mountedReplica(group).?.as(Replica).?);
                if (superseded) {
                    const transfer_deadline = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromSeconds(10) });
                    while (!network.snapshot_entered.load(.acquire)) {
                        if (std.Io.Clock.Timestamp.now(io, .awake).compare(.gte, transfer_deadline)) return error.MissingSnapshotTransfer;
                        try io.sleep(.fromMilliseconds(1), .awake);
                    }
                    try std.testing.expect(!try lagging.host.finishSnapshotRepair(group, lagging_options));
                    try std.testing.expectEqual(old_index, try donor.replica.peer.probeVoter(members[2].node_id));
                    network.hold_snapshot.store(false, .release);
                }
            }
            const stage_deadline = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromSeconds(10) });
            while (lagging.host.snapshotRepairRunning(group)) {
                if (std.Io.Clock.Timestamp.now(io, .awake).compare(.gte, stage_deadline)) return error.SnapshotStagingTimeout;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
            try std.testing.expectEqual(null, try Generation.read(io, lagging_root));
            if (superseded) {
                var changed = lagging_options;
                changed.authority.assignment.intent.record.metadata_version += 1;
                try std.testing.expectError(error.WrongReplicaPlacement, lagging.host.finishSnapshotRepair(group, changed));
                try std.testing.expectEqual(null, try Generation.read(io, lagging_root));
                try std.testing.expectEqual(lagging.replica, lagging.host.mountedReplica(group).?.as(Replica).?);
            } else if (attempt == .interrupted) {
                // The worker finished authentication. A nonempty but truncated
                // file still passes the selector's structural check.
                const staged = (try lagging.host.snapshot_repair.?.result) orelse return error.MissingSnapshotRepair;
                const generation = staged.three.generation;
                {
                    const staged_dir = try generation.openDir(io, lagging_root);
                    defer staged_dir.close(io);
                    const file = try staged_dir.openFile(io, @import("quepaxa/voter_wal.zig").snapshot_name, .{ .mode = .read_write });
                    defer file.close(io);
                    if (keyrings != null) {
                        const Snapshot = @import("quepaxa/application_snapshot.zig").Snapshot;
                        const limit = @import("quepaxa").wire.Protocol(3).max_handoff_snapshot_bytes;
                        const package = try Snapshot.NativePolicy.forTransfer(true).openFile(io, file, lagging.replica.peer.config.key, lagging.replica.log.config.incarnation, limit);
                        try std.testing.expect(package.protected_native);
                        try std.testing.expectEqual(cut, package.cut.index);
                    }
                    try file.setLength(io, 1);
                    try file.sync(io);
                }
                try std.testing.expectError(error.InvalidApplicationSnapshot, lagging.host.finishSnapshotRepair(group, lagging_options));
                try std.testing.expectEqual(null, try Generation.read(io, lagging_root));
                try std.testing.expectError(error.FileNotFound, lagging_root.access(io, &generation.name(), .{}));
                try std.testing.expectEqual(lagging.replica, lagging.host.mountedReplica(group).?.as(Replica).?);
                try std.testing.expectEqual(old_index, (try lagging.projection.latestBatch(group)).?.commit_index);
            } else {
                {
                    try lagging.replica.peer.mutex.lock(io);
                    defer lagging.replica.peer.mutex.unlock(io);
                    try lagging.replica.log.retain(late_value, 57, late_command);
                }
                try std.testing.expect(try lagging.host.finishSnapshotRepair(group, lagging_options));
                try std.testing.expect((try Generation.read(io, lagging_root)) != null);
            }
        }
        network.isolated.store(0, .release);
        try std.testing.expectEqual(old_index, (try lagging.projection.latestBatch(group)).?.commit_index);
        // No donor is needed after the selection survives a cold open.
        donor.host.retire(group);
        lagging.projection.no_sync = true;
        try std.testing.expectError(error.DurableCompactionRequired, Replica.open(lagging.table_host, &network.router, lagging_options));
        lagging.projection.no_sync = false;
        // A restart with transfer protection cannot install this plaintext
        // generation even though the donor already completed the download.
        if (comptime @hasField(ApplyStore, "snapshot_transfer_configured")) if (keyrings == null) {
            lagging.projection.snapshot_transfer_configured = true;
            defer lagging.projection.snapshot_transfer_configured = false;
            try std.testing.expectError(error.InvalidApplicationSnapshot, Replica.open(lagging.table_host, &network.router, lagging_options));
            try std.testing.expectEqual(old_index, (try lagging.projection.latestBatch(group)).?.commit_index);
        };
        const Delegate = @import("replication/native_snapshot_delegate.zig").Delegate;
        const Interrupt = struct {
            original: Delegate,

            fn capture(raw: *anyopaque, id: u64, index: u64) !*anyopaque {
                const self: *@This() = @ptrCast(@alignCast(raw));
                return self.original.capture(self.original.ptr, id, index);
            }

            fn install(raw: *anyopaque, alloc: std.mem.Allocator, store: *anyopaque, id: u64, index: u64, bytes: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                try self.original.install_quepaxa.?(self.original.ptr, alloc, store, id, index, bytes);
                return error.InterruptedSnapshot;
            }
        };
        var interrupt: Interrupt = .{ .original = lagging.projection.native_snapshot_delegate.? };
        // Protected packages go through the enrollment installer on cold open.
        // Only the clear path passes through the ordinary native delegate.
        if (keyrings == null) {
            lagging.projection.native_snapshot_delegate = .{ .ptr = &interrupt, .capture = Interrupt.capture, .install = Interrupt.install, .install_quepaxa = Interrupt.install };
            try std.testing.expectError(error.InterruptedSnapshot, Replica.open(lagging.table_host, &network.router, lagging_options));
            try std.testing.expectError(error.ReadUnavailable, lagging.table_host.readSafetyBarrier().waitReadSafe(group, "snapshot install interrupted"));
            lagging.projection.native_snapshot_delegate = interrupt.original;
        }
        lagging.deinit();
        opened -= 1;
        try lagging.init(io, dir, root, &network, catalog, 2);
        opened += 1;
        try std.testing.expectEqual(cut, try lagging.replica.appliedIndex());
        const retained = try lagging.replica.log.fetch(a, late_value);
        defer retained.deinit(a);
        try std.testing.expectEqualStrings(late_command, retained.bytes());
        const Results = @import("quepaxa/results.zig").Results;
        const restored_results = lagging.replica.checkpoint.results.?;
        try std.testing.expectEqual(cut, restored_results.archive.?.index);
        // All commands in this cut succeeded. The archive has no sparse codes.
        try std.testing.expectEqual(0, restored_results.archive.?.sparse_tail_bytes);
        try std.testing.expectEqual(100 + cut * 32 + ((cut + 15) / 16) * 86, try restored_results.archive.?.file.length(io));
        try std.testing.expectEqual(0, try restored_results.file.length(io));
        try lagging.table_host.batchIdentified(a, fence, binding.table, after, .none, 42);
        try std.testing.expectEqual(cut, try lagging.replica.appliedIndex());
        try lagging.expectRow(io, "{\"count\":3}");
        const new: app.db.types.BatchRequest = .{ .writes = &.{.{ .key = "doc", .value = "{\"count\":4}" }}, .sync_level = .write };
        try lagging.table_host.batchIdentified(a, fence, binding.table, new, .none, 44);
        lagging.deinit();
        opened -= 1;
        try lagging.init(io, dir, root, &network, catalog, 2);
        opened += 1;
        try lagging.expectRow(io, "{\"count\":4}");
        if (keyrings != null) {
            const local = try std.Io.Dir.cwd().openDir(io, lagging.root, .{});
            defer local.close(io);
            const primary = std.fmt.comptimePrint("group-{d}/table-db/", .{group});
            try local.access(io, primary ++ "directory.key", .{});
            try local.access(io, primary ++ "change_journal/directory.key", .{});
            return;
        }

        // A voter recovered from a remote image can compact again. Preserve
        // its old checkpoint until the new generation survives verification.
        const voter_wal = @import("quepaxa/voter_wal.zig");
        const replica_dir = try std.Io.Dir.cwd().openDir(io, lagging.layout.root_dir, .{});
        defer replica_dir.close(io);
        const restored = (try voter_wal.Generation.read(io, replica_dir)) orelse return error.MissingVoterWalGeneration;
        try std.testing.expect(restored.checkpoint == .install_snapshot);
        const restored_dir = try restored.openDir(io, replica_dir);
        defer restored_dir.close(io);
        try std.testing.expectError(error.FileNotFound, replica_dir.access(io, voter_wal.wal_name, .{}));
        var reopened_options = lagging.replicaOptions(lagging.layout.root_dir, group, 2, null, null, null);
        reopened_options.mode = .recover;
        {
            // A completed claim must reopen without calling the installer.
            lagging.host.retire(group);
            interrupt.original = lagging.projection.native_snapshot_delegate.?;
            lagging.projection.native_snapshot_delegate = .{ .ptr = &interrupt, .capture = Interrupt.capture, .install = Interrupt.install, .install_quepaxa = Interrupt.install };
            defer lagging.projection.native_snapshot_delegate = interrupt.original;
            lagging.replica = try Replica.open(lagging.table_host, &network.router, reopened_options);
            lagging.host.publish(group, .{ .three = lagging.replica }, null);
        }
        const image = try lagging.replica.captureApplicationSnapshot(a, @import("quepaxa").wire.Protocol(3).max_handoff_snapshot_bytes);
        defer a.free(image);
        const image_cut = try lagging.replica.appliedIndex();
        {
            // A local checkpoint is enough to stage a rewrite. The same
            // isolated voter still needs a surviving quorum to select it.
            network.isolated.store(members[2].node_id, .release);
            defer network.isolated.store(0, .release);
            var blocked_at: ?u64 = null;
            const local = try lagging.replica.captureMountedCompaction(&blocked_at);
            const local_cut = local.generation.snapshot.index;
            try std.testing.expectError(error.ApplicationDecoderUnavailable, lagging.host.publishMountedCompaction(local, reopened_options.authority));
            try std.testing.expectEqual(image_cut, local_cut);
            try std.testing.expectEqualDeep(restored, (try voter_wal.Generation.read(io, replica_dir)).?);
        }
        const snapshot_limit = @import("quepaxa").wire.Protocol(3).max_handoff_snapshot_bytes;
        const pin = pinned: {
            try lagging.replica.peer.mutex.lock(io);
            defer lagging.replica.peer.mutex.unlock(io);
            break :pinned try lagging.replica.checkpoint.pinNativeSnapshot(a, &lagging.replica.log, image_cut, snapshot_limit);
        };
        defer pin.deinit();
        image[image.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidApplicationSnapshot, lagging.replica.prepareMountedCompaction(image));
        image[image.len - 1] ^= 1;
        const stale = try lagging.replica.prepareMountedCompaction(image);
        try std.testing.expectError(error.CompactionInProgress, lagging.replica.prepareMountedCompaction(image));
        try std.testing.expectError(error.ReplicaStillServing, stale.publish());
        var changed = reopened_options.authority;
        changed.assignment.intent.record.metadata_version += 1;
        try std.testing.expectError(error.WrongReplicaPlacement, lagging.host.publishMountedCompaction(stale, changed));
        try std.testing.expectEqualDeep(restored, (try voter_wal.Generation.read(io, replica_dir)).?);

        const modified = try lagging.replica.prepareMountedCompaction(image);
        {
            const staged_dir = try modified.generation.openDir(io, replica_dir);
            defer staged_dir.close(io);
            const file = try staged_dir.openFile(io, voter_wal.snapshot_name, .{ .mode = .read_write });
            defer file.close(io);
            try file.setLength(io, image.len - 1);
            try file.sync(io);
        }
        try std.testing.expectError(error.InvalidApplicationSnapshot, lagging.host.publishMountedCompaction(modified, reopened_options.authority));
        try std.testing.expectEqual(lagging.replica, lagging.host.mountedReplica(group).?.as(Replica).?);
        try std.testing.expectEqualDeep(restored, (try voter_wal.Generation.read(io, replica_dir)).?);

        // A WAL reader can stage a rewrite while this voter accepts writes.
        var staging = try io.concurrent(Replica.prepareMountedCompaction, .{ lagging.replica, image });
        const post_capture: app.db.types.BatchRequest = .{ .writes = &.{.{ .key = "after-capture", .value = "{\"count\":5}" }}, .sync_level = .write };
        const write = lagging.table_host.batchIdentified(a, fence, binding.table, post_capture, .none, 45);
        var prepared: ?*Replica.MountedCompaction = try staging.await(io);
        defer if (prepared) |stage| stage.deinit();
        try write;
        const staged_cut = prepared.?.generation.cut.index;
        const post_stage: app.db.types.BatchRequest = .{ .writes = &.{.{ .key = "after-stage", .value = "{\"count\":6}" }}, .sync_level = .write };
        try lagging.table_host.batchIdentified(a, fence, binding.table, post_stage, .none, 46);
        const recompaction_cut = try lagging.replica.appliedIndex();
        try std.testing.expectEqual(image_cut + 2, recompaction_cut);
        {
            const key = lagging.replica.peer.config.key;
            const incarnation = lagging.replica.log.config.incarnation;
            const Snapshot = @import("quepaxa/application_snapshot.zig").Snapshot;
            const pinned_image = try pin.materialize(key, snapshot_limit);
            defer a.free(pinned_image);
            const pinned_snapshot = try Snapshot.open(pinned_image, key, incarnation, snapshot_limit);
            const original_snapshot = try Snapshot.open(image, key, incarnation, snapshot_limit);
            try std.testing.expectEqual(image_cut, pinned_snapshot.cut.index);
            try std.testing.expectEqualSlices(u8, original_snapshot.results, pinned_snapshot.results);

            // The pin must fail if its previously validated prefix changes,
            // even if the file retains its original length.
            const verified = try pin.results.validate();
            const journal = try restored_dir.openFile(io, Results.Archive.filename, .{ .mode = .read_write });
            defer journal.close(io);
            var byte: [1]u8 = undefined;
            const archived_receipt = 100 + 32;
            try std.testing.expectEqual(byte.len, try journal.readPositionalAll(io, &byte, archived_receipt));
            try journal.writePositionalAll(io, &.{byte[0] ^ 1}, archived_receipt);
            var discarded = std.Io.Writer.Discarding.init(&.{});
            try std.testing.expectError(error.InvalidApplicationResult, verified.writePackedTo(&discarded.writer));
            try journal.writePositionalAll(io, &byte, archived_receipt);
            try journal.sync(io);
        }
        try std.testing.expect(staged_cut < recompaction_cut);
        try std.testing.expectEqualDeep(restored, (try voter_wal.Generation.read(io, replica_dir)).?);

        // Both other voters must be serving before this voter can drain.
        donor.replica = try Replica.open(donor.table_host, &network.router, donor_options);
        donor.host.publish(group, .{ .three = donor.replica }, null);
        const stage = prepared.?;
        prepared = null;
        const results = lagging.replica.checkpoint.results.?;
        try std.testing.expectEqual(.compact, results.format);
        const old_receipts = try results.file.stat(io);
        try std.testing.expectEqual((recompaction_cut - cut) * 128, old_receipts.size);
        const receipt_name = Results.filenameFor(results.format);
        const old_mount_generation = lagging.host.localMountGeneration(group).?;
        try lagging.host.publishMountedCompaction(stage, reopened_options.authority);
        try std.testing.expectEqual(lagging.replica, lagging.host.mountedReplica(group).?.as(Replica).?);
        try std.testing.expect(lagging.host.localMountGeneration(group).? > old_mount_generation);
        try lagging.table_host.batchIdentified(a, fence, binding.table, post_stage, .none, 46);
        try std.testing.expectEqual(recompaction_cut, try lagging.replica.appliedIndex());
        const compacted = (try voter_wal.Generation.read(io, replica_dir)) orelse return error.MissingVoterWalGeneration;
        try std.testing.expect(compacted.checkpoint == .copied);
        try std.testing.expectEqual(image_cut, compacted.snapshot.index);
        try std.testing.expectEqual(staged_cut, compacted.cut.index);
        const compacted_dir = try compacted.openDir(io, replica_dir);
        defer compacted_dir.close(io);
        const new_receipts = try compacted_dir.statFile(io, receipt_name, .{});
        try std.testing.expectEqual((recompaction_cut - image_cut) * 128, new_receipts.size);
        try std.testing.expect(new_receipts.size < old_receipts.size);
        const archive = try compacted_dir.statFile(io, Results.Archive.filename, .{});
        try std.testing.expectEqual(100 + image_cut * 32 + ((image_cut + 15) / 16) * 86, archive.size);
        lagging.host.retire(group);
        {
            // Reopen must authenticate the full file even though local
            // compaction reuses the already installed application image.
            const file = try compacted_dir.openFile(io, voter_wal.snapshot_name, .{ .mode = .read_write });
            defer file.close(io);
            const midpoint = (try file.length(io)) / 2;
            var byte: [1]u8 = undefined;
            try std.testing.expectEqual(byte.len, try file.readPositionalAll(io, &byte, midpoint));
            try file.writePositionalAll(io, &.{byte[0] ^ 1}, midpoint);
            try file.sync(io);
            try std.testing.expectError(error.InvalidApplicationSnapshot, Replica.open(lagging.table_host, &network.router, reopened_options));
            try std.testing.expectEqualDeep(compacted, (try voter_wal.Generation.read(io, replica_dir)).?);
            try file.writePositionalAll(io, &byte, midpoint);
            try file.sync(io);
        }
        const cursor = "quepaxa-applied.v1";
        const parked = "parked-cursor";
        try std.Io.Dir.renamePreserve(compacted_dir, cursor, compacted_dir, parked, io);
        try std.testing.expectError(error.ApplicationSnapshotRecoveryRequired, Replica.open(lagging.table_host, &network.router, reopened_options));
        try std.testing.expectEqualDeep(compacted, (try voter_wal.Generation.read(io, replica_dir)).?);
        try std.testing.expectError(error.ReadUnavailable, lagging.table_host.readSafetyBarrier().waitReadSafe(group, "missing copied cursor"));
        try std.Io.Dir.renamePreserve(compacted_dir, parked, compacted_dir, cursor, io);
        lagging.replica = try Replica.open(lagging.table_host, &network.router, reopened_options);
        lagging.host.publish(group, .{ .three = lagging.replica }, null);
        try std.testing.expectError(error.FileNotFound, replica_dir.access(io, &restored.name(), .{}));
        const mounted_replica = Host.MountedReplica{ .three = lagging.replica };
        // The durable snapshot cut survives reopening. Only the two applied
        // suffix entries should count toward the next automatic compaction.
        lagging.host.compaction_after_slots = 3;
        try std.testing.expect(!lagging.host.compactionNeedsReconciliation(group, mounted_replica));
        lagging.host.compaction_after_slots = 2;
        try std.testing.expect(lagging.host.compactionNeedsReconciliation(group, mounted_replica));
        lagging.host.compaction_after_slots = 0;
        try std.testing.expect(!lagging.host.compactionNeedsReconciliation(group, mounted_replica));
        const suffix = (try lagging.replica.log.next(a, image_cut)) orelse return error.MissingConsensusRecord;
        defer suffix.content.deinit(a);
        try std.testing.expectEqual(image_cut + 1, suffix.slot.index);
        try std.testing.expectEqual(45, suffix.content.request);
        const tail = (try lagging.replica.log.next(a, suffix.slot.index)) orelse return error.MissingConsensusRecord;
        defer tail.content.deinit(a);
        try std.testing.expectEqual(recompaction_cut, tail.slot.index);
        try std.testing.expectEqual(46, tail.content.request);
        try lagging.table_host.batchIdentified(a, fence, binding.table, new, .none, 44);
        try lagging.table_host.batchIdentified(a, fence, binding.table, post_capture, .none, 45);
        try lagging.table_host.batchIdentified(a, fence, binding.table, post_stage, .none, 46);
        try std.testing.expectEqual(recompaction_cut, try lagging.replica.appliedIndex());
        try lagging.expectRow(io, "{\"count\":4}");
        try lagging.expectRowInGroup(io, group, "after-capture", "{\"count\":5}");
        try lagging.expectRowInGroup(io, group, "after-stage", "{\"count\":6}");

        // Fail the temporary selector sync after the old routes have drained.
        // The source is still authoritative and must serve without a reopen.
        {
            const failed = try lagging.replica.prepareMountedCompaction(image);
            const staged_name = failed.generation.name();
            const before = lagging.host.localMountGeneration(group).?;
            SelectorFault.arm(.selector, error.NoSpaceLeft);
            defer SelectorFault.disarm();
            try std.testing.expectError(error.NoSpaceLeft, lagging.host.publishMountedCompaction(failed, reopened_options.authority));
            try std.testing.expect(SelectorFault.fired());
            try std.testing.expectEqualDeep(compacted, (try voter_wal.Generation.read(io, replica_dir)).?);
            try std.testing.expectError(error.FileNotFound, replica_dir.access(io, &staged_name, .{}));
            const live = lagging.host.mountedReplica(group) orelse return error.CompactionLostServingReplica;
            try std.testing.expectEqual(lagging.replica, live.as(Replica).?);
            try std.testing.expect(lagging.host.localMountGeneration(group).? > before);
            try lagging.table_host.batchIdentified(a, fence, binding.table, post_stage, .none, 46);
            try std.testing.expectEqual(recompaction_cut, try lagging.replica.appliedIndex());
            try lagging.expectRowInGroup(io, group, "after-stage", "{\"count\":6}");
        }

        const reused = try lagging.replica.prepareMountedCompaction(image);
        try lagging.host.publishMountedCompaction(reused, reopened_options.authority);
        const next = (try voter_wal.Generation.read(io, replica_dir)) orelse return error.MissingVoterWalGeneration;
        const next_dir = try next.openDir(io, replica_dir);
        defer next_dir.close(io);
        const reused_archive = try next_dir.statFile(io, Results.Archive.filename, .{});
        try std.testing.expectEqual(archive.inode, reused_archive.inode);
        try std.testing.expectEqual(lagging.replica, lagging.host.mountedReplica(group).?.as(Replica).?);
        try std.testing.expectError(error.FileNotFound, replica_dir.access(io, &compacted.name(), .{}));
        try lagging.table_host.batchIdentified(a, fence, binding.table, new, .none, 44);
        try lagging.table_host.batchIdentified(a, fence, binding.table, post_stage, .none, 46);
        try std.testing.expectEqual(recompaction_cut, try lagging.replica.appliedIndex());

        // The same error after replacement must leave the voter offline.
        // Recovery settles the visible selector before reclaiming the old WAL.
        const uncertain = try lagging.replica.prepareMountedCompaction(image);
        const replacement = uncertain.generation;
        SelectorFault.arm(.directory, error.NoSpaceLeft);
        defer SelectorFault.disarm();
        try std.testing.expectError(error.NoSpaceLeft, lagging.host.publishMountedCompaction(uncertain, reopened_options.authority));
        try std.testing.expect(SelectorFault.fired());
        try std.testing.expect(lagging.host.mountedReplica(group) == null);
        try std.testing.expectError(error.ReadUnavailable, lagging.table_host.readSafetyBarrier().waitReadSafe(group, "uncertain selector"));
        try std.testing.expectEqualDeep(replacement, (try voter_wal.Generation.read(io, replica_dir)).?);
        try replica_dir.access(io, &next.name(), .{});
        lagging.replica = try Replica.open(lagging.table_host, &network.router, reopened_options);
        lagging.host.publish(group, .{ .three = lagging.replica }, null);
        try std.testing.expectError(error.FileNotFound, replica_dir.access(io, &next.name(), .{}));
        try lagging.table_host.batchIdentified(a, fence, binding.table, post_stage, .none, 46);
        try std.testing.expectEqual(recompaction_cut, try lagging.replica.appliedIndex());
        try lagging.expectRowInGroup(io, group, "after-stage", "{\"count\":6}");

        // A peer can learn a duplicate decision while the local projection
        // is catching up. A mismatched snapshot must leave the selected WAL
        // intact and become eligible as soon as that decision is applied.
        const pending = try lagging.replica.log.slot(recompaction_cut + 1);
        {
            try lagging.replica.peer.mutex.lock(io);
            defer lagging.replica.peer.mutex.unlock(io);
            try lagging.replica.log.catchUp(members[1].node_id, pending, tail.value, tail.content.request, tail.content.bytes());
        }
        const current_mount = Host.MountedReplica{ .three = lagging.replica };
        lagging.host.compaction_requested = group;
        {
            const builder = lagging.replica.machine.snapshot_builder.?;
            var mismatch = builder.vtable.*;
            mismatch.prepare_snapshot = struct {
                fn prepare(_: *anyopaque, _: u64, _: u64) anyerror!?raft_engine.runtime.storage_iface.SnapshotSource {
                    return error.AppliedSnapshotIndexMismatch;
                }
            }.prepare;
            lagging.replica.machine.snapshot_builder.?.vtable = &mismatch;
            defer lagging.replica.machine.snapshot_builder = builder;
            defer lagging.host.drainCompaction();
            try std.testing.expect(!try lagging.host.reconcileCompaction(group, reopened_options.authority));
            const deadline = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromSeconds(5) });
            while (!lagging.host.compactionNeedsReconciliation(group, current_mount)) {
                if (std.Io.Clock.Timestamp.now(io, .awake).compare(.gte, deadline)) return error.SnapshotStagingTimeout;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
            try std.testing.expectError(error.AppliedSnapshotIndexMismatch, lagging.host.reconcileCompaction(group, reopened_options.authority));
        }
        try std.testing.expect(!lagging.host.compactionNeedsReconciliation(group, current_mount));
        try std.testing.expectEqualDeep(replacement, (try voter_wal.Generation.read(io, replica_dir)).?);
        const flight = @import("antfly_local_sources").api_query_contract.operation_trace.flight;
        const started_ns = @import("antfly_platform").time.monotonicNs();
        try lagging.replica.peer.applyThrough(pending.index, &lagging.replica.checkpoint, 1);
        var history: flight.Snapshot = undefined;
        try std.testing.expect(flight.recorder().snapshot(.recent, &history));
        for (history.items()) |sample| {
            if (sample.op == .consensus_apply and sample.end_ns >= started_ns and
                sample.shard == group and sample.rows_or_index == pending.index and sample.outcome == .ok) break;
        } else return error.MissingCheckpointApplySample;
        try std.testing.expectEqual(pending.index, try lagging.replica.appliedIndex());
        try std.testing.expect(lagging.host.compactionNeedsReconciliation(group, current_mount));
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
        const source_roster = voters[0].host.publicVoters(group, 1) orelse return error.MissingPublishedVoters;
        try std.testing.expectEqualSlices(u64, &source_voters, source_roster.nodes());
        try std.testing.expect(voters[0].host.publicVoters(group, 2) == null);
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
        var destination_pq = try root_signing.preparePqIdentity(a, io, destinations[1].root);
        defer std.crypto.secureZero(u8, &destination_pq.seed);
        receiver.server.status_source = catalog_fixture.splitAuthority();
        receiver.server.store_registration = .{ .node_id = members[1].node_id, .store_id = members[1].store_id };
        var importer: CaptureImport = .{ .server = &receiver.server };
        var api = app.public_api.http_server.ApiHttpServer.init(a, .{
            .internal_service_secret = secret,
            .internal_service_issuer = issuer,
            .internal_service_accept_legacy_unauthenticated = true,
            .split_import = .{ .ptr = &importer, .apply_fn = CaptureImport.apply },
            .split_cutover_receipt = .{ .ptr = &receiver.server, .capture_fn = runtime.DataServer.captureQuePaxaSplitCutoverReceipt },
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
        var source_pq = try root_signing.preparePqIdentity(a, io, voters[1].root);
        defer std.crypto.secureZero(u8, &source_pq.seed);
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
            &source_pq,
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
                var pq = try root_signing.preparePqIdentity(a, io, voter.root);
                defer std.crypto.secureZero(u8, &pq.seed);
                const observed = try voter.table_host.attestSplitCutover(a, request, record.*, tables[0].storage, enrolled, signer, &pq, .{});
                try observed.receipt.verify(request.scope, role, observed.cut, enrolled);
                if (role == .source) {
                    try std.testing.expectEqual(finalized_index, observed.cut.index);
                    source_cut = observed.cut;
                }
            }
        }

        successor.server.kernel_owner_source = voters[1].bound.owner;
        defer successor.server.kernel_owner_source = null;
        receiver.server.kernel_owner_source = destinations[1].bound.owner;
        defer receiver.server.kernel_owner_source = null;
        const receiver_ops = receiver.server.localShardOperationAdapter();
        const topology_read: @import("raft/shard_ops.zig").TopologyReadRequest = .{
            .transition_id = record.transition_id,
            .attempt_epoch = record.attempt_epoch,
            .mode = .status,
        };
        const source_status = try recovered.topologyRead(a, group, binding.table, topology_read, .none);
        defer a.free(source_status);
        const target_status = try receiver_ops.topologyRead(a, split.destination_group, binding.table, topology_read, .none);
        defer a.free(target_status);
        const Topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
        for ([_][]const u8{ source_status, target_status }) |bytes| {
            const decoded = try std.json.parseFromSlice(Topology.Status, a, bytes, .{});
            defer decoded.deinit();
            try std.testing.expect(decoded.value.fence == null);
        }
        try std.testing.expectError(error.GroupLeaderUnavailable, recovered.topologyRead(a, split.destination_group, binding.table, topology_read, .none));
        var wrong_attempt = topology_read;
        wrong_attempt.attempt_epoch += 1;
        try std.testing.expectError(error.TopologyChanged, receiver_ops.topologyRead(a, split.destination_group, binding.table, wrong_attempt, .none));
        network.isolated.store(members[1].node_id, .release);
        try std.testing.expectError(error.ReadUnavailable, receiver_ops.topologyRead(a, split.destination_group, binding.table, topology_read, .none));
        network.isolated.store(members[0].node_id, .release);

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
        const identity = @import("replication/quepaxa_table_identity.zig");
        try std.testing.expectEqual(destination_application, try identity.splitDestination(binding.metadata_group, binding.metadata_incarnation, binding.table_id, binding.table, split.reservation, destination_group));
        try std.testing.expect(destination_application != try binding.applicationId());
        var stale = split.reservation;
        stale.attempt_epoch += 1;
        try std.testing.expect(destination_application != try identity.splitDestination(binding.metadata_group, binding.metadata_incarnation, binding.table_id, binding.table, stale, destination_group));
        try std.testing.expect(request.scope.matchesDestination(binding.metadata_group, binding.table_id, destination_group, split.reservation));
        try std.testing.expect(!request.scope.matchesDestination(binding.metadata_group, binding.table_id, destination_group, stale));
        try std.testing.expect(!request.scope.matchesDestination(binding.metadata_group, binding.table_id, group, split.reservation));
        try std.testing.expect(destinations[1].host.route(destination_group) == .unavailable);
        try std.testing.expect(destinations[1].host.publicVoters(destination_group, 1) == null);
        var forged = owner;
        forged.publication.?.cut.digest[0] ^= 1;
        try std.testing.expectError(error.InvalidQuePaxaSplitCutover, destination_replica.mount.publishSplitDestination(a, forged, tables[0]));
        forged = owner;
        forged.publication.?.sequence -= 1;
        try std.testing.expectError(error.SplitBootstrapIncomplete, destination_replica.mount.publishSplitDestination(a, forged, tables[0]));
        try std.testing.expect(destinations[1].host.route(destination_group) == .unavailable);
        try destination_replica.mount.publishSplitDestination(a, owner, tables[0]);
        try std.testing.expect(destinations[1].host.route(destination_group) == .mounted);
        const destination_roster = destinations[1].host.publicVoters(destination_group, 1) orelse return error.MissingPublishedVoters;
        try std.testing.expectEqualSlices(u64, &source_voters, destination_roster.nodes());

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

        // The legacy table may now migrate. Admission must certify the
        // public split application's prefix, without rewriting its genesis.
        network.isolated.store(0, .release);
        const destination_owner = destinations[1].bound.owner;
        var read: mounted.TableHost.StatementRead = .{
            .owner = destination_owner,
            .table = binding.table,
            .descriptor = try destination_owner.loadDescriptorWithDeadline(a, destination_group, binding.table, null),
            .fence = right_fence,
            .participant = null,
            .deadline_ns = std.math.maxInt(u64),
        };
        defer read.descriptor.deinit(a);
        _ = try destinations[1].table_host.acquireWork(destination_group, .none);
        const baseline = try destinations[1].table_host.observeBaseline(read);
        try std.testing.expectEqual(destination_application, baseline.config.application);
        try std.testing.expect(baseline.index > publication.cut.index);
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
            fn run(server: *runtime.DataServer, req: app.db.types.BatchRequest, token: mounted.WorkToken, expected: @import("replication/online_merge_write.zig").Admission) !@import("replication/online_merge_write.zig").Outcome {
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
        try std.testing.expectEqual(.authority_changed, try send(&former.server, batch_request, suspended, admission));
        try std.testing.expectError(error.OnlineSourceScopeChanged, read(&former.server, suspended, admission, .{}));

        admission.placement.node = members[1].node_id;
        admission.state.revision += 1;
        try std.testing.expectEqual(.authority_changed, try send(&current.server, batch_request, replacement, admission));
        admission.state = state;
        batch_request.merge_checkpoint.?.merged_start = "wrong";
        try std.testing.expectEqual(.authority_changed, try send(&current.server, batch_request, replacement, admission));
        batch_request.merge_checkpoint.?.merged_start = "";
        try std.testing.expectEqual(.applied, try send(&current.server, batch_request, replacement, admission));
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
        try std.testing.expectEqual(.applied, try send(&current.server, batch_request, replacement, admission));
        var cancelled = (try voters[1].projection.currentMergeReceiverState(a, group)) orelse return error.MissingMergeReceipt;
        defer cancelled.deinit(a);
        try std.testing.expectEqual(.rolled_back, cancelled.phase);

        try receiver.batchIdentified(a, public_fence, binding.table, increment, .none, row_request_id);
        try writer.batchGroupRoutedWithCancellation(a, public_fence, binding.table, increment, .none);
        try voters[2].expectRowInGroup(io, group, "doc:z", "{\"count\":3}");
    }

    fn runCompletionOwnerLoss(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        const follower_group = 78;
        const txn_id: app.db.types.TxnId = @splat(64);
        const commit_version = 1001;
        const history = @import("antfly_local_sources").api_local_table_writes.table_write_source;
        const recovery_wire = @import("antfly_local_sources").storage_history_recovery_wire;
        const publication_ops = @import("api/history_publication_operations.zig");
        const decision_ops = @import("api/history_decision_operations.zig");
        const resolution_ops = @import("api/history_resolution_operations.zig");
        const completion = @import("api/completion_admission.zig");

        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        tables[0].routing_storage_binding = @import("antfly_local_sources").common_topology_records.tableStorageBinding(tables[0]);
        var ranges = [_]app.metadata.table_manager.RangeRecord{
            .{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "", .end_key = "doc:m" },
            .{ .group_id = follower_group, .range_id = follower_group, .table_id = binding.table_id, .start_key = "doc:m" },
        };
        var fixture: Catalog = .{ .snapshot = .{
            .status = .{ .metadata_group_id = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .metadata_epoch = 17, .metrics = .{} },
            .tables = &tables,
            .ranges = &ranges,
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        } };
        const catalog = fixture.source();
        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: [3]bool = @splat(false);
        defer for (&voters, opened) |*voter, live| {
            if (live) voter.deinit();
        };
        for (&voters, 0..) |*voter, index| {
            try voter.init(io, dir, root, &network, catalog, index);
            opened[index] = true;
            try voter.addGroup(io, &network, follower_group, index);
        }
        const work = try voters[0].table_host.claimWork(group, 0, .none);
        var routing = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
        defer routing.deinit(a);
        const keys = [_][]const u8{ "doc:a", "doc:z" };
        var fences: [2]app.metadata_api.CatalogRouteFence = undefined;
        for (keys, &fences) |key, *fence| {
            fence.* = routing.fenceForRoute(routing.resolveRouteForKey(key).?);
            const identity = fence.route.identity_namespace;
            var namespace: [24]u8 = undefined;
            std.mem.writeInt(u64, namespace[0..8], identity.table_id, .big);
            std.mem.writeInt(u64, namespace[8..16], identity.shard_id, .big);
            std.mem.writeInt(u64, namespace[16..24], identity.range_id, .big);
            var receipt: ?app.db.types.OrderedApplyReceipt = null;
            const grant: history.history_consumer.Grant = .{
                .namespace = namespace,
                .authority = @splat(11),
                .sequence = 1,
                .consumer = @splat(12),
                .definition = @splat(13),
                .expires_at_seconds = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_s + 3600,
                .policy_revision = 1,
            };
            try voters[0].table_host.submitHistoryControl(a, fence.*, binding.table, .{ .enroll = grant }, &receipt);
            try std.testing.expect(receipt != null);
        }

        var owner: history.history_resolution_wire.completion.RoutedOwner = undefined;
        const source_scope = @import("antfly_local_sources").storage_source_scope_control;
        var scope_command: source_scope.Command = undefined;
        var scope_receipt: ?app.db.types.OrderedApplyReceipt = null;
        var admission_digest: [32]u8 = undefined;
        var manifest_digest: [32]u8 = undefined;
        {
            var origin: Dispatcher = undefined;
            try origin.init(io, &voters[0], catalog);
            defer origin.deinit();
            origin.attachHistoryOwner(&voters[0]);
            defer {
                origin.server.kernel_owner_source = null;
                origin.server.data_raft_apply = null;
            }
            const coordinator: completion.Coordinator = .{ .owners = origin.server.historyOwnerPort(), .recovery = origin.server.completionRecovery() };
            const write = [_]app.db.types.BatchWrite{ .{ .key = keys[0], .value = "{\"side\":1}" }, .{ .key = keys[1], .value = "{\"side\":2}" } };
            const inputs = [_]completion.Input{
                .{ .table_name = binding.table, .group_id = group, .topology_epoch = fences[0].topology_epoch, .intent = .{ .writes = write[0..1], .completion_ordinary_producer = true } },
                .{ .table_name = binding.table, .group_id = follower_group, .topology_epoch = fences[1].topology_epoch, .intent = .{ .writes = write[1..2], .completion_ordinary_producer = true } },
            };
            var prepared = (try coordinator.prepare(a, txn_id, 1000, &inputs, .{})) orelse return error.MissingCompletionAdmission;
            defer prepared.deinit();
            const participants = origin.server.completionParticipantPort();
            for (prepared.routes, 0..) |route, index|
                try participants.submit(a, &prepared.plan, index, route.fence, .begin, .{});
            for (prepared.routes, 0..) |route, index|
                try participants.submit(a, &prepared.plan, index, route.fence, .prepare, .{});
            try std.testing.expectEqual(@as(usize, 0), prepared.coordinator_index);
            try participants.submit(a, &prepared.plan, 0, fences[0], .{ .resolve = .{ .status = .committed, .commit_version = commit_version } }, .{});

            owner = try prepared.plan.admission.coordinatorOwner();
            admission_digest = prepared.plan.admission.digest();
            manifest_digest = (try prepared.plan.admission.manifest(commit_version)).digest();

            scope_command = .{
                .version = 2,
                .intent = .{
                    .version = 1,
                    .owner = owner,
                    .spec = .{
                        .actor_table_id = binding.table_id,
                        .source_id = @splat(71),
                        .generation = 1,
                        .binding = @splat(72),
                        .checkpoint_owner = try source_scope.scope.Basis.fromOwner(owner),
                    },
                    .minimum_metadata_index = 17,
                    .action = .bind,
                },
                .metadata_cut = .{ .group_id = binding.metadata_group, .incarnation = binding.metadata_incarnation, .index = 17 },
            };
            var stale_scope = scope_command;
            stale_scope.intent.owner.root_generation += 1;
            stale_scope.intent.spec.checkpoint_owner = try source_scope.scope.Basis.fromOwner(stale_scope.intent.owner);
            try std.testing.expectError(error.TopologyChanged, voters[0].table_host.submitOrderedControl(a, fences[0], binding.table, .{ .source_scope = stale_scope }, &scope_receipt));
            try std.testing.expect(scope_receipt == null);
            try voters[0].table_host.submitOrderedControl(a, fences[0], binding.table, .{ .source_scope = scope_command }, &scope_receipt);
            try std.testing.expect(scope_receipt != null);
        }

        // Lose the original voter and every in-memory transaction or work
        // handle. The two survivors must recover from their existing stores.
        for (&voters, &opened) |*voter, *live| {
            voter.deinit();
            live.* = false;
        }
        for (voters[1..], opened[1..], 1..) |*voter, *live, index| {
            try voter.init(io, dir, root, &network, catalog, index);
            live.* = true;
            try voter.addGroup(io, &network, follower_group, index);
        }
        var survivor: Dispatcher = undefined;
        try survivor.init(io, &voters[1], catalog);
        defer survivor.deinit();
        survivor.attachHistoryOwner(&voters[1]);
        defer {
            survivor.server.kernel_owner_source = null;
            survivor.server.data_raft_apply = null;
        }

        const scope_outcome = try survivor.server.recoverSourceScopeControlLocal(a, fences[0], binding.table, .{
            .command = scope_command,
            .entry = .{ .term = scope_receipt.?.term, .index = scope_receipt.?.index },
            .minimum_applied_index = scope_receipt.?.index,
        });
        // First bind requires a persisted producer closure. The ordered
        // rejection must survive loss of the submitter and its reply.
        try std.testing.expectEqual(@as(@TypeOf(scope_outcome), .{ .rejected = .pending }), scope_outcome);

        const decision_request: decision_ops.Request = .{ .version = 1, .owner = owner, .transaction_id = txn_id, .minimum_applied_index = 1 };
        var observed = try survivor.server.historyDecisionPort().read(a, fences[0], binding.table, decision_request, .{});
        defer observed.deinit();
        const decision = observed.value.decision orelse return error.MissingCompletionDecision;
        try std.testing.expectEqual(.committed, decision.record.status);
        try std.testing.expectEqual(admission_digest, decision.admission.digest);
        const manifest = try decision.committedManifest();
        try std.testing.expectEqual(manifest_digest, manifest.digest());

        const follower = manifest.participants[1].routed_owner orelse return error.MissingCompletionAdmission;
        const follower_query: resolution_ops.Request = .{
            .version = 1,
            .authority = .raft,
            .namespace = follower.namespace,
            .transaction_id = txn_id,
            .owner_fence = follower.digest(),
            .manifest_digest = manifest_digest,
            .commit_version = commit_version,
            .minimum_applied_index = 1,
        };
        const unresolved = try survivor.server.historyResolutionPort().read(a, fences[1], binding.table, follower_query, .{});
        try std.testing.expect(unresolved.resolution == null);
        const publication: publication_ops.Request = .{
            .version = 1,
            .owner = owner,
            .transaction_id = txn_id,
            .manifest_digest = manifest_digest,
            .commit_version = commit_version,
            .minimum_applied_index = 1,
        };
        const unpublished = try survivor.server.historyPublicationPort().read(a, fences[0], binding.table, publication, .{});
        try std.testing.expect(unpublished.publication == null);

        const kernel = voters[1].bound.owner;
        _ = kernel.retireAll();
        survivor.server.configureKernelTransactionRecovery(kernel);
        defer {
            survivor.server.background_jobs_shutdown.store(true, .release);
            kernel.quiesce(io) catch unreachable;
        }
        // Open the surviving storage owner with the production recovery
        // callbacks. Its own maintenance scan must discover the retained row.
        try voters[1].expectRowInGroup(io, group, keys[0], "{\"side\":1}");
        const deadline = std.Io.Clock.now(.awake, io).addDuration(.fromMilliseconds(20_000));
        const coordinator_result = recovered: while (true) {
            try survivor.runDiscoveredJob(deadline);
            const result = try survivor.server.historyPublicationPort().read(a, fences[0], binding.table, publication, .{});
            if (result.publication != null) break :recovered result;
        } else unreachable;
        const replacement = try voters[1].table_host.acquireWork(group, .none);
        try std.testing.expect(replacement.generation > work.generation);

        const scheduler = survivor.server.completionRecoveryScheduler();
        const job: recovery_wire.Request = .{
            .owner = owner,
            .transaction_id = txn_id,
            .admission_digest = admission_digest,
            .coordinator_locator = (try decision.admission.admission.coordinatorMember()).locator,
            .resolution_timestamp_ns = 2000,
            .collect_ordinary = true,
        };
        const certificate = coordinator_result.publication orelse return error.MissingCompletionPublication;
        var follower_publication = publication;
        follower_publication.owner = follower;
        const follower_result = try survivor.server.historyPublicationPort().read(a, fences[1], binding.table, follower_publication, .{});
        try std.testing.expectEqual(certificate.digest, (follower_result.publication orelse return error.MissingCompletionPublication).digest);
        try voters[2].expectRowInGroup(io, group, keys[0], "{\"side\":1}");
        try voters[2].expectRowInGroup(io, follower_group, keys[1], "{\"side\":2}");

        try scheduler.enqueue(job);
        try survivor.run();
        const repeated = try survivor.server.historyPublicationPort().read(a, fences[0], binding.table, publication, .{});
        try std.testing.expectEqualDeep(coordinator_result.publication, repeated.publication);

        // The live quorum can close legacy producers and bind the original
        // source scope using the decoder floor installed before the outage.
        const closed = try survivor.server.submitSourceProducerClosureLocal(a, fences[0], binding.table, owner);
        const closure = closed.outcome orelse return error.MissingSourceProducerClosure;
        try std.testing.expect(closure.closure != null);
        scope_receipt = null;
        try voters[1].table_host.submitOrderedControl(a, fences[0], binding.table, .{ .source_scope = scope_command }, &scope_receipt);
        const binding_receipt = scope_receipt orelse return error.MissingSourceScopeReceipt;
        const bound = try survivor.server.recoverSourceScopeControlLocal(a, fences[0], binding.table, .{
            .command = scope_command,
            .entry = .{ .term = binding_receipt.term, .index = binding_receipt.index },
            .minimum_applied_index = binding_receipt.index,
        });
        try std.testing.expect(bound == .applied);
        try std.testing.expectEqualDeep(scope_command.intent.spec, (bound.applied.record orelse return error.MissingSourceScopeRecord).spec);
    }

    fn runRewriteDonor(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        const wire = @import("replication/online_merge_write.zig");
        const merge_io = @import("api/online_merge_io.zig").contract;
        const Scope = @import("antfly_local_sources").storage_db_online_source_contract.Scope;
        const staging = @import("metadata/restore_staging.zig");
        const operation = app.public_api.operation;
        const Fixtures = struct {
            const target_group = group + 1;
            const target_table = binding.table_id + 1;
            const transition = 99;
            const worker: operation.GroupWorkToken = .{
                .group = binding.metadata_group,
                .node = 11,
                .generation = 2,
                .incarnation = binding.metadata_incarnation,
                .engine = .quepaxa,
            };
            const Authority = struct {
                scope: Scope,
                state: staging.State = .preparing_sources,
                calls: usize = 0,

                fn status(_: *anyopaque) !app.metadata_api.MetadataStatus {
                    return .{ .metadata_group_id = worker.group, .metadata_incarnation = worker.incarnation, .metadata_epoch = 17, .metrics = .{} };
                }

                fn get(ptr: *anyopaque, _: std.mem.Allocator, input: staging.AuthorityRequest, context: operation.RequestContext) !staging.AuthorityResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try context.ensureActive();
                    self.calls += 1;
                    const proof = input.rewrite_donor orelse return error.TestUnexpectedResult;
                    try std.testing.expectEqual(self.scope, proof.scope orelse return error.TestUnexpectedResult);
                    try std.testing.expectEqual(1, proof.placement_version);
                    try std.testing.expectEqual(try staging.idForAttempt(transition, 1), input.plan_id);
                    try std.testing.expectEqual(group, input.owner_group);
                    if (!std.meta.eql(proof.worker, worker) or !proof.action.allows(self.state))
                        return error.RestoreStagingScopeChanged;
                    return .{
                        .node_id = input.node_id,
                        .plan_id = input.plan_id,
                        .metadata_group_id = worker.group,
                        .metadata_incarnation = worker.incarnation,
                        .metadata_epoch = 17,
                        .progress = .{ .state = self.state },
                    };
                }
            };

            fn apply(server: *runtime.DataServer, req: app.db.types.BatchRequest, assignment: @FieldType(wire.Request, "owner"), rewrite: wire.Rewrite) !wire.Outcome {
                const body = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(a, req);
                defer a.free(body);
                const port = server.onlineMergeWritePort();
                const outgoing: wire.Request = .{ .owner = assignment, .rewrite = rewrite, .batch_json = body };
                const encoded = try std.json.Stringify.valueAlloc(a, outgoing, .{});
                defer a.free(encoded);
                const incoming = try std.json.parseFromSlice(wire.Request, a, encoded, .{});
                defer incoming.deinit();
                return port.apply(port.ptr, a, group, binding.table, incoming.value, .{});
            }
        };
        var tables = [_]app.metadata.table_manager.TableRecord{.{
            .table_id = binding.table_id,
            .name = binding.table,
            .placement_role = "data",
            .schema_json = "{\"version\":1,\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\"}}}}",
        }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{.{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "" }};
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
        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.initScoped(io, dir, root, &network, catalog, index, null, catalog_fixture.splitAuthority());
            opened += 1;
        }
        var first: Dispatcher = undefined;
        try first.init(io, &voters[0], catalog);
        defer first.deinit();
        first.server.kernel_owner_source = voters[0].bound.owner;
        defer first.server.kernel_owner_source = null;
        const claim = try voters[0].table_host.claimWork(group, 0, .none);
        const placement: @import("replication/shard_work_routing.zig").Request = .{
            .metadata_group = binding.metadata_group,
            .metadata_incarnation = binding.metadata_incarnation,
            .table_id = binding.table_id,
            .node = members[0].node_id,
            .placement_version = 1,
        };
        const assignment: @FieldType(wire.Request, "owner") = .{ .placement = placement, .token = claim.encode() };
        var routes = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
        defer routes.deinit(a);
        const fence = routes.fenceForRoute(routes.resolveRouteForKey("doc:a").?);
        try voters[0].table_host.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, .{
            .writes = &.{.{ .key = "doc:a", .value = "{}" }},
        }, .none);
        var scope: Scope = .{
            .fence = .{
                .role = .rewrite_source,
                .transition_id = Fixtures.transition,
                .owner_group_id = group,
                .peer_group_id = Fixtures.target_group,
                .namespace = .{ .table_id = binding.table_id, .shard_id = group, .range_id = group },
                .attempt = 0,
                .admission_epoch = 0,
                .catalog_digest = @splat(0),
            },
            .receiver_namespace = .{ .table_id = Fixtures.target_table, .shard_id = Fixtures.target_group, .range_id = Fixtures.target_group },
            .consumer_epoch = 0,
            .copy_attempt = .{ .donor_term = 0, .sequence = 0 },
        };
        const reader = first.server.onlineMergeReadPort();
        const facts_json = try reader.execute(a, group, binding.table, .{ .scope = scope, .operation = .{ .admission = .donor } }, assignment, .{});
        defer a.free(facts_json);
        const facts = try std.json.parseFromSlice(merge_io.AdmissionFacts, a, facts_json, .{});
        defer facts.deinit();
        try std.testing.expect(facts.value.eligible);
        scope.fence.attempt = 1;
        scope.fence.admission_epoch = facts.value.next_topology_epoch;
        scope.fence.catalog_digest = facts.value.catalog_digest;
        scope.consumer_epoch = facts.value.next_consumer_epoch;
        scope.copy_attempt = .{ .donor_term = facts.value.donor_term, .sequence = facts.value.next_copy_sequence };

        var authority: Fixtures.Authority = .{ .scope = scope };
        const source: @import("api/http_server.zig").StatusSource = .{
            .ptr = &authority,
            .vtable = &.{ .status = Fixtures.Authority.status, .get_restore_staging_authority = Fixtures.Authority.get },
        };
        first.server.status_source = source;
        const current: wire.Rewrite = .{ .scope = scope, .worker = Fixtures.worker };
        var stale = current;
        stale.worker.generation -= 1;
        const admit: app.db.types.BatchRequest = .{ .online_source = .{ .admit = .{ .scope = scope } } };
        try std.testing.expectEqual(wire.Outcome.authority_changed, try Fixtures.apply(&first.server, admit, assignment, stale));
        var mixed = admit;
        mixed.deletes = &.{"doc:a"};
        try std.testing.expectError(error.InvalidOnlineMergeCommand, current.authority(a, mixed, placement, group));
        const missing_json = try reader.execute(a, group, binding.table, .{ .scope = scope, .operation = .{ .status = .donor } }, assignment, .{});
        defer a.free(missing_json);
        const missing = try std.json.parseFromSlice(merge_io.SourceStatus, a, missing_json, .{});
        defer missing.deinit();
        try std.testing.expect(missing.value.progress == null);
        try std.testing.expectEqual(wire.Outcome.applied, try Fixtures.apply(&first.server, admit, assignment, current));
        const certificate = try voters[0].bound.owner.prepareOnlineSourcePublication(a, group, binding.table, scope, .{});
        const publish: app.db.types.BatchRequest = .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } };
        try std.testing.expectEqual(wire.Outcome.applied, try Fixtures.apply(&first.server, publish, assignment, current));

        var next: Dispatcher = undefined;
        try next.init(io, &voters[1], catalog);
        defer next.deinit();
        next.server.kernel_owner_source = voters[1].bound.owner;
        defer next.server.kernel_owner_source = null;
        next.server.status_source = source;
        const new_work = try voters[1].table_host.claimWork(group, claim.generation, .none);
        var new_assignment = assignment;
        new_assignment.placement.node = members[1].node_id;
        new_assignment.token = new_work.encode();
        const begin: app.db.types.BatchRequest = .{ .relational_topology = .{ .fence = scope.fence, .action = .begin } };
        const calls = authority.calls;
        try std.testing.expectEqual(wire.Outcome.authority_changed, try Fixtures.apply(&first.server, begin, assignment, current));
        try std.testing.expectEqual(calls, authority.calls);
        try std.testing.expectEqual(wire.Outcome.authority_changed, try Fixtures.apply(&next.server, begin, new_assignment, current));
        authority.state = .importing;
        try std.testing.expectEqual(wire.Outcome.applied, try Fixtures.apply(&next.server, begin, new_assignment, current));
        try std.testing.expectEqual(wire.Outcome.applied, try Fixtures.apply(&next.server, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = certificate.cut.retained_start } } }, new_assignment, current));
        const frozen_json = try next.server.onlineMergeReadPort().execute(a, group, binding.table, .{ .scope = scope, .operation = .{ .status = .donor } }, new_assignment, .{});
        defer a.free(frozen_json);
        const frozen = try std.json.parseFromSlice(merge_io.SourceStatus, a, frozen_json, .{});
        defer frozen.deinit();
        try std.testing.expectEqual(.fenced, frozen.value.progress.?.phase);
        try voters[1].expectRowInGroup(io, group, "doc:a", "{}");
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
            fn submit(server: *runtime.DataServer, req: app.db.types.BatchRequest, token: mounted.WorkToken, admission: merge_write.Admission) !merge_write.Outcome {
                const body = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(a, req);
                defer a.free(body);
                const writer = server.onlineMergeWritePort();
                return writer.apply(writer.ptr, a, group, binding.table, .{
                    .owner = .{ .placement = admission.placement, .token = token.encode() },
                    .expected = admission.state,
                    .cancel = admission.cancel,
                    .batch_json = body,
                }, .{});
            }

            fn apply(server: *runtime.DataServer, req: app.db.types.BatchRequest, token: mounted.WorkToken, admission: merge_write.Admission) !void {
                try std.testing.expectEqual(.applied, try submit(server, req, token, admission));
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
        try std.testing.expectEqual(.authority_changed, try Batch.submit(&former.server, release, suspended, .{ .placement = previous_placement, .state = state, .cancel = false }));
        const admission: merge_write.Admission = .{ .placement = retained_placement, .state = state, .cancel = false };
        try std.testing.expectEqual(.invalid, try Batch.submit(&current.server, .{ .writes = &.{.{ .key = "doc:a", .value = "{}" }} }, replacement, admission));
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
        try std.testing.expectEqual(.authority_changed, try Batch.submit(&current.server, release, replacement, admission));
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
        // A hidden destination cannot serve even with an uncontended driver.
        try std.testing.expectError(error.ReadUnavailable, read.vtable.try_capture_frozen.?(read.ptr, group));
        try std.testing.expectError(error.ReadUnavailable, read.captureFrozen(group));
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

        fn maySchedule(_: *anyopaque, _: []const u8) bool {
            // Keep the legacy path observable so the test catches misrouting.
            return true;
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
            recovery.scope_port = .{ .ptr = self, .open = unavailable, .may_schedule = maySchedule };
            _ = voter.bound.owner.withTransactionRecoverySource(recovery);
            _ = voter.bound.owner.withTimelineRecovery(.{ .ptr = self, .submit = submit });
        }
    };

    fn identifiedAction(read: *mounted.TableHost.StatementRead, rows: app.db.types.BatchRequest, submission: *app.db.types.mutation_admission.Submission) !mounted.TableHost.StatementAction {
        const key = try @import("data/statement_entry.zig").Identified.bind(a, read.fence.route.group_id, read.table, rows, submission);
        read.evidence = .{ .client = key.receipt.key };
        return .{ .mutation = .{
            .rows = rows,
            .clock = .{ .lineage = read.fence.statement_timeline.?.lineage, .physical = 1234 },
            .client = .{ .command = key },
        } };
    }

    const before_mount_id = 4549;

    fn checkMountedCompletion(io: std.Io, voter: *Voter, incoming: [2]mounted.TableHost.StatementRead, table: *app.metadata.table_manager.TableRecord) !void {
        const host = voter.table_host;
        // Fail scope before consulting a missing producer. A failed
        // wrong-shard preflight owns neither a slot nor a request receipt.
        {
            var wrong = incoming[0];
            var submission = app.db.types.mutation_admission.Submission{ .id = 4550, .intent = .rows };
            const rows: app.db.types.BatchRequest = .{
                .source_producer = .ordinary,
                .sync_level = .write,
                .writes = &.{.{ .key = "z", .value = "{\"body\":\"x\",\"_artifacts\":{\"missing_v1\":{\"value\":[1,2,3]}}}" }},
            };
            try std.testing.expect((try runtime.DataServer.sharedBatchRequirements(a, rows)).seed_preparation == .explicit);
            const misplaced = try identifiedAction(&wrong, rows, &submission);
            const before = try host.observeStatement(wrong);
            try std.testing.expectError(error.TopologyChanged, host.submitStatement(wrong, before, misplaced));
            try std.testing.expect(submission.result == null);
            const after = try host.observeStatement(wrong);
            try std.testing.expectEqualDeep(before.proof, after.proof);
            try std.testing.expect(after.observed.progress.client_history == .absent);
            try voter.expectRowInGroup(io, incoming[1].fence.route.group_id, "z", "{\"count\":1}");
        }
        var reads = incoming;
        var row: [1]app.db.types.BatchWrite = undefined;
        var first_order = app.db.types.mutation_admission.Submission{ .id = 4551, .intent = .rows };
        const action = try identifiedAction(&reads[0], batch("{\"count\":2}", &row), &first_order);
        var second_order = app.db.types.mutation_admission.Submission{ .id = 4552, .intent = .rows };
        const second_action = try identifiedAction(&reads[1], .{
            .writes = &.{.{ .key = "z", .value = "{\"count\":3}" }},
            .sync_level = .write,
            .source_producer = .ordinary,
        }, &second_order);
        const left = try host.observeStatement(reads[0]);
        const right = try host.observeStatement(reads[1]);

        // Both groups have three voters and share a table and kernel owner.
        // Intercept only this voter's first group after native storage apply.
        const peer = &voter.replica.peer;
        const checkpoint = &voter.replica.checkpoint;
        peer.mutex.lockUncancelable(io);
        var gate = MountedApplyGate{
            .io = io,
            .delegate = checkpoint.results.?.observer,
            .cursor = checkpoint,
            .pause = .before_checkpoint,
        };
        gate.armed.store(true, .release);
        checkpoint.results.?.observer = gate.observer();
        peer.mutex.unlock(io);
        defer {
            peer.mutex.lockUncancelable(io);
            checkpoint.results.?.observer = gate.delegate;
            peer.mutex.unlock(io);
        }

        var writing = try io.concurrent(mounted.TableHost.submitStatement, .{ host, reads[0], left, action });
        var joined = false;
        defer if (!joined) {
            gate.release.set(io);
            _ = writing.await(io) catch 0;
        };
        try gate.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } });
        try std.testing.expectEqual(left.proof.applied_index, gate.completed);
        try std.testing.expectEqual(left.proof.applied_index + 1, gate.index);

        // A different group must finish quorum, storage, publication and a
        // read-index lookup before the first group can publish its receipt.
        const sibling = try host.submitStatement(reads[1], right, second_action);
        try second_order.requireRows();
        try std.testing.expectEqual(right.proof.applied_index + 1, sibling);
        const observed = try host.observeStatement(reads[1]);
        try std.testing.expectEqual(sibling, observed.proof.applied_index);
        try std.testing.expectEqual(sibling, observed.observed.progress.progress.position.index);
        try voter.expectRowInGroup(io, reads[1].fence.route.group_id, "z", "{\"count\":3}");

        gate.release.set(io);
        joined = true;
        const written = try writing.await(io);
        try std.testing.expectEqual(gate.index, written);
        try first_order.requireRows();
        var retry_order = app.db.types.mutation_admission.Submission{ .id = first_order.id, .intent = .rows };
        const retry = try identifiedAction(&reads[0], action.mutation.rows, &retry_order);
        try std.testing.expectError(error.PrefixChanged, host.submitStatement(reads[0], left, retry));
        const advanced = try host.observeStatement(reads[0]);
        try std.testing.expectEqual(written, advanced.proof.applied_index);
        try std.testing.expectEqual(written, advanced.observed.progress.progress.position.index);
        try voter.expectRow(io, "{\"count\":2}");
        // The identified retry cannot allocate another slot after release.
        try std.testing.expectEqual(written, try host.submitStatement(reads[0], advanced, retry));
        try retry_order.requireRows();
        try std.testing.expectEqual(written, try voter.replica.appliedIndex());

        // The first command predates the primary receipt namespace. A log
        // hit must return its applied result without restoring an old row,
        // changing the chosen slot or rechecking today's constraints.
        var earlier = incoming[0];
        var historical = app.db.types.mutation_admission.Submission{ .id = before_mount_id, .intent = .rows };
        var first_row: [1]app.db.types.BatchWrite = undefined;
        const original = try identifiedAction(&earlier, batch("{\"count\":1}", &first_row), &historical);
        const probe = try host.observeStatement(earlier);
        try std.testing.expect(probe.observed.progress.client_history == .absent);
        const replayed = try host.submitStatement(earlier, probe, original);
        try historical.requireRows();
        try std.testing.expect(replayed > 0 and replayed < left.proof.applied_index);
        var conflict = app.db.types.mutation_admission.Submission{ .id = before_mount_id, .intent = .rows };
        const changed = try identifiedAction(&earlier, action.mutation.rows, &conflict);
        try std.testing.expectError(error.RequestConflict, host.submitStatement(earlier, probe, changed));
        try std.testing.expect(conflict.result == null);
        try std.testing.expectEqual(written, try voter.replica.appliedIndex());
        try voter.expectRow(io, "{\"count\":2}");

        // The direct path must honor both receipt namespaces without a
        // separately sampled cut. Neither replay may advance the shard.
        const previous_batching = peer.config.batch_read_probes;
        peer.config.batch_read_probes = true;
        defer peer.config.batch_read_probes = previous_batching;
        for ([_]bool{ false, true }) |archived| {
            var route = incoming[0];
            var order = app.db.types.mutation_admission.Submission{ .id = if (archived) before_mount_id else first_order.id, .intent = .rows };
            const operation = try identifiedAction(&route, if (archived) original.mutation.rows else action.mutation.rows, &order);
            const rounds = peer.read_probes.rounds;
            const applied_root = try host.submitMutation(route, null, operation.mutation);
            try std.testing.expectEqual(rounds + 1, peer.read_probes.rounds);
            try std.testing.expectEqual(advanced.observed.progress.binding.root, applied_root);
            try order.requireRows();
            try std.testing.expectEqual(written, try voter.replica.appliedIndex());
        }
        try std.testing.expectError(error.RequestConflict, host.submitMutation(earlier, null, changed.mutation));
        try std.testing.expect(conflict.result == null);
        var inappropriate = earlier;
        inappropriate.participant = @splat(1);
        try std.testing.expectError(error.InvalidTimelineVote, host.submitMutation(inappropriate, null, original.mutation));
        try std.testing.expectEqual(written, try voter.replica.appliedIndex());
        try voter.expectRow(io, "{\"count\":2}");

        // The losing attempt prepared against an absent receipt. Another
        // copy wins that exact slot, then DAG activation changes admission
        // before the loser reaches its conditional proposal.
        const Race = struct {
            mounted_host: *mounted.TableHost,
            route: mounted.TableHost.StatementRead,
            cut: mounted.TableHost.StatementCut,
            rows: app.db.types.BatchRequest,
            record: *app.metadata.table_manager.TableRecord,
            index: u64 = 0,

            fn win(ptr: *anyopaque) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                var winner = app.db.types.mutation_admission.Submission{ .id = 4553, .intent = .rows };
                const proposal = try identifiedAction(&self.route, self.rows, &winner);
                self.index = try self.mounted_host.submitStatement(self.route, self.cut, proposal);
                try winner.requireRows();
                self.record.routing_has_dag = true;
            }
        };
        var racing = incoming[0];
        var contender = app.db.types.mutation_admission.Submission{ .id = 4553, .intent = .rows };
        var row_after: [1]app.db.types.BatchWrite = undefined;
        const prepared = try identifiedAction(&racing, batch("{\"count\":4}", &row_after), &contender);
        const initial = try host.observeStatement(racing);
        var race = Race{ .mounted_host = host, .route = racing, .cut = initial, .rows = prepared.mutation.rows, .record = table };
        voter.apply.test_faults.before_client_order = .{ .ptr = &race, .run = Race.win };
        defer voter.apply.test_faults.before_client_order = null;
        defer table.routing_has_dag = false;
        try std.testing.expectError(error.PrefixChanged, host.submitStatement(racing, initial, prepared));
        try std.testing.expect(contender.result == null);
        try std.testing.expectEqual(written + 1, race.index);
        const latest = try host.observeStatement(racing);
        try std.testing.expectEqual(race.index, try host.submitStatement(racing, latest, prepared));
        try contender.requireRows();

        // A changed payload stays a conflict. A genuine miss must still
        // obey the new policy. Neither case may consume another slot.
        var collision = app.db.types.mutation_admission.Submission{ .id = contender.id, .intent = .rows };
        const other_body = try identifiedAction(&racing, action.mutation.rows, &collision);
        try std.testing.expectError(error.RequestConflict, host.submitStatement(racing, latest, other_body));
        var fresh = app.db.types.mutation_admission.Submission{ .id = 4554, .intent = .rows };
        const unclaimed = try identifiedAction(&racing, prepared.mutation.rows, &fresh);
        const miss = try host.observeStatement(racing);
        try std.testing.expectError(error.TopologyChanged, host.submitStatement(racing, miss, unclaimed));
        try std.testing.expect(fresh.result == null);
        try std.testing.expectEqual(race.index, try voter.replica.appliedIndex());
        try voter.expectRow(io, "{\"count\":4}");
    }

    fn recoverGroups(io: std.Io, dir: std.Io.Dir, root: []const u8, mode: MountedRecovery) !void {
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
            try voter.addGroup(io, &network, groups[1], index);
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
            const seed = app.db.types.BatchRequest{ .writes = &row, .sync_level = .write, .source_producer = .ordinary };
            if (mode == .isolation and i == 0) {
                // A peer commits the same request while the first voter's
                // log is isolated. Its local miss and new DAG policy must
                // not displace the original receipt at the quorum.
                const BeforeMount = struct {
                    hosts: *[3]Voter,
                    winning_index: u64 = 0,
                    network: *Network,
                    table: *app.metadata.table_manager.TableRecord,
                    route: @TypeOf(fence),
                    rows: app.db.types.BatchRequest,

                    fn win(ptr: *anyopaque) anyerror!void {
                        const self: *@This() = @ptrCast(@alignCast(ptr));
                        const prior = self.network.isolated.swap(members[0].node_id, .acq_rel);
                        defer self.network.isolated.store(prior, .release);
                        try self.hosts[1].table_host.batchIdentified(a, self.route, binding.table, self.rows, .none, before_mount_id);
                        self.winning_index = try self.hosts[1].replica.appliedIndex();
                        try std.testing.expect((try self.hosts[0].replica.appliedIndex()) < self.winning_index);
                        self.table.routing_has_dag = true;
                    }
                };
                var race = BeforeMount{ .hosts = &voters, .network = &network, .table = &tables[0], .route = fence, .rows = seed };
                voters[0].apply.test_faults.before_client_order = .{ .ptr = &race, .run = BeforeMount.win };
                defer voters[0].apply.test_faults.before_client_order = null;
                defer tables[0].routing_has_dag = false;
                try host.batchIdentified(a, fence, binding.table, seed, .none, before_mount_id);
                try std.testing.expect(tables[0].routing_has_dag);
                try std.testing.expectEqual(race.winning_index, try voters[0].replica.appliedIndex());
                try std.testing.expectEqual(race.winning_index, try voters[1].replica.appliedIndex());
            } else {
                try host.batchOwned(a, fence, binding.table, seed, .none, claim);
            }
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
        // The fixture seeds hidden rows before exposing the CREATE reservation.
        tables[0].requires_statement_timeline = true;
        var prepared = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
        defer prepared.deinit(a);
        for (&reads, 0..) |*read, i| {
            read.fence = try prepared.preparedFence(binding.table, prepared.resolveRouteForKey(keys[i]).?, try plan.timeline(), .{});
            _ = try host.installBaseline(read.*, cuts[i], plan, digest);
        }
        tables[0].statement_timeline = try plan.timeline();
        fixture.revision += 1;
        if (mode == .isolation) {
            stage = "isolated checkpoint publication";
            return checkMountedCompletion(io, &voters[0], reads, &tables[0]);
        }
        const expire = mode == .expired;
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
            const writer = first.server.replicatedBatcher();
            const forwarded = first.server.routedBatchWriter();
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
        try std.testing.expectError(error.SqlRelationOwnerChanged, replacement.submitStatement(reads[0], stale, .{ .close = .{ .physical_ns = 1 } }));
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
        const cleanup_writer = cold.server.routedBatchWriter();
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

    fn runIndexOwnerControl(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
        var phase: []const u8 = "prepare the routed table";
        errdefer std.debug.print("index owner control failed while {s}\n", .{phase});
        const local = @import("antfly_local_sources");
        const control = local.storage_db_relational_index_raft_contract;
        const schema_json =
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
        ;
        var tables = [_]app.metadata.table_manager.TableRecord{.{
            .table_id = binding.table_id,
            .name = binding.table,
            .placement_role = "data",
            .schema_json = schema_json,
        }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{.{
            .group_id = group,
            .range_id = group,
            .table_id = binding.table_id,
            .start_key = "",
            .end_key = null,
        }};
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
        const namespace = fence.route.identity_namespace;
        var schema = try local.schema_mod.parseValidatedTableSchema(a, schema_json);
        defer schema.deinit(a);
        var prior = try local.schema_relational_declarations.compileCatalog(a, schema, binding.table_id, null);
        defer prior.deinit();
        const intent: control.Admission = .{
            .id = @splat(1),
            .plan_digest = @splat(2),
            .owner_digest = @splat(3),
            .ordinal = 0,
            .fence = .{
                .transition_id = 9,
                .attempt = 1,
                .owner_group_id = group,
                .peer_group_id = group,
                .role = .index_build,
                .namespace = .{ .table_id = namespace.table_id, .shard_id = namespace.shard_id, .range_id = namespace.range_id },
                .catalog_digest = local.storage_db_relational_index_inputs.digest(prior.value),
            },
            .candidate_digest = @splat(4),
            .reservation_digest = @splat(5),
        };
        const req: app.db.types.BatchRequest = .{ .sync_level = .write, .relational_index_owner_control = .{ .cancel_intent = intent } };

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
        phase = "claiming work and preparing the initial owner";
        const old = try original.claimWork(group, 0, .none);
        var write: [1]app.db.types.BatchWrite = undefined;
        try original.batchOwned(a, fence, binding.table, batch("{\"id\":1}", &write), .none, old);
        phase = "transferring work and checking invalid submissions";
        const current = try successor.claimWork(group, old.generation, .none);
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, req, .none, old));
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, req, .none));
        var wrong_owner = req;
        wrong_owner.relational_index_owner_control.?.cancel_intent.fence.namespace.range_id += 1;
        try std.testing.expectError(error.IdentityNamespaceMismatch, successor.batchOwned(a, fence, binding.table, wrong_owner, .none, current));
        var mixed = req;
        mixed.writes = &write;
        try std.testing.expectError(error.InvalidBatchRequest, successor.batchOwned(a, fence, binding.table, mixed, .none, current));

        phase = "applying cancellation through the current owner";
        var receipt: app.db.types.OrderedApplyReceipt = .{ .term = 0, .index = 0 };
        try successor.batchOwnedObserved(a, fence, binding.table, req, .none, current, &receipt);
        try std.testing.expect(receipt.index > current.generation);
        try std.testing.expectError(error.ShardWorkChanged, original.captureWorkPrefix(binding.table_id, old, .{}));
        try std.testing.expectError(error.ShardWorkChanged, successor.captureWorkPrefix(binding.table_id + 1, current, .{}));
        const prefix = try successor.captureWorkPrefix(binding.table_id, current, .{});
        try std.testing.expectEqual(@as(u64, 2), prefix.replica_id);
        try std.testing.expectEqual(receipt.index, prefix.completed.applied_index);
        try std.testing.expectEqual(try voters[1].replica.log.prefixHash(receipt.index), prefix.completed.quepaxa.?.prefix);

        phase = "committing a rejection and retrying the accepted intent";
        var conflicting = req;
        conflicting.relational_index_owner_control.?.cancel_intent.id[0] ^= 1;
        try std.testing.expectError(error.PrivateIndexOwnerJobChanged, successor.batchOwned(a, fence, binding.table, conflicting, .none, current));
        const mount_generation = prefix.completed.quepaxa.?.mount_generation;
        const request: control.CancellationRequest = .{ .cancel = intent };
        const root_generation = rooted: {
            var session = try voters[1].bound.owner.acquireRaftIndexOwnerSession(group, binding.table, request.identity(), .{});
            defer session.deinit();
            break :rooted session.rootGeneration();
        };
        try std.testing.expectError(error.PrivateIndexRootRecoveryRequired, successor.batchIndexOwner(a, fence, binding.table, req, .none, current, mount_generation + 1, root_generation));
        try std.testing.expectError(error.PrivateIndexRootRecoveryRequired, successor.batchIndexOwner(a, fence, binding.table, req, .none, current, mount_generation, root_generation + 1));
        try successor.batchIndexOwner(a, fence, binding.table, req, .none, current, mount_generation, root_generation);
        phase = "reading the stored cancellation intent";
        var session = try voters[1].bound.owner.acquireRaftIndexOwnerSession(group, binding.table, request.identity(), .{});
        defer session.deinit();
        var observed = try session.cancelStep(a, request, false);
        defer observed.deinit();
        const persisted = observed.value.progress.cancel.intent orelse return error.MissingPrivateIndexCancellation;
        try std.testing.expect(persisted.intent.eql(intent));
        try std.testing.expectEqual(receipt.index, persisted.position.raft.index);
        try std.testing.expectEqual(receipt.term, persisted.position.raft.term);
    }

    fn runContextActivation(io: std.Io, dir: std.Io.Dir, root: []const u8) !void {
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
        const before = try original.claimWork(group, 0, .none);
        network.isolated.store(members[2].node_id, .release);
        try std.testing.expectError(error.ReadCapabilityUnavailable, original.acquireContextWork(group, .none));
        try std.testing.expect(!original.contextOwner(group));
        network.isolated.store(0, .release);
        const activated = try original.acquireContextWork(group, .none);
        try std.testing.expect(activated.generation > before.generation);
        try std.testing.expect(activated.equals(try original.acquireContextWork(group, .none)));
        var write: [1]app.db.types.BatchWrite = undefined;
        const req = batch("{\"id\":1}", &write);
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, req, .none, before));

        // Reopen both survivors with no mount-local observations. The
        // unavailable voter participated in the committed activation.
        network.isolated.store(members[2].node_id, .release);
        while (opened != 0) {
            opened -= 1;
            voters[opened].deinit();
        }
        for (0..2) |index| {
            try voters[index].init(io, dir, root, &network, catalog, index);
            opened += 1;
        }
        const recovered = voters[0].table_host;
        const replacement = voters[1].table_host;
        try std.testing.expect(activated.equals(try recovered.acquireContextWork(group, .none)));
        const moved = try replacement.claimWork(group, activated.generation, .none);
        try std.testing.expect(moved.equals(try replacement.acquireContextWork(group, .none)));
        try std.testing.expectError(error.ShardWorkChanged, recovered.batchOwned(a, fence, binding.table, req, .none, activated));
        const returned = try recovered.claimWork(group, moved.generation, .none);
        try std.testing.expect(returned.equals(try recovered.acquireContextWork(group, .none)));
        try std.testing.expectError(error.ShardWorkChanged, recovered.batchOwned(a, fence, binding.table, req, .none, activated));
        try recovered.batchOwned(a, fence, binding.table, req, .none, returned);
    }

    fn run(io: std.Io, dir: std.Io.Dir, root: []const u8, drain_only: bool) !void {
        var tables = [_]app.metadata.table_manager.TableRecord{.{ .table_id = binding.table_id, .name = binding.table, .placement_role = "data" }};
        var ranges = [_]app.metadata.table_manager.RangeRecord{.{ .group_id = group, .range_id = group, .table_id = binding.table_id, .start_key = "", .end_key = null }};
        // Both ordered installation and identified public writes require
        // a versioned point projection, including after a cold reopen.
        var catalog_fixture = Catalog{ .revision = 17, .snapshot = .{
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
        try std.testing.expectEqual(@as(u64, 17), fence.catalog_revision);

        var network = Network{ .router = .{ .alloc = a, .io = io } };
        defer network.router.deinit();
        var voters: [3]Voter = undefined;
        var opened: usize = 0;
        defer for (voters[0..opened]) |*voter| voter.deinit();
        for (&voters, 0..) |*voter, index| {
            try voter.initScoped(io, dir, root, &network, catalog, index, null, catalog_fixture.splitAuthority());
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
            const signer = try @import("metadata/storage/statement_activation.zig").StatementSigner.fixture(.{ .root_incarnation = members[0].root_incarnation, .seed = @splat(16), .public_key = keys.public_key.toBytes() });
            const proof = try original.inspectInitialOwner(cold, @splat(42), &signer);
            const current = try original.observeBaseline(cold);
            try proof.verifyPrefix(@splat(42), binding.table_id, group, signer.pin(), current.config);
            try std.testing.expectEqual(current.index, proof.quepaxa.?.index);
            try std.testing.expectEqual(current.hash, proof.quepaxa.?.hash);
        }
        const original_port = original_dispatch.server.artifactPublicationPort();
        // Activate the decoder before taking the token that the producer
        // must keep through publication. Activation itself is an assignment.
        const suspended = if (drain_only) try original.acquireWork(group, .none) else try original.acquireContextWork(group, .none);
        var draining = std.atomic.Value(bool).init(true);
        try std.testing.expectError(error.Canceled, original_port.acquireWork(group, .fromAtomic(&draining)));
        draining.store(false, .release);
        const producer_before = (try original_port.acquireWork(group, .fromAtomic(&draining))).?;
        try std.testing.expectEqual(suspended.encode(), producer_before);
        // An unowned control job obtains authority when it runs. Queue
        // this result with the producer's current token before the handoff.
        var queued: @import("storage/artifact_publication_dispatch.zig").Receipt = .{};
        defer queued.release();
        try original_port.enqueue_owned_fn.?(original_port.ptr, group, namespace, proposal, producer_before, &queued);
        var write: [1]app.db.types.BatchWrite = undefined;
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
            const initial_signer = try @import("metadata/storage/statement_activation.zig").StatementSigner.fixture(.{ .root_incarnation = cut.placement.root, .seed = @splat(16), .public_key = initial_keys.public_key.toBytes() });
            try std.testing.expectEqual(.uninstalled, try original.baselinePhase(group));
            const probe = try original.inspectInitialOwner(request, plan.logicalDigest(), &initial_signer);
            try probe.verifyPrefix(plan.logicalDigest(), plan.table, group, initial_signer.pin(), cut.config);
            try std.testing.expect(!probe.drained);
            try std.testing.expectError(error.InvalidTableTransitionFence, original.prepareDrain(request, plan, @splat(42), &initial_signer));
            // Simulate an accepted preparation whose selected voter lost
            // work ownership before drain. No slot may be consumed until
            // metadata accepts a replacement and sends a fresh request.
            var prior = route;
            prior.placement = .{ .node = members[1].node_id, .store = members[1].store_id, .root = members[1].root_incarnation, .replica = 2, .version = 1 };
            prior.primary_root +%= 1;
            var abandoned = plan;
            abandoned.ranges = &.{prior};
            const abandoned_digest = try abandoned.digest(a);
            const alternate = try original.prepareDrain(request, abandoned, abandoned_digest, &initial_signer);
            try std.testing.expect(alternate.replacement and !alternate.drained);
            try std.testing.expectEqual(.uninstalled, try original.baselinePhase(group));
            try std.testing.expectEqual(cut.index, try voters[0].replica.appliedIndex());
            const rebound_plan = try alternate.successor(a, abandoned, group, initial_signer.pin());
            defer a.free(rebound_plan.ranges);
            try std.testing.expectEqualDeep(route, rebound_plan.ranges[0]);
            try std.testing.expectError(error.InvalidTimelineOwner, alternate.successor(a, plan, group, initial_signer.pin()));
            const drained = try original.prepareDrain(request, plan, digest, &initial_signer);
            try drained.verifyPrefix(digest, plan.table, group, initial_signer.pin(), cut.config);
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
            const signer = try @import("metadata/storage/statement_activation.zig").StatementSigner.fixture(.{ .root_incarnation = recovered.placement.root, .seed = @splat(17), .public_key = keys.public_key.toBytes() });
            try std.testing.expectError(error.InvalidTableTransitionFence, successor.proveDrainedOwner(request, plan, @splat(42), &signer));
            const proof = try successor.proveDrainedOwner(request, plan, digest, &signer);
            {
                const Projection = @import("metadata/storage/raft_apply_contract.zig").CatalogProjectionRequest;
                const check = Projection{ .statement_owner_proof = .{
                    .table = plan.table,
                    .shard = group,
                    .challenge = digest,
                    .proof = &proof,
                } };
                const wire = try std.json.Stringify.valueAlloc(a, check, .{});
                defer a.free(wire);
                var decoded = try std.json.parseFromSlice(Projection, a, wire, .{});
                defer decoded.deinit();
                try std.testing.expectEqualDeep(check, decoded.value);
                const received = decoded.value.statement_owner_proof;
                try received.proof.verifyPrefix(received.challenge, received.table, received.shard, signer.pin(), proof.config().?);
            }
            try std.testing.expectEqualDeep(recovered.hash, proof.quepaxa.?.hash);
            try std.testing.expectEqual(committed.index, proof.quepaxa.?.index);
            const unsealed = try activation.OwnerProof.signPrefix(digest, plan.table, group, recovered.placement, recovered.primary_root, proof.quepaxa.?, &signer, false);
            try std.testing.expectError(error.InvalidTimelineOwner, unsealed.successor(a, plan, group, signer.pin()));
            var modified = proof;
            modified.quepaxa.?.hash[0] ^= 1;
            try std.testing.expectError(error.InvalidTimelineOwner, modified.successor(a, plan, group, signer.pin()));
            const rebound = try proof.successor(a, plan, group, signer.pin());
            defer a.free(rebound.ranges);
            const replacement_route = rebound.ranges[0];
            try std.testing.expectEqualDeep(recovered.placement, replacement_route.placement);
            try std.testing.expectEqual(recovered.primary_root, replacement_route.primary_root);
            try std.testing.expect(rebound.sameCut(plan));
            try std.testing.expectEqual(committed.index, try voters[1].replica.appliedIndex());
            const accepted = try rebound.digest(a);
            tables[0].requires_statement_timeline = true;
            var reserved = (try app.public_api.table_catalog.authoritativeTableRoutingSnapshot(a, catalog, binding.table, null)) orelse return error.TableNotFound;
            defer reserved.deinit(a);
            request.fence = try reserved.preparedFence(binding.table, reserved.resolveRouteForKey("doc").?, try rebound.timeline(), .{});
            try std.testing.expectError(error.InvalidTimelineOwner, successor.installBaseline(request, recovered, plan, digest));
            try std.testing.expectError(error.ApplicationDecoderUnavailable, successor.installBaseline(request, recovered, rebound, accepted));
            try std.testing.expectEqual(committed.index, try voters[1].replica.appliedIndex());
            network.isolated.store(0, .release);
            try std.testing.expectEqual(17, request.fence.catalog_revision);
            const verifier = request.owner.statementVerifier(group, binding.table, request.descriptor, .init(request.deadline_ns));
            try std.testing.expectError(error.InvalidTimelineOwner, verifier.verifyUninstalledRange((try rebound.timeline()).lineage, @splat(8), recovered.primary_root));
            try std.testing.expectError(error.InvalidTableTransitionFence, successor.deliverBaseline(request, rebound, digest, &signer));
            try std.testing.expectError(error.InvalidTimelineOwner, successor.deliverBaseline(request, plan, digest, &signer));
            try std.testing.expectEqual(committed.index, try voters[1].replica.appliedIndex());
            const delivered = try successor.deliverBaseline(request, rebound, accepted, &signer);
            try std.testing.expectError(error.InvalidTimelinePosition, successor.installBaseline(request, recovered, rebound, accepted));
            const install_command = try @import("data/statement_route.zig").encodeInstall(a, rebound, accepted, .{
                .table = request.table,
                .fence = &request.fence,
                .descriptor = request.descriptor.view(),
            }, recovered.predecessor);
            defer a.free(install_command);
            // Discard the process that delivered the receipt. The compacted
            // voter must still acknowledge exactly the same installation.
            {
                const voter = &voters[1];
                var opts = voter.replicaOptions(voter.layout.root_dir, group, 1, null, catalog_fixture.splitAuthority(), null);
                opts.mode = .recover;
                voter.host.retire(group);
                try Replica.compactOffline(successor, opts);
                voter.replica = try Replica.open(successor, &network.router, opts);
                voter.host.publish(group, .{ .three = voter.replica }, null);
                try std.testing.expectEqual(delivered.index, voter.replica.log.compacted_snapshot.?.index);
                try std.testing.expectEqualDeep(delivered, try successor.recoverBaseline(request, rebound, accepted, &signer));
            }
            try std.testing.expectEqual(.installed, try successor.baselinePhase(group));
            const installed = try successor.observeStatement(request);
            try std.testing.expectEqual(committed.index + 1, installed.proof.applied_index);
            // A drain and its matching installation survive compaction
            // without allocating client receipts in either configuration.
            try expectSlotBoundDecision(voters[1].replica, committed.index);
            try expectSlotBoundDecision(voters[1].replica, installed.proof.applied_index);
            try std.testing.expectEqualDeep(installed.proof, (try successor.observeStatement(request)).proof);
            try std.testing.expectEqual(recovered.primary_root, installed.observed.progress.binding.root);
            // Simulate recovery from the previous owner selection after
            // installation. The surviving replica can prove the logical
            // cut but cannot acknowledge on behalf of the old placement.
            try std.testing.expectError(error.InvalidTimelineOwner, successor.recoverBaseline(request, plan, digest, &signer));
            try std.testing.expectError(error.InvalidTableTransitionFence, successor.proveInstalledOwner(request, plan, accepted, &signer));
            const installed_owner = try successor.proveInstalledOwner(request, plan, digest, &signer);
            try std.testing.expectEqual(installed.proof.applied_index, installed_owner.quepaxa.?.index);
            try std.testing.expectEqualDeep(installed.proof.quepaxa.?.prefix, installed_owner.quepaxa.?.hash);
            const after_install = try installed_owner.successor(a, plan, group, signer.pin());
            defer a.free(after_install.ranges);
            try std.testing.expectEqualDeep(accepted, try after_install.digest(a));
            try std.testing.expectEqual(installed.proof.applied_index, try voters[1].replica.appliedIndex());
            const ack = try successor.recoverBaseline(request, rebound, accepted, &signer);
            try std.testing.expectEqualDeep(delivered, ack);
            try std.testing.expectEqualDeep(delivered, try successor.deliverBaseline(request, rebound, accepted, &signer));
            try ack.verifyPrefix(accepted, replacement_route, signer.pin(), .{
                .config = recovered.config,
                .index = installed.proof.applied_index,
                .hash = installed.proof.quepaxa.?.prefix,
            });
            try std.testing.expectEqualDeep(ack, try successor.recoverBaseline(request, rebound, accepted, &signer));
            var foreign = signer;
            foreign.root.root_incarnation += 1;
            try std.testing.expectError(error.InvalidTimelineOwner, successor.recoverBaseline(request, rebound, accepted, &foreign));
            try std.testing.expectError(error.PrefixChanged, successor.installBaseline(request, recovered, rebound, accepted));
            try std.testing.expectEqual(installed.proof.applied_index, try voters[1].replica.appliedIndex());

            var client_read = request;
            var first_order = app.db.types.mutation_admission.Submission{ .id = 4551, .intent = .rows };
            const action = try identifiedAction(&client_read, batch("{\"count\":2}", &write), &first_order);
            // Local installation alone cannot open public writes. Distinguish
            // admission before publication from a published, conflicting route.
            try std.testing.expect(tables[0].requires_statement_timeline and tables[0].statement_timeline == null);
            try std.testing.expectError(error.MountedOwnerPending, successor.submitStatement(client_read, installed, action));
            try std.testing.expectEqual(installed.proof.applied_index, try voters[1].replica.appliedIndex());
            var different = rebound;
            different.generation += 1;
            tables[0].statement_timeline = try different.timeline();
            catalog_fixture.revision += 1;
            try std.testing.expectError(error.TopologyChanged, successor.submitStatement(client_read, installed, action));
            try std.testing.expectEqual(installed.proof.applied_index, try voters[1].replica.appliedIndex());
            tables[0].statement_timeline = try rebound.timeline();
            catalog_fixture.revision += 1;
            var stale = installed;
            stale.proof.quepaxa.?.mount_generation += 1;
            try std.testing.expectError(error.SqlRelationOwnerChanged, successor.submitStatement(client_read, stale, action));
            stale = installed;
            stale.proof.quepaxa.?.prefix[0] ^= 1;
            try std.testing.expectError(error.PrefixChanged, successor.submitStatement(client_read, stale, action));
            const receipt_voter = voters[1].replica;
            const prior_requests = count: {
                try receipt_voter.peer.mutex.lock(io);
                defer receipt_voter.peer.mutex.unlock(io);
                break :count receipt_voter.log.indexedRequestCount();
            };
            const written = try successor.submitStatement(client_read, installed, action);
            try std.testing.expectEqual(installed.proof.applied_index + 1, written);
            try first_order.requireRows();
            var retry_order = app.db.types.mutation_admission.Submission{ .id = first_order.id, .intent = .rows };
            var retry = try identifiedAction(&client_read, action.mutation.rows, &retry_order);
            try std.testing.expectError(error.PrefixChanged, successor.submitStatement(client_read, installed, retry));
            const mutated = try successor.observeStatement(request);
            try std.testing.expectEqual(written, mutated.proof.applied_index);
            try voters[1].expectRow(io, "{\"count\":2}");
            const physical = try successor.submitStatement(request, mutated, .{ .close = .{ .physical_ns = 1235 } });
            try std.testing.expectEqual(written + 1, physical);
            const frozen = try successor.observeStatement(request);
            try std.testing.expectEqual(physical, frozen.observed.progress.progress.position.index);
            try std.testing.expectEqual(local.storage_statement_read_fence.timeline.Time.tick(1235), frozen.observed.progress.progress.closed);
            try std.testing.expectError(error.ReadUnavailable, successor.submitStatement(request, frozen, .{ .close = .{ .physical_ns = 1235 } }));

            // A mount change on the last visit must not silently discard
            // a logical counter that a clock-driven close cannot recreate.
            const Schedule = @import("data/statement_close.zig").CloseSchedule;
            var schedule: Schedule = .{};
            schedule.dispatch(0);
            schedule.finish(0);
            const floor = try frozen.observed.progress.progress.closed.next();
            var encoded_floor: [16]u8 = undefined;
            std.mem.writeInt(u128, &encoded_floor, @backingInt(floor), .big);
            schedule.committed(binding.table, binding.table_id, encoded_floor, 1235);
            schedule.dispatch(1);
            _ = schedule.sweepTime(1235);
            const detached = schedule.target(binding.table, true);
            stale = frozen;
            stale.proof.quepaxa.?.mount_generation += 1;
            if (successor.submitStatement(request, stale, .{ .close = detached })) |_| {
                return error.AcceptedStaleMount;
            } else |err| {
                try std.testing.expectEqual(error.SqlRelationOwnerChanged, err);
                try std.testing.expect(!try schedule.retryBusy(binding.table, detached, err, 0, Schedule.quantum));
            }
            schedule.finish(1);
            try std.testing.expectEqual(1, schedule.pendingSlots());
            try std.testing.expect(!schedule.due(2));
            try std.testing.expect(schedule.due(Schedule.quantum));
            schedule.dispatch(Schedule.quantum);
            _ = schedule.sweepTime(1235);
            const fresh = try successor.observeStatement(request);
            try std.testing.expectEqual(physical, fresh.proof.applied_index);
            const closed = try successor.submitStatement(request, fresh, .{ .close = schedule.target(binding.table, true) });
            schedule.finish(Schedule.quantum);
            try std.testing.expectEqual(0, schedule.pendingSlots());
            try std.testing.expectEqual(physical + 1, closed);
            const advanced = try successor.observeStatement(request);
            try std.testing.expectEqual(floor, advanced.observed.progress.progress.closed);
            // An identified retry after a close uses the original command
            // result without assigning a second timestamp or slot.
            retry.mutation.clock.physical += 10;
            _ = try successor.submitStatement(client_read, advanced, retry);
            try retry_order.requireRows();
            var changed_order = app.db.types.mutation_admission.Submission{ .id = first_order.id, .intent = .rows };
            const changed = try identifiedAction(&client_read, batch("{\"count\":3}", &write), &changed_order);
            try std.testing.expectError(error.RequestConflict, successor.submitStatement(client_read, advanced, changed));
            try std.testing.expect(changed_order.result == null);
            try std.testing.expectEqualDeep(advanced.proof, (try successor.observeStatement(client_read)).proof);
            try voters[1].expectRow(io, "{\"count\":2}");
            try std.testing.expectEqual(closed, try voters[1].replica.appliedIndex());
            const server = &successor_dispatch.server;
            const prior_owner = server.kernel_owner_source;
            server.kernel_owner_source = request.owner;
            defer server.kernel_owner_source = prior_owner;
            const writer = server.replicatedBatcher();
            var canceled = std.atomic.Value(bool).init(true);
            const routed = batch("{\"count\":4}", &write);
            try std.testing.expectError(error.Canceled, writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, routed, .fromAtomic(&canceled)));
            try std.testing.expectEqual(closed, try voters[1].replica.appliedIndex());
            try writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, routed, .none);
            try voters[1].expectRow(io, "{\"count\":4}");
            // Replaying a non-idempotent transform must return the original
            // decision without incrementing the document a second time.
            const identified: app.db.types.BatchRequest = .{
                .source_producer = .ordinary,
                .transforms = &.{.{ .key = "doc", .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }} }},
                .sync_level = .write,
            };
            try writer.batchGroupIdentified(a, request.fence, binding.table, identified, .none, .{ .group = group, .id = 4552 });
            {
                // A lost reply can straddle graph activation. An old receipt
                // replays while a fresh identity must reserve the graph. Both
                // decisions precede proposal and leave the prefix unchanged.
                tables[0].routing_has_dag = true;
                defer tables[0].routing_has_dag = false;
                try writer.batchGroupIdentified(a, request.fence, binding.table, identified, .none, .{ .group = group, .id = 4552 });
                try std.testing.expectError(error.TopologyChanged, writer.batchGroupIdentified(a, request.fence, binding.table, identified, .none, .{ .group = group, .id = 4553 }));
            }
            try voters[1].expectRow(io, "{\"count\":5}");
            try std.testing.expectEqual(closed + 2, try voters[1].replica.appliedIndex());
            const active_cut = try successor.observeStatement(request);
            const last_ns: u64 = @intCast(@backingInt(active_cut.observed.progress.progress.closed) >> 64);
            const next_second = (last_ns / std.time.ns_per_s + 1) * std.time.ns_per_s;
            try server.closeStatementRangeForTest(binding.table_id, binding.table, group, last_ns);
            try std.testing.expectEqual(closed + 2, try voters[1].replica.appliedIndex());
            {
                // With a single reachable remote voter, count exactly one
                // successful read probe per visit. The first visit chooses
                // a close and the already-covered repeat chooses nothing.
                const voter = &voters[1];
                const options = voter.replicaOptions(voter.layout.root_dir, group, 1, null, catalog_fixture.splitAuthority(), null);
                network.snapshot_key = voter.replica.log.config.peerKey(options.peer.key);
                const was_isolated = network.isolated.swap(members[0].node_id, .acq_rel);
                defer network.isolated.store(was_isolated, .release);
                network.measure_probes.store(true, .release);
                defer network.measure_probes.store(false, .release);
                for (1..3) |count| {
                    try server.closeStatementRangeForTest(binding.table_id, binding.table, group, next_second);
                    try std.testing.expectEqual(@as(u32, @intCast(count)), network.read_probes.load(.acquire));
                    try std.testing.expectEqual(closed + 3, try voter.replica.appliedIndex());
                }
            }
            // A busy timeline can close continuously without client traffic.
            // Neither closes nor anonymous writes may create durable lookup
            // keys. Both client identities still have to survive every close.
            {
                try receipt_voter.peer.mutex.lock(io);
                defer receipt_voter.peer.mutex.unlock(io);
                const log = &receipt_voter.log;
                const first = (try log.committedRequest(first_order.id)) orelse return error.MissingFirstReceipt;
                const second = (try log.committedRequest(4552)) orelse return error.MissingSecondReceipt;
                try std.testing.expectEqual(written, first.index);
                try std.testing.expectEqual(closed + 2, second.index);
                try std.testing.expectEqual(prior_requests + 2, log.indexedRequestCount());
                for ([_]u64{ physical, closed, closed + 1, closed + 3 }) |index| {
                    const decision = try log.committedPosition(index);
                    try std.testing.expect(try log.matchesCommittedSlotBound(index, decision.value));
                }
            }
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
            {
                // Only doc is locked. A rejected combined increment must not
                // make either caller ambiguous or double-apply its neighbor.
                const seed: app.db.types.BatchRequest = .{
                    .writes = &.{.{ .key = "neighbor", .value = "{\"count\":0}" }},
                    .source_producer = .ordinary,
                    .sync_level = .write,
                };
                try writer.batchGroupRoutedWithCancellation(a, request.fence, binding.table, seed, .none);
                const neighbor: app.db.types.BatchRequest = .{
                    .transforms = &.{.{ .key = "neighbor", .operations = identified.transforms[0].operations }},
                    .source_producer = .ordinary,
                    .sync_level = .write,
                };
                // Transforms discover the intent while preparing their
                // postimages. Blind writes only discover it at ordered apply.
                const replacement: app.db.types.BatchRequest = .{
                    .writes = &.{.{ .key = "neighbor", .value = "{\"count\":2}" }},
                    .source_producer = .ordinary,
                    .sync_level = .write,
                };
                var rejected_write: [1]app.db.types.BatchWrite = undefined;
                for ([_]bool{ false, true }) |blind| {
                    const blocked = if (blind) batch("{\"count\":7}", &rejected_write) else identified;
                    const other = if (blind) replacement else neighbor;
                    const before = try voters[1].replica.appliedIndex();
                    var hold = try mounted.TableHost.HeldStatementQueue.hold(successor, group);
                    defer hold.release();
                    const submit = @TypeOf(writer).batchGroupRoutedWithCancellation;
                    var locked = try io.concurrent(submit, .{ writer, a, request.fence, binding.table, blocked, .none });
                    defer locked.cancel(io) catch {};
                    var adjacent = try io.concurrent(submit, .{ writer, a, request.fence, binding.table, other, .none });
                    defer adjacent.cancel(io) catch {};
                    try hold.waitForPair();
                    hold.release();
                    try std.testing.expectError(error.IntentConflict, locked.await(io));
                    try adjacent.await(io);
                    // A rejected combined blind write and both individual
                    // decisions must consume three slots. Preparation failures
                    // leave just the successful increment in the log.
                    const slots: u64 = if (blind) 3 else 1;
                    try std.testing.expectEqual(before + slots, try voters[1].replica.appliedIndex());
                    try voters[1].expectRow(io, "{\"count\":5}");
                    try voters[1].expectRowInGroup(io, group, "neighbor", if (blind) "{\"count\":2}" else "{\"count\":1}");
                }
            }
            {
                // A real prepared intent rejects the identified write at ordered
                // apply. Its public receipt survives a change in graph policy.
                const key = local.api_operation.ShardWriteIdentity{ .group = group, .id = 4554 };
                var conflicting_row: [1]app.db.types.BatchWrite = undefined;
                const conflicting = batch("{\"count\":7}", &conflicting_row);
                var other_row: [1]app.db.types.BatchWrite = undefined;
                const other = batch("{\"count\":8}", &other_row);
                const before_rejection = try voters[1].replica.appliedIndex();
                try std.testing.expectError(error.IntentConflict, writer.orderGroup(a, request.fence, binding.table, conflicting, .none, key, .rows));
                var receipt_read = request;
                var lookup = app.db.types.mutation_admission.Submission{ .id = key.id, .intent = .rows };
                const receipt_action = try identifiedAction(&receipt_read, conflicting, &lookup);
                const rejected_cut = try successor.observeStatement(receipt_read);
                try std.testing.expectEqual(before_rejection + 1, rejected_cut.proof.applied_index);
                const history = rejected_cut.observed.progress.client_history;
                try std.testing.expect(history == .rejected);
                try std.testing.expectEqual(.intent_conflict, history.rejected.reason);
                try std.testing.expectEqualDeep(receipt_action.mutation.client.?.command.receipt.digest, history.rejected.fingerprint);

                tables[0].routing_has_dag = true;
                defer tables[0].routing_has_dag = false;
                try std.testing.expectError(error.IntentConflict, writer.orderGroup(a, request.fence, binding.table, conflicting, .none, key, .reserve_graph));
                try std.testing.expectError(error.RequestConflict, writer.orderGroup(a, request.fence, binding.table, other, .none, key, .reserve_graph));

                // Replace only the published authority, leaving the original
                // owner and durable receipt mounted. Neither prior error may
                // escape under the old fence, even for an unchanged payload.
                {
                    tables[0].statement_timeline = try different.timeline();
                    catalog_fixture.revision += 1;
                    defer {
                        tables[0].statement_timeline = request.fence.statement_timeline;
                        catalog_fixture.revision += 1;
                    }
                    try std.testing.expectError(error.TopologyChanged, writer.orderGroup(a, request.fence, binding.table, conflicting, .none, key, .reserve_graph));
                    try std.testing.expectError(error.TopologyChanged, writer.orderGroup(a, request.fence, binding.table, other, .none, key, .reserve_graph));
                }
                const still_rejected = try successor.observeStatement(receipt_read);
                try std.testing.expectEqualDeep(rejected_cut.proof, still_rejected.proof);
                try std.testing.expectEqualDeep(history, still_rejected.observed.progress.client_history);
                {
                    const replica = voters[1].replica;
                    replica.peer.mutex.lockUncancelable(io);
                    defer replica.peer.mutex.unlock(io);
                    try std.testing.expectEqual(rejected_cut.proof.applied_index, replica.log.committed);
                    try std.testing.expectEqual(rejected_cut.proof.applied_index, try replica.log.readUpperBound());
                }
                try voters[1].expectRow(io, "{\"count\":5}");
            }
            // The barrier closes the old admission slot. Outstanding votes
            // must still be reported to metadata so it can roll back.
            const BarrierFixture = struct {
                const routes = @import("metadata/http_routes.zig");
                reject: bool = true,
                merge: bool = true,
                active: [32]u8 = undefined,

                fn authorizeSource(raw: *anyopaque, _: std.mem.Allocator, input: routes.StatementPreparationRequest, context: app.public_api.operation.RequestContext) anyerror!routes.StatementSourceGrant {
                    const fixture: *@This() = @ptrCast(@alignCast(raw));
                    try context.ensureActive();
                    try input.validate();
                    const step = input.source_step orelse return error.InvalidTableTransitionFence;
                    if (input.split_receiver != group or input.table != binding.table_id or !std.meta.eql(input.digest, fixture.active) or
                        step.transition != 98 or step.attempt != 1 or step.destination != 78 or
                        !std.meta.eql(step.boundary, routes.StatementSourceStep.keyDigest("d"))) return error.InvalidTableTransitionFence;
                    return .{ .metadata_group = binding.metadata_group, .incarnation = binding.metadata_incarnation, .record = @splat(3), .generation = 18, .source = group, .step = step, .activation = if (fixture.reject) @splat(0) else input.digest };
                }

                fn authorize(raw: *anyopaque, _: std.mem.Allocator, input: routes.StatementPreparationRequest, context: app.public_api.operation.RequestContext) anyerror!routes.StatementBarrierGrant {
                    const fixture: *@This() = @ptrCast(@alignCast(raw));
                    try context.ensureActive();
                    try input.validate();
                    fixture.active = input.digest;
                    return .{
                        .metadata_group = binding.metadata_group,
                        .incarnation = binding.metadata_incarnation,
                        .round = if (fixture.reject) @splat(0) else input.barrier_round.?,
                        .merge = fixture.merge,
                        .activation = input.digest,
                        .receiver = input.split_receiver.?,
                    };
                }
            };
            var barrier_fixture = BarrierFixture{};
            var barrier = mounted.TableHost.Barrier{ .ptr = &barrier_fixture, .authorize = BarrierFixture.authorize, .round = @splat(61), .signer = &signer };
            const pending_cut = try successor.observeStatement(request);
            try std.testing.expectError(error.InvalidTableTransitionFence, successor.orderBarrier(request, pending_cut, barrier));
            try std.testing.expectEqual(pending_cut.proof.applied_index, try voters[1].replica.appliedIndex());
            var inspection = barrier;
            inspection.mode = .inspect;
            inspection.round = barrier_fixture.active;
            const inspected = try successor.orderBarrier(request, pending_cut, inspection);
            try std.testing.expect(!inspected.drained);
            try inspected.verifyPrefix(inspection.round, binding.table_id, group, signer.pin(), replacement_route.quepaxa.?);
            try std.testing.expectEqual(pending_cut.proof.applied_index, try voters[1].replica.appliedIndex());
            barrier_fixture.reject = false;
            {
                // A majority can still inspect the live timeline. The
                // merge must not order a new barrier that would let
                // metadata freeze it without every successor decoder.
                network.isolated.store(members[0].node_id, .release);
                defer network.isolated.store(0, .release);
                const live = try successor.orderBarrier(request, pending_cut, inspection);
                try std.testing.expect(!live.drained);
                try std.testing.expectError(error.ApplicationDecoderUnavailable, successor.orderBarrier(request, pending_cut, barrier));
                try std.testing.expectEqual(pending_cut.proof.applied_index, try voters[1].replica.appliedIndex());
            }
            const pending_proof = try successor.orderBarrier(request, pending_cut, barrier);
            try std.testing.expect(!pending_proof.drained);
            try std.testing.expectEqual(pending_cut.proof.applied_index + 1, pending_proof.quepaxa.?.index);
            try pending_proof.verifyPrefix(activation.splitBarrierChallenge(barrier.round, barrier_fixture.active), binding.table_id, group, signer.pin(), replacement_route.quepaxa.?);
            try std.testing.expectError(error.PrefixChanged, successor.orderBarrier(request, pending_cut, barrier));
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

            // A lost claim reply cannot cost another slot. The work
            // decision and native visibility both advance once, even when
            // the original work owner is unreachable.
            network.isolated.store(members[0].node_id, .release);
            voters[1].apply.test_faults.work_reply_lost_once_at_index = retired.proof.applied_index + 1;
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, successor.claimWork(group, suspended.generation, .none));
            try std.testing.expectEqual(null, voters[1].apply.test_faults.work_reply_lost_once_at_index);
            // Lose the reply and replace the WAL generation. Compaction
            // may retain payloads for outstanding consensus obligations.
            // Recovery must identify the same decision in either case.
            const holder = &voters[1];
            const claim_index = retired.proof.applied_index + 1;
            const decided = try holder.replica.log.committedPosition(claim_index);
            var recovery_options = holder.replicaOptions(holder.layout.root_dir, group, 1, null, catalog_fixture.splitAuthority(), null);
            recovery_options.mode = .recover;
            holder.host.retire(group);
            try Replica.compactOffline(successor, recovery_options);
            holder.replica = try Replica.open(successor, &network.router, recovery_options);
            holder.host.publish(group, .{ .three = holder.replica }, null);
            try std.testing.expectEqual(claim_index, holder.replica.log.compacted_snapshot.?.index);
            try std.testing.expectEqualDeep(decided, try holder.replica.log.committedPosition(claim_index));
            {
                const peer = &holder.replica.peer;
                try peer.mutex.lock(peer.io);
                defer peer.mutex.unlock(peer.io);
                const epoch = recovered.config.epoch;
                const original_cut = try peer.executedPrefixLocked(claim_index, epoch, delivered.index, install_command);
                try std.testing.expectEqualDeep(delivered.quepaxa.?.hash, original_cut.cut.hash);
                try std.testing.expectError(error.PrefixChanged, peer.executedPrefixLocked(claim_index, epoch + 1, delivered.index, install_command));
                try std.testing.expectError(error.PrefixChanged, peer.executedPrefixLocked(claim_index, epoch, claim_index, install_command));
                try std.testing.expectError(error.PrefixChanged, peer.executedPrefixLocked(delivered.index - 1, epoch, delivered.index, install_command));
                install_command[0] ^= 1;
                try std.testing.expectError(error.PrefixChanged, peer.executedPrefixLocked(claim_index, epoch, delivered.index, install_command));
                install_command[0] ^= 1;
            }
            // A retained decision alone cannot authorize a stale native receipt.
            try std.testing.expectError(error.InvalidTimelinePosition, successor.recoverBaseline(request, rebound, accepted, &signer));
            const claimed = try successor.claimWork(group, suspended.generation, .none);
            try std.testing.expectEqual(claim_index, claimed.generation);
            try std.testing.expectEqual(decided.value, claimed.decision);
            try std.testing.expect(try voters[1].replica.log.matchesCommittedSlotBound(claimed.generation, claimed.decision));
            try std.testing.expectEqualDeep(claimed, try successor.claimWork(group, suspended.generation, .none));
            const observed = try successor.observeStatement(request);
            try std.testing.expectEqual(claimed.generation, observed.proof.applied_index);
            try std.testing.expectEqual(claimed.generation, observed.observed.progress.progress.position.index);
            try std.testing.expectEqual(retired.observed.progress.progress.closed, observed.observed.progress.progress.closed);
            var transitions = [_]app.metadata.SplitTransitionRecord{.{
                .transition_id = 98,
                .attempt_epoch = 1,
                .source_group_id = group,
                .destination_group_id = 78,
                .split_key = "d",
                .table_contract = .{
                    .table_id = binding.table_id,
                    .table_name = binding.table,
                    .indexes_json = "{}",
                    .source_identity = .{ .shard_id = group, .range_id = group },
                    .target_identity = .{ .shard_id = group, .range_id = group },
                },
            }};
            catalog_fixture.snapshot.split_transitions = &transitions;
            defer catalog_fixture.snapshot.split_transitions = &.{};
            barrier.round = @splat(62);
            // An ordinary split still admits a barrier with a quorum.
            barrier_fixture.merge = false;
            const drained_proof = try successor.orderBarrier(request, observed, barrier);
            try std.testing.expect(drained_proof.drained);
            try drained_proof.verifyPrefix(activation.splitBarrierChallenge(barrier.round, barrier_fixture.active), binding.table_id, group, signer.pin(), replacement_route.quepaxa.?);
            const barrier_cut = try successor.observeStatement(request);
            try std.testing.expectEqual(claimed.generation + 1, barrier_cut.proof.applied_index);
            try std.testing.expectEqual(barrier_cut.proof.applied_index, drained_proof.quepaxa.?.index);
            try std.testing.expectEqualDeep(barrier_cut.proof.quepaxa.?.prefix, drained_proof.quepaxa.?.hash);
            try std.testing.expectEqualDeep(observed.observed.progress.progress.closed, barrier_cut.observed.progress.progress.closed);
            var step = mounted.TableHost.SourceStep{
                .ptr = &barrier_fixture,
                .authorize = BarrierFixture.authorizeSource,
                .token = suspended,
                .sequence = null,
                .command = .{ .kind = .prepare, .transition_id = 98, .attempt_epoch = 1, .destination_group_id = 78, .split_key = "d" },
            };
            try std.testing.expectError(error.ShardWorkChanged, successor.submitStatement(request, barrier_cut, .{ .source = step }));
            step.token = claimed;
            var prior_step = barrier_cut;
            for (0..3) |ordinal| {
                errdefer std.log.err("mounted source failed at step {d}", .{ordinal});
                if (ordinal == 1) step.command.kind = .start;
                if (ordinal == 2) {
                    transitions[0].phase = .bootstrap_peer;
                    var first = try successor.splitSourcePage(a, request.fence, transitions[0], null, 1, .{}, claimed);
                    defer first.deinit(a);
                    try std.testing.expectEqual(prior_step.proof.applied_index, first.index);
                    try std.testing.expectEqual(1, first.rows.entries.len);
                    try std.testing.expectEqualStrings("doc", first.rows.entries[0].key);
                    try std.testing.expectEqualStrings("{\"count\":6}", first.rows.entries[0].value);
                    var cursor = mounted.SplitSourceCursor{ .index = first.index, .statement = first.statement, .after_key = "doc" };
                    cursor.statement.?.prefix.hash[0] ^= 1;
                    try std.testing.expectError(error.PrefixChanged, successor.splitSourcePage(a, request.fence, transitions[0], cursor, 1, .{}, claimed));
                    cursor.statement = first.statement;
                    // The unrelated write survived the ownership change and
                    // belongs to the same certified split cut as the commit.
                    var second = try successor.splitSourcePage(a, request.fence, transitions[0], cursor, 1, .{}, claimed);
                    defer second.deinit(a);
                    try std.testing.expectEqual(first.index, second.index);
                    try std.testing.expectEqualDeep(first.statement, second.statement);
                    try std.testing.expectEqual(1, second.rows.entries.len);
                    try std.testing.expectEqualStrings("neighbor", second.rows.entries[0].key);
                    try std.testing.expectEqualStrings("{\"count\":2}", second.rows.entries[0].value);
                    cursor.after_key = second.rows.entries[0].key;
                    var last = try successor.splitSourcePage(a, request.fence, transitions[0], cursor, 1, .{}, claimed);
                    defer last.deinit(a);
                    try std.testing.expectEqual(0, last.rows.entries.len);
                    try std.testing.expectEqualDeep(first.statement, last.statement);
                    step.sequence = first.handoff.base_delta_sequence;
                }
                const next_index = try successor.submitStatement(request, prior_step, .{ .source = step });
                try std.testing.expectEqual(prior_step.proof.applied_index + 1, next_index);
                prior_step = try successor.observeStatement(request);
                try std.testing.expectEqual(next_index, prior_step.proof.applied_index);
                try std.testing.expectEqualDeep(barrier_cut.observed.progress.progress.closed, prior_step.observed.progress.progress.closed);
                // Even an idempotent retry must present current authority.
                barrier_fixture.reject = true;
                try std.testing.expectError(error.InvalidTableTransitionFence, successor.submitStatement(request, prior_step, .{ .source = step }));
                barrier_fixture.reject = false;
                try std.testing.expectEqual(next_index, try successor.submitStatement(request, prior_step, .{ .source = step }));
                try std.testing.expectEqual(next_index, try holder.replica.appliedIndex());
                var state = try successor.observeSplitSource(a, group);
                defer state.deinit(a);
                try std.testing.expectEqual(@as(@TypeOf(state.state.?.phase), if (ordinal == 0) .prepare else .splitting), state.state.?.phase);
                if (ordinal == 2) {
                    try std.testing.expectEqual(step.sequence.?, state.acknowledgement.?.delta_sequence);
                    transitions[0].phase = .replay_deltas;
                    var replay = try successor.splitSourceDeltas(a, request.fence, transitions[0], null, .{}, claimed);
                    defer replay.deltas.deinit(a);
                    try std.testing.expectEqual(step.sequence.?, replay.after);
                    try std.testing.expectEqual(replay.after, replay.through);
                    try std.testing.expectEqual(0, replay.deltas.items.len);
                    transitions[0].phase = .cutover_pending;
                    try std.testing.expectError(error.TopologyChanged, successor.splitSourceDeltas(a, request.fence, transitions[0], null, .{}, claimed));
                    transitions[0].phase = .replay_deltas;
                }
            }
            network.isolated.store(0, .release);
            try std.testing.expectError(error.ShardWorkChanged, original.acquireWork(group, .none));
            try std.testing.expectEqualDeep(claimed, try successor.acquireWork(group, .none));
            try voters[1].expectRow(io, "{\"count\":6}");
            return;
        }

        const successor_port = successor_dispatch.server.artifactPublicationPort();
        try std.testing.expectError(error.NotLeader, successor_port.acquireWork(group, .none));
        // Hold the follower's observed negative probe through enqueue. An
        // ordinary producer still gets a generation-bound deferred handle.
        const probe = &voters[1].replica.mount.work_probe;
        {
            try probe.mutex.lock(io);
            defer probe.mutex.unlock(io);
            try std.testing.expect(probe.sample != null);
            probe.sample.?.checked_ns = std.math.maxInt(i128);
        }
        try std.testing.expectError(error.NotLeader, successor_port.enqueue_fn(successor_port.ptr, group, namespace, proposal));
        _ = try original.deferArtifactControl(group);
        _ = try successor.deferWork(group);
        {
            try probe.mutex.lock(io);
            defer probe.mutex.unlock(io);
            probe.sample.?.checked_ns = 0;
        }
        _ = try successor.deferArtifactControl(group);
        network.isolated.store(members[0].node_id, .release);
        try std.testing.expectError(error.NotLeader, original_port.acquireWork(group, .none));
        try std.testing.expectError(error.NotLeader, successor_port.acquireWork(group, .none));

        const started = std.Io.Clock.now(.awake, io);
        const replacement = while (true) {
            const token = successor_port.acquireWork(group, .none) catch |err| switch (err) {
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
        _ = try successor.deferArtifactControl(group);
        var forged = replacement;
        forged.decision ^= 1;
        try std.testing.expectError(error.ShardWorkChanged, successor.batchOwned(a, fence, binding.table, batch("{\"count\":99}", &write), .none, forged));
        const read = successor.readSafetyBarrier();
        // An applier can hold the driver while waiting for the storage
        // fence. A ranked capture must return busy immediately, while
        // callers requiring a proof must still fail closed.
        {
            const driver = &voters[1].replica.peer;
            try driver.mutex.lock(io);
            defer driver.mutex.unlock(io);
            try std.testing.expect(try read.vtable.try_capture_frozen.?(read.ptr, group) == null);
            try std.testing.expectError(error.ReadUnavailable, read.captureFrozen(group));
        }
        const retained = try read.captureFrozen(group);
        try std.testing.expectEqualDeep(retained, (try read.vtable.try_capture_frozen.?(read.ptr, group)).?);
        const LaggingProjection = struct {
            index: u64,

            pub fn appliedIndex(self: @This(), _: u64) !u64 {
                return self.index;
            }
        };
        // With the lock released, a real apply gap still requires repair.
        try std.testing.expect(retained.applied_index != 0);
        try std.testing.expectError(error.ReadUnavailable, voters[1].replica.peer.tryCaptureFrozenPrefix(LaggingProjection{ .index = retained.applied_index - 1 }));
        const observe = read.vtable.published_prefix.?;
        try std.testing.expectEqualDeep(retained, try observe(read.ptr, group, null));
        try read.vtable.validate_frozen.?(read.ptr, group, retained, null, .none);
        try successor.batchOwned(a, fence, binding.table, batch("{\"count\":2}", &write), .none, replacement);
        try voters[2].expectRow(io, "{\"count\":2}");

        const captured = try read.captureFrozen(group);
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
        // A local published prefix remains provable after new writes and
        // loss of quorum. Visibility and route checks are still mandatory.
        try std.testing.expectEqualDeep(retained, try observe(read.ptr, group, retained));
        try std.testing.expectEqualDeep(captured, try observe(read.ptr, group, null));
        try std.testing.expectError(error.SqlRelationOwnerChanged, observe(read.ptr, group, wrong_mount));
        try std.testing.expectError(error.SqlRelationOwnerChanged, observe(read.ptr, group, wrong_prefix));

        network.isolated.store(0, .release);
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, batch("{\"count\":99}", &write), .none, suspended));
        try std.testing.expectEqualDeep(replacement, try successor.acquireWork(group, .none));
        const leann: app.db.types.BatchRequest = .{
            .leann_record = .{ .index_name = "vectors", .record = "former worker record" },
            .sync_level = .write,
        };
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, leann, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, leann, .none, suspended));
        const cleanup: app.db.types.BatchRequest = .{ .sync_level = .write, .transaction = .{ .cleanup = .{
            .txn_id = @splat(22),
            .cutoff_timestamp = 100,
            .retained_cutoff_timestamp = 100,
        } } };
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, cleanup, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, cleanup, .none, suspended));

        const Progress = local.storage_db_relational_integrity_generation_retirement.GcProgress;
        const gc_before = try (Progress{ .revision = 1 }).encode(a);
        defer a.free(gc_before);
        const gc_after = try (Progress{ .revision = 1, .tombstones = true }).encode(a);
        defer a.free(gc_after);
        const gc: app.db.types.BatchRequest = .{
            .sync_level = .write,
            .relational_generation_gc = .{
                .owner_group_id = group,
                .namespace = .{ .table_id = identity.table_id, .shard_id = identity.shard_id, .range_id = identity.range_id },
                .expected = gc_before,
                .next = gc_after,
                .deletions = &.{},
                .inspected = 0,
            },
        };
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, gc, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, gc, .none, suspended));
        const pre_gc = try voters[1].replica.appliedIndex();
        try successor.batchOwned(a, fence, binding.table, gc, .none, replacement);
        try std.testing.expect((try voters[1].replica.appliedIndex()) > pre_gc);

        const graph_cleanup = (app.db.types.GraphEndpointCleanupStatus{}).request();
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, graph_cleanup, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, graph_cleanup, .none, suspended));
        var unsafe_cleanup = graph_cleanup;
        unsafe_cleanup.deletes = &.{"doc"};
        try std.testing.expectError(error.InvalidBatchRequest, successor.batchOwned(a, fence, binding.table, unsafe_cleanup, .none, replacement));
        try successor.batchOwned(a, fence, binding.table, graph_cleanup, .none, replacement);
        try voters[1].expectRow(io, "{\"count\":2}");

        const context_plan: app.db.types.BatchRequest = .{ .sync_level = .write, .context_dependency = .{ .reads = &.{.{ .key = "00" }} } };
        // The committed decoder floor survives the handoff, but the new
        // mount must observe it before accepting a context command.
        const pre_context = try voters[1].replica.appliedIndex();
        try std.testing.expectError(error.UnsupportedTableCommand, successor.batchOwned(a, fence, binding.table, context_plan, .none, replacement));
        try std.testing.expectEqual(pre_context, try voters[1].replica.appliedIndex());
        try std.testing.expectEqualDeep(replacement, try successor.acquireContextWork(group, .none));
        try std.testing.expectEqual(pre_context, try voters[1].replica.appliedIndex());
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, context_plan, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, context_plan, .none, suspended));
        try successor.batchOwned(a, fence, binding.table, context_plan, .none, replacement);
        const inbox: app.db.types.BatchRequest = .{ .sync_level = .write, .context_dependency = .{ .inbox = &.{"context-notice"} } };
        // Only the destination owner may append a forwarded inbox notice.
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, inbox, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, inbox, .none, suspended));
        try successor.batchOwned(a, fence, binding.table, inbox, .none, replacement);
        try successor.batchOwned(a, fence, binding.table, inbox, .none, replacement);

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
        try std.testing.expect(queued.abandoned());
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

        const producer_after = (try successor_port.acquireWork(group, .none)).?;
        try std.testing.expectEqual(replacement.encode(), producer_after);
        var accepted: @import("storage/artifact_publication_dispatch.zig").Receipt = .{};
        defer accepted.release();
        try successor_port.enqueue_owned_fn.?(successor_port.ptr, group, namespace, payload, producer_after, &accepted);
        // Deliver a delayed copy to the same server while the current job is
        // still queued. It must not borrow the current worker's receipt.
        {
            const current_job = successor_dispatch.takeJob() orelse return error.MissingPublicationJob;
            defer current_job.deinit(current_job.ptr);
            var delayed: @import("storage/artifact_publication_dispatch.zig").Receipt = .{};
            defer delayed.release();
            try successor_port.enqueue_owned_fn.?(successor_port.ptr, group, namespace, payload, producer_before, &delayed);
            try std.testing.expect(delayed.ctx != accepted.ctx);
            try std.testing.expectError(error.ShardWorkChanged, successor_dispatch.run());
            try std.testing.expect(delayed.abandoned());
            try std.testing.expectEqual(.active, accepted.observe().?.state);
            try current_job.run(current_job.ptr);
        }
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

        // A worker that was paused with a planned generated upload may not
        // seal that upload through ordinary transaction participant admission.
        const seal: app.db.types.BatchRequest = .{ .sync_level = .write, .transaction = .{ .prepare = .{
            .txn_id = @splat(17),
            .topology_epoch = fence.topology_epoch,
            .external_decision_owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(17), .admission_digest = @splat(18), .expires_at_unix_ns = 1000 },
            .dag_source_seal_version = 10,
            .dag_publication_upload = .{
                .upload = .{ .namespace = namespace, .digest = chunk.publication_digest, .root = chunk.manifest_root, .created_index = before_artifact + 5 },
                .source_binding_digest = @splat(19),
            },
        } } };
        try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, seal, .none));
        try std.testing.expectError(error.ShardWorkChanged, original.batchOwned(a, fence, binding.table, seal, .none, suspended));
        try std.testing.expectEqual(before_artifact + 7, try voters[1].replica.appliedIndex());

        {
            const Dag = local.storage_db_dag_activation_contract;
            const domain: Dag.authority.Digest = @splat(29);
            const manifest = try Dag.ScanManifest.init(&.{.{
                .id = domain,
                .roots = &.{.{ .namespace = namespace, .index_name = "g", .edge_type = "parent", .generation = 1 }},
            }}, namespace, @splat(31));
            const acquire: app.db.types.BatchRequest = .{ .dag_source_fence = .{
                .namespace = namespace,
                .action = .acquire,
                .fence = manifest.fence,
            } };
            try std.testing.expectError(error.ShardWorkChanged, successor.batcher().batchGroupRoutedWithCancellation(a, fence, binding.table, acquire, .none));
            var wrong_namespace = acquire;
            wrong_namespace.dag_source_fence.?.namespace[0] ^= 1;
            try std.testing.expectError(error.IdentityNamespaceMismatch, successor.batchOwned(a, fence, binding.table, wrong_namespace, .none, replacement));
            try successor.batchOwned(a, fence, binding.table, acquire, .none, replacement);
            var scan = try manifest.beginScanCommand(domain, 1);
            try successor.batchOwned(a, fence, binding.table, .{ .dag_source_fence = scan }, .none, replacement);
            try voters[2].expectRow(io, "{\"count\":2}");

            voters[2].deinit();
            opened -= 1;
            try voters[2].init(io, dir, root, &network, catalog, 2);
            opened += 1;
            const recovered = voters[2].table_host;
            const owner = try recovered.claimWork(group, replacement.generation, .none);
            var release = acquire;
            release.dag_source_fence.?.action = .release;
            try std.testing.expectError(error.ShardWorkChanged, successor.batchOwned(a, fence, binding.table, release, .none, replacement));
            var different = acquire;
            different.dag_source_fence.?.fence.activation[0] ^= 1;
            try std.testing.expectError(error.GraphConstraintBusy, recovered.batchOwned(a, fence, binding.table, different, .none, owner));
            scan.scan.?.root_count = null;
            scan.scan.?.previous_owner_epoch = 1;
            scan.scan.?.owner_epoch = 2;
            try recovered.batchOwned(a, fence, binding.table, .{ .dag_source_fence = scan }, .none, owner);
            try recovered.batchOwned(a, fence, binding.table, release, .none, owner);
            try std.testing.expectError(error.GraphConstraintAttemptConflict, recovered.batchOwned(a, fence, binding.table, acquire, .none, owner));
        }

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
        const export_mod = @import("replication/return_export.zig");
        const destination: export_mod.Destination = .{
            .migration = 77,
            .group = group,
            .incarnation = "22222222222222222222222222222222".*,
            .voters = &target_voters,
            .image_source = members[1].node_id,
            .identified_rows = true,
        };
        const limits: export_mod.Limits = .{ .entries = 64, .snapshot_bytes = 4 << 20 };
        {
            const policy = &source.checkpoint.results.?.observer.native_policy;
            const previous = policy.*;
            defer policy.* = previous;
            policy.* = .require_protected;
            try std.testing.expectError(error.InvalidApplicationSnapshot, source.peer.draftRaftReturn(&source.checkpoint, destination, limits));
            try std.testing.expect(source.peer.log.sealed == null);
        }
        var draft = try source.peer.draftRaftReturn(&source.checkpoint, destination, limits);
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

        // A lagging completion watermark can requeue the original snapshot
        // even after both stores made the identified increment durable.
        try returned[0].retrySnapshotWithDurableSuffix(io, catalog, &draft, auth, "{\"count\":3}");

        // Cold-start only the other two disks and elect a new leader.
        for (&returned) |*voter| voter.close();
        const primary = try app.metadata.groupDbPathFromReplicaRoot(a, returned[0].root.?, group);
        defer a.free(primary);
        const previous_primary = try std.fs.path.join(a, &.{ root, "previous-primary" });
        defer a.free(previous_primary);
        if (data_binary == null) try @import("antfly_local_sources").api_local_backups.copyDirectoryRecursiveUsingIo(a, io, primary, previous_primary);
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
        } else {
            const deletion = try returned[1].proposeIdentified(io, fresh_id + 20, .{ .deletes = &.{"doc"}, .sync_level = .write });
            try applyReturned(&returned, deletion.accepted.accepted_index);
            try returned[0].retrySnapshotWithDurableSuffix(io, catalog, &draft, auth, null);

            // Restore just the earlier primary from this very voter. Its
            // origin matches, but the durable projection already acknowledges
            // two writes that a completed WAL will not replay on startup.
            const current_primary = try std.fs.path.join(a, &.{ root, "current-primary" });
            defer a.free(current_primary);
            const cwd = std.Io.Dir.cwd();
            try cwd.rename(primary, cwd, current_primary, io);
            try cwd.rename(previous_primary, cwd, primary, io);
            try std.testing.expectError(error.IncompleteHandoff, returned[0].open(io, catalog, draft.plan, auth.plan_digest, false));
            try cwd.rename(primary, cwd, previous_primary, io);
            try cwd.rename(current_primary, cwd, primary, io);
            try returned[0].open(io, catalog, draft.plan, auth.plan_digest, false);
            try std.testing.expect((try returned[0].owner.owner.readSource().lookupGroupLocal(a, group, binding.table, "doc", .{}, .read_index)) == null);
        }
    }

    fn verifyImportWalAdmission(io: std.Io, target: *ReturnedVoter, bundle: replicas.RaftImportBundle) !void {
        const voter_wal = @import("quepaxa/voter_wal.zig");
        const replica_wal = @import("quepaxa/replica_wal.zig");
        const storage = @import("storage/wal_runtime.zig");
        const Log = @import("quepaxa").ReplicaLog(3, storage.WAL);
        const Genesis = @import("quepaxa/genesis.zig").Genesis(Log);
        const cfg = try bundle.plan.nativeLogConfig(Log, target.node, bundle.authorization, bundle.seals, bundle.image);
        var layout = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, target.root.?, group, target.node);
        defer layout.deinit(a);
        const parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(layout.root_dir).?, .{});
        defer parent.close(io);
        const name = std.fs.path.basename(layout.root_dir);
        const dir = try parent.openDir(io, name, .{ .follow_symlinks = false });
        defer dir.close(io);

        // A completed import may never recreate a missing initial WAL.
        try dir.rename(voter_wal.wal_name, dir, "held-wal", io);
        try std.testing.expectError(error.MissingReplicaLog, Replica.stageRaftImport(a, io, target.node, &target.machine, bundle));
        try std.testing.expectError(error.FileNotFound, dir.access(io, voter_wal.wal_name, .{}));
        try dir.rename("held-wal", dir, voter_wal.wal_name, io);
        try dir.writeFile(io, .{ .sub_path = voter_wal.selected_name, .data = "partial" });
        try std.testing.expectError(error.InvalidVoterWalGeneration, Replica.stageRaftImport(a, io, target.node, &target.machine, bundle));
        try dir.deleteFile(io, voter_wal.selected_name);

        // Simulate the window after a protected journal was selected but
        // before the old, still replayable import was reclaimed. Only the
        // live recovery path may open this generation or inspect its image.
        var keys = std.testing.tmpDir(.{});
        defer keys.cleanup();
        try keys.dir.writeFile(io, .{ .sub_path = "ring.json", .data =
            \\{"active":"disk","keys":[{"id":"disk","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
        });
        const ring = try keys.dir.realPathFileAlloc(io, "ring.json", a);
        defer a.free(ring);
        const selected = blk: {
            var claim = try Genesis.open(io, parent, name, cfg, .recover);
            defer claim.deinit();
            try std.testing.expect(!claim.pending);
            const anchor = cfg.snapshot_base.?;
            const candidate = try voter_wal.Generation.stage(io, claim.dir, anchor, anchor);
            const stage = try candidate.openDir(io, claim.dir);
            defer stage.close(io);
            // Opaque to the import path. The live snapshot installer owns
            // format and payload authentication on a selected generation.
            try stage.writeFile(io, .{ .sub_path = voter_wal.snapshot_name, .data = &anchor.hash });
            const path = try candidate.walPath(a, layout.root_dir);
            defer a.free(path);
            var owner: [192]u8 = undefined;
            var options: storage.WalOptions = .{ .backend = .lsm };
            try replica_wal.bindJournal(&options, &owner, cfg, .wal, ring, .provision);
            var journal = try storage.WAL.open(path.ptr, options);
            defer journal.close();
            var log = try Log.create(a, &journal, cfg);
            defer log.deinit();
            const wal_dir = try stage.openDir(io, voter_wal.wal_name, .{ .follow_symlinks = false });
            defer wal_dir.close(io);
            try candidate.publish(io, claim.dir, &.{
                .journal = try voter_wal.JournalPin.capture(io, wal_dir, true),
                .snapshot = try stage.statFile(io, voter_wal.snapshot_name, .{ .follow_symlinks = false }),
            });
            break :blk candidate;
        };
        try std.testing.expectError(error.ReplicaAlreadyParticipated, Replica.stageRaftImport(a, io, target.node, &target.machine, bundle));
        try std.testing.expectEqualDeep(selected, (try voter_wal.Generation.read(io, dir)).?);
        {
            var claim = try Genesis.open(io, parent, name, cfg, .recover);
            defer claim.deinit();
            const path = try selected.walPath(a, layout.root_dir);
            defer a.free(path);
            try std.testing.expect(try @import("storage/replica_protection.zig").Journal.isEnrolled(io, path, .recover));
            var owner: [192]u8 = undefined;
            var options: storage.WalOptions = .{ .backend = .lsm };
            try replica_wal.bindJournal(&options, &owner, cfg, .wal, ring, .recover);
            var journal = try storage.WAL.open(path.ptr, options);
            defer journal.close();
            var log = try claim.openLog(a, &journal);
            defer log.deinit();
            try std.testing.expectEqual(bundle.plan.index, log.committed);
        }
        // Restore the fixture for the normal plaintext retry and live write.
        try dir.deleteFile(io, voter_wal.selected_name);
        try dir.deleteTree(io, &selected.name());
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
                if (comptime @hasField(ApplyStore, "snapshot_transfer_configured")) {
                    // A valid clear source must neither provision a protected
                    // recipient nor bypass its policy through an existing origin.
                    projection.snapshot_transfer_configured = true;
                    defer projection.snapshot_transfer_configured = false;
                    try std.testing.expectError(error.InvalidApplicationSnapshot, Replica.stageRaftImport(a, io, target.node, &target.machine, bundle));
                    if (pass == 0) {
                        var untouched = try app.raft.storage.ReplicaPathLayout.initForLocalNode(a, target.root.?, group, target.node);
                        defer untouched.deinit(a);
                        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, untouched.root_dir, .{}));
                        try std.testing.expect(try projection.latestBatch(group) == null);
                    } else {
                        try projection.verifyNativeRaftImport(group, cut, auth.plan_digest);
                        try target.expectRow("{\"count\":2}");
                    }
                }
                if (pass == 1) try verifyImportWalAdmission(io, &target, bundle);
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
            var pq = try root_signing.preparePqIdentity(a, io, destination);
            std.crypto.secureZero(u8, &pq.seed);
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
            var pq = (try root_signing.loadPqIdentity(a, io, path, disk.root_incarnation)).?;
            defer std.crypto.secureZero(u8, &pq.seed);
            destination.* = .{
                .node_id = node,
                .store_id = node + 100,
                .root_incarnation = disk.root_incarnation,
                .public_key = disk.public_key,
                .pq_key_id = pq.key_id,
            };
        }
        try std.testing.expectEqual(target_voters.len, parsed.value.len);
        try readiness.verifyAll(plan, expected, &enrolled, parsed.value);
        try std.testing.expectError(error.IncompleteReturnReadiness, readiness.verifyAll(plan, expected, &enrolled, parsed.value[1..]));
        var crossed: [target_voters.len]readiness.Receipt = parsed.value[0..target_voters.len].*;
        crossed[1] = crossed[0];
        try std.testing.expectError(error.ConflictingReturnReadiness, readiness.verifyAll(plan, expected, &enrolled, &crossed));
        crossed[1] = parsed.value[1];
        crossed[1].proof.mldsa87[0] = '!';
        try std.testing.expectError(error.InvalidReturnReadinessSignature, readiness.verifyAll(plan, expected, &enrolled, &crossed));
        crossed[1] = parsed.value[1];
        crossed[1].proof.signature[0] ^= 1;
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
        _ = server.write_source.withReplicatedBatcher(server.replicatedBatcher());
        _ = server.read_source.withLocalReadSource(leader.owner.owner.readSource());
        _ = ingress.write_source.withReplicatedBatcher(ingress.replicatedBatcher());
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
        leader_cfg.routed_raft_batch_writer = server.routedBatchWriter();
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
        const unauthenticated_uri = try std.fmt.allocPrint(a, "{s}/internal/v1/groups/{d}/tables/docs/batch-identified-v2", .{ leader_uri, group });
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
            try self.machine.stageNativeRaftReturn(node, .{}, binding, draft.plan, auth, seals, draft.image(), draft.receipts, null);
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

        fn retrySnapshotWithDurableSuffix(self: *@This(), io: std.Io, catalog: CatalogSource, draft: *const ReturnDraft, auth: Handoff.Authorization, expected: ?[]const u8) !void {
            const cut = draft.plan.cut;
            const through = self.durable().completedAppliedIndex();
            const entries = try self.durable().storage().entries(a, cut + 1, through + 1, 0);
            defer raft_engine.core.types.freeEntries(a, entries);
            try std.testing.expectEqual(through - cut, entries.len);
            self.close();
            try self.initApply(io, catalog);
            defer self.deinitApply();
            var projection = try ApplyStore.init(a, .{ .root_dir = self.root.?, .native_source_delegate = true, .context = self.owner.context.handle });
            defer projection.deinit();
            projection.native_snapshot_delegate = self.machine.nativeSnapshotDelegate();
            self.machine.topology_apply_store = &projection;
            const prepared = try @import("data/native_raft_return.zig").derive(a, draft.plan, auth.plan_digest, draft.image(), draft.receipts);
            defer prepared.deinit(a);
            const bytes = prepared.image.bytes;
            try std.testing.expectEqual(through, (try projection.latestBatch(group)).?.commit_index);
            {
                // A matching projection alone cannot prove the primary was
                // installed. Keep the old generation and reject the retry.
                const primary = try app.metadata.groupDbPathFromReplicaRoot(a, self.root.?, group);
                defer a.free(primary);
                const name = @import("antfly_local_sources").storage_db_native_backup_origin.Installation.file_name;
                const dir = try std.Io.Dir.cwd().openDir(io, primary, .{});
                defer dir.close(io);
                try dir.rename(name, dir, "held-origin", io);
                defer dir.rename("held-origin", dir, name, io) catch unreachable;
                try std.testing.expectError(error.InvalidSnapshot, self.machine.write_source.installNativeRaftSnapshotGroupLocal(a, projection.handle.?, group, cut, bytes));
            }
            var machine: app.raft.state_machine.DataStateMachine = .{
                .alloc = a,
                .applied_sink = app.raft.state_machine.noopAppliedIndexSink(),
                .snapshot_builder = @import("raft/managed_host.zig").dataApplySnapshotBuilder(&projection),
                .delegate = self.machine.stateMachine(),
            };
            const state = machine.stateMachine();
            try state.applyReady(group, .{ .metadata = .{ .index = cut, .term = prepared.term }, .data = @constCast(bytes) }, &.{}, &.{});
            // The production apply lane retains a Ready while the writer
            // reopens. Replay the identical durable suffix, including any
            // entries admitted before the temporary deferral.
            const started = std.Io.Clock.now(.awake, io);
            while (true) {
                state.applyReady(group, null, entries, &.{}) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        if (started.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() >= 5000) return err;
                        try io.sleep(.fromMilliseconds(10), .awake);
                        continue;
                    },
                    else => return err,
                };
                break;
            }
            try std.testing.expectEqual(through, (try projection.latestBatch(group)).?.commit_index);
            if (expected) |json| return self.expectRow(json);
            try std.testing.expect((try self.owner.owner.readSource().lookupGroupLocal(a, group, binding.table, "doc", .{}, .read_index)) == null);
        }

        fn expectReplay(self: *@This(), canonical: []const u8, index: u64) !void {
            const before = try self.durable().storage().lastIndex();
            const history: app.raft.Host.ReturnedHistory = .{ .host = self.host(), .group = group, .id = return_request };
            var client: app.db.types.mutation_admission.ReceiptResolver = .{ .fingerprint = app.db.types.mutation_admission.fingerprintOf(canonical), .submission = null };
            const replay = try client.resolve(.sealed, history) orelse return error.MissingReturnReceipt;
            try std.testing.expectEqual(index, replay);
            var write: [1]app.db.types.BatchWrite = undefined;
            const changed = try raft_batch.encodeIdentifiedRows(a, binding.table, batch("{\"count\":99}", &write));
            defer a.free(changed);
            client.fingerprint = app.db.types.mutation_admission.fingerprintOf(changed);
            try std.testing.expectError(error.RequestConflict, client.resolve(.sealed, history));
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
    const mounted = @import("data/quepaxa_table.zig");
    const protocol = @import("common/data_raft_protocol.zig");
    // A released OCR reader cannot certify five-voter graph transfers.
    try std.testing.expectEqual(@as(u16, 83), protocol.batch_ocr_recovery_protocol_version);
    try std.testing.expectEqual(@as(u16, 84), protocol.batch_visual_description_protocol_version);
    try std.testing.expectEqual(@as(u16, 85), protocol.batch_caption_selection_protocol_version);
    try std.testing.expectEqual(@as(u16, 86), protocol.batch_content_aware_ocr_protocol_version);
    try std.testing.expect(protocol.quepaxa_five_voter_merge_decoder_version > protocol.batch_content_aware_ocr_protocol_version);
    try std.testing.expect(mounted.five_voter_successor_decoder_version > protocol.quepaxa_five_voter_merge_decoder_version);
    try std.testing.expect(mounted.decoder_version >= protocol.batch_online_merge_history_protocol_version);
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
    try std.testing.expectEqual(@as(u16, 86), protocol.batch_content_aware_ocr_protocol_version);
    // An OCR catalog cannot lower the decoder floor of its ordered publication.
    request.bind_context_artifact_output = true;
    try std.testing.expectEqual(protocol.batch_context_artifact_output_binding_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    request.record_context_artifact_audience = true;
    try std.testing.expectEqual(protocol.batch_context_artifact_audience_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    request.bind_context_artifact_output = false;
    request.record_context_artifact_audience = false;
    const preserved =
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":true,"preserve_from":"units_v1"}}}
    ;
    const migrating = try catalog.serializeCatalog(a, &.{.{ .name = "literal", .kind = .asset, .source_field = "pdf", .producer_json = preserved }});
    defer a.free(migrating);
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, .{ .enrichments = migrating }, previous, 15);
    try std.testing.expectEqual(inventory.retained_literal_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_retained_literal_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    try std.testing.expectEqual(@as(u16, 104), protocol.batch_retained_literal_protocol_version);
    const multi =
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":true,"preserve_from":"units_v1","compare_with":["units_v2"]}}}
    ;
    const parallel_refs = try catalog.serializeCatalog(a, &.{.{ .name = "literal", .kind = .asset, .source_field = "pdf", .producer_json = multi }});
    defer a.free(parallel_refs);
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, .{ .enrichments = parallel_refs }, previous, 15);
    try std.testing.expectEqual(inventory.multi_literal_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_multi_literal_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    try std.testing.expectEqual(@as(u16, 105), protocol.batch_multi_literal_protocol_version);
    try std.testing.expectEqual(inventory.model_rotation_protocol, protocol.model_rotation_protocol);
    try std.testing.expectEqual(inventory.ordered_repair_protocol, protocol.ordered_repair_protocol);
    try std.testing.expectEqual(inventory.max_effect_protocol, protocol.artifact_effect_protocol);
    const shared = runtime.DataServer.sharedBatchRequirements;
    const raft = runtime.DataServer.raftBatchRequirements;
    try std.testing.expectEqual(null, (try shared(a, request)).artifact_reader);
    request.artifact_catalog.?.binding.effect_protocol = inventory.model_rotation_protocol;
    const types = sources.storage_db_types;
    try std.testing.expect(types.installsCatalogEffectProtocol(request, protocol.model_rotation_protocol));
    const model = (try shared(a, request)).artifact_reader.?;
    try std.testing.expectEqual(inventory.model_rotation_protocol, @backingInt(model));
    try std.testing.expectEqual(model, (try raft(a, request)).artifact_reader.?);
    try std.testing.expectEqual(mounted.model_rotation_capability, mounted.artifactReaderCapabilities(model));
    try std.testing.expect(!types.requiresOrderedRepairReader(request));
    request.artifact_catalog.?.binding.effect_protocol = inventory.ordered_repair_protocol;
    const repair = (try shared(a, request)).artifact_reader.?;
    try std.testing.expectEqual(inventory.max_effect_protocol, @backingInt(repair));
    try std.testing.expectEqual(repair, (try raft(a, request)).artifact_reader.?);
    try std.testing.expectEqual(mounted.model_rotation_capability | mounted.ordered_repair_capability, mounted.artifactReaderCapabilities(repair));
    try std.testing.expect(types.requiresOrderedRepairReader(request));
    try std.testing.expect(types.installsCatalogEffectProtocol(request, protocol.artifact_effect_protocol));
    const copy: types.BatchRequest = .{ .merge_checkpoint = .{
        .kind = .begin_copy,
        .transition_id = 7,
        .donor_group_id = 2,
        .receiver_group_id = 4,
        .receiver_base_start = "m",
        .receiver_base_end = "z",
        .merged_start = "a",
        .merged_end = "z",
        .page_source = .{
            .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
            .pin_digest = @splat(1),
            .applied_index = 9,
            .retention = .{ .epoch = 1, .after_sequence = 1 },
            .artifact_catalog = request.artifact_catalog.?.binding,
        },
    } };
    try std.testing.expect(types.installsCatalogEffectProtocol(copy, protocol.artifact_effect_protocol));
    try std.testing.expectEqual(repair, (try shared(a, copy)).artifact_reader.?);
    try std.testing.expectEqual(repair, (try raft(a, copy)).artifact_reader.?);
    const page: types.BatchRequest = .{ .merge_page = .{
        .source = copy.merge_checkpoint.?.page_source.?,
        .sequence = 1,
        .phase = .rows,
        .exhausted = false,
        .digest = @splat(0),
    } };
    try std.testing.expect(!types.installsCatalogEffectProtocol(page, protocol.artifact_effect_protocol));
    try std.testing.expectEqual(null, (try shared(a, page)).artifact_reader);
    try std.testing.expectEqual(null, (try raft(a, page)).artifact_reader);
    try std.testing.expect(types.requiresModelRotationReader(page));
    try std.testing.expect(types.requiresOrderedRepairReader(page));
    request.artifact_catalog.?.binding.effect_protocol = inventory.multi_literal_protocol;
    try std.testing.expectEqual(@as(u16, 106), protocol.batch_context_artifact_output_binding_protocol_version);
    // Combined requests must retain the higher authorization floor.
    request.record_context_artifact_audience = true;
    try std.testing.expectEqual(protocol.batch_context_artifact_audience_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
}
