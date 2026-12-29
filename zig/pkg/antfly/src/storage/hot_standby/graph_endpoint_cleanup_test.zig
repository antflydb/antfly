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
const engine = @import("antfly_local_sources").storage_db_db;
const DB = engine.DB;
const OpenOptions = engine.OpenOptions;
const TestDirectory = @import("antfly_local_sources").common_test_directory.TestDirectory;
const internal_keys = @import("antfly_local_sources").storage_internal_keys;
const docstore_mod = @import("antfly_local_sources").storage_docstore;
const ha_primary_mod = @import("../../replication/hot_standby/primary.zig");
const ha_public_gate_state_mod = @import("public_gate_state.zig");
const ha_effects_mod = @import("antfly_local_sources").storage_db_replication_effects;
const replication_effects_mod = ha_effects_mod;
const ha_replication_record_mod = @import("antfly_local_sources").storage_db_replication_record;
const replication_ingress = @import("antfly_local_sources").storage_db_replication_ingress;
const publisher_adapter = @import("db_commit.zig");

test "storage.hot_standby statement audience primary effects stop a newly attached old reader" {
    const a = std.testing.allocator;
    const api = @import("../../replication/hot_standby/replication_api.zig");
    const store = @import("antfly_local_sources").storage_db_enrichment_context_dependency_store;
    const effect = ha_effects_mod.primary_effect;
    const journal = @import("antfly_local_sources").storage_db_derived_change_journal;
    var log_dir = try TestDirectory.init("ha-statement-log");
    defer log_dir.cleanup();
    var slots_dir = try TestDirectory.init("ha-statement-slots");
    defer slots_dir.cleanup();
    var stream = try ha_primary_mod.Primary.open(a, log_dir.path().ptr, slots_dir.path().ptr, .{
        .cluster_id = 200,
        .shard_id = 3,
        .table_id = 9,
        .timeline_id = 1,
        .epoch = 1,
    }, .{});
    defer stream.close();
    const replay = try journal.encodeRecord(a, .{ .sequence = 7, .changed_artifact_keys = &.{"summary"} });
    defer a.free(replay);
    const prefix = store.publication_audience_prefix ++ "summary\x00\x00";
    const plain = try effect.encodeAlloc(a, &[_]effect.Write{.{ .key = prefix ++ "srv:9", .value = "" }}, &.{}, replay);
    defer a.free(plain);
    const covered = try effect.encodeAlloc(a, &[_]effect.Write{.{ .key = prefix ++ "covered:v1:srv:9", .value = "" }}, &.{}, replay);
    defer a.free(covered);
    const append = @import("effects.zig").appendEncodedDerivedChangeRecord;
    const first = try append(&stream, plain, .{ .table_id = 9, .shard_id = 3 });
    const next = try append(&stream, covered, .{ .table_id = 9, .shard_id = 3 });
    try stream.createSlot("late", 0);
    var request: api.StartReplicationRequest = .{ .slot_name = "late", .from_lsn = first, .artifact_journal_format = api.ordered_repair_reader };
    var old = try api.startReplication(a, &stream, request);
    defer old.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), old.records.len);
    try std.testing.expectEqual(next, old.next_lsn);
    try std.testing.expect(!old.end_of_wal);
    request.from_lsn = next;
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(a, &stream, request));
    request.artifact_journal_format = api.context_statement_audience_reader;
    var current = try api.startReplication(a, &stream, request);
    defer current.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), current.records.len);
    const record = try ha_replication_record_mod.decode(current.records[0].encoded);
    try std.testing.expectEqualSlices(u8, covered, record.payload);
}

test "storage.hot_standby DAG control records require qualified journal readers" {
    const alloc = std.testing.allocator;
    const api = @import("../../replication/hot_standby/replication_api.zig");
    var primary_dir = try TestDirectory.init("ha-dag-fence-primary");
    defer primary_dir.cleanup();
    var replica_dir = try TestDirectory.init("ha-dag-fence-replica");
    defer replica_dir.cleanup();
    var log_dir = try TestDirectory.init("ha-dag-fence-log");
    defer log_dir.cleanup();
    var slots_dir = try TestDirectory.init("ha-dag-fence-slots");
    defer slots_dir.cleanup();
    var stream = try ha_primary_mod.Primary.open(alloc, log_dir.path().ptr, slots_dir.path().ptr, .{
        .cluster_id = 200,
        .shard_id = 3,
        .table_id = 9,
        .timeline_id = 1,
        .epoch = 1,
    }, .{});
    defer stream.close();
    try stream.createSlot("standby-a", 0);

    const options: OpenOptions = .{
        .identity_namespace = .{ .table_id = 9, .shard_id = 3, .range_id = 3 },
        .start_optional_runtimes = false,
        .start_index_workers = false,
        .start_independent_maintenance = false,
    };
    var primary = try DB.open(alloc, primary_dir.path(), options);
    defer primary.close();
    var replica = try DB.open(alloc, replica_dir.path(), options);
    defer replica.close();
    primary.local_execution.replication_async_batch_mirror = publisher_adapter.bindMirror(&stream, .{});
    defer primary.local_execution.replication_async_batch_mirror = null;
    const ns = @import("antfly_local_sources").storage_db_online_source_contract.namespaceBytes(options.identity_namespace.?);
    const entry: @import("antfly_local_sources").storage_db_types.OrderedApplyReceipt = .{ .term = 2, .index = 7 };
    try primary.applyOrderedCommittedMutation(.{ .dag_source_fence = .{
        .namespace = ns,
        .action = .acquire,
        .fence = .{ .activation = @splat(2), .snapshot = @splat(3) },
    } }, entry, false);

    var fetch: api.StartReplicationRequest = .{
        .slot_name = "standby-a",
        .from_lsn = 1,
        .artifact_journal_format = api.artifact_upload_journal_reader,
    };
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(alloc, &stream, fetch));
    fetch.artifact_journal_format = api.artifact_journal_format;
    var response = try api.startReplication(alloc, &stream, fetch);
    defer response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), response.records.len);
    const record = try ha_replication_record_mod.decode(response.records[0].encoded);
    try replication_ingress.applyRecord(&replica, record);
    try std.testing.expectEqual(entry.term, (try replica.orderedApplyReceipt()).?.term);
    try std.testing.expectEqual(entry.index, (try replica.orderedApplyReceipt()).?.index);
    try std.testing.expectEqual(record.lsn, try replica.replicationAppliedSequence());

    const resolution = try ha_effects_mod.encodeDagPublicationResolutionAlloc(alloc, .{
        .entry = .{ .term = 2, .index = 9 },
        .owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(4), .admission_digest = @splat(5), .expires_at_unix_ns = 200 },
        .seal = .{
            .upload = .{ .namespace = ns, .digest = @splat(6), .root = @splat(7), .created_index = 5 },
            .source_binding_digest = @splat(8),
        },
        .outcome = .aborted,
        .commit_version = 100,
        .resolved_participant = null,
        .acceptances = &.{},
    });
    defer alloc.free(resolution);
    const terminal_lsn = try @import("effects.zig").appendEncodedBatchMutationRequest(&stream, resolution, .{ .table_id = 9, .shard_id = 3 });
    fetch.from_lsn = terminal_lsn;
    fetch.artifact_journal_format = replication_effects_mod.dag_publication_activation_journal_version;
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(alloc, &stream, fetch));
    fetch.artifact_journal_format = api.dag_publication_resolution_journal_reader;
    var terminal_response = try api.startReplication(alloc, &stream, fetch);
    defer terminal_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), terminal_response.records.len);
    const terminal_record = try ha_replication_record_mod.decode(terminal_response.records[0].encoded);
    try std.testing.expectEqualSlices(u8, resolution, terminal_record.payload);

    const abort = try ha_effects_mod.encodeDagPublicationPresealAbortAlloc(alloc, .{
        .entry = .{ .term = 2, .index = 10 },
        .owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(4), .admission_digest = @splat(5), .expires_at_unix_ns = 200 },
        .upload = .{ .namespace = ns, .digest = @splat(6), .root = @splat(7), .created_index = 8 },
        .commit_version = 101,
        .resolved_participant = "source",
    });
    defer alloc.free(abort);
    fetch.from_lsn = try @import("effects.zig").appendEncodedBatchMutationRequest(&stream, abort, .{ .table_id = 9, .shard_id = 3 });
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(alloc, &stream, fetch));
    fetch.artifact_journal_format = api.dag_publication_preseal_abort_journal_reader;
    var cleanup_response = try api.startReplication(alloc, &stream, fetch);
    defer cleanup_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), cleanup_response.records.len);
    const cleanup_record = try ha_replication_record_mod.decode(cleanup_response.records[0].encoded);
    try std.testing.expectEqualSlices(u8, abort, cleanup_record.payload);

    const activation = try ha_effects_mod.encodeDagAuthorityActivationAlloc(alloc, .{
        .entry = .{ .term = 2, .index = 11 },
        .owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(4), .admission_digest = @splat(5), .expires_at_unix_ns = 200 },
        .namespace = options.identity_namespace.?,
        .transaction = @splat(7),
        .seal = null,
        .vote_digest = @splat(8),
    });
    defer alloc.free(activation);
    fetch.from_lsn = try @import("effects.zig").appendEncodedBatchMutationRequest(&stream, activation, .{ .table_id = 9, .shard_id = 3 });
    fetch.artifact_journal_format = api.dag_authority_vote_journal_reader;
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(alloc, &stream, fetch));
    fetch.artifact_journal_format = api.dag_authority_activation_journal_reader;
    var activation_response = try api.startReplication(alloc, &stream, fetch);
    defer activation_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), activation_response.records.len);
    const activation_record = try ha_replication_record_mod.decode(activation_response.records[0].encoded);
    try std.testing.expectEqualSlices(u8, activation, activation_record.payload);

    const authority_terminal = try ha_effects_mod.encodeDagAuthorityTerminalAlloc(alloc, .{
        .entry = .{ .term = 2, .index = 12 },
        .owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(4), .admission_digest = @splat(5), .expires_at_unix_ns = 200 },
        .namespace = options.identity_namespace.?,
        .transaction = @splat(7),
        .outcome = .committed,
        .commit_version = 102,
        .resolved_participant = "authority",
        .vote_digest = @splat(8),
    });
    defer alloc.free(authority_terminal);
    fetch.from_lsn = try @import("effects.zig").appendEncodedBatchMutationRequest(&stream, authority_terminal, .{ .table_id = 9, .shard_id = 3 });
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(alloc, &stream, fetch));
    fetch.artifact_journal_format = api.dag_authority_terminal_journal_reader;
    var authority_response = try api.startReplication(alloc, &stream, fetch);
    defer authority_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), authority_response.records.len);
    const authority_record = try ha_replication_record_mod.decode(authority_response.records[0].encoded);
    try std.testing.expectEqualSlices(u8, authority_terminal, authority_record.payload);

    const release = try ha_effects_mod.encodeDagReceiptReleaseAlloc(alloc, .{
        .entry = .{ .term = 2, .index = 13 },
        .owner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(4), .admission_digest = @splat(5), .expires_at_unix_ns = 200 },
        .namespace = options.identity_namespace.?,
        .transaction = @splat(7),
        .commit_version = 102,
        .scope = .{ .authority = @splat(8) },
        .participants = &.{"authority"},
    });
    defer alloc.free(release);
    fetch.from_lsn = try @import("effects.zig").appendEncodedBatchMutationRequest(&stream, release, .{ .table_id = 9, .shard_id = 3 });
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(alloc, &stream, fetch));
    fetch.artifact_journal_format = api.dag_receipt_release_journal_reader;
    var release_response = try api.startReplication(alloc, &stream, fetch);
    defer release_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), release_response.records.len);
    const release_record = try ha_replication_record_mod.decode(release_response.records[0].encoded);
    try std.testing.expectEqualSlices(u8, release, release_record.payload);

    const graph_begin = try ha_effects_mod.encodeArtifactPublicationTransportMutationRequestAlloc(alloc, .{
        .artifact_publication_transport = .{
            .action = .begin,
            .namespace = ns,
            .publication_digest = @splat(11),
            .command_digest = @splat(11),
            .encoded_len = 12,
            .chunk_hashes = &.{@splat(12)},
            .standby_journal = true,
            .graph_journal = true,
        },
    }, .{ .term = 2, .index = 14 });
    defer alloc.free(graph_begin);
    fetch.from_lsn = try @import("effects.zig").appendEncodedBatchMutationRequest(&stream, graph_begin, .{ .table_id = 9, .shard_id = 3 });
    try std.testing.expectError(error.ArtifactJournalFormatUpgradeRequired, api.startReplication(alloc, &stream, fetch));
    fetch.artifact_journal_format = api.graph_upload_begin_journal_reader;
    var begin_response = try api.startReplication(alloc, &stream, fetch);
    defer begin_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), begin_response.records.len);
    const begin_record = try ha_replication_record_mod.decode(begin_response.records[0].encoded);
    try std.testing.expectEqualSlices(u8, graph_begin, begin_record.payload);
}

test "db graph endpoint cleanup pages HA mirrors exact effects across directory progress" {
    const alloc = std.testing.allocator;
    for ([_]bool{ false, true }) |sync_mirror| {
        var primary_dir = try TestDirectory.init("ha-cleanup-primary");
        defer primary_dir.cleanup();
        var replica_dir = try TestDirectory.init("ha-cleanup-replica");
        defer replica_dir.cleanup();
        var log_dir = try TestDirectory.init("ha-cleanup-log");
        defer log_dir.cleanup();
        var slots_dir = try TestDirectory.init("ha-cleanup-slots");
        defer slots_dir.cleanup();
        var stream = try ha_primary_mod.Primary.open(alloc, log_dir.path().ptr, slots_dir.path().ptr, .{ .cluster_id = 200, .shard_id = 3, .table_id = 9, .timeline_id = 1, .epoch = 1 }, .{});
        defer stream.close();
        var primary = try DB.open(alloc, primary_dir.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
        defer primary.close();
        var replica = try DB.open(alloc, replica_dir.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
        defer replica.close();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        const rows = try scratch.alloc(docstore_mod.KVPair, 300);
        for (rows, 0..) |*row, i| row.* = .{ .key = try std.fmt.allocPrint(scratch, "doc:{d}", .{i}), .value = "{}" };
        const job = try internal_keys.graphEndpointCleanupKeyAlloc(scratch, "hub");
        for ([_]*DB{ &primary, &replica }) |db| {
            try db.core.store.putBatch(rows, &.{});
            try db.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}" });
            try db.batch(.{ .graph_writes = &.{.{ .index_name = "g", .source = "a", .target = "hub", .edge_type = "R" }}, .sync_level = .full_index });
            try db.core.store.put(job, "hub");
        }
        // A base restore or physical rewrite can leave the standby's local
        // incoming directory incomplete. It must not spend this HA command
        // rebuilding a page instead of applying the primary's retirements.
        try replica.core.store.invalidateGraphDirectories();
        const Wait = struct {
            fn wait(_: *anyopaque, active_ptr: *anyopaque, target: u64, _: ha_primary_mod.SyncPolicy) !void {
                const active: *ha_primary_mod.Primary = @ptrCast(@alignCast(active_ptr));
                try active.standbyStatusUpdate("standby-a", active.identity.timeline_id, target, target);
            }
        };
        var wait_ctx: u8 = 0;
        const names = [_][]const u8{"standby-a"};
        if (sync_mirror) try stream.createSlot("standby-a", 0);
        var last_lsn = @import("antfly_platform").atomic.Value(u64).init(0);
        primary.local_execution.replication_async_batch_mirror = publisher_adapter.bindMirror(&stream, .{
            .last_lsn = &last_lsn,
            .sync_policy = if (sync_mirror) .{ .mode = .remote_apply, .standby_names = &names, .failure_policy = .block } else .{},
            .sync_wait_ctx = &wait_ctx,
            .sync_wait_fn = Wait.wait,
        });
        try std.testing.expect(try engine.test_support.runStandaloneGraphEndpointCleanupStep(&primary));
        var entry = (try stream.log.entryAt(alloc, last_lsn.load(.acquire))).?;
        defer entry.deinit(alloc);
        var decoded = try ha_effects_mod.decodeBatchMutationRequest(alloc, entry.record);
        defer decoded.deinit();
        try std.testing.expect(decoded.value.request.graph_endpoint_cleanup);
        try std.testing.expect(decoded.value.request.graph_endpoint_cleanup_planned);
        try std.testing.expectEqual(@as(usize, 1), decoded.value.request.graph_deletes.len);
        try std.testing.expectEqual(@as(usize, 1), decoded.value.request.deletes.len);
        try replication_ingress.applyRecord(&replica, entry.record);
        try std.testing.expect(!try primary.core.store.hasGraphEndpointCleanup());
        try std.testing.expect(!try replica.core.store.hasGraphEndpointCleanup());
        // Exact retirement is authoritative even before directory repair and
        // derived replay. Duplicate delivery cannot consume another page.
        const artifact = try internal_keys.graphRelationshipArtifactKeyAlloc(scratch, "a", "g", "R", "hub", "a", "");
        for ([_]*DB{ &primary, &replica }) |db| try std.testing.expect(try db.core.store.graphRelationshipRetired(artifact));
        try replication_ingress.applyRecord(&replica, entry.record);
        try std.testing.expectEqual(entry.record.lsn, try replica.replicationAppliedSequence());
    }
}

test "db graph endpoint cleanup pages HA denied owners reopen and replay without local planning" {
    const alloc = std.testing.allocator;
    for ([_]ha_public_gate_state_mod.Role{ .standby, .transitioning, .fenced_primary }) |role| {
        var directory = try TestDirectory.init("ha-cleanup-authority");
        defer directory.cleanup();
        const job = try internal_keys.graphEndpointCleanupKeyAlloc(alloc, "hub");
        defer alloc.free(job);
        {
            var db = try DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
            defer db.close();
            try db.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}" });
            try db.batch(.{ .graph_writes = &.{.{ .index_name = "g", .source = "a", .target = "hub", .edge_type = "R" }}, .sync_level = .full_index });
            // An HA endpoint deletion may be durable at shutdown while its
            // exact cleanup page is still in flight from the primary.
            try db.core.store.put(job, "hub");
            try db.core.store.invalidateGraphDirectories();
        }
        var gate: ha_public_gate_state_mod.State = .{};
        gate.role.store(@backingInt(role), .release);
        var reopened = try DB.open(alloc, directory.path(), .{ .replication_write_gate = .{ .shared = .{ .state = gate.storageWriteState() } }, .start_optional_runtimes = false, .start_index_workers = false });
        defer reopened.close();
        try std.testing.expect(try reopened.core.store.hasGraphEndpointCleanup());
        try std.testing.expect(!try engine.test_support.drainStandaloneGraphEndpointCleanup(&reopened));
        try std.testing.expect(!try engine.test_support.runStandaloneGraphEndpointCleanupStep(&reopened));
        try std.testing.expect((try reopened.prepareGraphEndpointCleanupBatch(alloc)) == null);
        const reset = try reopened.core.store.get(alloc, internal_keys.graph_directory_reset_key);
        defer alloc.free(reset);
        try std.testing.expectEqualSlices(u8, &.{0}, reset);
        const payload = try replication_effects_mod.encodeBatchMutationRequestAlloc(alloc, .{ .graph_endpoint_cleanup = true, .graph_endpoint_cleanup_planned = true, .graph_endpoint_cleanup_guards = &.{.{ .endpoint = "hub", .generation = 0 }}, .graph_deletes = &.{.{ .index_name = "g", .source = "a", .target = "hub", .edge_type = "R" }}, .deletes = &.{job}, .sync_level = .write });
        defer alloc.free(payload);
        const record: ha_replication_record_mod.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = payload };
        try replication_ingress.applyRecord(&reopened, record);
        try std.testing.expect(!try reopened.core.store.hasGraphEndpointCleanup());
        try std.testing.expectEqual(@as(u64, 1), try reopened.replicationAppliedSequence());
        const artifact = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "a", "g", "R", "hub", "a", "");
        defer alloc.free(artifact);
        try std.testing.expect(try reopened.core.store.graphRelationshipRetired(artifact));
        // Idle directory backfill is subject to the same authority gate.
        try std.testing.expect(!try engine.test_support.runStandaloneGraphEndpointCleanupStep(&reopened));
        try std.testing.expect((try reopened.prepareGraphEndpointCleanupBatch(alloc)) == null);
        try std.testing.expect(!try reopened.core.store.graphIncomingDirectoryReady());
    }
}

test "db graph endpoint cleanup pages HA promotion requires fresh owner generation" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("ha-cleanup-promotion");
    defer directory.cleanup();
    var log_dir = try TestDirectory.init("ha-cleanup-promotion-log");
    defer log_dir.cleanup();
    var slots_dir = try TestDirectory.init("ha-cleanup-promotion-slots");
    defer slots_dir.cleanup();
    var stream = try ha_primary_mod.Primary.open(alloc, log_dir.path().ptr, slots_dir.path().ptr, .{ .cluster_id = 200, .shard_id = 3, .table_id = 9, .timeline_id = 1, .epoch = 1 }, .{});
    defer stream.close();
    {
        var db = try DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
        defer db.close();
        const job = try internal_keys.graphEndpointCleanupKeyAlloc(alloc, "hub");
        defer alloc.free(job);
        try db.core.store.put(job, "hub");
    }
    var gate: ha_public_gate_state_mod.State = .{};
    gate.role.store(@backingInt(ha_public_gate_state_mod.Role.standby), .release);
    const opts: OpenOptions = .{ .replication_write_gate = .{ .shared = .{ .state = gate.storageWriteState() } }, .start_optional_runtimes = false, .start_index_workers = false };
    {
        var old_owner = try DB.open(alloc, directory.path(), opts);
        defer old_owner.close();
        gate.publishPrimary(&stream, false);
        try std.testing.expect(!try engine.test_support.drainStandaloneGraphEndpointCleanup(&old_owner));
        try std.testing.expect(!try engine.test_support.runStandaloneGraphEndpointCleanupStep(&old_owner));
        try std.testing.expect((try old_owner.prepareGraphEndpointCleanupBatch(alloc)) == null);
        try std.testing.expect(try old_owner.core.store.hasGraphEndpointCleanup());
    }
    var primary_opts = opts;
    primary_opts.replication_async_batch_mirror = publisher_adapter.bindMirror(&stream, .{});
    var primary = try DB.open(alloc, directory.path(), primary_opts);
    defer primary.close();
    try std.testing.expect(!try primary.core.store.hasGraphEndpointCleanup());
    var entry = (try stream.log.entryAt(alloc, stream.lastLsn())).?;
    defer entry.deinit(alloc);
    var decoded = try ha_effects_mod.decodeBatchMutationRequest(alloc, entry.record);
    defer decoded.deinit();
    try std.testing.expect(decoded.value.request.graph_endpoint_cleanup_planned);
    try std.testing.expectEqual(@as(usize, 1), decoded.value.request.deletes.len);
}

test "db graph owner revival HA mirrors bounded checkpoints across restart and directory progress" {
    const alloc = std.testing.allocator;
    var primary_dir = try TestDirectory.init("ha-owner-primary");
    defer primary_dir.cleanup();
    var replica_dir = try TestDirectory.init("ha-owner-replica");
    defer replica_dir.cleanup();
    var log_dir = try TestDirectory.init("ha-owner-log");
    defer log_dir.cleanup();
    var slots_dir = try TestDirectory.init("ha-owner-slots");
    defer slots_dir.cleanup();
    var stream = try ha_primary_mod.Primary.open(alloc, log_dir.path().ptr, slots_dir.path().ptr, .{ .cluster_id = 200, .shard_id = 3, .table_id = 9, .timeline_id = 1, .epoch = 1 }, .{});
    defer stream.close();
    const options: OpenOptions = .{ .start_optional_runtimes = false, .start_index_workers = false };
    var primary = try DB.open(alloc, primary_dir.path(), options);
    defer primary.close();
    var replica = try DB.open(alloc, replica_dir.path(), options);
    defer replica.close();
    const contract = @import("antfly_local_sources").storage_graph_cleanup_contract;
    const artifact = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "owner", "g", "R", "b", "owner", "id");
    defer alloc.free(artifact);
    const marker = try internal_keys.graphRetirementKeyAlloc(alloc, artifact);
    defer alloc.free(marker);
    const job = try contract.ownerJobKeyAlloc(alloc, "owner");
    defer alloc.free(job);
    const value = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = "owner", .generation = 7 });
    defer alloc.free(value);
    for ([_]*DB{ &primary, &replica }) |db| {
        try db.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}" });
        try db.core.store.put(marker, "1");
        try db.core.store.put(job, value);
        try db.core.store.ensureGraphIncomingDirectory();
    }
    try replica.core.store.invalidateGraphDirectories();
    var last_lsn = @import("antfly_platform").atomic.Value(u64).init(0);
    primary.local_execution.replication_async_batch_mirror = publisher_adapter.bindMirror(&stream, .{ .last_lsn = &last_lsn });
    var gate: ha_public_gate_state_mod.State = .{};
    gate.role.store(@backingInt(ha_public_gate_state_mod.Role.standby), .release);
    const replica_options: OpenOptions = .{ .replication_write_gate = .{ .shared = .{ .state = gate.storageWriteState() } }, .start_optional_runtimes = false, .start_index_workers = false };
    replica.local_execution.replication_write_gate = replica_options.replication_write_gate;
    var pages: usize = 0;
    while (try primary.core.store.hasGraphEndpointCleanup()) {
        try std.testing.expect(pages < 4);
        try std.testing.expect(try engine.test_support.runStandaloneGraphEndpointCleanupStep(&primary));
        var entry = (try stream.log.entryAt(alloc, last_lsn.load(.acquire))).?;
        defer entry.deinit(alloc);
        var decoded = try ha_effects_mod.decodeBatchMutationRequest(alloc, entry.record);
        defer decoded.deinit();
        try std.testing.expect(decoded.value.request.graph_endpoint_cleanup_guards[0].kind == .owner_replay);
        try replication_ingress.applyRecord(&replica, entry.record);
        try replication_ingress.applyRecord(&replica, entry.record);
        pages += 1;
        if (pages == 1) {
            replica.close();
            replica = try DB.open(alloc, replica_dir.path(), replica_options);
            try std.testing.expect(try replica.core.store.hasGraphEndpointCleanup());
            try std.testing.expect(!try engine.test_support.runStandaloneGraphEndpointCleanupStep(&replica));
        }
    }
    try std.testing.expectEqual(@as(usize, 4), pages);
    try std.testing.expect(!try replica.core.store.hasGraphEndpointCleanup());
    try std.testing.expectError(error.NotFound, primary.core.store.get(alloc, marker));
    try std.testing.expectError(error.NotFound, replica.core.store.get(alloc, marker));
}
