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

test "storage.hot_standby generated DAG journal seals a cold replica before promotion and exact-fork rejoin" {
    const local = @import("antfly_local_sources");
    const api = @import("../../replication/hot_standby/replication_api.zig");
    const standby_mod = @import("../../replication/hot_standby/standby.zig");
    const fencing = @import("../../replication/hot_standby/fencing.zig");
    const rejoin = @import("../../replication/hot_standby/rejoin.zig");
    const ReplicationLog = @import("replication_log.zig").ReplicationLog;
    const transport = local.storage_db_artifact_publication_transport;
    const publication = local.storage_db_artifact_publication;
    const effects = local.storage_db_dag_graph_effects;
    const types = local.storage_db_types;
    const ns = local.storage_db_online_source_contract.namespaceBytes;
    const a = std.testing.allocator;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const arena = scratch.allocator();
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", arena);
    const Paths = struct {
        fn child(alloc: std.mem.Allocator, root: []const u8, name: []const u8) ![:0]const u8 {
            return std.fmt.allocPrintSentinel(alloc, "{s}/{s}", .{ root, name }, 0);
        }
    };
    const source_path = try Paths.child(arena, base, "source");
    const replica_path = try Paths.child(arena, base, "replica");
    const primary_log = try Paths.child(arena, base, "primary-log");
    const primary_slots = try Paths.child(arena, base, "primary-slots");
    const receive_log = try Paths.child(arena, base, "receive-log");
    const progress = try Paths.child(arena, base, "progress");
    const fence_path = try Paths.child(arena, base, "fence");
    const promoted_slots = try Paths.child(arena, base, "promoted-slots");
    try tmp.dir.writeFile(io, .{ .sub_path = "source.json", .data =
        \\{"active":"source","keys":[{"id":"source","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "replica.json", .data =
        \\{"active":"replica","keys":[{"id":"replica","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const primary_keys = try tmp.dir.realPathFileAlloc(io, "source.json", arena);
    const replica_keys = try tmp.dir.realPathFileAlloc(io, "replica.json", arena);
    var writer = local.common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = primary_keys };
    var reader = local.common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = replica_keys };
    const identity: standby_mod.Identity = .{ .cluster_id = 200, .shard_id = 2, .table_id = 1, .timeline_id = 1, .epoch = 1 };
    const source_options: OpenOptions = .{
        .identity_namespace = .{ .table_id = identity.table_id, .shard_id = identity.shard_id, .range_id = 2 },
        .primary_backend = .{ .lsm = .{ .directory_key = .{ .io = io, .owner = "source", .provider = writer.provider(), .index_format = .graph } } },
        .online_source_authority = .raft,
        .executor = .{ .backend = .manual },
        .start_optional_runtimes = false,
        .start_index_workers = false,
        .start_independent_maintenance = false,
    };
    var replica_options = source_options;
    replica_options.primary_backend.lsm.directory_key = .{ .io = io, .owner = "replica", .provider = reader.provider(), .index_format = .graph };
    const primary_options: ha_primary_mod.OpenOptions = .{
        .replication_log_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = primary_keys, .owner = "source-log" } } },
        .slot_store_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = primary_keys, .owner = "source-slots" } } },
    };
    var standby_options: standby_mod.OpenOptions = .{
        .receive_log_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = replica_keys, .owner = "replica-log" } } },
        .progress_wal_options = .{ .directory_keyring = .{ .keyring_path = replica_keys, .owner = "replica-progress" } },
    };
    const fence_options: fencing.OpenOptions = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = replica_keys, .owner = "replica-fence" } } };
    const namespace = ns(source_options.identity_namespace.?);
    const remote = ns(.{ .table_id = 1, .shard_id = 3, .range_id = 3 });
    const seal_entry: types.OrderedApplyReceipt = .{ .term = 1, .index = 10 };
    const Binding = local.storage_db_durable_outbox.RecoveryBinding;
    var original: [Binding.wire_len]u8 = undefined;
    const seal: transport.DagSeal = produce: {
        var source = try DB.open(a, source_path, source_options);
        defer source.close();
        var stream = try ha_primary_mod.Primary.open(a, primary_log.ptr, primary_slots.ptr, identity, primary_options);
        defer stream.close();
        const recovery_binding = publisher_adapter.bindMirror(&stream, .{}).recoveryBinding();
        try std.testing.expect(recovery_binding.authority.log_store_id != null and recovery_binding.authority.slot_store_id != null);
        try recovery_binding.encode(&original);
        try stream.createSlot("standby-a", 0);

        // Both directories start at the same committed catalog cut, before
        // any upload bytes or provisional participant has been admitted.
        const config =
            \\{"source":{"artifact":"relations"},"artifact":{"name":"relations","kind":"asset","source":{"type":"field","value":"relations"}},"edge_types":[{"name":"links","topology":"dag"}]}
        ;
        const index: types.IndexConfig = .{ .name = "g", .kind = .graph, .config_json = config, .coverage_generation = 42 };
        const generation = internal_keys.derivedCoverageGenerationForConfig(index.coverage_generation, config);
        const binding = baseline: {
            var replica = try DB.open(a, replica_path, replica_options);
            defer replica.close();
            const owners = [_]*DB{ &source, &replica };
            for (owners) |db| {
                try db.applyOrderedCommittedMutation(.{
                    .writes = &.{ .{ .key = "a", .value = "{}" }, .{ .key = "b", .value = "{}" } },
                    .timestamp_ns = 100,
                }, .{ .term = 1, .index = 1 }, false);
                var fence: types.BatchRequest = .{ .dag_source_fence = .{
                    .namespace = namespace,
                    .action = .acquire,
                    .fence = .{ .activation = @splat(5), .snapshot = @splat(6) },
                } };
                try db.applyOrderedCommittedMutation(fence, .{ .term = 1, .index = 2 }, false);
                fence.dag_source_fence.?.action = .release;
                fence.dag_source_fence.?.bindings = .{ .authority_namespace = remote, .producers = &.{.{
                    .name = "g",
                    .generation = generation,
                    .config_json = config,
                    .table_identity = @splat(1),
                    .edge_types = &.{"links"},
                }} };
                try db.applyOrderedCommittedMutation(fence, .{ .term = 1, .index = 3 }, false);
                try db.addIndex(index);
            }
            var catalog = try source.artifactInventoryCommand(a);
            defer catalog.catalogs.deinit(a);
            var activation: publication.Command = .{ .mode = .activate, .namespace = namespace, .authority_epoch = catalog.binding.epoch, .catalog_digest = catalog.binding.digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) };
            activation.publication_digest = activation.digest();
            for (owners) |db| {
                try db.applyOrderedCommittedMutation(.{ .artifact_catalog = catalog }, .{ .term = 1, .index = 4 }, false);
                try db.applyOrderedCommittedMutation(.{ .artifact_publication = activation }, .{ .term = 1, .index = 5 }, false);
            }
            break :baseline catalog.binding;
        };

        const edge_key = try internal_keys.graphEdgeArtifactKeyWithSourceAlloc(arena, "a", "g", "links", "b", "a");
        const edge = try local.storage_db_enrichment_artifact_codec.encodeGraphEdgeAlloc(arena, null, generation, 1, 1, 1, "{}");
        const count_key = try internal_keys.graphEdgeContenderCountKeyAlloc(arena, "a", "g");
        const count = try local.storage_db_graph_edge_contender.encodeVisibleCount(generation, 1);
        const input = capture: {
            var txn = try source.core.store.beginReadTxn();
            defer txn.abort();
            break :capture try publication.capturePrimarySource(arena, &txn, namespace, "a");
        };
        var guards = [_]publication.ArtifactSource{
            .{ .key = edge_key, .source_index = 0, .content_digest = null, .input_position = null },
            .{ .key = count_key, .source_index = 0, .content_digest = null, .input_position = null },
        };
        if (std.mem.order(u8, guards[0].key, guards[1].key) == .gt) std.mem.swap(publication.ArtifactSource, &guards[0], &guards[1]);
        var command: publication.Command = .{
            .namespace = namespace,
            .catalog_digest = binding.digest,
            .authority_epoch = binding.epoch,
            .producer_kind = .graph,
            .producer_name = "g",
            .producer_artifact_name = "relations",
            .producer_generation = generation,
            .sources = (&input)[0..1],
            .mutation_preconditions = &guards,
            .publication_digest = @splat(0),
            .mutations = &.{ .{ .key = edge_key, .value = edge, .family = .graph, .source_index = 0 }, .{ .key = count_key, .value = &count, .family = .graph, .source_index = 0 } },
        };
        command.publication_digest = command.digest();
        const bytes = try local.storage_db_artifact_publication_transport_codec.encodeAlloc(arena, command);
        const begin: transport.Request = .{
            .action = .begin,
            .namespace = namespace,
            .publication_digest = command.publication_digest,
            .command_digest = command.publication_digest,
            .encoded_len = @intCast(bytes.len),
            .chunk_hashes = &.{transport.chunkDigest(0, bytes)},
            .standby_journal = true,
            .graph_journal = true,
        };
        const upload: transport.DagCustody = .{ .namespace = namespace, .digest = command.publication_digest, .root = begin.proposedManifest().root(), .created_index = 6 };
        source.local_execution.replication_async_batch_mirror = publisher_adapter.bindMirror(&stream, .{});
        defer source.local_execution.replication_async_batch_mirror = null;
        try source.applyOrderedCommittedMutation(.{ .artifact_publication_transport = begin }, .{ .term = 1, .index = upload.created_index }, false);
        const buffer = try arena.alloc(u8, std.base64.standard.Encoder.calcSize(bytes.len));
        try source.applyOrderedCommittedMutation(.{ .artifact_publication_transport = .{
            .action = .chunk,
            .namespace = namespace,
            .publication_digest = upload.digest,
            .manifest_root = upload.root,
            .chunk_base64 = std.base64.standard.Encoder.encode(buffer, bytes),
            .standby_journal = true,
        } }, .{ .term = 1, .index = 7 }, false);

        const transaction = upload.transactionId();
        // Use the same bounded topology control as the remote DAG owner.
        const maximum = effects.PreparedSource.max_packet_bytes;
        const preview_json = try std.json.Stringify.valueAlloc(arena, .{
            .mode = @as(enum { dag_staged_publication_preview }, .dag_staged_publication_preview),
            .dag_publication_preview = local.storage_db_dag_activation_contract.StagedPublicationPreviewRequest{
                .namespace = namespace,
                .publication_digest = upload.digest,
                .created_index = upload.created_index,
                .manifest_root = upload.root,
                .max_packet_bytes = maximum,
            },
        }, .{ .emit_strings_as_arrays = true });
        var control = (try source.lookup(a, "", .{ .relational_topology_json = preview_json })) orelse return error.TestUnexpectedResult;
        defer control.deinit(a);
        try std.testing.expect(control.json.len <= std.base64.standard.Encoder.calcSize(maximum) + 2);
        const encoded = (try std.json.parseFromSliceLeaky(?[]const u8, arena, control.json, .{})) orelse return error.TestUnexpectedResult;
        const decoder = std.base64.standard.Decoder;
        const size = try decoder.calcSizeForSlice(encoded);
        try std.testing.expect(size <= maximum);
        const packet_bytes = try arena.alloc(u8, size);
        try decoder.decode(packet_bytes, encoded);
        const preview = try effects.PreparedSource.decode(arena, packet_bytes);
        try std.testing.expectEqual(transaction, preview.transaction);
        try std.testing.expectEqual(remote, preview.changes[0].authority_namespace.?);
        const owner: engine.test_support.transactions_mod.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('1'), .operation_id = transaction, .admission_digest = @splat(3), .expires_at_unix_ns = 1000 };
        _ = try source.beginExternalTransaction(.{
            .txn_id = transaction,
            .owner = owner,
            .begin_timestamp = 200,
            .created_at_ns = 200,
            .admission_timestamp_ns = 200,
            .participants = &.{"source"},
            .coordinator = false,
            .ordered_receipt = .{ .term = 1, .index = 8 },
        });
        try source.writeReplicatedTransactionAtOrderedReceipt(transaction, .{ .timestamp_ns = 200, .external_decision_owner = owner, .dag_source_provisional = true }, .{ .term = 1, .index = 9 });
        const captured: transport.DagSeal = .{ .upload = upload, .source_binding_digest = try preview.authorityBindingDigest() };
        try source.sealReplicatedDagPublicationSource(transaction, owner, 200, seal_entry, captured);
        try std.testing.expectEqual(@as(u64, 3), stream.lastLsn());

        var response = try api.startReplication(a, &stream, .{ .slot_name = "standby-a", .from_lsn = 1, .artifact_journal_format = api.artifact_journal_format });
        defer response.deinit(a);
        try std.testing.expectEqual(@as(usize, 3), response.records.len);
        var standby = try standby_mod.Standby.open(a, receive_log.ptr, progress.ptr, identity, standby_options);
        defer standby.close();
        for (response.records, 1..) |packet, lsn| {
            const record = try ha_replication_record_mod.decode(packet.encoded);
            try std.testing.expectEqual(@as(u64, @intCast(lsn)), try standby.receive(record));
        }
        break :produce captured;
    };

    // Rotation changes the wrapping dependency while preserving both
    // enrolled stores. A pending obligation may survive this step.
    try tmp.dir.writeFile(io, .{ .sub_path = "source.json", .data =
        \\{"active":"next","keys":[{"id":"source","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},{"id":"next","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    for ([_][:0]const u8{ primary_log, primary_slots }, [_][]const u8{ "source-log", "source-slots" }) |path, owner| {
        try local.storage_lsm_backend.Backend.rewrapClosedDirectoryKeyTo(a, path, .{ .io = io, .owner = owner, .provider = writer.provider() }, writer.provider(), "next");
    }
    const obligation = try Binding.decode(&original);
    {
        var reopen = primary_options;
        reopen.replication_log_options.wal_options.directory_keyring.?.create_if_missing = false;
        reopen.slot_store_options.wal_options.directory_keyring.?.create_if_missing = false;
        var source = try ha_primary_mod.Primary.open(a, primary_log.ptr, primary_slots.ptr, identity, reopen);
        defer source.close();
        try publisher_adapter.bindMirror(&source, .{}).requireRecoveryBinding(obligation);
    }

    standby_options.receive_log_options.wal_options.directory_keyring.?.create_if_missing = false;
    standby_options.progress_wal_options.directory_keyring.?.create_if_missing = false;
    var missing = replica_options;
    missing.primary_backend.lsm.directory_key = null;
    try std.testing.expectError(error.LsmDirectoryKeyRequired, DB.open(a, replica_path, missing));
    try std.testing.expectError(error.LsmDirectoryKeyRequired, ReplicationLog.open(receive_log.ptr, .{ .wal_options = .{ .read_only = true } }));

    const retained_upload = seal.upload;
    const retained_txn = retained_upload.transactionId();
    const handoff = promote: {
        // Reopen for each individual apply. A pending begin, chunk, or seal
        // blocks forced promotion even when the earlier stages are durable.
        for (0..3) |applied| {
            var standby = try standby_mod.Standby.open(a, receive_log.ptr, progress.ptr, identity, standby_options);
            defer standby.close();
            var replica = try DB.open(a, replica_path, replica_options);
            defer replica.close();
            try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().received_lsn);
            try std.testing.expectEqual(@as(u64, applied), standby.currentProgress().applied_lsn);
            try std.testing.expectEqual(@as(u64, applied), try replica.replicationAppliedSequence());
            try std.testing.expectError(error.PendingArtifactJournal, standby.promote(.{ .new_timeline_id = 2, .new_epoch = 2, .required_lsn = 3, .force = true }));
            try std.testing.expectEqual(identity, standby.identitySnapshot());
            try std.testing.expectEqual(@as(u64, applied), standby.currentProgress().safe_read_lsn);
            {
                var read = try replica.core.store.beginReadTxn();
                defer read.abort();
                try std.testing.expect((try transport.DagCustody.read(&read, retained_txn)) == null);
                if (applied > 0) {
                    const manifest = try transport.requireUploadIncarnation(&read, namespace, retained_upload.digest, retained_upload.root, retained_upload.created_index);
                    try std.testing.expect(manifest.standby_journal and manifest.graph_journal);
                    try std.testing.expectEqual(applied == 2, try transport.isReady(&read, namespace, retained_upload.digest));
                }
            }
            try standby.lockExclusive();
            defer standby.unlockExclusive();
            try std.testing.expectEqual(@as(usize, 1), try standby.applyAvailableLockedWithOptions(&replica, replication_ingress.applyCallback, .{ .max_records = 1 }));
        }
        var standby = try standby_mod.Standby.open(a, receive_log.ptr, progress.ptr, identity, standby_options);
        defer standby.close();
        var replica = try DB.open(a, replica_path, replica_options);
        defer replica.close();
        try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().safe_read_lsn);
        try std.testing.expectEqual(@as(u64, 3), try replica.replicationAppliedSequence());
        try std.testing.expectEqual(seal_entry, (try replica.orderedApplyReceipt()).?);
        try std.testing.expectEqual(@as(usize, 0), try standby.applyAvailable(&replica, replication_ingress.applyCallback));
        try std.testing.expectError(error.FencingRequired, standby.promote(.{ .new_timeline_id = 2, .new_epoch = 2, .required_lsn = 3 }));
        var store = try fencing.Store.open(a, fence_path.ptr, fence_options);
        defer store.close();
        const receipt = try store.acquirePromotionFence(.{
            .identity = identity,
            .old_primary_id = "source",
            .promoted_node_id = "standby-a",
            .new_timeline_id = 2,
            .new_epoch = 2,
            .generation = 1,
            .required_lsn = 3,
            .observed_lsn = standby.currentProgress().applied_lsn,
        });
        defer fencing.freeReceipt(a, receipt);
        const result = try standby.promote(receipt.promotionRequest());
        try std.testing.expect(!result.forced and !result.data_loss_possible);
        try std.testing.expectEqual(@as(u64, 4), result.switch_lsn);
        break :promote try standby.promotedPrimaryHandoff();
    };

    // The new primary must recover the exact source seal. A former primary
    // at that same cut can rejoin without discarding a single journal record.
    var promoted = try ha_primary_mod.Primary.openPromotedFromStandby(a, receive_log.ptr, promoted_slots.ptr, handoff, .{
        .replication_log_options = standby_options.receive_log_options,
        .slot_store_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = replica_keys, .owner = "promoted-slots" } } },
    });
    defer promoted.close();
    var fences = try fencing.Store.open(a, fence_path.ptr, fence_options);
    // Authenticated promotion does not transfer the former publisher's
    // outstanding acknowledgement to the new timeline.
    try std.testing.expectError(error.PrimaryFenced, publisher_adapter.bindMirror(&promoted, .{}).requireRecoveryBinding(obligation));
    defer fences.close();
    const held = fences.currentBorrowed().?;
    try fencing.validateReceiptBinding(held, .{ .old_primary_id = "source", .parent_identity = identity });
    try std.testing.expectEqual(held.identity, promoted.identity);
    var old_options = primary_options.replication_log_options;
    old_options.wal_options.directory_keyring.?.create_if_missing = false;
    {
        var former = try ReplicationLog.open(primary_log.ptr, old_options);
        defer former.close();
        const assessment = rejoin.assessFormerPrimary(.{ .node_id = "source", .identity = identity, .last_lsn = former.lastLsn() }, held, .{ .retained_from_lsn = 1 });
        try std.testing.expectEqual(.rewind, assessment.action);
        const joined = try rejoin.rewindReplicationLog(a, &former, assessment);
        try std.testing.expectEqual(@as(u64, 0), joined.discarded_lsn_count);
        try std.testing.expectEqual(promoted.nextLsn(), joined.next_lsn);
    }
    var rejoined = try ReplicationLog.open(primary_log.ptr, old_options);
    defer rejoined.close();
    var tail = (try rejoined.entryAt(a, handoff.switch_lsn)).?;
    defer tail.deinit(a);
    try std.testing.expectEqual(.timeline_switch, tail.record.kind);
    try std.testing.expectEqual(promoted.identity.timeline_id, tail.record.timeline_id);
    try std.testing.expectEqual(promoted.identity.epoch, tail.record.epoch);
    for ([_][:0]const u8{ source_path, replica_path }, [_]OpenOptions{ source_options, replica_options }) |path, options| {
        var reopened = try DB.open(a, path, options);
        defer reopened.close();
        try std.testing.expectEqual(seal_entry, (try reopened.orderedApplyReceipt()).?);
        var read = try reopened.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqual(retained_upload, (try transport.DagCustody.read(&read, retained_txn)).?);
        const image = (try effects.PreparedSource.load(arena, &read, retained_txn, namespace)).?;
        try std.testing.expectEqual(seal.source_binding_digest, try image.authorityBindingDigest());
    }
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
