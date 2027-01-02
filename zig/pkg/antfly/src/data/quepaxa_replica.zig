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

//! Local lifecycle of a table voter. The data server owns the listener,
//! placement authority, and the shared application and storage owners.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const snapshot_files = @import("../storage/snapshot_files.zig");
const qp = @import("quepaxa");
const quepaxa = @import("../quepaxa/mod.zig");
const transport = @import("../common/http/mod.zig");
const wal = @import("../storage/wal_runtime.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const state_machine = @import("../raft/state_machine/mod.zig");
const placement = @import("../metadata/initial_placement.zig");
const successor_plan = @import("../metadata/quepaxa_successor_plan.zig");
const root_signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const operation = @import("antfly_local_sources").api_operation;
const metadata = @import("../metadata/api.zig");
const table = @import("quepaxa_table.zig");
const TableApply = @import("runtime.zig").RaftTableApplyStateMachine;
const Checkpoint = quepaxa.CheckpointedApply;
const committedEntry = @import("../quepaxa/apply.zig").committedEntry;
const voter_wal = @import("../quepaxa/voter_wal.zig");
const Snapshot = @import("../quepaxa/application_snapshot.zig").Snapshot;
const linked_storage = @import("storage_source_options").control_only;
const ApplyStore = if (linked_storage)
    @import("../storage/data_raft_apply_client.zig").RaftApplyStore
else
    @import("storage/mod.zig").ApplyStore;

pub const Router = quepaxa.Router(qp.wire);
const handoff = @import("../replication/handoff.zig");
const snapshot_image = @import("../replication/return_image.zig");

pub const RaftImportBundle = struct {
    plan: handoff.Plan,
    authorization: handoff.Authorization,
    seals: []const handoff.Receipt,
    image: snapshot_image.Image,
};

/// The caller still holds the replica's admission lock. Promote the
/// authenticated bytes for a compacted voter, or retire that exact spool
/// after full replay. Never act on a retry's replacement by name.
fn finishSuccessorSnapshot(io: std.Io, dir: std.Io.Dir, source: snapshot_files.Published, archive: ?[]const u8) !void {
    if (archive) |name| {
        _ = try snapshot_files.moveStaging(io, dir, source, dir, name, .preserve);
    } else {
        try source.requireCurrent(io, dir);
        try dir.deleteFile(io, source.path);
    }
    try @import("antfly_runtime_fs").fs_paths.syncDirectoryHandlePortable(io, dir);
}

pub const PlacementAuthority = struct {
    catalog: metadata.CatalogIdentity,
    assignment: placement.Admission,
    /// Identity obtained from the local physical replica root.
    local_root: placement.Genesis.Member,

    pub fn requireLocalRoot(self: PlacementAuthority, node: u64) !void {
        const genesis = self.assignment.genesis;
        const intent = self.assignment.intent;
        try genesis.validate();
        if (intent.record.local_node_id != node) return error.WrongReplicaPlacement;
        if (self.assignment.successor) |active| {
            try active.validate();
            if (!active.plan.matchesSuccessor(genesis) or !genesis.matchesSuccessorPlacement(intent))
                return error.WrongReplicaPlacement;
        } else if (!genesis.matchesPlacement(intent)) return error.WrongReplicaPlacement;
        const member = genesis.members[@intCast(intent.record.replica_id - 1)];
        if (!std.meta.eql(member, self.local_root)) return error.WrongReplicaRoot;
    }
};

// A temporarily busy writer has not consumed a slot. Charge the batch
// against the durable cursor, including a commit whose acknowledgement was
// lost. A caller without a deadline must reschedule any retry itself.
fn replaySuccessor(
    a: std.mem.Allocator,
    io: std.Io,
    log: anytype,
    checkpoint: anytype,
    group: u64,
    cut: u64,
    max_entries: usize,
    context: operation.RequestContext,
) !void {
    var cursor = try checkpoint.appliedIndex(group);
    const limit = cursor +| max_entries;
    var delay_ms: u32 = 1;
    while (cursor < cut) {
        if (cursor >= limit) return error.ApplyBudgetExhausted;
        try context.ensureActive();
        const advanced = log.applyOne(a, checkpoint) catch |err| {
            if (!checkpoint.isApplyRetryable(err)) return err;
            const remaining = try context.remainingTimeoutMs() orelse return err;
            const observed = try checkpoint.appliedIndex(group);
            if (observed == cursor) {
                try io.sleep(.fromMilliseconds(@min(delay_ms, remaining)), .awake);
                delay_ms = @min(20, delay_ms * 2);
            } else {
                cursor = observed;
                delay_ms = 1;
            }
            continue;
        };
        if (!advanced) return error.IncompleteHandoff;
        cursor = try checkpoint.appliedIndex(group);
        delay_ms = 1;
    }
}

test "QuePaxa slot admission distinguishes successor progress from writer retries" {
    const Replay = struct {
        index: u64 = 7,
        attempts: usize = 0,
        lose_ack: bool = false,

        fn appliedIndex(self: *const @This(), _: u64) !u64 {
            return self.index;
        }

        fn isApplyRetryable(_: *const @This(), err: anyerror) bool {
            return err == error.RaftApplyWriterUnavailable;
        }

        fn applyOne(self: *@This(), _: std.mem.Allocator, checkpoint: *@This()) !bool {
            self.attempts += 1;
            if (self.attempts <= 2) return error.RaftApplyWriterUnavailable;
            checkpoint.index += 1;
            if (self.lose_ack) return error.RaftApplyWriterUnavailable;
            return true;
        }

        fn replay(self: *@This(), cut: u64, budget: usize, context: operation.RequestContext) !void {
            try replaySuccessor(std.testing.allocator, std.testing.io, self, self, 83, cut, budget, context);
        }
    };
    const bounded: operation.RequestContext = .{ .deadline_ns = std.math.maxInt(u64) };
    var replay: Replay = .{};
    try std.testing.expectError(error.ApplyBudgetExhausted, replay.replay(9, 0, bounded));
    try std.testing.expectError(error.DeadlineExceeded, replay.replay(9, 1, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(0, replay.attempts);
    try std.testing.expectError(error.RaftApplyWriterUnavailable, replay.replay(9, 1, .{}));
    try std.testing.expectEqual(1, replay.attempts);
    try std.testing.expectError(error.ApplyBudgetExhausted, replay.replay(9, 1, bounded));
    try std.testing.expectEqual(8, replay.index);
    replay.lose_ack = true;
    try std.testing.expectError(error.ApplyBudgetExhausted, replay.replay(10, 1, bounded));
    try std.testing.expectEqual(9, replay.index);
    replay.lose_ack = false;
    try replay.replay(10, 1, bounded);
    try replay.replay(10, 0, .{});
    try std.testing.expectEqual(5, replay.attempts);
}

test "QuePaxa slot admission distinguishes sealed history from live placement across two handoffs" {
    const activation = @import("../metadata/storage/statement_activation.zig");
    const Config = activation.QuePaxaConfig;
    const initial = try Config.init(1, 71, &.{ 1, 2, 3 });
    const prior = try Config.init(2, 71, &.{ 2, 3, 4 });
    const current = try Config.init(3, 71, &.{ 3, 4, 5 });
    const cuts = [_]u64{ 6, 10 };
    const History = struct {
        fn epochAt(ptr: *const anyopaque, index: u64) !u64 {
            const seals: *const [2]u64 = @ptrCast(@alignCast(ptr));
            return qp.membership.originalEpoch(3, seals[1], seals, index);
        }
    };
    const binding: TableApply.CheckpointBinding = .{
        .owner = undefined,
        .group = 7,
        .table = 8,
        .metadata_group = 9,
        .incarnation = @splat(2),
        .configuration = current.epoch,
        .statement_config = current,
        .member = .{ .node = 5, .store = 15, .replica = 25, .version = 3, .root = 35 },
        .predecessor_history = .{ .log = &cuts, .epochAt = History.epochAt, .seal = 10, .predecessor = prior },
    };
    for (1..13) |slot| {
        const epoch = qp.membership.originalEpoch(3, 10, &cuts, slot);
        try binding.requireReplayPosition(epoch, slot);
        for (1..5) |wrong| {
            if (wrong == epoch) continue;
            try std.testing.expectError(error.InvalidTimelineOwner, binding.requireReplayPosition(wrong, slot));
        }
    }
    try std.testing.expectError(error.InvalidTimelinePosition, binding.requireReplayPosition(1, 0));
    var ranges = [_]activation.Range{.{
        .group = 7,
        .shard = 1,
        .range = 1,
        .bounds = @splat(1),
        .primary_root = 3,
        .placement = binding.member,
        .quepaxa = initial,
    }};
    const intent = activation.Intent{
        .metadata_group = 9,
        .incarnation = binding.incarnation,
        .table = 8,
        .generation = 1,
        .definition = @splat(1),
        .baseline = 1,
        .ranges = &ranges,
    };
    try std.testing.expectEqual(initial, try binding.installationConfig(1, intent));
    try std.testing.expectEqual(prior, try binding.installationConfig(2, intent));
    try std.testing.expectEqual(current, try binding.installationConfig(3, intent));
    ranges[0].quepaxa.?.application += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, binding.installationConfig(1, intent));
    var fresh = binding;
    fresh.predecessor_history = null;
    try std.testing.expectError(error.InvalidTimelineOwner, fresh.requireReplayPosition(1, 6));
}

const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "QuePaxa slot admission rejects replaced successor snapshots through replay and cleanup" {
        if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
        const t = std.testing;
        const io = t.io;
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        const dir = tmp.dir;
        const partial = try snapshot_files.create(io, dir, "partial", .exclusive);
        defer partial.close(io);
        try partial.writeStreamingAll(io, "original");
        const selected = try snapshot_files.pinStaging(io, dir, "partial", partial);
        const staged = try snapshot_files.moveStaging(io, dir, selected, dir, "stage", .replace);
        const reader = try snapshot_files.reopenForMapping(io, dir, staged);
        defer reader.file.close(io);
        {
            var mapping = try reader.file.createMemoryMap(io, .{
                .len = @intCast(reader.before.size),
                .protection = .{ .read = true },
                .populate = false,
            });
            defer mapping.destroy(io);
            try t.expectEqualStrings("original", mapping.memory);
        }
        try staged.requireCurrent(io, dir);
        try reader.requireCurrent(io, dir);
        // Simulate interruption during replay followed by a same-size retry.
        const other = try snapshot_files.create(io, dir, "retry", .exclusive);
        defer other.close(io);
        try other.writeStreamingAll(io, "replaced");
        try dir.rename("retry", dir, "stage", io);
        try t.expectError(error.SourceFileChanged, snapshot_files.reopenForMapping(io, dir, staged));
        try t.expectError(error.SourceFileChanged, finishSuccessorSnapshot(io, dir, reader, "archive"));
        try t.expectError(error.SourceFileChanged, finishSuccessorSnapshot(io, dir, reader, null));
        // A canceled producer's deferred partial cleanup has no authority
        // over a replacement, even though it still holds the old descriptor.
        snapshot_files.discardStaging(io, dir, "stage", partial);
        try t.expectError(error.FileNotFound, dir.access(io, "archive", .{}));
        const retry = try snapshot_files.pinStaging(io, dir, "stage", other);
        try finishSuccessorSnapshot(io, dir, retry, "archive");
        const bytes = try dir.readFileAlloc(io, "archive", t.allocator, .limited(16));
        defer t.allocator.free(bytes);
        try t.expectEqualStrings("replaced", bytes);
        const current = try snapshot_files.pinStaging(io, dir, "archive", other);
        try finishSuccessorSnapshot(io, dir, current, null);
        try t.expectError(error.FileNotFound, dir.access(io, "archive", .{}));
        const interrupted = try snapshot_files.create(io, dir, "partial", .exclusive);
        defer interrupted.close(io);
        snapshot_files.discardStaging(io, dir, "partial", interrupted);
        try t.expectError(error.FileNotFound, dir.access(io, "partial", .{}));
    }

    test "QuePaxa inherited statement replay requires the verified successor log and ends before mount" {
        try replayInheritedStatement(false);
    }

    test "QuePaxa inherited statement replay binds a replaced voter ordinal to its certified installation" {
        try replayInheritedStatement(true);
    }

    fn replayInheritedStatement(comptime replace_selected: bool) !void {
        const a = std.testing.allocator;
        const io = std.testing.io;
        const Log = qp.ReplicaLog(1, wal.WAL);
        const local = @import("antfly_local_sources");
        const command = @import("statement_entry.zig");
        const route_codec = @import("statement_route.zig");
        const activation = @import("../metadata/storage/statement_activation.zig");
        const realm: [32]u8 = @splat('a');
        const fence: metadata.CatalogRouteFence = .{
            .metadata_group_id = 1,
            .metadata_incarnation = realm,
            .catalog_revision = 10,
            .table_id = 1,
            .topology_epoch = 7,
            .statement_timeline = try local.common_topology_records.TableRecord.StatementTimeline.derive(realm, 1, 3),
            .route = .{ .group_id = 83, .range_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
        };
        const target: command.Target = .{
            .table = "docs",
            .fence = &fence,
            .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
        };
        const prior = try activation.QuePaxaConfig.init(1, 91, &.{1});
        const intent = activation.Intent{
            .metadata_group = 1,
            .incarnation = realm,
            .table = 1,
            .generation = 2,
            .definition = @splat(3),
            .baseline = 10,
            .ranges = &.{.{
                .group = 83,
                .shard = 2,
                .range = 3,
                .bounds = @splat(11),
                .primary_root = 41,
                .placement = .{ .node = 1, .store = 1, .replica = 1, .version = 9, .root = 16 },
                .quepaxa = prior,
            }},
        };
        const payload = if (replace_selected)
            try route_codec.encodeInstall(a, intent, try intent.digest(a), target, 0)
        else
            try command.encode(a, target, .{ .close = local.storage_statement_timeline.Time.tick(10) }, null);
        defer a.free(payload);
        const different = try command.encode(a, target, .{ .close = local.storage_statement_timeline.Time.tick(11) }, null);
        defer a.free(different);
        var dir = std.testing.tmpDir(.{});
        defer dir.cleanup();
        const base = try dir.dir.realPathFileAlloc(io, ".", a);
        defer a.free(base);
        const old_path = try std.fmt.allocPrintSentinel(a, "{s}/old", .{base}, 0);
        defer a.free(old_path);
        const new_path = try std.fmt.allocPrintSentinel(a, "{s}/new", .{base}, 0);
        defer a.free(new_path);
        var old_wal = try wal.WAL.open(old_path.ptr, wal.WalOptions{ .backend = .lsm });
        defer old_wal.close();
        var old = try Log.create(a, &old_wal, .{ .node = 1, .group = 83, .epoch = 1, .members = .{1}, .ordered_membership = true, .incarnation = realm, .application = 91 });
        defer old.deinit();
        var router: Router = .{ .alloc = a, .io = io };
        defer router.deinit();
        var peer: quepaxa.Peer(Log) = .{
            .alloc = a,
            .io = io,
            .log = &old,
            .transport = router.executor(),
            .config = .{ .key = @splat(77), .endpoints = .{""}, .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 },
        };
        var rng = std.Random.DefaultPrng.init(83);
        const plan: [32]u8 = @splat(47);
        try std.testing.expectEqual(1, try peer.submit(82, payload, rng.random(), 32));
        const last = try peer.reconfigurePlanned(&.{2}, plan, rng.random(), 32);
        const cut: qp.membership.Anchor = .{ .index = last, .hash = try old.prefixHash(last) };
        var journal = try wal.WAL.open(new_path.ptr, wal.WalOptions{ .backend = .lsm });
        defer journal.close();
        const voter = try a.create(Replica(1));
        defer a.destroy(voter);
        voter.alloc = a;
        voter.log = try Log.installPlannedSuccessor(a, &journal, &old, .{ .node = 2, .group = 83, .epoch = 2, .members = .{2}, .application = 91, .ordered_membership = true, .incarnation = realm, .parent = cut }, plan);
        defer voter.log.deinit();
        try voter.log.requirePredecessorPlan(a, plan);
        voter.application_binding = .{
            .owner = undefined,
            .group = 83,
            .table = 1,
            .metadata_group = 1,
            .incarnation = realm,
            .configuration = 2,
            .statement_config = try @import("../metadata/storage/statement_activation.zig").QuePaxaConfig.init(2, 91, &.{2}),
            .member = .{ .node = 2, .store = 2, .replica = 1, .version = 2, .root = 17 },
            .predecessor_history = if (replace_selected) .{
                .log = &voter.log,
                .epochAt = Replica(1).inheritedEpoch,
                .seal = last,
                .predecessor = prior,
                .slot = .{
                    .ordinal = 1,
                    .before = .{ .node_id = 1, .store_id = 1, .root_incarnation = 16, .root_public_key = @splat(1) },
                    .after = .{ .node_id = 2, .store_id = 2, .root_incarnation = 17, .root_public_key = @splat(2) },
                },
            } else null,
        };
        const Sink = struct {
            binding: *TableApply.CheckpointBinding,
            route: metadata.CatalogRouteFence,
            other: []u8,
            index: u64 = 0,
            borrowed_slot: ?activation.InheritedSlot = null,

            pub fn appliedIndex(self: *@This(), _: u64) !u64 {
                return self.index;
            }

            pub fn isApplyRetryable(_: *@This(), _: anyerror) bool {
                return false;
            }

            pub fn applyEntry(self: *@This(), decided: anytype) !void {
                const entry = committedEntry(decided);
                if (decided.disposition == .execute) {
                    try std.testing.expectEqual(1, entry.term);
                    const checked = try self.binding.requireStatementReplay(83, entry, self.route);
                    try std.testing.expectEqual(replace_selected, checked != null);
                    var wrong = entry;
                    wrong.data = self.other;
                    try std.testing.expectError(error.InvalidTimelineOwner, self.binding.requireStatementReplay(83, wrong, self.route));
                    wrong = entry;
                    wrong.index += 1;
                    try std.testing.expectError(error.InvalidTimelineOwner, self.binding.requireStatementReplay(83, wrong, self.route));
                    wrong = entry;
                    wrong.term += 1;
                    try std.testing.expectError(error.InvalidTimelineOwner, self.binding.requireStatementReplay(83, wrong, self.route));
                    var other_route = self.route;
                    other_route.metadata_group_id += 1;
                    try std.testing.expectError(error.InvalidTimelineOwner, self.binding.requireStatementReplay(83, entry, other_route));
                    const other_binding = self.binding.*;
                    try std.testing.expectError(error.InvalidTimelineOwner, other_binding.requireStatementReplay(83, entry, self.route));
                    try std.testing.expectError(error.InvalidTimelineOwner, self.binding.placementFor(83, entry.term, self.route));
                    if (checked) |verified| {
                        try std.testing.expectError(error.InvalidTimelinePosition, verified.decodeInstallation(std.testing.allocator, .{ .term = entry.term, .index = entry.index + 1 }));
                        const install = try verified.decodeInstallation(std.testing.allocator, .{ .term = entry.term, .index = entry.index });
                        defer install.deinit();
                        try checkReplacedInstallation(self.binding, &install);
                        self.borrowed_slot = install.inherited_slot.?;
                    }
                }
                self.index = entry.index;
            }
        };
        var sink: Sink = .{ .binding = &voter.application_binding, .route = fence, .other = different };
        var wrong_cut = cut;
        wrong_cut.hash[0] ^= 1;
        try std.testing.expectError(error.WrongPredecessorHistory, voter.replayInherited(&sink, io, wrong_cut, 2, .{}));
        try std.testing.expectError(error.ApplyBudgetExhausted, voter.replayInherited(&sink, io, cut, 1, .{}));
        try std.testing.expectEqual(1, sink.index);
        try std.testing.expect(sink.binding.inherited == null);
        if (sink.borrowed_slot) |slot| {
            try std.testing.expectError(error.InvalidTimelineOwner, slot.require(slot.ptr, intent, slot.original, sink.binding.member, slot.position));
        }
        try voter.replayInherited(&sink, io, cut, 1, .{});
        try std.testing.expectEqual(last, sink.index);
        try std.testing.expect(sink.binding.inherited == null);
        try std.testing.expectError(error.InvalidTimelineOwner, sink.binding.requireStatementReplay(83, .{ .term = 1, .index = 1, .data = payload }, fence));
        try std.testing.expect(try sink.binding.requireStatementReplay(83, .{ .term = 2, .index = last + 1, .data = different }, fence) == null);

        // A second replacement may finish before the first mounted owner gets
        // to submit a work claim. Only the two certified control slots can be
        // skipped when the new owner reasserts the closed statement instant.
        try std.testing.expect(voter.log.immediatelyPrecedesHandoffs(1, 1));
        try std.testing.expect(!voter.log.immediatelyPrecedesHandoffs(1, last));
        var next: quepaxa.Peer(Log) = .{ .alloc = a, .io = io, .log = &voter.log, .transport = router.executor(), .config = peer.config };
        const plan2: [32]u8 = @splat(48);
        const terminal = try next.reconfigurePlanned(&.{3}, plan2, rng.random(), 32);
        try std.testing.expectEqual(last + 1, terminal);
        const path = try std.fmt.allocPrintSentinel(a, "{s}/second", .{base}, 0);
        defer a.free(path);
        var second_wal = try wal.WAL.open(path.ptr, wal.WalOptions{ .backend = .lsm });
        defer second_wal.close();
        var second = try Log.installPlannedSuccessor(a, &second_wal, &voter.log, .{
            .node = 3,
            .group = 83,
            .epoch = 3,
            .members = .{3},
            .application = 91,
            .ordered_membership = true,
            .incarnation = realm,
            .parent = .{ .index = terminal, .hash = try voter.log.prefixHash(terminal) },
        }, plan2);
        defer second.deinit();
        try second.requirePredecessorPlan(a, plan2);
        try std.testing.expect(second.immediatelyPrecedesHandoffs(1, 1));
        try std.testing.expect(!second.immediatelyPrecedesHandoffs(2, last));
        try std.testing.expect(!second.immediatelyPrecedesHandoffs(2, 1));
        try std.testing.expect(!second.immediatelyPrecedesHandoffs(3, terminal));
        try std.testing.expect(!second.immediatelyPrecedesHandoffs(0, 0));
    }

    fn checkReplacedInstallation(binding: *TableApply.CheckpointBinding, install: *const @import("statement_route.zig").Installation) !void {
        const t = std.testing;
        const visibility = @import("antfly_local_sources").storage_db_apply_receipts.visibility;
        const Owner = struct {
            table: []const u8 = "docs",
            group: u64 = 83,
            binding: visibility.Binding = .{ .root = 42, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
            applied: ?visibility.Entry = null,

            pub fn replayHead(_: *@This(), _: [16]u8, _: [32]u8) anyerror!?visibility.Progress {
                return null;
            }

            pub fn applyOrderedTimelineBaseline(self: *@This(), entry: visibility.Entry, instant: @FieldType(visibility.Progress, "closed"), _: [32]u8) !visibility.InstalledBaseline {
                self.applied = entry;
                return .{ .binding = self.binding, .progress = .{
                    .owner = entry.owner,
                    .position = .{ .term = entry.term, .index = entry.index },
                    .last = instant,
                    .closed = instant,
                } };
            }

            pub fn applyOrderedTimelineSuccessor(_: *@This(), _: visibility.Entry, _: [32]u8, _: []const visibility.Progress, _: visibility.Receiver) !visibility.InstalledBaseline {
                return error.UnexpectedSuccessor;
            }
        };
        var owner: Owner = .{};
        const member = binding.member;
        const selected = install.intent.ranges[0];
        const prior = selected.quepaxa.?;
        const slot = install.inherited_slot orelse return error.MissingInheritedSlot;
        // Neither an unsigned placement substitution nor a live request
        // can use the older membership. Raft has no such replay authority.
        var ordinary = install.*;
        ordinary.inherited_slot = null;
        try t.expectError(error.InvalidTimelineOwner, ordinary.replayOrderedReplica(t.allocator, member, &owner, prior));
        try t.expectError(error.InvalidTimelineOwner, install.replayReplica(t.allocator, member, &owner));
        try t.expectError(error.InvalidTimelineOwner, install.replayOrderedReplica(t.allocator, member, &owner, binding.statement_config));
        try t.expectError(error.InvalidTimelineOwner, install.intent.mountedRange(83, member, owner.binding.root, prior));
        for (0..5) |i| {
            var alias = member;
            switch (i) {
                0 => alias.node = selected.placement.node,
                1 => alias.store = selected.placement.store,
                2 => alias.root = selected.placement.root,
                3 => alias.replica += 1,
                else => alias.version += 1,
            }
            try t.expectError(error.InvalidTimelineOwner, install.replayOrderedReplica(t.allocator, alias, &owner, prior));
        }
        owner.binding.root = selected.primary_root;
        try t.expectError(error.InvalidTimelineOwner, install.replayOrderedReplica(t.allocator, member, &owner, prior));
        owner.binding.root = 42;
        var wrong = selected;
        wrong.group += 1;
        try t.expectError(error.InvalidTimelineOwner, slot.require(slot.ptr, install.intent, wrong, member, slot.position));
        try t.expectError(error.InvalidTimelineOwner, slot.require(slot.ptr, install.intent, selected, member, .{ .term = 2, .index = 1 }));
        try t.expectError(error.InvalidTimelineOwner, slot.require(slot.ptr, install.intent, selected, member, .{ .term = 1, .index = 2 }));
        var foreign = install.*;
        foreign.intent.incarnation[0] ^= 1;
        try t.expectError(error.InvalidTimelineOwner, foreign.replayOrderedReplica(t.allocator, member, &owner, prior));
        const history = binding.predecessor_history;
        binding.predecessor_history.?.slot.?.before.root_incarnation += 1;
        try t.expectError(error.InvalidTimelineOwner, install.replayOrderedReplica(t.allocator, member, &owner, prior));
        binding.predecessor_history = history;
        binding.predecessor_history.?.slot = null;
        try t.expectError(error.InvalidTimelineOwner, install.replayOrderedReplica(t.allocator, member, &owner, prior));
        binding.predecessor_history = history;
        try t.expect(owner.applied == null);
        // A new store's lower placement version never advances or borrows
        // the departed owner's primary domain.
        try install.replayOrderedReplica(t.allocator, member, &owner, prior);
        try t.expectEqual(slot.position.term, owner.applied.?.term);
        try t.expectEqual(slot.position.index, owner.applied.?.index);
        try t.expectEqual(owner.binding.domain().?, owner.applied.?.owner.incarnation);
        try t.expectEqual((try install.intent.timeline()).lineage, owner.applied.?.owner.lineage);
    }
};
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

pub fn Replica(comptime voters: usize) type {
    const Log = qp.ReplicaLog(voters, wal.WAL);
    const Peer = quepaxa.Peer(Log);
    const Genesis = table.Genesis(Log);
    const Mount = table.Mount(Peer, Checkpoint);
    return struct {
        const Self = @This();
        const Follower = quepaxa.Follower(Peer, Checkpoint);
        const staged_snapshot_name = "quepaxa-snapshot-download.v1";
        const staged_snapshot_partial = staged_snapshot_name ++ ".partial";
        const staged_snapshot_progress = staged_snapshot_name ++ ".progress";
        const learner_source_partial = Peer.learner_snapshot_name ++ ".partial";
        const staged_snapshot_limit = Log.PeerProtocol.max_handoff_snapshot_bytes;
        pub const FollowerScheduler = Follower.Scheduler;
        pub const HandoffClient = Peer.HandoffClient;
        pub const LogConfig = Log.Config;
        pub const voter_count = voters;

        /// Preflight and the eventual mount must advertise the same decoder.
        pub fn configuredPeer(base: Peer.Config, projection: *ApplyStore) Peer.Config {
            var configured = base;
            if (comptime linked_storage) {
                configured.read_capabilities |= table.linked_storage_capabilities;
                if (projection.snapshot_transfer_configured) {
                    configured.maintenance_decoder_version = configured.decoder_version;
                    configured.decoder_version = @max(configured.decoder_version, table.generation_successor_decoder_version);
                }
            }
            return configured;
        }

        pub const Options = struct {
            root: []const u8,
            mode: Genesis.Mode,
            /// Data-server root, outside the per-shard directory.
            admission_root: ?[]const u8 = null,
            authority: PlacementAuthority,
            binding: table.Binding,
            executor: transport.RequestExecutor,
            peer: Peer.Config,
            apply: *TableApply,
            projection: *ApplyStore,
            restore_descriptor: ?@import("../storage/kernel_owner_descriptor.zig").Descriptor = null,
            max_local_batch: usize = 32,
            sql_lock_authorizer: ?table.SqlLockAuthorizer = null,
            replicated_transaction_authorizer: ?table.ReplicatedTransactionAuthorizer = null,
            split_authority: ?@import("../api/status_source.zig").StatusSource = null,
        };

        pub const Successor = struct {
            plan: successor_plan.Plan,
            /// The authorized terminal slot and prefix hash.
            cut: qp.membership.Anchor,
            predecessor: ?Peer.HandoffClient = null,
            max_replay_entries: usize,
            /// Explicitly negotiate compacted history for a fresh provision.
            /// Cold recovery discovers the durable WAL format independently.
            compacted_history: bool = false,
            context: operation.RequestContext = .{},
            /// A quiesced predecessor on the same physical application root.
            retained: ?*Self = null,
            /// An offline predecessor on the same physical application root.
            retained_root: ?[]const u8 = null,
            /// Private spool written before the predecessor seal.
            learner_checkpoint: ?[]const u8 = null,
            /// Optional combined application image from a voter of the same
            /// incarnation. Consensus history is still installed independently.
            application_snapshot: ?struct {
                bytes: []const u8,
                max_bytes: usize,
            } = null,
        };

        alloc: std.mem.Allocator,
        root_path: []const u8,
        native_policy: Snapshot.NativePolicy,
        compaction_active: std.atomic.Value(bool),
        genesis: Genesis,
        journal: wal.WAL,
        log: Log,
        results: TableApply.QuePaxaResults,
        application_binding: TableApply.CheckpointBinding,
        machine: state_machine.DataStateMachine,
        checkpoint: Checkpoint,
        peer: Peer,
        mount: Mount,
        host: *table.TableHost,
        placement_version: u64,
        registration: ?table.TableHost.ReplicaRegistration(Router) = null,
        application_quiesced: bool,
        successor_checkpoint: ?struct { cut: successor_plan.ReadyCut, member: placement.Genesis.Member },
        follower: Follower,

        /// Offline staging with an exclusive replica root. The caller must
        /// retain the source placement fence until the catalog publishes the
        /// new voters. This opens neither a peer listener nor a table route.
        pub fn stageRaftImport(a: std.mem.Allocator, io: std.Io, node: u64, apply: *TableApply, bundle: RaftImportBundle) !void {
            if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
            const projection = apply.topology_apply_store orelse return error.MissingHandoffOrigin;
            if (!projection.native_source_delegate or projection.no_sync) return error.WrongHandoffApplication;
            var results: TableApply.QuePaxaResults = .{ .table = apply };
            defer results.deinit();
            const observer = results.observer();
            const input: Checkpoint.RaftImport = .{
                .plan = bundle.plan,
                .authorization = bundle.authorization,
                .seals = bundle.seals,
                .image = bundle.image,
                .installer = installRaftImage,
                .ptr = apply,
            };
            const config = try input.authorizedConfig(Log, node, observer);
            try verifyImportCatalog(apply, bundle.plan);

            var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForLocalNode(a, apply.write_source.replica_root_dir, config.group, node);
            defer layout.deinit(a);
            const parent_path = std.fs.path.dirname(layout.root_dir) orelse return error.InvalidReplicaDirectory;
            try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(io, parent_path);
            const parent = try std.Io.Dir.cwd().openDir(io, parent_path, .{});
            defer parent.close(io);
            var genesis = try Genesis.open(io, parent, std.fs.path.basename(layout.root_dir), config, .provision);
            defer genesis.deinit();
            // An import retry owns only the original journal. A selector
            // hands recovery to the live voter, even if its old WAL remains.
            // Check under the root lock before WAL.open can create anything.
            if (try voter_wal.Generation.read(io, genesis.dir) != null)
                return if (genesis.pending) error.InvalidReplicaEnrollment else error.ReplicaAlreadyParticipated;
            try voter_wal.checkInitialWal(io, genesis.dir, genesis.pending);
            const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{layout.root_dir}, 0);
            defer a.free(path);
            var journal = try replica_wal.open(io, path.ptr, config, genesis.pending);
            defer journal.close();
            var log = try genesis.openLog(a, &journal);
            defer log.deinit();
            var machine: state_machine.DataStateMachine = .{
                .alloc = a,
                .applied_sink = state_machine.noopAppliedIndexSink(),
                .snapshot_builder = @import("../raft/managed_host.zig").dataApplySnapshotBuilderWithHistory(projection, .quepaxa),
                .delegate = apply.quepaxaStateMachine(),
            };
            var checkpoint = try genesis.openRaftImport(&log, machine.stateMachine(), observer, input);
            defer checkpoint.deinit();
            const cut = config.snapshot_base.?.index;
            const projected = try projection.latestBatch(config.group) orelse return error.MissingHandoffOrigin;
            if (try checkpoint.appliedIndex(config.group) != cut or log.committed != cut or projected.commit_index != cut)
                return error.ConflictingHandoff;
            try projection.verifyNativeRaftImport(config.group, cut, config.snapshot_base.?.hash);
            try genesis.finish(&log, &checkpoint);
        }

        fn verifyImportCatalog(apply: *TableApply, plan: handoff.Plan) !void {
            const native = plan.native orelse return error.WrongHandoffApplication;
            const catalog = apply.write_source.catalog;
            var snapshot = try catalog.adminSnapshot();
            defer catalog.freeAdminSnapshot(&snapshot);
            const incarnation = snapshot.status.metadata_incarnation orelse return error.WrongHandoffApplication;
            if (snapshot.status.metadata_group_id != native.metadata_group or
                !std.mem.eql(u8, &incarnation, &native.metadata_incarnation))
                return error.WrongHandoffApplication;
            const domain = @import("../metadata/domain.zig");
            const range = domain.findAdminRange(&snapshot, plan.group) orelse return error.UnknownGroup;
            const definition = domain.findAdminTable(&snapshot, range.table_id) orelse return error.TableNotFound;
            if (definition.table_id != native.table_id or !std.mem.eql(u8, definition.name, native.table_name))
                return error.WrongHandoffApplication;
            const identity = @import("../replication/quepaxa_table_identity.zig");
            if (plan.application != try identity.routed(native.metadata_group, incarnation, definition.table_id, definition.name))
                return error.WrongHandoffApplication;
        }

        fn installRaftImage(ptr: *anyopaque, group: u64, cut: u64, origin: [32]u8, image: snapshot_image.Image) !void {
            if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
            const apply: *TableApply = @ptrCast(@alignCast(ptr));
            const projection = apply.topology_apply_store orelse return error.MissingHandoffOrigin;
            projection.verifyNativeRaftImport(group, cut, origin) catch |err| switch (err) {
                error.MissingHandoffOrigin => {
                    try apply.write_source.installNativeRaftImportGroupLocal(apply.alloc, projection.handle orelse return error.MissingHandoffOrigin, group, cut, origin, image.bytes);
                    return projection.verifyNativeRaftImport(group, cut, origin);
                },
                else => return err,
            };
        }

        /// The parent directory must exist. The application, routers,
        /// transport and live peer resolver must outlive this replica.
        /// The caller supplies the current assignment and its immutable genesis.
        pub fn open(host: *table.TableHost, router: *Router, options: Options) !*Self {
            const self = try openReplica(host, options, null);
            errdefer self.deinit();
            try self.publishServing(router);
            return self;
        }

        /// Rewrite an offline voter while holding the root lock. Reopen the
        /// voter through normal startup even if publication returns an error.
        pub fn compactOffline(host: *table.TableHost, options: Options) !void {
            return compactOfflineWithImage(host, options, null);
        }

        /// Use an image exported from a serving voter. The final WAL can
        /// include decisions made after capture, along with outstanding votes.
        pub fn compactOfflineFromSnapshot(host: *table.TableHost, options: Options, image: []const u8) !void {
            return compactOfflineWithImage(host, options, image);
        }

        fn compactOfflineWithImage(host: *table.TableHost, options: Options, image: ?[]const u8) !void {
            if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
            if (options.mode != .recover or options.projection.no_sync)
                return error.DurableCompactionRequired;
            if (image) |bytes| try Snapshot.NativePolicy.forTransfer(options.projection.snapshot_transfer_configured).requirePrefix(bytes);
            const self = try openReplica(host, options, recoverySuccessor(options));
            defer self.deinit();
            const a = self.alloc;
            const io = self.genesis.io;
            const root = self.genesis.dir;
            const cut: qp.membership.Anchor = .{ .index = self.log.committed, .hash = self.log.prefix_hash };
            const applied = try self.checkpoint.appliedIndex(self.log.config.group);
            if (applied == 0) return error.ApplicationSnapshotUnavailable;
            const key = self.peer.config.key;
            const pin = if (image == null)
                try self.checkpoint.pinNativeSnapshot(a, &self.log, applied, staged_snapshot_limit)
            else
                null;
            defer if (pin) |snapshot| snapshot.deinit();
            const snapshot_cut = if (pin) |snapshot|
                snapshot.cut
            else
                (try Checkpoint.checkedNativeSnapshot(&self.log, image.?, key, staged_snapshot_limit, applied)).cut;
            const anchor: qp.membership.Anchor = .{ .index = snapshot_cut.index, .hash = snapshot_cut.prefix };
            const archive_results = self.checkpoint.results.?.format == .compact;
            const generation = if (!archive_results and self.checkpoint.dir.handle == root.handle)
                try voter_wal.Generation.stage(io, root, cut, anchor)
            else
                try voter_wal.Generation.stageCheckpointCopy(io, root, cut, anchor);
            var publishing = false;
            errdefer if (!publishing) root.deleteTree(io, &generation.name()) catch {};
            const dir = try generation.openDir(io, root);
            defer dir.close(io);
            {
                const file = try snapshot_files.create(io, dir, voter_wal.snapshot_name, .exclusive);
                defer file.close(io);
                if (image) |encoded|
                    try file.writeStreamingAll(io, encoded)
                else
                    try pin.?.writeRetainedFile(io, file, key, staged_snapshot_limit, &self.log);
                try file.sync(io);
            }
            const path = try generation.walPath(a, options.root);
            defer a.free(path);
            const compaction = Peer.archiveCompaction(anchor, key);
            var files: voter_wal.StagedFiles = undefined;
            {
                var journal = try replica_wal.openStaged(io, dir, path.ptr, self.log.config, &files.journal);
                defer journal.close();
                const written = try self.log.writeCompactedVoter(a, &journal, compaction);
                if (!std.meta.eql(written, cut)) return error.WrongPredecessorHistory;
                try journal.sync(true);
            }
            {
                try files.journal.requireCurrent(io, dir);
                var journal = try replica_wal.readRetained(io, path.ptr, self.log.config, .wal);
                defer journal.close();
                var log = try Log.recoverCompactedVoter(a, &journal, self.log.config, cut, compaction);
                defer log.deinit();
                files.snapshot = try self.stageCompactionSnapshot(dir, &log, generation, key);
                try self.verifyCompactedCheckpoint(dir, &log, generation);
            }
            try generation.publishTracked(io, root, &files, &publishing);
        }

        fn verifyCompactedCheckpoint(self: *Self, dir: std.Io.Dir, log: *Log, generation: voter_wal.Generation) !void {
            if (try self.openCompactedCheckpoint(dir, log, generation)) |cursor| {
                var checkpoint = cursor;
                checkpoint.deinit();
            }
        }

        fn openCompactedCheckpoint(self: *Self, dir: std.Io.Dir, log: *Log, generation: voter_wal.Generation) !?Checkpoint {
            if (generation.checkpoint != .copied) {
                try self.checkpoint.confirmCompactedVoting(log);
                return null;
            }
            return try self.checkpoint.openCompactedCursor(dir, log);
        }

        pub const MountedCompaction = struct {
            source: *Self,
            generation: voter_wal.Generation,
            journal: wal.WAL,
            rewrite: Log.PreparedVoterRewrite,
            files: voter_wal.StagedFiles,
            publishing: bool = false,

            pub fn deinit(self: *MountedCompaction) void {
                const source = self.source;
                self.rewrite.deinit();
                self.journal.close();
                if (!self.publishing) source.discardGeneration(self.generation);
                source.alloc.destroy(self);
                source.compaction_active.store(false, .release);
            }

            pub fn requireSnapshotUnchanged(self: *const MountedCompaction) !void {
                try self.source.requireStagedFiles(self.generation, &self.files);
            }

            /// Both routes have drained. Keep the already verified WAL and
            /// cursor for remount. Normal startup resolves a selector failure.
            pub fn publish(self: *MountedCompaction) !void {
                const source = self.source;
                if (source.registration != null) return error.ReplicaStillServing;
                const io = source.genesis.io;
                const root = source.genesis.dir;
                const dir = try self.generation.openDir(io, root);
                errdefer dir.close(io);
                try self.files.requireCurrent(io, dir);
                try self.rewrite.finish(&source.log);
                var replacement = try source.openCompactedCheckpoint(dir, &self.rewrite.log, self.generation);
                defer if (replacement) |*cursor| cursor.deinit();
                try self.journal.sync(true);
                try self.generation.publishTracked(io, root, &self.files, &self.publishing);

                std.mem.swap(wal.WAL, &source.journal, &self.journal);
                source.log.exchangeVoterHistory(&self.rewrite.log);
                source.log.store.wal = &source.journal;
                self.rewrite.log.store.wal = &self.journal;
                source.log.store.capacity_observer = .{ .ptr = source, .freeBytes = observeWalFreeBytes };
                if (replacement) |*cursor| {
                    std.mem.swap(Checkpoint, &source.checkpoint, cursor);
                    cursor.deinit();
                    replacement = null;
                }
                if (source.peer.voter_snapshot_dir) |old| old.close(io);
                source.peer.voter_snapshot_dir = dir;
            }
        };

        pub fn needsWalCompaction(self: *Self, slots: u64) bool {
            if (comptime !linked_storage) return false;
            if (slots == 0) return false;
            const projection = self.mount.apply.topology_apply_store orelse return false;
            if (projection.no_sync or !projection.native_source_delegate) return false;
            const io = self.peer.io;
            if (!self.peer.mutex.tryLock()) return false;
            defer self.peer.mutex.unlock(io);

            if (self.log.sealed != null or self.log.raftReturnCut() != null) return false;
            _ = self.log.readUpperBound() catch return false;
            const applied = self.checkpoint.appliedIndex(self.log.config.group) catch return false;
            const base = if (self.log.config.snapshot_base) |anchor| anchor.index else 0;
            const compacted = if (self.log.compacted_snapshot) |anchor| anchor.index else 0;
            return applied -| @max(base, compacted) >= slots;
        }

        const CompactionImage = union(enum) {
            pinned: *const Checkpoint.NativeSnapshotPin,
            encoded: []const u8,
        };

        pub fn tryCompactionAppliedIndex(self: *Self) ?u64 {
            const io = self.peer.io;
            if (!self.peer.mutex.tryLock()) return null;
            defer self.peer.mutex.unlock(io);
            return self.checkpoint.appliedIndex(self.log.config.group) catch null;
        }

        pub fn captureMountedCompaction(self: *Self, blocked_at: *?u64) !*MountedCompaction {
            blocked_at.* = null;
            try self.beginMountedCompaction();
            errdefer self.compaction_active.store(false, .release);
            try self.follower.check();
            if (comptime linked_storage) {
                const projection = self.mount.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                // A protected checkpoint must be portable before the log can
                // shed its payloads. Probe all peers only on first activation.
                if (projection.snapshot_transfer_configured and
                    !@import("../common/data_raft_protocol.zig").supportsPortableSnapshotFloor(try projection.raftBatchProtocolVersionForRequest(self.log.config.group)))
                    _ = try self.prepareProtectedCompaction(.{});
            }
            // Local compaction preserves the committed and unresolved WAL
            // tail after this checkpoint. Keep advancing that tail through
            // the normal apply path while the immutable image is staged.
            const pin = pinned: {
                const io = self.peer.io;
                try self.peer.mutex.lock(io);
                defer self.peer.mutex.unlock(io);
                _ = try self.log.readUpperBound();
                if (self.log.sealed != null) return error.ConfigurationSealed;
                const applied = try self.checkpoint.appliedIndex(self.log.config.group);
                break :pinned self.checkpoint.pinNativeSnapshot(self.alloc, &self.log, applied, staged_snapshot_limit) catch |err| {
                    // A partially applied committed entry can leave one
                    // projection ahead of the durable application cursor.
                    if (err == error.AppliedSnapshotIndexMismatch and applied < self.log.committed) blocked_at.* = applied;
                    return err;
                };
            };
            defer pin.deinit();
            return self.stageMountedCompaction(pin.cut, .{ .pinned = &pin });
        }

        /// The runtime validated the catalog plan and holds the reconciliation
        /// lock. Pin a consistent cut while the predecessor keeps serving.
        pub fn prepareLearnerCheckpoint(self: *Self, plan: successor_plan.Plan, context: operation.RequestContext) !u64 {
            if (comptime !linked_storage) return error.UnsupportedOperation;
            if (self.registration == null or self.application_quiesced or !self.mount.publicServing())
                return error.ReplicaNotServing;
            const cfg = self.log.config;
            if (cfg.group != plan.group or cfg.epoch != plan.predecessor_epoch or cfg.application != plan.application or
                !std.meta.eql(cfg.incarnation, @as(?[32]u8, plan.metadata_incarnation)) or plan.successor.len != voters)
                return error.WrongReplicaPlacement;
            const digest = try plan.digest();
            const io = self.peer.io;
            {
                try self.peer.mutex.lock(io);
                defer self.peer.mutex.unlock(io);
                if (self.log.sealed != null) return error.ConfigurationSealed;
                if (self.peer.learner_snapshot) |image| {
                    if (std.meta.eql(image.plan, digest) and
                        image.expires_ns > std.Io.Clock.now(.awake, io).nanoseconds + 35 * std.time.ns_per_s)
                        return image.index;
                }
            }
            var learners: [voters]u64 = @splat(0);
            for (plan.successor, &learners) |member, *node| {
                for (plan.predecessor) |prior| {
                    if (std.meta.eql(member, prior)) break;
                } else node.* = member.node_id;
            }
            if (std.mem.allEqual(u64, &learners, 0)) return error.WrongReplicaPlacement;
            try context.ensureActive();
            const projection = self.mount.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            if (projection.snapshot_transfer_configured and !@import("../common/data_raft_protocol.zig").supportsPortableSnapshotFloor(try projection.raftBatchProtocolVersionForRequest(cfg.group)))
                _ = try self.prepareProtectedCompaction(context);
            const entropy: std.Random.IoSource = .{ .io = io };
            const pin = try self.checkpoint.captureNativeSnapshotPin(self.alloc, &self.peer, entropy.interface(), self.mount.max_entries, self.mount.max_rounds, staged_snapshot_limit);
            defer pin.deinit();
            const dir = self.genesis.dir;
            const file = try snapshot_files.create(io, dir, learner_source_partial, .replace);
            defer file.close(io);
            errdefer snapshot_files.discardStaging(io, dir, learner_source_partial, file);
            try pin.writeFile(io, file, self.peer.config.key, staged_snapshot_limit);
            try context.ensureActive();
            try file.sync(io);
            const publication = try snapshot_files.pinStaging(io, dir, learner_source_partial, file);
            try self.peer.mutex.lock(io);
            defer self.peer.mutex.unlock(io);
            if (self.log.sealed != null) return error.ConfigurationSealed;
            self.peer.learner_snapshot = null;
            _ = try snapshot_files.moveStaging(io, dir, publication, dir, Peer.learner_snapshot_name, .replace);
            self.peer.learner_snapshot = .{
                .dir = dir,
                .plan = digest,
                .learners = learners,
                .index = pin.cut.index,
                .expires_ns = std.Io.Clock.now(.awake, io).nanoseconds + 90 * std.time.ns_per_s,
            };
            return pin.cut.index;
        }

        pub fn copyLearnerCheckpoint(a: std.mem.Allocator, io: std.Io, path: []const u8, replica_name: []const u8, donor: Peer.HandoffClient, plan: successor_plan.Plan, index: u64, key: [32]u8) !void {
            if (comptime !linked_storage) return error.UnsupportedOperation;
            const fs = @import("antfly_runtime_fs").fs_paths;
            const dir = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(path) orelse ".", .{ .follow_symlinks = false });
            defer dir.close(io);
            const name = std.fs.path.basename(path);
            // Successor control serializes copies under the reconcile mutex.
            // Keep one spool per local replica even when a plan is abandoned.
            const partial = try std.fmt.allocPrint(a, "{s}-learner.partial", .{replica_name});
            defer a.free(partial);
            const marker = try std.fmt.allocPrint(a, "{s}-learner.progress", .{replica_name});
            defer a.free(marker);
            const digest = try plan.digest();
            const progress = @import("../quepaxa/handoff_client.zig").SnapshotResume.learner(dir, marker, digest, index);
            const file = try snapshot_files.create(io, dir, partial, .preserve);
            defer file.close(io);
            if (!try donor.resumeLearnerSnapshot(a, io, file, index, digest, progress))
                return error.ApplicationSnapshotUnavailable;
            const publication = try snapshot_files.pinStaging(io, dir, partial, file);
            // A complete spool skips the network on retry. Discard it if
            // authentication or cut validation fails, or it would poison retries.
            const image = Snapshot.NativePolicy.forTransfer(donor.required_snapshot_prefix != null).openFile(io, file, key, plan.metadata_incarnation, staged_snapshot_limit) catch |err| {
                try publication.requireCurrent(io, dir);
                try progress.clear(io);
                try file.setLength(io, 0);
                return err;
            };
            if (image.cut.group != plan.group or image.cut.application != plan.application or image.cut.index != index) {
                try publication.requireCurrent(io, dir);
                try progress.clear(io);
                try file.setLength(io, 0);
                return error.InvalidApplicationSnapshot;
            }
            try donor.context.ensureActive();
            try file.sync(io);
            _ = try snapshot_files.moveStaging(io, dir, publication, dir, name, .replace);
            try progress.clear(io);
            try fs.syncDirectoryHandlePortable(io, dir);
        }

        pub fn prepareMountedCompaction(self: *Self, image: []const u8) !*MountedCompaction {
            try self.beginMountedCompaction();
            errdefer self.compaction_active.store(false, .release);
            try self.native_policy.requirePrefix(image);
            const snapshot = try Snapshot.open(image, self.peer.config.key, self.log.config.incarnation, staged_snapshot_limit);
            if (snapshot.images.native_manifest == null) return error.InvalidApplicationSnapshot;
            return self.stageMountedCompaction(snapshot.cut, .{ .encoded = image });
        }

        fn beginMountedCompaction(self: *Self) !void {
            if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
            if (self.registration == null or self.application_quiesced or !self.mount.publicServing())
                return error.ReplicaNotServing;
            const projection = self.mount.apply.topology_apply_store orelse return error.DurableCompactionRequired;
            if (projection.no_sync or !projection.native_source_delegate)
                return error.DurableCompactionRequired;
            if (self.compaction_active.swap(true, .acq_rel)) return error.CompactionInProgress;
        }

        /// Keep the source mount and its root lock alive until the stage is
        /// discarded or published. Normal traffic can append during staging.
        fn stageMountedCompaction(self: *Self, cut: Snapshot.Cut, image: CompactionImage) !*MountedCompaction {
            const a = self.alloc;
            const io = self.genesis.io;
            const root = self.genesis.dir;
            const key = self.peer.config.key;
            const anchor: qp.membership.Anchor = .{ .index = cut.index, .hash = cut.prefix };
            const pinned = pinned: {
                try self.peer.mutex.lock(io);
                defer self.peer.mutex.unlock(io);
                const applied = try self.checkpoint.appliedIndex(self.log.config.group);
                try Checkpoint.verifySnapshotCut(&self.log, cut, applied);
                const prior = if (self.log.compacted_snapshot) |previous| Peer.archiveCompaction(previous, key) else null;
                break :pinned try self.log.pinVoterRewrite(prior);
            };

            const archive_results = self.checkpoint.results.?.format == .compact;
            const generation = if (!archive_results and self.checkpoint.dir.handle == root.handle)
                try voter_wal.Generation.stage(io, root, pinned.cut, anchor)
            else
                try voter_wal.Generation.stageCheckpointCopy(io, root, pinned.cut, anchor);
            errdefer self.discardGeneration(generation);
            const dir = try generation.openDir(io, root);
            defer dir.close(io);
            const path = try generation.walPath(a, self.root_path);
            defer a.free(path);
            const stage = try a.create(MountedCompaction);
            errdefer a.destroy(stage);
            stage.* = .{
                .source = self,
                .generation = generation,
                .journal = undefined,
                .rewrite = undefined,
                .files = undefined,
            };
            stage.journal = try replica_wal.openStaged(io, dir, path.ptr, self.log.config, &stage.files.journal);
            errdefer stage.journal.close();
            stage.rewrite = try pinned.prepare(a, &stage.journal, Peer.archiveCompaction(anchor, key));
            errdefer stage.rewrite.deinit();
            {
                const file = try snapshot_files.create(io, dir, voter_wal.snapshot_name, .exclusive);
                defer file.close(io);
                switch (image) {
                    .pinned => |pin| try pin.writeRetainedFile(io, file, key, staged_snapshot_limit, &stage.rewrite.log),
                    .encoded => |bytes| try file.writeStreamingAll(io, bytes),
                }
                try file.sync(io);
            }
            stage.files.snapshot = try self.stageCompactionSnapshot(dir, &stage.rewrite.log, generation, key);
            return stage;
        }

        fn requireStagedFiles(self: *const Self, generation: voter_wal.Generation, files: *const voter_wal.StagedFiles) !void {
            const io = self.genesis.io;
            const dir = try generation.openDir(io, self.genesis.dir);
            defer dir.close(io);
            try files.requireCurrent(io, dir);
        }

        fn stageCompactionSnapshot(self: *Self, dir: std.Io.Dir, log: *Log, generation: voter_wal.Generation, key: [32]u8) !std.Io.File.Stat {
            const io = self.genesis.io;
            const published = try snapshot_files.Published.openFile(io, dir, voter_wal.snapshot_name, null, error.InvalidApplicationSnapshot);
            const file = published.file;
            defer file.close(io);
            const image = try self.checkedVoterSnapshot(io, file, log, generation, key);
            const Results = @import("../quepaxa/results.zig").Results;
            const results = self.checkpoint.results.?;
            if (results.format == .compact) {
                if (results.archive != null and image.cut.index <= results.archive.?.index) {
                    // A newer receipt archive already covers this cut.
                    try Results.Archive.reuse(io, self.checkpoint.dir, dir);
                } else {
                    try Results.stageArchive(log, image.cut.index, io, dir, file, image.results_offset, image.results_len, image.results_encoding, self.results.observer());
                }
            }
            try published.requireCurrent(io, dir);
            return published.before;
        }

        fn discardGeneration(self: *Self, generation: voter_wal.Generation) void {
            const io = self.genesis.io;
            const protection = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(protection);
            self.genesis.dir.deleteTree(io, &generation.name()) catch {};
        }

        pub const MountedSnapshotCatchUp = struct {
            source: *Self,
            generation: voter_wal.Generation,
            pinned: Log.VoterRewrite,
            journal: wal.WAL,
            log: Log,
            files: voter_wal.StagedFiles,
            publishing: bool = false,

            pub fn deinit(self: *MountedSnapshotCatchUp) void {
                const source = self.source;
                self.log.deinit();
                self.journal.close();
                if (!self.publishing) source.discardGeneration(self.generation);
                source.alloc.destroy(self);
            }

            /// Avoid draining a voter that recovered while staging ran.
            pub fn stillNeeded(self: *const MountedSnapshotCatchUp) !bool {
                const source = self.source;
                {
                    try source.peer.mutex.lock(source.peer.io);
                    defer source.peer.mutex.unlock(source.peer.io);
                    if (!source.canCatchUpTo(self.generation.snapshot.index)) return false;
                }
                // The checked package can wait for a later reconcile pass.
                // Keep a working voter mounted if the stage changed meanwhile.
                try source.requireStagedFiles(self.generation, &self.files);
                return true;
            }

            /// The host has drained both routes. Ordinary startup selects
            /// the projection and settles an ambiguous selector publication.
            pub fn publish(self: *MountedSnapshotCatchUp) !void {
                const source = self.source;
                if (source.registration != null) return error.ReplicaStillServing;
                if (!try self.pinned.finishCatchUp(&source.log, &self.log)) return;
                try self.generation.publishTracked(source.genesis.io, source.genesis.dir, &self.files, &self.publishing);
            }
        };

        // The peer mutex protects the observed prefix and terminal state.
        fn canCatchUpTo(self: *const Self, index: u64) bool {
            return self.log.sealed == null and self.log.raftReturnCut() == null and
                self.log.committed < index and self.log.highest_observed <= index;
        }

        /// Stage the donor's snapshot and history while the recipient serves.
        /// Reconciliation owns both the mount and its private generation.
        pub fn prepareSnapshotCatchUp(self: *Self, root_path: []const u8, donor_node: u64, context: operation.RequestContext) !?*MountedSnapshotCatchUp {
            if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
            const a = self.alloc;
            const io = self.genesis.io;
            const root = self.genesis.dir;
            try context.ensureActive();
            var donor = (try self.peer.voterSnapshotDonor(a, donor_node, context)) orelse return null;
            const projection = self.mount.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            if (projection.snapshot_transfer_configured) donor.history.transfer.required_snapshot_prefix = Snapshot.protected_native_magic;
            {
                try self.peer.mutex.lock(io);
                defer self.peer.mutex.unlock(io);
                if (!self.canCatchUpTo(donor.snapshot.index)) return null;
            }
            const generation = try voter_wal.Generation.stageSnapshotInstall(io, root, donor.snapshot);
            var staged = false;
            defer if (!staged) self.discardGeneration(generation);
            const dir = try generation.openDir(io, root);
            defer dir.close(io);
            try donor.stageSnapshot(a, io, root, dir);
            const key = self.peer.config.key;
            const pinned = pinned: {
                try self.peer.mutex.lock(io);
                defer self.peer.mutex.unlock(io);
                if (!self.canCatchUpTo(donor.snapshot.index)) return null;
                const prior = if (self.log.compacted_snapshot) |snapshot| Peer.archiveCompaction(snapshot, key) else null;
                break :pinned try self.log.pinVoterRewrite(prior);
            };
            const path = try generation.walPath(a, root_path);
            defer a.free(path);
            const candidate = try a.create(MountedSnapshotCatchUp);
            errdefer a.destroy(candidate);
            candidate.source = self;
            candidate.generation = generation;
            candidate.pinned = pinned;
            candidate.publishing = false;
            candidate.journal = try replica_wal.openStaged(io, dir, path.ptr, self.log.config, &candidate.files.journal);
            errdefer candidate.journal.close();
            var history = donor.history.stream();
            defer history.deinit(a);
            candidate.log = try pinned.prepareCatchUp(a, &candidate.journal, &history, Peer.archiveCompaction(donor.snapshot, key));
            errdefer candidate.log.deinit();
            try candidate.journal.sync(true);

            const package = try snapshot_files.Published.openFile(io, dir, voter_wal.snapshot_name, null, error.InvalidApplicationSnapshot);
            defer package.file.close(io);
            const image = try self.checkedVoterSnapshot(io, package.file, &candidate.log, generation, key);
            const Results = @import("../quepaxa/results.zig").Results;
            try Results.verifySnapshotFile(&candidate.log, image.cut.index, io, package.file, image.results_offset, image.results_len, image.results_encoding, TableApply.QuePaxaResults.rejection);
            try package.requireCurrent(io, dir);
            candidate.files.snapshot = package.before;
            // Provision only the private cursor. Startup installs the native
            // projection after the generation selector is durable.
            var checkpoint = try Checkpoint.openWithResults(io, dir, &candidate.log, self.machine.stateMachine(), .create, self.results.observer());
            checkpoint.deinit();
            try context.ensureActive();
            staged = true;
            return candidate;
        }

        fn recoverySuccessor(options: Options) ?Successor {
            const active = options.authority.assignment.successor orelse return null;
            return .{ .plan = active.plan, .cut = .{ .index = active.ready.cut.index, .hash = active.ready.cut.hash }, .max_replay_entries = 0 };
        }

        /// Use a separate epoch directory and storage projection. Its local
        /// assignment must already be authorized by the placement controller.
        pub fn openSuccessor(host: *table.TableHost, router: *Router, options: Options, successor: Successor) !*Self {
            const self = try stageSuccessor(host, options, successor);
            errdefer self.deinit();
            try self.publishServing(router);
            return self;
        }

        /// Recover a successor in its own epoch directory and projection, and
        /// durably apply the predecessor's cut without publishing either route.
        /// The placement controller owns this replica until it can serve.
        pub fn stageSuccessor(host: *table.TableHost, options: Options, successor: Successor) !*Self {
            if (options.admission_root == null) return error.MissingReplicaAdmissionRoot;
            if (options.projection.no_sync) return error.DurableSuccessorRequired;
            if (successor.application_snapshot != null) {
                if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
                if (successor.retained != null or successor.retained_root != null) return error.ConflictingApplicationSnapshot;
            }
            return openReplica(host, options, successor);
        }

        /// Sign only after recovery verified and durably applied the sealed cut.
        pub fn signSuccessorReadiness(self: *const Self, root: root_signing.State, pq: *const root_signing.PqIdentity) !successor_plan.ReadyReceipt {
            const checkpoint = self.successor_checkpoint orelse return error.NotSuccessorReplica;
            return successor_plan.ReadyReceipt.sign(checkpoint.cut, checkpoint.member, root, pq);
        }

        /// Activate while the predecessor roster is intact. The ordinary
        /// successor seal can then proceed after a retiring voter stops.
        pub fn prepareProtectedCompaction(self: *Self, context: operation.RequestContext) !u64 {
            return self.mount.prepareProtectedCompaction(context);
        }

        /// Reconciliation serializes this check with successor staging. Only
        /// a quiesced predecessor with a durable local successor can stay
        /// mounted as a peer while the next application route opens.
        pub fn hasStagedLocalSuccessor(self: *const Self, admission_root: []const u8) !bool {
            if (!self.application_quiesced) return false;
            const io = self.genesis.io;
            const dir = try std.Io.Dir.cwd().openDir(io, admission_root, .{});
            defer dir.close(io);
            var name: [96]u8 = undefined;
            const marker = try successorAdmissionMarker(&name, self.log.config.group, self.log.config.epoch + 1);
            dir.access(io, marker, .{}) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            return true;
        }

        fn successorAdmissionMarker(buffer: []u8, group: u64, epoch: u64) ![]const u8 {
            return std.fmt.bufPrint(buffer, "quepaxa-data-admitted-{d}-epoch-{d}", .{ group, epoch });
        }

        /// The peer mutex is held while capturing the sealed projection.
        pub fn pinRetiredSnapshot(self: *Self) !?Checkpoint.NativeSnapshotPin {
            const io = self.genesis.io;
            const source = self.peer.voter_snapshot_dir orelse self.genesis.dir;
            const name = if (self.log.compacted_snapshot != null) Peer.compaction_snapshot_name else Peer.archive_name;
            if (source.access(io, name, .{})) |_| return null else |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            }
            return self.peer.pinSealedApplication(self.alloc, staged_snapshot_limit);
        }

        /// Called with the host's reconciliation lock held. Repeated calls
        /// recover the same terminal slot after lost replies.
        pub fn sealSuccessor(
            self: *Self,
            plan: successor_plan.Plan,
            known_seal: ?successor_plan.ReadyCut,
            context: operation.RequestContext,
            destination_probe: ?@import("../replication/quepaxa_successor_control.zig").DestinationProbe,
        ) !successor_plan.ReadyCut {
            const cfg = self.log.config;
            if (plan.group != cfg.group or plan.predecessor_epoch != cfg.epoch or plan.application != cfg.application or
                !std.meta.eql(cfg.incarnation, @as(?[32]u8, plan.metadata_incarnation)) or plan.predecessor.len != voters or plan.successor.len != voters)
                return error.WrongReplicaPlacement;
            var members: [voters]u64 = undefined;
            for (cfg.members, plan.predecessor, plan.successor, &members) |node, prior, next, *target| {
                if (prior.node_id != node) return error.WrongReplicaPlacement;
                target.* = next.node_id;
            }
            const digest = try plan.digest();
            try context.ensureActive();
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            if (known_seal == null) {
                const sealed = sealed: {
                    try self.peer.mutex.lock(self.peer.io);
                    defer self.peer.mutex.unlock(self.peer.io);
                    break :sealed self.log.sealed != null;
                };
                // A durable seal keeps its original authorization on retry.
                if (!sealed) {
                    const minimum = if (plan.restore_origin != null or plan.fk_reservation != null)
                        table.generation_successor_decoder_version
                    else
                        table.consensus_proof_decoder_version;
                    try @import("quepaxa_successor_admission.zig").requireSupport(voters, &self.peer, plan, digest, minimum, destination_probe);
                    try context.ensureActive();
                }
            }
            const index = try self.peer.reconfigurePlanned(&members, digest, entropy.interface(), 16);
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const ready = try successor_plan.ReadyCut.init(plan, .{ .index = index, .hash = try self.log.prefixHash(index) });
            if (known_seal) |expected| if (!std.meta.eql(expected, ready)) return error.WrongPredecessorHistory;
            self.peer.learner_snapshot = null;
            self.genesis.dir.deleteFile(self.peer.io, Peer.learner_snapshot_name) catch {};
            return ready;
        }

        /// Stop local application against the old projection before staging a
        /// retained root. Keep the sealed predecessor available as a donor.
        pub fn quiesceSealedApplication(self: *Self, cut: successor_plan.ReadyCut) !void {
            const registration = self.registration orelse return error.ReplicaNotServing;
            {
                try self.peer.mutex.lock(self.peer.io);
                defer self.peer.mutex.unlock(self.peer.io);
                if (self.log.config.group != cut.group or self.log.config.epoch != cut.predecessor_epoch or
                    self.log.sealed != @as(?u64, cut.cut.index) or !std.meta.eql(try self.log.prefixHash(cut.cut.index), cut.cut.hash))
                    return error.WrongPredecessorHistory;
            }
            if (self.application_quiesced) return;
            self.follower.stop();
            try registration.application.unmountSealed(self.log.config, .{ .index = cut.cut.index, .hash = cut.cut.hash });
            self.application_quiesced = true;
        }

        pub fn applySealedCut(self: *Self, cut: successor_plan.ReadyCut, context: operation.RequestContext) !void {
            try self.quiesceSealedApplication(cut);
            try context.ensureActive();
            try self.peer.applyThrough(cut.cut.index, &self.checkpoint, 128);
        }

        fn compactedHistoryAnchor(self: *Self) !?qp.membership.Anchor {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return self.log.compacted_snapshot;
        }

        pub fn hasRetainedCompactedSeal(self: *Self, ready: successor_plan.ReadyCut, application: u64) !bool {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            if (self.log.compacted_snapshot == null or self.log.sealed == null) return false;
            const history = try self.log.handoffInfo(self.alloc);
            if (history.group != ready.group or history.epoch != ready.predecessor_epoch or
                history.application != application or history.anchor.index != ready.cut.index or
                !std.mem.eql(u8, &history.anchor.hash, &ready.cut.hash) or
                !std.meta.eql(try self.log.successorPlanDigest(self.alloc), @as(?[32]u8, ready.plan_digest)))
                return error.WrongPredecessorHistory;
            return true;
        }

        /// The placement controller must authorize serving before calling this.
        /// Like mounting and retirement, publication is serialized by the caller.
        pub fn publishServing(self: *Self, router: *Router) !void {
            if (self.registration != null) return error.ReplicaAlreadyOpen;
            self.registration = try self.host.mountReplica(router, &self.mount);
        }

        // The planned successor WAL keeps each decided command's original
        // epoch. Only this private catch-up lane may replay those positions.
        fn replayInherited(self: *Self, checkpoint: anytype, io: std.Io, cut: qp.membership.Anchor, max_entries: usize, context: operation.RequestContext) !void {
            const cfg = self.log.config;
            const binding = &self.application_binding;
            if (binding.inherited != null or !cfg.ordered_membership or cfg.epoch != binding.configuration or
                cfg.group != binding.group or cfg.node != binding.member.node or
                !std.meta.eql(cfg.incarnation orelse return error.InvalidTimelineOwner, binding.incarnation) or
                !std.meta.eql(binding.statement_config orelse return error.InvalidTimelineOwner, try @import("../metadata/storage/statement_activation.zig").QuePaxaConfig.init(cfg.epoch, cfg.application, &cfg.members)))
                return error.InvalidTimelineOwner;
            if (!std.meta.eql(cfg.parent orelse return error.WrongPredecessorHistory, cut) or
                !std.meta.eql(try self.log.prefixHash(cut.index), cut.hash)) return error.WrongPredecessorHistory;
            binding.inherited = .{ .ptr = self, .require = requireInheritedEntry };
            defer {
                binding.inherited = null;
                binding.predecessor_history = null;
            }
            try replaySuccessor(self.alloc, io, &self.log, checkpoint, cfg.group, cut.index, max_entries, context);
        }

        fn requireInheritedEntry(ptr: *const anyopaque, binding: *const TableApply.CheckpointBinding, term: u64, index: u64, bytes: []const u8) !void {
            const self: *const Self = @ptrCast(@alignCast(ptr));
            const parent = self.log.config.parent orelse return error.InvalidTimelineOwner;
            if (binding != &self.application_binding or index >= parent.index) return error.InvalidTimelineOwner;
            const original = try self.log.executedCommand(index, bytes) orelse return error.InvalidTimelineOwner;
            if (original.epoch != term) return error.InvalidTimelineOwner;
        }

        fn openReplica(host: *table.TableHost, options: Options, incoming: ?Successor) !*Self {
            if (options.apply.topology_apply_store != options.projection) return error.WrongTableProjection;
            const native_policy = TableApply.QuePaxaResults.nativePolicy(options.apply);
            var successor = incoming;
            if (comptime linked_storage) if (options.projection.snapshot_transfer_configured) {
                if (successor) |*input| {
                    if (input.predecessor) |*donor| donor.required_snapshot_prefix = Snapshot.protected_native_magic;
                    if (input.application_snapshot) |image| {
                        try native_policy.requirePrefix(image.bytes);
                    }
                }
            };
            const a = host.alloc;
            const io = host.io;
            var binding = options.binding;
            const authority = options.authority;
            const genesis = authority.assignment.genesis;
            try authority.requireLocalRoot(host.node);
            const split_owner = authority.assignment.split_owner;
            if ((genesis.split_reservation != null) != (binding.split_binding != null)) return error.WrongReplicaPlacement;
            if (binding.split_binding) |scope| {
                if (options.admission_root == null or scope.destination_group != genesis.group_id or
                    !std.meta.eql(scope.reservation, genesis.split_reservation.?)) return error.WrongReplicaPlacement;
                if (successor) |input| {
                    if (!std.meta.eql(input.plan.split_reservation, genesis.split_reservation) or
                        (options.mode == .recover and split_owner == null)) return error.WrongReplicaPlacement;
                } else if (split_owner == null) return error.WrongReplicaPlacement;
            }
            if (split_owner) |split| {
                // A private split always starts at an interior key. Once
                // published, a later merge may extend it to the first key.
                if (binding.split_binding == null or (successor != null and split.publication == null) or
                    !std.mem.eql(u8, split.table_name, binding.table) or (split.publication == null and split.start_key.len == 0) or
                    (split.end_key.len != 0 and std.mem.order(u8, split.start_key, split.end_key) != .lt))
                    return error.WrongReplicaPlacement;
                try split.identity.validate();
            }
            const restore_owner = authority.assignment.restore_owner;
            if ((genesis.restore_reservation != null) != (binding.restore_binding != null)) return error.WrongReplicaPlacement;
            if (binding.restore_binding) |scope| {
                if (options.admission_root == null or
                    !std.meta.eql(genesis.restore_reservation.?, scope.reservation)) return error.WrongReplicaPlacement;
            }
            if (successor) |input| {
                const origin = if (binding.restore_binding) |scope| scope.origin() else null;
                if (!std.meta.eql(input.plan.restore_origin, origin) or
                    options.restore_descriptor != null) return error.WrongReplicaPlacement;
            } else if ((restore_owner != null) != (options.restore_descriptor != null) or
                (restore_owner != null) != (binding.restore_binding != null)) return error.WrongReplicaPlacement;
            if (restore_owner) |restored| {
                const scope = binding.restore_binding orelse return error.WrongReplicaPlacement;
                if ((successor != null and !restored.published) or
                    !std.mem.eql(u8, restored.table_name, binding.table) or
                    !std.meta.eql(scope, try table.RestoreBinding.fromScope(restored.scope))) return error.WrongReplicaPlacement;
            }
            if (genesis.members.len != voters or genesis.table_id != binding.table_id or
                !std.meta.eql(genesis.fk_reservation, binding.fk_reservation))
                return error.WrongReplicaPlacement;
            if (authority.assignment.private_initial) |private| {
                try private.requireReservation(genesis.fk_reservation orelse return error.WrongReplicaPlacement);
                if (!std.mem.eql(u8, private.table_name, binding.table)) return error.WrongReplicaPlacement;
            }
            var members: [voters]u64 = undefined;
            for (&members, genesis.members) |*node, peer| node.* = peer.node_id;
            var config: Log.Config = .{
                .group = genesis.group_id,
                .node = host.node,
                .members = members,
                .epoch = 1,
                .ordered_membership = true,
                .incarnation = binding.metadata_incarnation,
                .application = try binding.applicationId(),
            };
            if (binding.metadata_group != host.metadata_group or binding.metadata_group != authority.catalog.metadata_group_id or
                !std.meta.eql(binding.metadata_incarnation, host.metadata_incarnation) or
                !std.meta.eql(binding.metadata_incarnation, authority.catalog.metadata_incarnation))
                return error.WrongTableHost;

            const ready_cut = if (successor) |input| planned: {
                const plan = input.plan;
                const ready = try successor_plan.ReadyCut.init(plan, .{ .index = input.cut.index, .hash = input.cut.hash });
                if (plan.metadata_group != binding.metadata_group or
                    !std.mem.eql(u8, &plan.metadata_incarnation, &binding.metadata_incarnation) or
                    plan.application != config.application or !plan.matchesSuccessor(genesis))
                    return error.WrongReplicaPlacement;
                if (authority.assignment.successor) |active| {
                    if (!std.meta.eql(ready, active.ready)) return error.WrongReplicaPlacement;
                }
                config.epoch = plan.predecessor_epoch + 1;
                config.parent = input.cut;
                break :planned ready;
            } else null;
            if (ready_cut == null and authority.assignment.successor != null) return error.WrongReplicaPlacement;

            const self = try a.create(Self);
            errdefer a.destroy(self);
            self.alloc = a;
            self.native_policy = native_policy;
            self.compaction_active = .init(false);
            self.root_path = try a.dupe(u8, options.root);
            errdefer a.free(self.root_path);
            binding.table = try a.dupe(u8, binding.table);
            errdefer a.free(binding.table);
            var peer_config = configuredPeer(options.peer, options.projection);
            var initialized_endpoints: usize = 0;
            errdefer for (peer_config.endpoints[0..initialized_endpoints]) |endpoint| a.free(endpoint);
            for (&peer_config.endpoints) |*endpoint| {
                endpoint.* = try a.dupe(u8, endpoint.*);
                initialized_endpoints += 1;
            }
            const parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(options.root) orelse ".", .{});
            defer parent.close(io);
            const fs = @import("antfly_runtime_fs").fs_paths;
            const admission_dir = if (options.admission_root) |root_path|
                try std.Io.Dir.cwd().openDir(io, root_path, .{})
            else
                null;
            defer if (admission_dir) |dir| dir.close(io);
            var marker_buf: [96]u8 = undefined;
            const marker = if (successor == null)
                try std.fmt.bufPrint(&marker_buf, "quepaxa-data-admitted-{d}", .{config.group})
            else
                try successorAdmissionMarker(&marker_buf, config.group, config.epoch);
            const admitted = if (admission_dir) |dir| blk: {
                dir.access(io, marker, .{}) catch |err| switch (err) {
                    error.FileNotFound => break :blk false,
                    else => return err,
                };
                break :blk true;
            } else false;
            const published_split = if (split_owner) |split| split.publication != null else false;
            // The original split roster cannot recreate its genesis after
            // publication. A successor may still stage the certified image
            // when a majority activated without this voter.
            if (published_split and successor == null and !admitted) return error.MissingReplicaLog;
            // Restore publication can complete on a quorum before this voter
            // enrolls. Its durable admission marker still requires recovery
            // once it has been allowed to vote.
            const mode = if (admitted) .recover else options.mode;
            const name = std.fs.path.basename(options.root);
            self.genesis = if (successor == null)
                try Genesis.open(io, parent, name, config, mode)
            else
                try Genesis.openSuccessor(io, parent, name, config, mode);
            errdefer self.genesis.deinit();
            // Admission is persisted only after genesis finishes. Losing the
            // serving marker cannot make a voter eligible for a fresh journal.
            if (admitted and self.genesis.pending) return error.InvalidReplicaEnrollment;
            reclaimLearnerSource(io, self.genesis.dir, config.group);
            if (successor) |input| {
                if (mode == .recover and self.genesis.pending and input.max_replay_entries == 0 and
                    input.application_snapshot == null and !try self.hasStagedSnapshot())
                    return error.IncompleteHandoff;
            }
            const generation = try voter_wal.Generation.read(io, self.genesis.dir);
            if (generation) |selected| {
                if (self.genesis.pending) return error.InvalidReplicaEnrollment;
                if (selected.checkpoint != .root) {
                    if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
                    if (options.projection.no_sync or !options.projection.native_source_delegate)
                        return error.DurableCompactionRequired;
                }
            }
            if (generation == null) try voter_wal.checkInitialWal(io, self.genesis.dir, self.genesis.pending);
            // A missing part of the selected generation makes this shard's
            // history unavailable. Keep other groups eligible for reconciliation.
            const generation_dir = if (generation) |selected| selected.openForReplay(io, self.genesis.dir) catch |err| switch (err) {
                error.FileNotFound => return error.MissingReplicaLog,
                else => return err,
            } else null;
            errdefer if (generation_dir) |dir| dir.close(io);
            const wal_path = if (generation) |selected|
                try selected.walPath(a, options.root)
            else
                try std.fmt.allocPrintSentinel(a, "{s}/wal", .{options.root}, 0);
            defer a.free(wal_path);
            self.journal = try replica_wal.open(io, wal_path.ptr, config, self.genesis.pending);
            // Opening has no live owner to flush if verification or admission
            // fails. Preserve the durable WAL for the next attempt.
            errdefer self.journal.abandonAfterCrash();
            var retained_copy: ?RetainedCopy = null;
            defer if (retained_copy) |copy| copy.source.file.close(io);
            const compacted = if (generation != null) null else if (successor) |input|
                try self.selectCompactedSuccessor(input, config, peer_config, admitted, &retained_copy)
            else
                null;
            if (generation) |selected| {
                self.log = try Log.recoverCompactedVoter(a, &self.journal, config, selected.cut, Peer.archiveCompaction(selected.snapshot, peer_config.key));
            } else if (compacted) |compaction| {
                const input = successor.?;
                const plan = ready_cut.?.plan_digest;
                self.log = Log.recoverCompactedSuccessor(a, &self.journal, config, plan, compaction) catch |err| recover: {
                    if (admitted or !self.genesis.pending) return err;
                    if (err != error.MissingReplicaLog and err != error.IncompleteHandoff) return err;
                    if (input.retained) |prior| {
                        try prior.peer.mutex.lock(io);
                        defer prior.peer.mutex.unlock(io);
                        break :recover try Log.installCompactedSuccessor(a, &self.journal, &prior.log, config, plan, compaction);
                    }
                    if (!try self.hasStagedSnapshot()) return error.ApplicationSnapshotRecoveryRequired;
                    const donor = input.predecessor orelse return err;
                    break :recover try Log.installCompactedSuccessor(a, &self.journal, &donor, config, plan, compaction);
                };
            } else {
                self.log = self.genesis.openLog(a, &self.journal) catch |err| recover: {
                    const input = successor orelse return err;
                    // An admitted voter may have cast new votes. Its WAL cannot be
                    // repaired by reinstalling the predecessor's sealed prefix.
                    if (admitted or !self.genesis.pending) return err;
                    if (err != error.MissingReplicaLog and err != error.IncompleteHandoff) return err;
                    const donor = input.predecessor orelse return err;
                    break :recover try self.genesis.installPlannedSuccessorLog(a, &self.journal, &donor, ready_cut.?.plan_digest);
                };
            }
            errdefer self.log.deinit();
            self.log.store.capacity_observer = .{ .ptr = self, .freeBytes = observeWalFreeBytes };
            if (generation) |selected| {
                if (selected.checkpoint != .install_snapshot)
                    try self.verifyVoterSnapshot(io, generation_dir.?, &self.log, selected, peer_config.key);
            }
            if (ready_cut) |ready| try self.log.requirePredecessorPlan(a, ready.plan_digest);
            if (generation == null) if (successor) |input| if (input.retained) |prior| {
                if (!prior.application_quiesced or prior.mount.apply != options.apply)
                    return error.WrongTableProjection;
                try prior.checkpoint.seedSuccessor(self.genesis.dir, &self.log, input.context);
            };
            self.results = .{ .table = options.apply, .compact_receipts = true, .native_first = if (binding.native_first) .{
                .application = config.application,
                .table_name = binding.table,
            } else null };
            errdefer self.results.deinit();
            // Capture by value before opening or replaying a checkpoint.
            // The admission's borrowed catalog buffers expire after open.
            const local = authority.local_root;
            const record = authority.assignment.intent.record;
            self.application_binding = .{
                .owner = options.apply,
                .group = config.group,
                .table = binding.table_id,
                .metadata_group = binding.metadata_group,
                .incarnation = binding.metadata_incarnation,
                .configuration = config.epoch,
                .statement_config = try @import("../metadata/storage/statement_activation.zig").QuePaxaConfig.init(config.epoch, config.application, &config.members),
                .predecessor_history = if (successor) |input| history: {
                    // requirePredecessorPlan bound this WAL to the catalog
                    // plan. Keep the log address, never a slice into a WAL
                    // generation that compaction can replace.
                    const Config = @import("../metadata/storage/statement_activation.zig").QuePaxaConfig;
                    var nodes: [voters]u64 = undefined;
                    if (input.plan.predecessor.len != nodes.len) return error.WrongReplicaPlacement;
                    for (&nodes, input.plan.predecessor) |*id, previous| id.* = previous.node_id;
                    break :history .{
                        .log = &self.log,
                        .epochAt = inheritedEpoch,
                        .seal = input.cut.index,
                        .predecessor = try Config.init(input.plan.predecessor_epoch, config.application, &nodes),
                        .slot = .{
                            .ordinal = record.replica_id,
                            .before = input.plan.predecessor[@intCast(record.replica_id - 1)],
                            .after = input.plan.successor[@intCast(record.replica_id - 1)],
                        },
                    };
                } else null,
                .member = .{ .node = local.node_id, .store = local.store_id, .replica = record.replica_id, .version = record.metadata_version, .root = local.root_incarnation },
            };
            self.machine = .{
                .alloc = a,
                .applied_sink = state_machine.noopAppliedIndexSink(),
                // Recovery checks the latest projection against the QuePaxa
                // WAL even when a snapshot was prepared on the source.
                .snapshot_builder = @import("../raft/managed_host.zig").dataApplySnapshotBuilderWithHistory(options.projection, .quepaxa),
                .delegate = self.application_binding.stateMachine(),
            };
            if (generation == null and !admitted) if (successor) |input| {
                try self.seedColdRetainedApplication(input, options.root, authority.local_root, compacted);
            };
            if (compacted != null and self.genesis.pending and !try Checkpoint.exists(io, self.genesis.dir)) {
                if (!try self.hasStagedSnapshot()) return error.ApplicationSnapshotRecoveryRequired;
                var empty = try self.genesis.openApplication(&self.log, self.machine.stateMachine(), self.results.observer());
                empty.deinit();
            }
            // Replay can outlive the installer. Keep the authenticated file
            // selected until the last rename or removal, even on cold resume.
            var recovery_package = if (generation == null and successor != null) try self.restoreSuccessorApplication(successor.?, peer_config, compacted, options.apply) else null;
            defer if (recovery_package) |source| source.file.close(io);
            const downloaded_snapshot = recovery_package != null;
            var promote_staged_snapshot = false;
            if (compacted) |selected| if (!downloaded_snapshot) {
                // A retained cursor can skip installation. Authenticate the
                // exact package we will promote as this voter's donor image.
                const staged = try self.hasStagedSnapshot();
                const pinned = if (staged) null else retained_copy;
                if (pinned == null) recovery_package = if (staged)
                    try openStaging(io, self.genesis.dir, staged_snapshot_name)
                else
                    try snapshot_files.Published.openFile(io, self.genesis.dir, Peer.compaction_snapshot_name, null, error.InvalidApplicationSnapshot);
                const publication = if (pinned) |copy| copy.source else recovery_package.?;
                const file = publication.file;
                const image = if (pinned) |copy| copy.image else try self.openSuccessorSnapshot(io, file, peer_config.key, selected);
                try Checkpoint.verifySnapshotCut(&self.log, image.cut, config.parent.?.index);
                try @import("../quepaxa/results.zig").Results.verifySnapshotFile(&self.log, image.cut.index, io, file, image.results_offset, image.results_len, image.results_encoding, TableApply.QuePaxaResults.rejection);
                try publication.requireCurrent(io, self.genesis.dir);
                promote_staged_snapshot = staged;
            };
            self.checkpoint = (if (generation != null and generation.?.checkpoint != .root) checkpoint: {
                const dir = generation_dir.?;
                const machine = self.machine.stateMachine();
                const observer = self.results.observer();
                if (generation.?.checkpoint == .install_snapshot) {
                    const file = try dir.openFile(io, voter_wal.snapshot_name, .{ .follow_symlinks = false });
                    defer file.close(io);
                    const verified = try self.checkedVoterSnapshot(io, file, &self.log, generation.?, peer_config.key);
                    break :checkpoint Checkpoint.openNativeSnapshotFile(io, dir, &self.log, machine, observer, file, verified, peer_config.key, staged_snapshot_limit, options.apply.quepaxaEnrollmentSnapshotInstaller());
                }
                break :checkpoint Checkpoint.openWithResults(io, dir, &self.log, machine, .recover, observer);
            } else self.genesis.openApplication(&self.log, self.machine.stateMachine(), self.results.observer())) catch |err| switch (err) {
                // The WAL exists, but its application cursor or result journal
                // is absent. Never expose a route backed by a partial projection.
                error.FileNotFound => return error.ApplicationSnapshotRecoveryRequired,
                else => return err,
            };
            errdefer self.checkpoint.deinit();
            if (generation) |selected| if (selected.checkpoint == .copied) {
                if (self.checkpoint.results.?.archive) |archive| {
                    if (archive.index < selected.snapshot.index) return error.WrongApplicationHistory;
                }
            };
            try self.validateProjection(options.projection);
            if (successor == null) if (restore_owner) |value|
                try self.prepareRestoreOwner(options, value, mode);
            if (successor) |input| {
                try self.replayInherited(&self.checkpoint, io, input.cut, input.max_replay_entries, input.context);
                try self.validateProjection(options.projection);
                // A crash can leave a partially replayed private bootstrap.
                // Verify its publication receipt at the sealed cut even on
                // resume, before the successor can vote.
                if (comptime linked_storage) if (restore_owner) |value| {
                    const native = options.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
                    try native.verifyPublishedRestoreOwner(a, config.group, value.table_name, value.scope);
                };
            }
            // Check the restored projection before exposing a peer or
            // publishing the local admission marker, including successors.
            const protocol = @import("../common/data_raft_protocol.zig");
            const active = try options.projection.raftBatchProtocolVersionForRequest(config.group);
            const statement_capability = protocol.mountedStatementDecoder(peer_config.decoder_version, peer_config.statement_decoder);
            if (active > protocol.raft_portable_native_snapshot_protocol_version and
                (!protocol.isMountedStatementFloor(active) or !protocol.supportsStatementDecoder(statement_capability)))
                return error.ApplicationDecoderUnavailable;
            if (compacted != null or generation != null) try self.checkpoint.confirmCompactedVoting(&self.log);
            if (promote_staged_snapshot) {
                // The retained projection already has its own verified cursor.
                // Keep the package so this voter can donate its compacted history.
                try finishSuccessorSnapshot(io, self.genesis.dir, recovery_package.?, Peer.compaction_snapshot_name);
            } else if (recovery_package) |source| {
                try source.requireCurrent(io, self.genesis.dir);
            } else if (retained_copy) |copy| {
                try copy.source.requireCurrent(io, self.genesis.dir);
            }
            try self.genesis.finish(&self.log, &self.checkpoint);
            if (admission_dir) |dir| {
                const file = try snapshot_files.create(io, dir, marker, .preserve);
                defer file.close(io);
                try file.sync(io);
                try fs.syncDirectoryHandlePortable(io, dir);
            }
            if (downloaded_snapshot) {
                // A compacted voter can donate the authenticated package
                // after retirement. A fully replayed voter can drop it.
                try finishSuccessorSnapshot(io, self.genesis.dir, recovery_package.?, if (compacted != null) Peer.compaction_snapshot_name else null);
            }
            // A learner checkpoint or full WAL replay can finish the handoff
            // even if a previous donor left an incomplete snapshot.
            if (successor != null) self.discardSnapshotDownload();
            self.reclaimSuperseded(generation, self.checkpoint.results.?.archive != null) catch |err| {
                if (err == error.Canceled) return err;
                std.log.warn("QuePaxa superseded WAL cleanup deferred group_id={d} err={s}", .{ config.group, @errorName(err) });
            };
            self.peer = .{
                .alloc = a,
                .io = io,
                .log = &self.log,
                .transport = options.executor,
                .config = peer_config,
                .handoff_application = if (linked_storage) &self.checkpoint else null,
                .voter_snapshot_dir = generation_dir,
                .native_policy = self.native_policy,
            };
            self.mount = .{ .peer = &self.peer, .sink = &self.checkpoint, .apply = options.apply, .checkpoint_binding = &self.application_binding, .binding = binding, .max_local_batch = options.max_local_batch, .sql_lock_authorizer = options.sql_lock_authorizer, .replicated_transaction_authorizer = options.replicated_transaction_authorizer, .split_authority = options.split_authority };
            self.follower = .{ .peer = &self.peer, .sink = &self.checkpoint, .idle_ms = 25, .entry_budget = self.mount.max_entries };
            self.host = host;
            self.placement_version = authority.assignment.intent.record.metadata_version;
            self.registration = null;
            self.application_quiesced = false;
            self.successor_checkpoint = if (ready_cut) |cut| .{ .cut = cut, .member = authority.local_root } else null;
            return self;
        }

        fn verifyVoterSnapshot(self: *const Self, io: std.Io, dir: std.Io.Dir, log: *Log, generation: voter_wal.Generation, key: [32]u8) !void {
            const file = try dir.openFile(io, voter_wal.snapshot_name, .{ .follow_symlinks = false });
            defer file.close(io);
            _ = try self.checkedVoterSnapshot(io, file, log, generation, key);
        }

        /// The donor's download authorization lives in the mounted peer.
        /// Call under the genesis lock with no live peer for this root.
        pub fn reclaimLearnerSource(io: std.Io, root: std.Io.Dir, group: u64) void {
            var removed = false;
            for ([_][]const u8{ Peer.learner_snapshot_name, learner_source_partial }) |name| {
                root.deleteFile(io, name) catch |err| switch (err) {
                    error.FileNotFound => continue,
                    else => {
                        std.log.warn("QuePaxa learner source cleanup failed group_id={d} name={s} err={s}", .{ group, name, @errorName(err) });
                        continue;
                    },
                };
                removed = true;
            }
            if (removed) {
                const fs = @import("antfly_runtime_fs").fs_paths;
                fs.syncDirectoryHandlePortable(io, root) catch |err|
                    std.log.warn("QuePaxa learner source cleanup sync failed group_id={d} err={s}", .{ group, @errorName(err) });
            }
        }

        pub fn reclaimSuperseded(self: *Self, generation: ?voter_wal.Generation, archived: bool) !void {
            const io = self.genesis.io;
            const root = self.genesis.dir;
            try voter_wal.Generation.reclaimSuperseded(generation, io, root);
            if (generation) |selected| {
                if (selected.checkpoint == .copied and archived)
                    try Checkpoint.reclaimRootJournal(io, root);
            }
        }

        fn checkedVoterSnapshot(self: *const Self, io: std.Io, file: std.Io.File, log: *Log, generation: voter_wal.Generation, key: [32]u8) !Snapshot.NativeFile {
            const image = try self.native_policy.openFile(io, file, key, log.config.incarnation, staged_snapshot_limit);
            try Checkpoint.verifySnapshotCut(log, image.cut, generation.cut.index);
            const anchor: qp.membership.Anchor = .{ .index = image.cut.index, .hash = image.cut.prefix };
            if (!std.meta.eql(anchor, generation.snapshot)) return error.WrongApplicationHistory;
            return image;
        }

        fn successorSnapshotProgress(self: *const Self, input: Successor) !@import("../quepaxa/handoff_client.zig").SnapshotResume {
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update(&try input.plan.digest());
            var index: [8]u8 = undefined;
            std.mem.writeInt(u64, &index, input.cut.index, .little);
            hash.update(&index);
            hash.update(&input.cut.hash);
            var scope: [32]u8 = undefined;
            hash.final(&scope);
            return .{ .dir = self.genesis.dir, .name = staged_snapshot_progress, .scope = scope };
        }

        fn discardSnapshotDownload(self: *const Self) void {
            self.genesis.dir.deleteFile(self.genesis.io, staged_snapshot_partial) catch {};
            self.genesis.dir.deleteFile(self.genesis.io, staged_snapshot_progress) catch {};
        }

        const RetainedCopy = struct { source: snapshot_files.Published, image: Snapshot.NativeFile };

        fn openStaging(io: std.Io, dir: std.Io.Dir, name: []const u8) !snapshot_files.Published {
            const opened = try snapshot_files.Published.openFile(io, dir, name, null, error.InvalidApplicationSnapshot);
            errdefer opened.file.close(io);
            // A pre-enrollment spool can need tighter permissions. Capture
            // the resulting ctime before package authentication.
            _ = try snapshot_files.stagingSize(io, opened.file);
            return snapshot_files.pinStaging(io, dir, name, opened.file);
        }

        fn compactionCut(config: Log.Config, anchor: qp.membership.Anchor) Snapshot.Cut {
            return .{ .group = config.group, .application = config.application, .index = anchor.index, .prefix = anchor.hash };
        }

        fn openSuccessorSnapshot(self: *const Self, io: std.Io, file: std.Io.File, key: [32]u8, compacted: ?Log.Compaction) !Snapshot.NativeFile {
            const config = self.log.config;
            if (compacted) |base| {
                return self.native_policy.openCompacted(io, file, key, config.incarnation, staged_snapshot_limit, compactionCut(config, base.snapshot));
            }
            return self.native_policy.openFile(io, file, key, config.incarnation, staged_snapshot_limit);
        }

        fn selectCompactedSuccessor(self: *Self, input: Successor, config: Log.Config, peer: Peer.Config, admitted: bool, retained_copy: *?RetainedCopy) !?Log.Compaction {
            const retained = if (input.retained) |prior| try prior.compactedHistoryAnchor() else null;
            if (try Log.compactedSuccessorSnapshot(self.alloc, &self.journal)) |anchor| {
                if (input.retained != null and !std.meta.eql(retained, @as(?qp.membership.Anchor, anchor)))
                    return error.WrongReplicaPlacement;
                return Peer.archiveCompaction(anchor, peer.key);
            }
            if (retained) |anchor| {
                if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
                const prior = input.retained.?;
                if (admitted or !self.genesis.pending or self.journal.lastLsn() != 0 or
                    !prior.application_quiesced or anchor.index > input.cut.index or input.retained_root != null)
                    return error.WrongReplicaPlacement;
                try input.context.ensureActive();
                const io = self.genesis.io;
                const name = Peer.compaction_snapshot_name;
                const source = prior.peer.voter_snapshot_dir orelse prior.checkpoint.dir;
                const stat = try source.statFile(io, name, .{ .follow_symlinks = false });
                if (stat.kind != .file or stat.size > staged_snapshot_limit) return error.InvalidApplicationSnapshot;
                try self.native_policy.requireSource(io, source, name);
                // Copy to a private inode so damage to a retired archive
                // cannot modify this voter's recovery package.
                std.Io.Dir.copyFile(source, name, self.genesis.dir, name, io, .{ .permissions = snapshot_files.permissions, .replace = false }) catch |err| switch (err) {
                    error.PathAlreadyExists => {},
                    else => return err,
                };
                // No WAL has adopted this private copy yet. A failed attempt
                // can leave a different or incomplete package at this path.
                // Pin the verified handle through replay to avoid a second MAC
                // pass over the full image when checking its receipt journal.
                const publication = try openStaging(io, self.genesis.dir, name);
                const file = publication.file;
                var discard = false;
                errdefer {
                    if (discard) publication.requireCurrent(io, self.genesis.dir) catch {
                        discard = false;
                    };
                    if (discard) snapshot_files.discardFile(io, self.genesis.dir, name);
                    file.close(io);
                }
                const image = self.native_policy.openCompacted(io, file, peer.key, config.incarnation, staged_snapshot_limit, compactionCut(config, anchor)) catch |err| {
                    discard = switch (err) {
                        error.InvalidApplicationSnapshot, error.SnapshotTooLarge, error.WrongApplicationCheckpoint, error.WrongApplicationHistory => true,
                        else => false,
                    };
                    return err;
                };
                try file.sync(io);
                try @import("antfly_runtime_fs").fs_paths.syncDirectoryHandlePortable(io, self.genesis.dir);
                try publication.requireCurrent(io, self.genesis.dir);
                retained_copy.* = .{ .source = publication, .image = image };
                return Peer.archiveCompaction(anchor, peer.key);
            }
            const donor = input.predecessor orelse {
                if (input.compacted_history) return error.HandoffUnavailable;
                return null;
            };
            if (comptime !linked_storage) {
                if (input.compacted_history) return error.UnsupportedOperation;
                return null;
            }
            if (admitted or !self.genesis.pending or self.journal.lastLsn() != 0) {
                if (input.compacted_history) return error.ExistingReplicaLog;
                return null;
            }
            const a = self.alloc;
            const io = self.genesis.io;
            const dir = self.genesis.dir;
            const fs = @import("antfly_runtime_fs").fs_paths;
            const history = try donor.handoffInfo(a);
            if (history.epoch != input.plan.predecessor_epoch or history.application != config.application or
                !std.meta.eql(history.anchor, input.cut) or !std.meta.eql(history.snapshot_base, config.snapshot_base))
                return error.WrongPredecessorHistory;
            // A new root needs the published physical image of an application
            // created privately. Once the image is verified at a certified cut,
            // apply only the committed suffix.
            const needs_published_image = (input.plan.fk_reservation != null or
                input.plan.restore_origin != null or input.plan.split_reservation != null) and
                input.retained == null and input.retained_root == null;
            const required = input.compacted_history or history.compacted_through != 0 or needs_published_image;
            if (input.compacted_history) {
                const capability = try donor.compactedHistoryEntry(a, input.cut.index);
                capability.deinit(a);
            }
            if (try self.hasStagedSnapshot()) {
                const publication = try openStaging(io, dir, staged_snapshot_name);
                const file = publication.file;
                defer file.close(io);
                const image = try self.native_policy.openFile(io, file, peer.key, config.incarnation, staged_snapshot_limit);
                const anchor = try snapshotAnchor(image.cut, config, input.cut, 0);
                if (anchor.index >= history.compacted_through) {
                    // A crash may have interrupted the previous rename before
                    // the directory sync. Settle it before committing the WAL.
                    try fs.syncDirectoryHandlePortable(io, dir);
                    try publication.requireCurrent(io, dir);
                    return Peer.archiveCompaction(anchor, peer.key);
                }
                // No WAL has adopted this package yet. Another donor can
                // supply a newer checkpoint for the same sealed prefix.
            }
            if (input.learner_checkpoint) |path| {
                if (try self.adoptLearnerCheckpoint(path, donor, input, config, peer, history.compacted_through)) |anchor|
                    return Peer.archiveCompaction(anchor, peer.key);
            }
            if (!required and (donor.history_epoch == null or input.retained != null or input.retained_root != null))
                return null;
            const progress = try self.successorSnapshotProgress(input);
            const file = try snapshot_files.create(io, dir, staged_snapshot_partial, if (input.application_snapshot != null) .replace else .preserve);
            defer file.close(io);
            if (input.application_snapshot) |provided| {
                try progress.clear(io);
                if (provided.bytes.len > provided.max_bytes or provided.bytes.len > staged_snapshot_limit)
                    return error.SnapshotTooLarge;
                try file.writeStreamingAll(io, provided.bytes);
            } else if (!try donor.resumeApplicationSnapshot(a, io, file, input.cut.index, progress)) {
                if (required) return error.ApplicationSnapshotRecoveryRequired;
                return null;
            }
            const partial = try snapshot_files.pinStaging(io, dir, staged_snapshot_partial, file);
            const image = self.native_policy.openFile(io, file, peer.key, config.incarnation, staged_snapshot_limit) catch |err| {
                try partial.requireCurrent(io, dir);
                self.discardSnapshotDownload();
                return err;
            };
            const anchor = snapshotAnchor(image.cut, config, input.cut, history.compacted_through) catch |err| {
                try partial.requireCurrent(io, dir);
                self.discardSnapshotDownload();
                return err;
            };
            try file.sync(io);
            _ = try snapshot_files.moveStaging(io, dir, partial, dir, staged_snapshot_name, .replace);
            try progress.clear(io);
            try fs.syncDirectoryHandlePortable(io, dir);
            try input.context.ensureActive();
            return Peer.archiveCompaction(anchor, peer.key);
        }

        fn adoptLearnerCheckpoint(self: *Self, path: []const u8, donor: Peer.HandoffClient, input: Successor, config: Log.Config, peer: Peer.Config, compacted_through: u64) !?qp.membership.Anchor {
            if (input.retained != null or input.retained_root != null or input.application_snapshot != null) return null;
            const io = self.genesis.io;
            const fs = @import("antfly_runtime_fs").fs_paths;
            const spool = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(path) orelse ".", .{ .follow_symlinks = false });
            defer spool.close(io);
            const name = std.fs.path.basename(path);
            const publication = openStaging(io, spool, name) catch |err| switch (err) {
                error.FileNotFound => return null,
                else => return err,
            };
            const file = publication.file;
            defer file.close(io);
            const image = self.native_policy.openFile(io, file, peer.key, config.incarnation, staged_snapshot_limit) catch |err| switch (err) {
                error.InvalidApplicationSnapshot, error.SnapshotTooLarge => return null,
                else => return err,
            };
            if (donor.required_snapshot_prefix != null and !image.protected_native) return null;
            const anchor = snapshotAnchor(image.cut, config, input.cut, compacted_through) catch return null;
            if (!(donor.confirmsSealedPrefix(self.alloc, anchor.index, config.application, anchor.hash) catch |err| switch (err) {
                error.HandoffUnavailable => false,
                else => return err,
            })) return null;
            try input.context.ensureActive();
            _ = try snapshot_files.moveStaging(io, spool, publication, self.genesis.dir, staged_snapshot_name, .replace);
            try fs.syncDirectoryHandlePortable(io, self.genesis.dir);
            try fs.syncDirectoryHandlePortable(io, spool);
            std.log.info("QuePaxa successor adopted learner checkpoint group_id={d} index={d}", .{ config.group, anchor.index });
            return anchor;
        }

        fn snapshotAnchor(cut: Snapshot.Cut, config: Log.Config, seal: qp.membership.Anchor, compacted_through: u64) !qp.membership.Anchor {
            if (cut.index < compacted_through or cut.index > seal.index or cut.group != config.group or cut.application != config.application)
                return error.InvalidApplicationSnapshot;
            return .{ .index = cut.index, .hash = cut.prefix };
        }

        fn requireExactSnapshot(io: std.Io, file: std.Io.File, length: usize, expected: []const u8) !void {
            if (length != expected.len) return error.ConflictingApplicationSnapshot;
            var buffer: [64 * 1024]u8 = undefined;
            var offset: usize = 0;
            while (offset < length) {
                const chunk = buffer[0..@min(buffer.len, length - offset)];
                if (try file.readPositionalAll(io, chunk, offset) != chunk.len or
                    !std.mem.eql(u8, chunk, expected[offset..][0..chunk.len]))
                    return error.ConflictingApplicationSnapshot;
                offset += chunk.len;
            }
        }

        fn hasStagedSnapshot(self: *const Self) !bool {
            self.genesis.dir.access(self.genesis.io, staged_snapshot_name, .{}) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            return true;
        }

        fn seedColdRetainedApplication(
            self: *Self,
            input: Successor,
            root: []const u8,
            local_root: placement.Genesis.Member,
            compacted: ?Log.Compaction,
        ) !void {
            const path = input.retained_root orelse return;
            const io = self.genesis.io;
            if (try Checkpoint.exists(io, self.genesis.dir)) return;
            if (input.retained != null or std.mem.eql(u8, path, root) or
                !std.mem.eql(u8, std.fs.path.dirname(path) orelse ".", std.fs.path.dirname(root) orelse "."))
                return error.WrongReplicaPlacement;
            for (input.plan.predecessor) |member| {
                if (std.meta.eql(member, local_root)) break;
            } else return error.WrongReplicaRoot;
            const old = std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => if (compacted != null) return else return error.ApplicationSnapshotRecoveryRequired,
                else => return err,
            };
            defer old.close(io);
            const root_lock = try @import("../replication/replica_root.zig").lockReplica(io, old);
            defer root_lock.close(io);
            const old_generation = try voter_wal.Generation.read(io, old);
            const old_checkpoint = if (old_generation != null and old_generation.?.checkpoint != .root)
                try old_generation.?.openDir(io, old)
            else
                null;
            defer if (old_checkpoint) |dir| dir.close(io);
            var cursor = Checkpoint.openWithResults(io, old_checkpoint orelse old, &self.log, self.machine.stateMachine(), .recover, self.results.observer()) catch |err| switch (err) {
                error.FileNotFound, error.ApplicationSnapshotRecoveryRequired => {
                    if (compacted != null) return;
                    return error.ApplicationSnapshotRecoveryRequired;
                },
                else => return err,
            };
            defer cursor.deinit();
            // The snapshot supplies the pruned entries. A verified local
            // cursor beyond that cut already covers them and can replay the
            // remaining suffix directly against the retained projection.
            if (compacted) |base| if (try cursor.appliedIndex(self.log.config.group) <= base.snapshot.index) return;
            try cursor.seedSuccessorPrefix(self.genesis.dir, &self.log, input.context);
        }

        fn restoreSuccessorApplication(self: *Self, input: Successor, peer: Peer.Config, compacted: ?Log.Compaction, apply: *TableApply) !?snapshot_files.Published {
            if (comptime !linked_storage) return null;
            if (input.retained != null or (input.retained_root != null and compacted == null)) return null;

            const a = self.alloc;
            const io = self.genesis.io;
            const dir = self.genesis.dir;
            const machine = self.machine.stateMachine();
            const observer = self.results.observer();
            const installer = apply.quepaxaEnrollmentSnapshotInstaller();
            const fs = @import("antfly_runtime_fs").fs_paths;
            if (compacted) |base| if (input.retained_root != null and try Checkpoint.exists(io, dir)) {
                // A previous attempt may have seeded the local cursor before
                // installing or publishing the donor's recovery package.
                const usable = blk: {
                    var cursor = Checkpoint.openWithResults(io, dir, &self.log, machine, .recover, observer) catch |err| switch (err) {
                        error.ApplicationSnapshotRecoveryRequired => break :blk false,
                        else => return err,
                    };
                    defer cursor.deinit();
                    break :blk try cursor.appliedIndex(self.log.config.group) > base.snapshot.index;
                };
                if (usable) return null;
            };
            if (try self.hasStagedSnapshot()) {
                const publication = try openStaging(io, dir, staged_snapshot_name);
                const file = publication.file;
                errdefer file.close(io);
                const image = try self.openSuccessorSnapshot(io, file, peer.key, compacted);
                try Checkpoint.verifySnapshotCut(&self.log, image.cut, input.cut.index);
                if (input.application_snapshot) |explicit|
                    try requireExactSnapshot(io, file, image.length, explicit.bytes);
                // Settle an interrupted publication before resuming the
                // checkpoint claim, which names these exact authenticated bytes.
                try fs.syncDirectoryHandlePortable(io, dir);
                try input.context.ensureActive();
                try publication.requireCurrent(io, dir);
                var checkpoint = try Checkpoint.openNativeSnapshotFile(io, dir, &self.log, machine, observer, file, image, peer.key, staged_snapshot_limit, installer);
                checkpoint.deinit();
                return publication;
            }

            if (input.application_snapshot) |snapshot| {
                try input.context.ensureActive();
                if (!try Checkpoint.exists(io, dir)) {
                    var empty = try self.genesis.openApplication(&self.log, machine, observer);
                    empty.deinit();
                }
                try Checkpoint.restoreNativeSnapshot(io, dir, &self.log, machine, observer, snapshot.bytes, peer.key, snapshot.max_bytes, input.cut.index, installer);
                return null;
            }

            const donor = input.predecessor orelse return null;
            if (donor.history_epoch != null) return null;
            {
                var checkpoint = try self.genesis.openApplication(&self.log, machine, observer);
                defer checkpoint.deinit();
                if (!try checkpoint.canRestoreSnapshot()) return null;
            }
            const progress = try self.successorSnapshotProgress(input);
            const file = try snapshot_files.create(io, dir, staged_snapshot_partial, .preserve);
            defer file.close(io);
            const downloaded = donor.resumeApplicationSnapshot(a, io, file, input.cut.index, progress) catch |err| switch (err) {
                error.HandoffUnavailable, error.UnknownPeer, error.ConnectionRefused, error.Timeout => false,
                else => return err,
            };
            if (!downloaded) return null;
            const partial = try snapshot_files.pinStaging(io, dir, staged_snapshot_partial, file);
            const image = self.openSuccessorSnapshot(io, file, peer.key, compacted) catch |err| {
                try partial.requireCurrent(io, dir);
                self.discardSnapshotDownload();
                return err;
            };
            Checkpoint.verifySnapshotCut(&self.log, image.cut, input.cut.index) catch |err| {
                try partial.requireCurrent(io, dir);
                self.discardSnapshotDownload();
                return err;
            };
            // Persist the verified package before storage installation. The
            // donor can disappear while the installer is recovering.
            try file.sync(io);
            const publication = try snapshot_files.moveStaging(io, dir, partial, dir, staged_snapshot_name, .preserve);
            try progress.clear(io);
            try fs.syncDirectoryHandlePortable(io, dir);
            try input.context.ensureActive();
            const reader = try snapshot_files.reopenForMapping(io, dir, publication);
            errdefer reader.file.close(io);
            var checkpoint = try Checkpoint.openNativeSnapshotFile(io, dir, &self.log, machine, observer, reader.file, image, peer.key, staged_snapshot_limit, installer);
            checkpoint.deinit();
            return reader;
        }

        fn prepareRestoreOwner(self: *Self, options: Options, admitted: placement.RestoreOwner, mode: Genesis.Mode) !void {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const a = self.alloc;
            const group = options.authority.assignment.genesis.group_id;
            const descriptor = options.restore_descriptor orelse return error.WrongReplicaPlacement;
            const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
            const target = admitted.scope.target_namespace;
            if (descriptor.sql_persistence != null or !descriptor.identity.eql(.{
                .table_id = target.table_id,
                .shard_id = target.shard_id,
                .range_id = target.range_id,
            })) return error.WrongReplicaPlacement;
            const bootstrap = try record_reader.parseFromSlice(staging.OwnerBootstrap, a, descriptor.restore_bootstrap_json, .{});
            defer bootstrap.deinit();
            try bootstrap.value.validate();
            if (!std.mem.eql(u8, bootstrap.value.table_name, admitted.table_name) or
                !std.meta.eql(options.binding.restore_binding.?, try table.RestoreBinding.fromScope(bootstrap.value.scope)))
                return error.RestoreStagingScopeChanged;
            const applied = try self.checkpoint.appliedIndex(group);
            const native = options.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            if (applied > 1 or (admitted.published and mode == .recover)) {
                // The protocol barrier alone does not modify the native image.
                // A previously admitted replica needs its existing image.
                // A late voter can prime from the authorized bootstrap and
                // replay the committed restore commands from its peers.
                const path = try std.fmt.allocPrint(a, "{s}/group-{d}/table-db", .{ options.admission_root.?, group });
                defer a.free(path);
                std.Io.Dir.cwd().access(self.genesis.io, path, .{}) catch |err| switch (err) {
                    error.FileNotFound => return error.ApplicationSnapshotRecoveryRequired,
                    else => return err,
                };
            }
            if (applied > 1) {
                const status = native.restoreOwnerControl(a, group, admitted.table_name, descriptor, .{
                    .scope = bootstrap.value.scope,
                    .action = .status,
                }, null, .{}, .{}) catch |err| {
                    if (!admitted.published or (err != error.StorageKernelOwnerStaleDescriptor and err != error.RestoreValidationPending)) return err;
                    // Verify the persisted publication on the existing root.
                    // A later index build must not keep the group from voting.
                    return native.verifyPublishedRestoreOwner(a, group, admitted.table_name, bootstrap.value.scope) catch |verify_err| switch (verify_err) {
                        error.RestoreStagingInProgress => error.RestoreValidationPending,
                        else => verify_err,
                    };
                };
                if (status.phase == .reserved) return error.ApplicationSnapshotRecoveryRequired;
            } else {
                try native.primeRestoreOwner(group, admitted.table_name, descriptor);
            }
        }

        fn inheritedEpoch(ptr: *const anyopaque, index: u64) !u64 {
            const log: *const Log = @ptrCast(@alignCast(ptr));
            return (try log.committedPosition(index)).epoch;
        }

        fn validateProjection(self: *Self, projection: *ApplyStore) !void {
            const group = self.log.config.group;
            const complete = try self.checkpoint.appliedIndex(group);
            const batch = try projection.latestBatch(group);
            const index = if (batch) |value| value.commit_index else 0;
            // A crash can leave the projection one command ahead of the
            // shared checkpoint. The application still replays that slot.
            if (index < complete or index - complete > 1 or index > self.log.committed)
                return error.ProjectionCheckpointMismatch;
            if (index == 0) return;
            const latest = batch.?;
            if (latest.entry_count == 0) {
                // Snapshot installation publishes an empty projection batch
                // at the cut. The durable checkpoint certifies that exact
                // image after matching its WAL prefix and syncing results.
                if (index == complete and self.checkpoint.restoredSnapshotIndex() == index and
                    latest.last_entry_index == index and latest.last_entry_term == 0) return;
                return error.ProjectionCheckpointMismatch;
            }

            const decided = (try self.log.next(self.alloc, index - 1)) orelse return error.ProjectionCheckpointMismatch;
            defer decided.content.deinit(self.alloc);
            const entry = committedEntry(decided);
            if (latest.last_entry_index != index or latest.last_entry_term != entry.term)
                return error.ProjectionCheckpointMismatch;
            const max_bytes = @max(entry.data.len, 1);
            if (comptime linked_storage) {
                var stored = try projection.committedNormalEntry(group, entry.term, index, max_bytes);
                defer stored.deinit();
                if (!std.mem.eql(u8, entry.data, stored.bytes())) return error.ProjectionCheckpointMismatch;
            } else {
                const stored = try projection.committedNormalEntry(self.alloc, group, entry.term, index, max_bytes);
                defer self.alloc.free(stored);
                if (!std.mem.eql(u8, entry.data, stored)) return error.ProjectionCheckpointMismatch;
            }
        }

        /// Start catch-up after the serving endpoints are installed.
        pub fn startFollowing(self: *Self) !void {
            if (self.registration == null or self.application_quiesced) return error.ReplicaNotServing;
            try self.follower.start();
        }

        pub fn remountAfterCompaction(self: *Self, router: *Router) !void {
            self.peer.endMaintenanceDrain();
            self.follower = .{ .peer = &self.peer, .sink = &self.checkpoint, .idle_ms = 25, .entry_budget = self.mount.max_entries };
            try self.publishServing(router);
        }

        pub fn scheduleFollowing(self: *Self, scheduler: *FollowerScheduler) !void {
            if (self.registration == null or self.application_quiesced) return error.ReplicaNotServing;
            try self.follower.startScheduled(scheduler);
        }

        pub fn hasSnapshotHint(self: *const Self) bool {
            return self.follower.hasSnapshotHint();
        }

        /// Called by the placement owner. Another follower can fill the gap
        /// while this probe is in flight, so recheck the prefix after the RPC.
        pub fn snapshotRepairDonor(self: *Self, context: operation.RequestContext) !?u64 {
            const voter = self.follower.takeSnapshotHint() orelse return null;
            const node = self.log.config.members[voter];
            const offer = (try self.peer.voterSnapshotDonor(self.alloc, node, context)) orelse return null;
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            if (self.log.sealed != null or self.log.committed >= offer.snapshot.index) return null;
            return node;
        }

        /// Capture a quorum-confirmed snapshot for an offline receiver with
        /// the matching durable history and replica key.
        pub fn captureApplicationSnapshot(self: *Self, a: std.mem.Allocator, limit: usize) ![]u8 {
            if (comptime !linked_storage) return error.StorageKernelSnapshotUnavailable;
            if (self.registration == null or self.application_quiesced) return error.ReplicaNotServing;
            try self.follower.check();
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            return self.checkpoint.captureNativeSnapshot(a, &self.peer, entropy.interface(), self.mount.max_entries, self.mount.max_rounds, limit);
        }

        pub fn appliedIndex(self: *Self) !u64 {
            try self.follower.check();
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return self.checkpoint.appliedIndex(self.log.config.group);
        }

        fn observeWalFreeBytes(ptr: *anyopaque) ?u64 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            // Called only by WalStore.noteDiskFull on ENOSPC. An append
            // can fail before reaching the LSM file writer.
            var available: ?u64 = null;
            defer std.log.warn("QuePaxa WAL full group_id={d} voter={d} available_bytes={?d}", .{
                self.log.config.group, self.log.config.node, available,
            });
            const fs = @import("antfly_platform").filesystem;
            if (!fs.capacity_supported) return null;
            const path = self.activeWalPath() orelse return null;
            defer self.alloc.free(path);
            const capacity = fs.capacity(path) catch return null;
            available = capacity.available_bytes;
            return available;
        }

        fn activeWalPath(self: *Self) ?[:0]u8 {
            const selected = voter_wal.Generation.read(self.genesis.io, self.genesis.dir) catch return null;
            return if (selected) |generation|
                generation.walPath(self.alloc, self.root_path) catch return null
            else
                std.fmt.allocPrintSentinel(self.alloc, "{s}/{s}", .{ self.root_path, voter_wal.wal_name }, 0) catch return null;
        }

        /// Reported free space can exceed the logical record size when an
        /// append fails. Wait for additional capacity on the active WAL's
        /// filesystem before draining and replaying the fenced replica.
        pub fn diskSpaceAllowsWalRecovery(self: *Self) bool {
            if (!self.peer.mutex.tryLock()) return false;
            const failure = self.log.store.capacity_failure;
            self.peer.mutex.unlock(self.peer.io);
            const pressure = failure orelse return false;
            const fs = @import("antfly_platform").filesystem;
            if (!fs.capacity_supported) return false;
            const path = self.activeWalPath() orelse return false;
            defer self.alloc.free(path);
            const capacity = fs.capacity(path) catch return false;
            return voter_wal.canAttemptRecovery(self.genesis.io, path, capacity.available_bytes, pressure) catch false;
        }

        pub fn drainRoutes(self: *Self) void {
            self.follower.stop();
            if (self.registration) |registration| {
                if (self.application_quiesced)
                    registration.peer.unmount() catch unreachable
                else
                    registration.unmount() catch unreachable;
                self.registration = null;
            }
        }

        pub fn deinit(self: *Self) void {
            std.debug.assert(!self.compaction_active.load(.acquire));
            self.drainRoutes();
            self.peer.closeVoterSnapshotTransfers();
            self.checkpoint.deinit();
            if (self.peer.voter_snapshot_dir) |dir| dir.close(self.peer.io);
            self.results.deinit();
            const wal_poisoned = self.log.store.poisoned;
            self.log.deinit();
            // An ambiguous append must be resolved by WAL replay. Closing
            // normally could flush the failed owner's in-memory state.
            if (wal_poisoned) self.journal.abandonAfterCrash() else self.journal.close();
            self.genesis.deinit();
            for (self.peer.config.endpoints) |endpoint| self.alloc.free(endpoint);
            self.alloc.free(self.mount.binding.table);
            self.alloc.free(self.root_path);
            self.alloc.destroy(self);
        }
    };
}
