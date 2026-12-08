// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const handoff = @import("antfly").raft.storage.quepaxa_handoff;

pub const Package = struct {
    plan: handoff.Plan,
    seals: []const handoff.Receipt = &.{},
};

pub fn read(io: std.Io, alloc: std.mem.Allocator, path: []const u8) !std.json.Parsed(Package) {
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(64 * 1024));
    defer alloc.free(raw);
    return std.json.parseFromSlice(Package, alloc, raw, .{ .allocate = .alloc_always });
}

pub fn rootKey(env: *const std.process.Environ.Map) ![32]u8 {
    const hex = env.get("ANTFLY_TEST_RECOVERY_KEY") orelse return error.MissingServiceKey;
    var root: [32]u8 = undefined;
    _ = try std.fmt.hexToBytes(&root, hex);
    return root;
}

test "Raft handoff refuses an uncommitted durable suffix" {
    const storage = @import("antfly").raft.storage;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/raft-tail", .{tmp.sub_path});
    defer alloc.free(root);
    const plan: handoff.Plan = .{
        .migration = 1,
        .group = 2,
        .term = 3,
        .index = 1,
        .application = 1,
        .snapshot_sha256 = @splat(0),
        .source_voters = &.{ 1, 2, 3 },
        .target_voters = &.{ 4, 5, 6 },
    };
    var layout = try storage.ReplicaPathLayout.initForLocalNode(alloc, root, plan.group, 1);
    defer layout.deinit(alloc);
    {
        var state = try storage.WalReplicaState.init(alloc, layout, .{});
        defer state.deinit();
        try state.groupStorage().persistReady(plan.group, .{
            .hard_state = .{ .current_term = plan.term, .commit_index = plan.index },
            .conf_state = .{ .voters = @constCast(plan.source_voters) },
            .entries = &.{
                .{ .term = plan.term, .index = 1, .data = @constCast("committed") },
                .{ .term = plan.term, .index = 2, .data = @constCast("in flight") },
            },
        });
        try state.setAppliedIndex(1);
        try state.flushForShutdown();
    }
    const Application = struct {
        pub fn verifySourceSnapshot(_: @This(), _: std.mem.Allocator, _: handoff.Plan) !void {
            return error.UnexpectedApplicationCheck;
        }
    };
    try std.testing.expectError(error.SourcePrefixChanged, storage.WalReplicaState.prepareQuePaxaHandoff(alloc, root, 1, plan, @splat(7), Application{}));
    var reopened = try storage.WalReplicaState.init(alloc, layout, .{});
    defer reopened.deinit();
    try std.testing.expectEqual(2, try reopened.storage().lastIndex());
    try std.testing.expectEqual(1, reopened.completedAppliedIndex());
}

fn expectCounter(store: *@import("antfly").data.ApplyStore, group: u64, value: []const u8) !void {
    const a = std.testing.allocator;
    const rows = try store.groupState(a, group);
    defer {
        for (rows) |row| {
            a.free(row.key);
            a.free(row.value);
        }
        a.free(rows);
    }
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("counter", rows[0].key);
    try std.testing.expectEqualStrings(value, rows[0].value);
}

test "Raft return stages guarded voters and preserves replay receipts after losing the leader" {
    const antfly = @import("antfly");
    const qp = @import("quepaxa");
    const State = antfly.raft.storage.WalReplicaState;
    const Log = qp.ReplicaLog(1, qp.testing.MemoryWal);
    const Store = antfly.data.ApplyStore;
    const a = std.testing.allocator;
    const group = 41;
    const source_id = "11111111111111111111111111111111".*;
    const destination_id = "22222222222222222222222222222222".*;
    const value = Log.digest(7, "increment");
    const returned_write = antfly.data.raft_return_writer;
    const original_outcome = try returned_write.encodeOutcome(error.TransactionPrepareAbortedGraphCycle);
    const receipts = [_]handoff.ReplayReceipt{.{ .index = 1, .request = 7, .value = value, .outcome = &original_outcome }};
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/return", .{dir.sub_path});
    defer a.free(root);
    const projection = try std.fmt.allocPrint(a, "{s}/projection", .{root});
    defer a.free(projection);
    const snapshot = try antfly.data.storage.shard_state_store.encodeGroupStateSnapshot(
        a,
        .{ .start = "", .end = "" },
        &.{.{ .key = "counter", .value = "1" }},
        &.{},
    );
    defer a.free(snapshot);
    var wal: qp.testing.MemoryWal = .{ .allocator = a };
    defer wal.deinit();
    var log = try Log.create(a, &wal, .{ .node = 1, .group = group, .epoch = 1, .members = .{1}, .application = Store.handoff_application, .incarnation = source_id, .ordered_membership = true });
    defer log.deinit();
    try log.retain(value, 7, "increment");
    try log.learnFrom(1, try log.slot(1), value);
    var image_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(snapshot, &image_hash, .{});
    const plan: handoff.ReturnPlan = .{
        .migration = 61,
        .source_group = group,
        .source_epoch = 1,
        .source_application = Store.handoff_application,
        .source_incarnation = source_id,
        .cut = 2,
        .prefix_hash = try log.prefixHash(1),
        .target_group = group,
        .target_incarnation = destination_id,
        .source_voters = &.{1},
        .target_voters = &.{ 2, 3, 4 },
        .snapshot_sha256 = image_hash,
        .receipts_sha256 = try handoff.replayReceiptHash(&receipts, 2),
    };
    const auth: handoff.Authorization = .{ .plan_digest = try plan.digest(), .verification_root = @splat(51) };
    const terminal = try (Log.RaftReturn{ .cut = 2, .plan_digest = auth.plan_digest }).encode(2);
    try log.retain(Log.sealDigest(&terminal), 0, &terminal);
    try log.learnFrom(1, try log.slot(2), Log.sealDigest(&terminal));
    const Source = struct {
        cut: handoff.AppliedCut,
        outcome: [4]u8,
        image_hash: [32]u8,

        pub fn raftReturnAppliedCut(self: @This(), _: u64, _: u64) !handoff.AppliedCut {
            return self.cut;
        }

        pub fn raftReturnOutcome(self: @This(), _: u64, _: u64, _: u256, _: [32]u8) ![4]u8 {
            return self.outcome;
        }

        pub fn raftReturnSnapshotHash(self: @This(), _: std.mem.Allocator, _: u64, _: u64) ![32]u8 {
            return self.image_hash;
        }
    };
    const source: Source = .{ .cut = .{ .index = 2, .hash = try log.prefixHash(2) }, .outcome = original_outcome, .image_hash = image_hash };
    const seals = [_]handoff.Receipt{try plan.attest(a, &log, source, snapshot, &receipts, handoff.voterKey(auth.verification_root, group, 1))};

    const Interrupted = struct {
        pub fn stageRaftReturn(_: @This(), _: std.mem.Allocator, _: handoff.ReturnPlan, _: handoff.Authorization, _: []const handoff.Receipt, _: []const u8, _: []const handoff.ReplayReceipt) ![]u8 {
            return error.InterruptedInstall;
        }
    };
    var layout = try antfly.raft.storage.ReplicaPathLayout.initForLocalNode(a, root, group, 2);
    defer layout.deinit(a);
    try std.testing.expectError(error.InterruptedInstall, State.stageRaftReturn(a, root, 2, plan, auth, &seals, snapshot, &receipts, Interrupted{}));
    try std.testing.expectError(error.RaftReplicaSealed, State.init(a, layout, .{}));
    {
        var store = try Store.init(a, .{ .root_dir = projection });
        defer store.deinit();
        try std.testing.expectError(error.IncompleteHandoff, State.initReturning(a, root, 2, .{}, plan, auth.plan_digest, &store));
    }
    for (0..2) |_| {
        var store = try Store.init(a, .{ .root_dir = projection });
        defer store.deinit();
        try State.stageRaftReturn(a, root, 2, plan, auth, &seals, snapshot, &receipts, &store);
        try std.testing.expectEqual(@as(u64, 2), (try store.latestBatch(group)).?.commit_index);
        try expectCounter(&store, group, "1");
        const receipt = (try store.raftReturnReceipt(a, group, auth.plan_digest, 7, value)).?;
        defer receipt.deinit(a);
        try std.testing.expectEqualSlices(u8, &original_outcome, receipt.outcome());
        try std.testing.expectError(error.RequestConflict, store.raftReturnReceipt(a, group, auth.plan_digest, 7, Log.digest(7, "different")));
        try std.testing.expectError(error.RaftReplicaSealed, State.init(a, layout, .{}));
    }

    var returned = try Store.init(a, .{ .root_dir = projection });
    defer returned.deinit();
    const raft_image = try returned.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(raft_image);
    try std.testing.expectError(error.ConflictingHandoff, State.initReturning(a, root, 2, .{}, plan, @splat(88), &returned));
    {
        var state = try State.initReturning(a, root, 2, .{}, plan, auth.plan_digest, &returned);
        defer state.deinit();
        var installed = try state.storage().snapshot(a);
        defer installed.deinit(a);
        try std.testing.expectEqualStrings(raft_image, installed.data);
        try state.groupStorage().compactSnapshot(group, installed, plan.cut);
        try std.testing.expect((try state.wal.readAt(a, 1)) == null);
    }
    try std.testing.expectError(error.RaftReplicaSealed, State.init(a, layout, .{}));
    {
        var state = try State.initReturning(a, root, 2, .{}, plan, auth.plan_digest, &returned);
        defer state.deinit();
        var recovered = try state.storage().snapshot(a);
        defer recovered.deinit(a);
        try std.testing.expectEqualStrings(raft_image, recovered.data);
        try std.testing.expectEqual(plan.cut, state.completedAppliedIndex());
    }
    // A newer image without the original replay receipts cannot supersede
    // the live returned projection.
    try std.testing.expectError(error.ConflictingHandoff, returned.installSnapshot(a, group, 3, snapshot));

    const follower_root = try std.fmt.allocPrint(a, "{s}/follower", .{root});
    defer a.free(follower_root);
    {
        var follower = try Store.init(a, .{ .root_dir = follower_root });
        defer follower.deinit();
        const parsed = try antfly.data.storage.shard_state_store.GroupStateSnapshotStream.init(raft_image);
        var controls = parsed.controls();
        const manifest = while (try controls.next()) |entry| {
            if (std.mem.endsWith(u8, entry.key, "raft_return_manifest_v1")) break entry;
        } else return error.MissingHandoffOrigin;
        const incomplete = try antfly.data.storage.shard_state_store.encodeGroupStateSnapshot(
            a,
            .{ .start = "", .end = "" },
            &.{},
            &.{manifest},
        );
        defer a.free(incomplete);
        try std.testing.expectError(error.InvalidGroupStateSnapshot, follower.installSnapshot(a, group, 2, incomplete));
        try follower.installSnapshot(a, group, 2, raft_image);
    }
    var follower = try Store.init(a, .{ .root_dir = follower_root });
    defer follower.deinit();
    const receipt = (try follower.raftReturnReceipt(a, group, auth.plan_digest, 7, value)).?;
    defer receipt.deinit(a);
    try std.testing.expectEqual(@as(u64, 1), receipt.index);
    try std.testing.expectEqualSlices(u8, &original_outcome, receipt.outcome());
    const write_contract = antfly.common.replicated_write;
    const engine = @import("raft_engine");
    const ReturnedVoter = struct {
        durable: State,
        raw: engine.core.RawNode,
        machine: antfly.raft.state_machine.DataStateMachine,
        calls: usize = 0,

        fn open(self: *@This(), base: []const u8, id: u64, store: *Store, returned_plan: handoff.ReturnPlan, digest: [32]u8) !void {
            self.durable = try State.initReturning(a, base, id, .{ .applied_watermark_persist_interval = 1 }, returned_plan, digest, store);
            errdefer self.durable.deinit();
            self.raw = try engine.core.RawNode.init(a, .{
                .id = id,
                .group_id = group,
                .peers = returned_plan.target_voters,
                .applied = self.durable.completedAppliedIndex(),
                .election_tick = 10,
                .heartbeat_tick = 1,
            }, self.durable.storage());
            self.machine = .{
                .alloc = a,
                .applied_sink = antfly.raft.state_machine.noopAppliedIndexSink(),
                .snapshot_builder = store.snapshotBuilder(),
            };
            self.calls = 0;
        }

        fn close(self: *@This()) void {
            self.raw.deinit();
            self.durable.deinit();
        }

        fn drain(nodes: *[3]?@This()) !void {
            for (0..64) |_| {
                var progressed = false;
                for (nodes) |*entry| {
                    const self = if (entry.*) |*replica| replica else continue;
                    if (!self.raw.hasReady()) continue;
                    progressed = true;
                    const ready = self.raw.ready();
                    const messages = try engine.core.message.cloneMessages(a, ready.messages);
                    defer engine.core.message.freeMessages(a, messages);
                    try self.durable.groupStorage().persistReady(group, ready);
                    try self.machine.stateMachine().applyReady(group, ready.snapshot, ready.committed_entries, ready.read_states);
                    if (ready.committed_entries.len != 0) try self.durable.setAppliedIndex(ready.committed_entries[ready.committed_entries.len - 1].index);
                    self.raw.advance(ready);
                    for (messages) |message| {
                        if (message.to < 2 or message.to > 4) return error.UnexpectedRaftPeer;
                        if (nodes[message.to - 2]) |*recipient| try recipient.raw.step(message);
                    }
                }
                if (!progressed) return;
            }
            return error.ReadyDidNotDrain;
        }

        pub fn write(self: *@This(), comptime guarantee: write_contract.Guarantee, command: write_contract.Command) !write_contract.Receipt(guarantee) {
            if (guarantee != .accepted) return error.UnsupportedGuarantee;
            self.calls += 1;
            var accepted: ?u64 = null;
            try self.raw.proposeWithReceipt(command.bytes, &accepted);
            return .{ .accepted_index = accepted orelse return error.MissingProposalIndex };
        }
    };
    const store3 = try std.fmt.allocPrint(a, "{s}/projection-3", .{root});
    defer a.free(store3);
    const store4 = try std.fmt.allocPrint(a, "{s}/projection-4", .{root});
    defer a.free(store4);
    const roots = [2][]const u8{ store3, store4 };
    var stores: [2]?Store = @splat(null);
    defer for (&stores) |*entry| if (entry.*) |*store| store.deinit();
    var nodes: [3]?ReturnedVoter = @splat(null);
    defer for (&nodes) |*entry| if (entry.*) |*replica| replica.close();
    nodes[0] = @as(ReturnedVoter, undefined);
    (&nodes[0].?).open(root, 2, &follower, plan, auth.plan_digest) catch |err| {
        nodes[0] = null;
        return err;
    };
    for (&stores, roots, 1..) |*store, path, i| {
        store.* = try Store.init(a, .{ .root_dir = path });
        try State.stageRaftReturn(a, root, i + 2, plan, auth, &seals, snapshot, &receipts, &store.*.?);
        nodes[i] = @as(ReturnedVoter, undefined);
        (&nodes[i].?).open(root, i + 2, &store.*.?, plan, auth.plan_digest) catch |err| {
            nodes[i] = null;
            return err;
        };
    }
    const fresh = &nodes[0].?;
    try fresh.raw.campaign();
    try ReturnedVoter.drain(&nodes);
    const prior_index = try fresh.durable.storage().lastIndex();
    var admission: returned_write.Writer(Store) = .{
        .alloc = a,
        .store = &follower,
        .group = group,
        .plan = auth.plan_digest,
        .next = write_contract.GroupWriter.bind(fresh),
    };
    const writer = write_contract.GroupWriter.bind(&admission);
    const replay: write_contract.Command = .{ .request_id = 7, .bytes = "increment" };
    try std.testing.expectEqual(@as(u64, 1), (try writer.write(.accepted, replay)).accepted_index);
    try std.testing.expectEqual(@as(u64, 1), (try writer.write(.committed, replay)).committed_index);
    try std.testing.expectEqual(@as(u64, 1), (try writer.write(.applied, replay)).applied_index);
    try std.testing.expectError(error.TransactionPrepareAbortedGraphCycle, (try writer.write(.result, replay)).requireSuccess());
    try std.testing.expectError(error.RequestConflict, writer.write(.accepted, .{ .request_id = 7, .bytes = "changed" }));
    try std.testing.expectEqual(@as(usize, 0), fresh.calls);
    try std.testing.expectEqual(prior_index, try fresh.durable.storage().lastIndex());
    try std.testing.expectEqual(prior_index + 1, (try writer.write(.accepted, .{ .request_id = 8, .bytes = "put:counter=2" })).accepted_index);
    try ReturnedVoter.drain(&nodes);
    try std.testing.expectEqual(prior_index + 1, fresh.durable.completedAppliedIndex());
    try expectCounter(&follower, group, "2");
    try std.testing.expectEqual(@as(usize, 1), fresh.calls);
    admission.plan = @splat(91);
    try std.testing.expectError(error.ConflictingHandoff, writer.write(.accepted, .{ .request_id = 8, .bytes = "new" }));
    try std.testing.expectEqual(@as(usize, 1), fresh.calls);
    // Drop all Raft processes and both follower stores. Reopen only the
    // original non-leader voters, with no copy of the leader's files.
    for (&nodes) |*entry| {
        entry.*.?.close();
        entry.* = null;
    }
    for (&stores, roots, 1..) |*store, path, i| {
        store.*.?.deinit();
        store.* = null;
        store.* = try Store.init(a, .{ .root_dir = path });
        nodes[i] = @as(ReturnedVoter, undefined);
        (&nodes[i].?).open(root, i + 2, &store.*.?, plan, auth.plan_digest) catch |err| {
            nodes[i] = null;
            return err;
        };
        try std.testing.expectEqual(prior_index + 1, nodes[i].?.durable.completedAppliedIndex());
        const original = (try store.*.?.raftReturnReceipt(a, group, auth.plan_digest, 7, value)).?;
        defer original.deinit(a);
        try std.testing.expectEqualSlices(u8, &original_outcome, original.outcome());
        try expectCounter(&store.*.?, group, "2");
    }
    const successor = &nodes[1].?;
    try successor.raw.campaign();
    try ReturnedVoter.drain(&nodes);
    admission.store = &stores[0].?;
    admission.plan = auth.plan_digest;
    admission.next = write_contract.GroupWriter.bind(successor);
    try std.testing.expectError(error.TransactionPrepareAbortedGraphCycle, (try writer.write(.result, replay)).requireSuccess());
    try std.testing.expectEqual(@as(usize, 0), successor.calls);
    const successor_index = try successor.durable.storage().lastIndex();
    _ = try writer.write(.accepted, .{ .request_id = 9, .bytes = "put:counter=3" });
    try ReturnedVoter.drain(&nodes);
    try std.testing.expectEqual(successor_index + 1, successor.durable.completedAppliedIndex());
    try std.testing.expectEqual(successor_index + 1, nodes[2].?.durable.completedAppliedIndex());
    for (&stores) |*store| try expectCounter(&store.*.?, group, "3");
}
