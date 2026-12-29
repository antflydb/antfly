// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const handoff = @import("antfly").replication.handoff;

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
    try std.testing.expectError(error.SourcePrefixChanged, storage.WalReplicaState.prepareQuePaxaHandoff(alloc, root, 1, .{}, plan, @splat(7), Application{}));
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
        pub fn requireRaftReturnStaging(_: @This()) !void {}

        pub fn stageRaftReturn(_: @This(), _: std.mem.Allocator, _: handoff.ReturnPlan, _: handoff.Authorization, _: []const handoff.Receipt, _: []const u8, _: []const handoff.ReplayReceipt) ![]u8 {
            return error.InterruptedInstall;
        }
    };
    var layout = try antfly.raft.storage.ReplicaPathLayout.initForLocalNode(a, root, group, 2);
    defer layout.deinit(a);
    const io = std.testing.io;
    try dir.dir.writeFile(io, .{ .sub_path = "return-keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try dir.dir.realPathFileAlloc(io, "return-keys.json", a);
    defer a.free(key_path);
    for ([_]?[]const u8{ null, key_path }) |local_keys| {
        const recipient_root = try std.fs.path.join(a, &.{ root, if (local_keys == null) "transfer-only" else "protected" });
        defer a.free(recipient_root);
        var store = try Store.initNodeWithSnapshot(a, .{ .root_dir = recipient_root, .io = io }, local_keys, .{ .scope = @splat(0x71), .keyring_path = key_path });
        defer store.deinit();
        try std.testing.expectError(error.UnsupportedRaftReturnHost, State.stageRaftReturn(a, root, 2, .{}, plan, auth, &seals, snapshot, &receipts, &store));
        try std.testing.expectError(error.UnsupportedRaftReturnHost, store.stageRaftReturn(a, plan, auth, &seals, snapshot, &receipts));
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, layout.root_dir, .{}));
        try std.testing.expect(try store.latestBatch(group) == null);
    }
    // WAL protection is independent of the approved projection format.
    // A guard-only restart must still require its authenticated owner.
    {
        const keyed_root = try std.fs.path.join(a, &.{ root, "keyed-wal" });
        defer a.free(keyed_root);
        var owner: antfly.raft.storage.WalReplicaStateConfig.OwnerBuffer = undefined;
        var other: antfly.raft.storage.WalReplicaStateConfig.OwnerBuffer = undefined;
        const defaults: antfly.raft.storage.WalReplicaStateConfig = .{};
        const keys: antfly.raft.storage.wal_provider.NodeWalProtection = .{ .root_incarnation = 97, .keyring_path = key_path };
        const journal = try defaults.forNode(keys, &owner, group, 2, .provision);
        const crossed = try defaults.forNode(keys, &other, group, 3, .provision);
        var store = try Store.init(a, .{ .root_dir = keyed_root });
        defer store.deinit();
        try std.testing.expectError(error.InvalidReplicaEnrollment, State.stageRaftReturn(a, keyed_root, 2, crossed, plan, auth, &seals, snapshot, &receipts, &store));
        try std.testing.expectError(error.InterruptedInstall, State.stageRaftReturn(a, keyed_root, 2, journal, plan, auth, &seals, snapshot, &receipts, Interrupted{}));
        try std.testing.expectError(error.LsmDirectoryKeyRequired, State.stageRaftReturn(a, keyed_root, 2, .{}, plan, auth, &seals, snapshot, &receipts, &store));
        try std.testing.expectError(error.IncompleteHandoff, State.initReturning(a, keyed_root, 2, journal, plan, auth.plan_digest, &store));
        try std.testing.expect(try store.latestBatch(group) == null);
        for (0..2) |_| {
            try State.stageRaftReturn(a, keyed_root, 2, journal, plan, auth, &seals, snapshot, &receipts, &store);
            var state = try State.initReturning(a, keyed_root, 2, journal, plan, auth.plan_digest, &store);
            defer state.deinit();
            const directory = state.snapshotDirectory();
            try std.testing.expect(state.managed_wal and directory.keyring != null);
            const published = try state.publishedSnapshotReceipt(.{ .index = plan.cut, .term = 1 });
            const expected = try store.snapshotBuilder().buildSnapshot(a, group);
            defer a.free(expected);
            try std.testing.expect(published.matchesInline(expected));
            try std.testing.expectEqualDeep(published, try directory.verify(a, published.identity, null));
            try std.testing.expectError(error.UnsupportedSnapshotPayloadVersion, antfly.raft.storage.snapshot_payload_store.validateWithReceipt(a, io, directory.path, plan.cut, 1));
        }
    }
    try std.testing.expectError(error.InterruptedInstall, State.stageRaftReturn(a, root, 2, .{}, plan, auth, &seals, snapshot, &receipts, Interrupted{}));
    try std.testing.expectError(error.RaftReplicaSealed, State.init(a, layout, .{}));
    {
        var store = try Store.init(a, .{ .root_dir = projection });
        defer store.deinit();
        try std.testing.expectError(error.IncompleteHandoff, State.initReturning(a, root, 2, .{}, plan, auth.plan_digest, &store));
    }
    for (0..2) |_| {
        var store = try Store.init(a, .{ .root_dir = projection });
        defer store.deinit();
        try State.stageRaftReturn(a, root, 2, .{}, plan, auth, &seals, snapshot, &receipts, &store);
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
        try State.stageRaftReturn(a, root, i + 2, .{}, plan, auth, &seals, snapshot, &receipts, &store.*.?);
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

test "native Raft source seals bind the offline cut, catalog table and approved producer image" {
    const antfly = @import("antfly");
    const storage = antfly.raft.storage;
    const iface = @import("raft_engine").runtime.storage_iface;
    const allocator = std.testing.allocator;
    const Image = struct {
        io: std.Io,
        path: []const u8,
        bytes: []const u8,
        manifest: []const u8,

        fn prepare(ptr: *anyopaque, group: u64, index: u64) !?iface.SnapshotSource {
            try std.testing.expectEqual(@as(u64, 19), group);
            try std.testing.expectEqual(@as(u64, 1), index);
            return .{ .ptr = ptr, .vtable = &.{ .materialize = materialize, .deinit = deinit } };
        }
        fn materialize(ptr: *anyopaque, a: std.mem.Allocator) !iface.SnapshotMaterialization {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const cwd = std.Io.Dir.cwd();
            {
                const file = try cwd.createFile(self.io, self.path, .{ .exclusive = true });
                defer file.close(self.io);
                errdefer cwd.deleteFile(self.io, self.path) catch {};
                try file.writeStreamingAll(self.io, self.bytes);
            }
            errdefer cwd.deleteFile(self.io, self.path) catch {};
            return .{ .artifact = try storage.file_snapshot_artifact.FileSnapshotArtifact.createWithApplicationManifest(
                a,
                self.io,
                self.path,
                self.bytes.len,
                self.manifest,
            ) };
        }
        fn deinit(_: *anyopaque) void {}
        fn build(_: *anyopaque, _: std.mem.Allocator, _: u64) ![]u8 {
            return error.UnexpectedSnapshotBuild;
        }
        fn apply(_: *anyopaque, _: antfly.raft.state_machine.ApplyBatch) !void {
            return error.UnexpectedApply;
        }
        fn builder(self: *@This()) antfly.raft.state_machine.SnapshotBuilder {
            return .{ .ptr = self, .vtable = &.{ .build_snapshot = build, .prepare_snapshot = prepare, .apply_batch = apply } };
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/native-forward", .{tmp.sub_path});
    defer allocator.free(root);
    const binding: handoff.NativeSource = .{
        .metadata_group = 10,
        .metadata_incarnation = "11111111111111111111111111111111".*,
        .table_id = 12,
        .table_name = "docs",
        .image_source = 1,
    };
    const table: antfly.data.quepaxa_table.Binding = .{ .metadata_group = binding.metadata_group, .metadata_incarnation = binding.metadata_incarnation, .table_id = binding.table_id, .table = binding.table_name };
    const image_path = try std.fs.path.join(allocator, &.{ root, "producer.snapshot" });
    defer allocator.free(image_path);
    var image = Image{ .io = std.testing.io, .path = image_path, .bytes = "AFDS\x04test snapshot envelope", .manifest = "application provenance" };
    const payload: antfly.replication.return_image.Image = .{ .bytes = image.bytes, .manifest = image.manifest };
    const plan: handoff.Plan = .{
        .migration = 18,
        .group = 19,
        .term = 2,
        .index = 1,
        .application = try table.applicationId(),
        .snapshot_sha256 = try payload.digest(),
        .source_voters = &.{ 1, 2, 3 },
        .target_voters = &.{ 4, 5, 6 },
        .native = binding,
    };
    const authorization: handoff.Authorization = .{ .plan_digest = try plan.digest(), .verification_root = @splat(29) };

    // A WAL-only protected witness must recover and seal its own journal.
    // The producer's approved native image and transfer policy are unchanged.
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "forward-keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(std.testing.io, "forward-keys.json", allocator);
    defer allocator.free(key_path);
    var owner: antfly.raft.storage.WalReplicaStateConfig.OwnerBuffer = undefined;
    const defaults: storage.WalReplicaStateConfig = .{};
    const witness = try defaults.forNode(.{ .root_incarnation = 105, .keyring_path = key_path }, &owner, plan.group, 2, .provision);
    for (plan.source_voters) |node| {
        var layout = try storage.ReplicaPathLayout.initForLocalNode(allocator, root, plan.group, node);
        defer layout.deinit(allocator);
        var state = try storage.WalReplicaState.init(allocator, layout, if (node == 2) witness else defaults);
        defer state.deinit();
        try state.groupStorage().persistReady(plan.group, .{
            .hard_state = .{ .current_term = plan.term, .commit_index = plan.index },
            .conf_state = .{ .voters = @constCast(plan.source_voters) },
            .entries = &.{.{ .term = plan.term, .index = plan.index, .data = @constCast("committed row") }},
        });
        try state.setAppliedIndex(plan.index);
        try state.flushForShutdown();
    }

    var changed_binding = binding;
    changed_binding.table_id += 1;
    try std.testing.expectError(error.WrongHandoffApplication, storage.WalReplicaState.prepareNativeQuePaxaHandoff(
        allocator,
        root,
        1,
        .{},
        plan,
        authorization,
        .{ .binding = changed_binding },
    ));
    try std.testing.expectError(error.UnauthorizedHandoff, storage.WalReplicaState.prepareNativeQuePaxaHandoff(
        allocator,
        root,
        1,
        .{},
        plan,
        .{ .plan_digest = @splat(0), .verification_root = authorization.verification_root },
        .{ .binding = binding },
    ));
    const original = image.bytes;
    image.bytes = "AFDS\x04different native image";
    try std.testing.expectError(error.HandoffSnapshotMismatch, storage.WalReplicaState.prepareNativeQuePaxaHandoff(
        allocator,
        root,
        1,
        .{},
        plan,
        authorization,
        .{ .binding = binding, .snapshot = image.builder() },
    ));
    try std.testing.expectError(error.HandoffSnapshotUnavailable, storage.WalReplicaState.prepareNativeQuePaxaHandoff(
        allocator,
        root,
        1,
        .{},
        plan,
        authorization,
        .{ .binding = binding },
    ));
    image.bytes = original;
    try std.testing.expectError(error.LsmDirectoryKeyRequired, storage.WalReplicaState.prepareNativeQuePaxaHandoff(
        allocator,
        root,
        2,
        .{},
        plan,
        authorization,
        .{ .binding = binding },
    ));
    var receipts: [3]handoff.Receipt = undefined;
    for (plan.source_voters, &receipts) |node, *receipt| {
        var prepared = try storage.WalReplicaState.prepareNativeQuePaxaHandoff(
            allocator,
            root,
            node,
            if (node == 2) witness else defaults,
            plan,
            authorization,
            .{ .binding = binding, .snapshot = if (node == binding.image_source) image.builder() else null },
        );
        defer prepared.deinit();
        receipt.* = try prepared.seal();
    }

    try std.testing.expectError(error.IncompleteHandoff, plan.verifyNativeImport(4, authorization, receipts[0..2], payload));
    try std.testing.expectError(error.UnknownTargetVoter, plan.verifyNativeImport(1, authorization, &receipts, payload));
    try std.testing.expectError(error.HandoffSnapshotMismatch, plan.verifyNativeImport(4, authorization, &receipts, .{ .bytes = original, .manifest = "crossed provenance" }));
    const origin = try plan.verifyNativeImport(4, authorization, &receipts, payload);
    try std.testing.expectEqual(authorization.plan_digest, origin);
    for (plan.source_voters) |node| {
        var layout = try storage.ReplicaPathLayout.initForLocalNode(allocator, root, plan.group, node);
        defer layout.deinit(allocator);
        try std.testing.expectError(error.RaftReplicaSealed, storage.WalReplicaState.init(allocator, layout, if (node == 2) witness else defaults));
    }
    {
        var sealed = try storage.WalReplicaState.prepareNativeQuePaxaHandoff(allocator, root, 2, witness, plan, authorization, .{ .binding = binding });
        defer sealed.deinit();
        try std.testing.expectEqualDeep(receipts[1], try sealed.seal());
    }
    var retry = try storage.WalReplicaState.prepareNativeQuePaxaHandoff(
        allocator,
        root,
        binding.image_source,
        .{},
        plan,
        authorization,
        .{ .binding = binding },
    );
    defer retry.deinit();
    try std.testing.expectEqualDeep(receipts[0], try retry.seal());
    try exerciseNativeDestination(root, plan, authorization, &receipts, payload);
}

fn exerciseNativeDestination(root: []const u8, plan: handoff.Plan, authorization: handoff.Authorization, seals: []const handoff.Receipt, image: @import("antfly").replication.return_image.Image) !void {
    const antfly = @import("antfly");
    const raft = @import("raft_engine");
    const qp = @import("quepaxa");
    const Checkpoint = antfly.quepaxa.CheckpointedApply;
    const Log = qp.ReplicaLog(3, antfly.wal.WAL);
    const Genesis = antfly.quepaxa.Genesis(Log);
    const Install = struct {
        dir: std.Io.Dir,
        attempts: usize = 0,
        applies: usize = 0,

        fn install(ptr: *anyopaque, group: u64, index: u64, origin: [32]u8, payload: antfly.replication.return_image.Image) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 19), group);
            try std.testing.expectEqual(@as(u64, 1), index);
            const io = std.testing.io;
            const digest = try payload.digest();
            const proof = origin ++ digest;
            self.attempts += 1;
            if (self.attempts == 1) {
                const file = try self.dir.createFile(io, "published-image", .{ .exclusive = true });
                defer file.close(io);
                try file.writeStreamingAll(io, &proof);
                try file.sync(io);
                return error.InterruptedAfterInstall;
            }
            var persisted: [proof.len + 1]u8 = undefined;
            const stored = try self.dir.readFile(io, "published-image", &persisted);
            try std.testing.expectEqualSlices(u8, &proof, stored);
        }

        fn apply(ptr: *anyopaque, _: raft.runtime.storage_iface.StateMachine, _: u64, entry: raft.core.Entry) !Checkpoint.Observation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.applies += 1;
            try std.testing.expectEqualStrings("first new write", entry.data);
            return .{};
        }

        fn reject(_: []const u8) anyerror {
            return error.UnsupportedApplicationResult;
        }

        fn applyReady(_: *anyopaque, _: u64, _: ?raft.core.types.Snapshot, _: []const raft.core.Entry, _: []const raft.core.ReadState) !void {
            return error.UnexpectedApply;
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var parent = try std.Io.Dir.cwd().openDir(io, root, .{});
    defer parent.close(io);
    const config = try plan.nativeLogConfig(Log, plan.target_voters[0], authorization, seals, image);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/destination/wal", .{root}, 0);
    defer a.free(path);
    var install: Install = .{ .dir = parent };
    const input: Checkpoint.RaftImport = .{
        .plan = plan,
        .authorization = authorization,
        .seals = seals,
        .image = image,
        .installer = Install.install,
        .ptr = &install,
    };
    const machine: raft.runtime.storage_iface.StateMachine = .{ .ptr = &install, .vtable = &.{ .apply_ready = Install.applyReady } };
    const observer: Checkpoint.Observer = .{ .native_policy = .allow_native, .ptr = &install, .apply = Install.apply, .rejection = Install.reject };

    for (0..3) |pass| {
        var genesis = try Genesis.open(io, parent, "destination", config, if (pass == 0) .provision else .recover);
        defer genesis.deinit();
        var wal = try antfly.wal.WAL.open(path.ptr, .{ .backend = .lsm });
        defer wal.close();
        var log = try genesis.openLog(a, &wal);
        defer log.deinit();
        if (pass < 2) {
            var protected = observer;
            protected.native_policy = .require_protected;
            try std.testing.expectError(error.InvalidApplicationSnapshot, genesis.openRaftImport(&log, machine, protected, input));
        }
        switch (pass) {
            0 => {
                try std.testing.expectError(error.InterruptedAfterInstall, genesis.openRaftImport(&log, machine, observer, input));
                try std.testing.expectError(error.InvalidReplicaEnrollment, genesis.finishAt(&log, plan.application, plan.index));
            },
            1 => {
                try std.testing.expectError(error.ApplicationSnapshotRecoveryRequired, genesis.openApplication(&log, machine, observer));
                var crossed = input;
                crossed.image.manifest = "different manifest";
                try std.testing.expectError(error.HandoffSnapshotMismatch, genesis.openRaftImport(&log, machine, observer, crossed));
                var checkpoint = try genesis.openRaftImport(&log, machine, observer, input);
                defer checkpoint.deinit();
                try std.testing.expectEqual(plan.index, try checkpoint.appliedIndex(plan.group));
                try std.testing.expectEqual(@as(u64, 0), try checkpoint.results.?.file.length(io));
                try genesis.finish(&log, &checkpoint);
                const first = Log.digest(1, "first new write");
                try log.retain(first, 1, "first new write");
                try log.learnFrom(config.node, try log.slot(plan.index + 1), first);
                try std.testing.expect(try log.applyOne(a, &checkpoint));
                const pending = Log.digest(2, "write applied before crash");
                try log.retain(pending, 2, "write applied before crash");
                try log.learnFrom(config.node, try log.slot(plan.index + 2), pending);
                try checkpoint.results.?.append(plan.index + 2, pending, try log.prefixHash(plan.index + 2), .{});
            },
            else => {
                var checkpoint = try genesis.openApplication(&log, machine, observer);
                defer checkpoint.deinit();
                try std.testing.expectEqual(plan.index + 1, try checkpoint.appliedIndex(plan.group));
                try std.testing.expect(checkpoint.resume_result);
                try std.testing.expect(try log.applyOne(a, &checkpoint));
                try std.testing.expectEqual(plan.index + 2, try checkpoint.appliedIndex(plan.group));
                try std.testing.expectError(error.InvalidApplicationResult, checkpoint.commandResult(plan.group, plan.index, 0, authorization.plan_digest));
                const result = try checkpoint.commandResult(plan.group, plan.index + 1, Log.digest(1, "first new write"), try log.prefixHash(plan.index + 1));
                try std.testing.expectEqual(plan.index + 1, try result.requireSuccess());
            },
        }
    }
    try std.testing.expectEqual(@as(usize, 2), install.attempts);
    try std.testing.expectEqual(@as(usize, 1), install.applies);
}
