// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const WAL = @import("wal").WAL;
const qp = @import("quepaxa");

test "QuePaxa recorder and fast proposal survive Antfly WAL reopen" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/quepaxa", .{tmp.sub_path}, 0);
    defer a.free(path);
    const Q = qp.Slot(u256, 5);
    const Store = qp.WalStore(u256, 5, WAL);
    const id: qp.SlotId = .{ .group = 2, .configuration = 7, .index = 3 };
    const next: qp.SlotId = .{ .group = 2, .configuration = 7, .index = 4 };
    const value: u256 = (@as(u256, 1) << 230) + 15;
    var rng = std.Random.DefaultPrng.init(42);
    {
        var wal = try WAL.open(path.ptr, .{ .backend = .lsm, .no_sync = false });
        defer wal.abandonAfterCrash(); // Drop the owner without a clean-close flush.
        var store = try Store.open(a, &wal, 1001);
        defer store.deinit();
        var p = try Q.Proposer.init(id, 0, value, &store);
        const req = try p.request(1, rng.random());
        _ = try Q.Recorder.record(id, req, &store);
        var later = req;
        later.step += 1;
        _ = try Q.Recorder.record(id, later, &store);
        _ = try store.bind(next, 0);
    }
    var wal = try WAL.open(path.ptr, .{ .backend = .lsm, .no_sync = false });
    defer wal.close();
    try std.testing.expectError(error.WrongReplica, Store.open(a, &wal, 1002));
    var store = try Store.open(a, &wal, 1001);
    defer store.deinit();
    var recovered = try Q.Proposer.init(id, 0, 99, &store);
    const req = try recovered.request(1, rng.random());
    try std.testing.expectEqual(value, req.proposal.value);
    const reply = try Q.Recorder.record(id, req, &store);
    try std.testing.expectEqual(@as(u64, 5), reply.step);
    try std.testing.expectEqual(value, reply.previous.value);
    try std.testing.expectEqual(@as(u256, 0), try store.bind(next, value));
    try std.testing.expectEqual(@as(u64, 4), wal.lastLsn());
}

test "QuePaxa acknowledged votes survive loss of all unsynced device state" {
    const sim = @import("wal").storage_sim;
    const Q = qp.Slot(u64, 3);
    const Store = qp.WalStore(u64, 3, WAL);
    const id: qp.SlotId = .{ .group = 4, .configuration = 1, .index = 1 };
    var rng = std.Random.DefaultPrng.init(42);
    const a = std.testing.allocator;

    for ([_]bool{ false, true }) |no_sync| {
        var device = sim.ModeledDevice.init(a);
        defer device.deinit();
        const path = "/quepaxa/replicas/node-1001/votes";
        const opts: @import("wal").WalOptions = .{
            .backend = .lsm,
            .storage = device.storage(),
            .no_sync = no_sync,
            .lsm_options = .{ .wal_segment_bytes = 32 },
        };
        var vote: Q.Request = undefined;
        {
            var wal = try WAL.open(path, opts);
            defer wal.abandonAfterCrash();
            var store = try Store.open(a, &wal, 1001);
            defer store.deinit();

            var proposer = try Q.Proposer.init(id, 0, 42, &store);
            vote = try proposer.request(1, rng.random());
            _ = try Q.Recorder.record(id, vote, &store);
            try device.device().crash();
        }
        var later = vote;
        later.step += 1;
        {
            var wal = try WAL.open(path, opts);
            defer wal.abandonAfterCrash();
            try std.testing.expectEqual(@as(u64, 2), wal.lastLsn());
            var store = try Store.open(a, &wal, 1001);
            defer store.deinit();
            try std.testing.expectEqual(@as(u64, 42), try store.bind(id, 99));
            try std.testing.expectEqualDeep(vote.proposal, (try store.load(id)).first);

            // A failed barrier must suppress both the new reply and a stale
            // reply based on the previous in-memory recorder.
            device.injectSyncFailure();
            try std.testing.expectError(error.InjectedSyncFault, Q.Recorder.record(id, later, &store));
            try std.testing.expectError(error.RecoveryRequired, Q.Recorder.record(id, vote, &store));
            try device.device().crash();
        }
        var wal = try WAL.open(path, opts);
        defer wal.close();
        var store = try Store.open(a, &wal, 1001);
        defer store.deinit();
        try std.testing.expectEqual(@as(u64, 42), try store.bind(id, 99));
        const recovered = try store.load(id);
        try std.testing.expect(recovered.step == vote.step or recovered.step == later.step);
        try std.testing.expectEqualDeep(vote.proposal, recovered.first);
        const reply = try Q.Recorder.record(id, later, &store);
        try std.testing.expectEqual(later.step, reply.step);
        try std.testing.expectEqualDeep(vote.proposal, reply.previous);
    }
}

test "QuePaxa compacted voter WAL preserves records across modeled power loss" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, WAL);
    const config: Log.Config = .{ .group = 7, .node = 1, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true };
    var device = @import("wal").storage_sim.ModeledDevice.init(a);
    defer device.deinit();
    const options: @import("wal").WalOptions = .{ .backend = .lsm, .storage = device.storage(), .no_sync = true };
    const original = "/quepaxa/live-compaction/source";
    const candidate = "/quepaxa/live-compaction/candidate";
    const command: *const [8192]u8 = &@as([8192]u8, @splat(42));
    const decided = Log.digest(1, command);
    const losing_request = Log.slotBoundRequest(1, 17);
    const late_request = Log.slotBoundRequest(1, 18);
    const losing = Log.slotBoundDigest(losing_request, command);
    const late = Log.slotBoundDigest(late_request, command);
    const unsettled = Log.digest(2, "recorded before rewriting");
    const vote: Log.Request = .{ .slot = .{ .group = 7, .configuration = 1, .index = 2 }, .step = 4, .proposal = .{ .value = unsettled, .priority = 1, .author = 0 } };
    const next = Log.digest(3, "unresolved after staging");
    const later_vote: Log.Request = .{ .slot = .{ .group = 7, .configuration = 1, .index = 3 }, .step = 4, .proposal = .{ .value = next, .priority = 1, .author = 0 } };
    var compaction: Log.Compaction = undefined;
    var cut: qp.membership.Anchor = undefined;
    {
        var source_wal = try WAL.open(original, options);
        defer source_wal.abandonAfterCrash();
        var source = try Log.create(a, &source_wal, config);
        defer source.deinit();
        try source.retain(decided, 1, command);
        try source.retain(losing, losing_request, command);
        const before = source_wal.lastLsn();
        // One durable append writes the predecessor and then the payload
        // and recorder for the still unresolved next slot.
        _ = try source.recordWithPredecessor(2, vote, .{
            .value = unsettled,
            .request = 2,
            .bytes = "recorded before rewriting",
        }, decided);
        try std.testing.expectEqual(before + 3, source_wal.lastLsn());
        const pinned = try source.pinVoterRewrite(null);
        cut = pinned.cut;
        compaction = .{ .snapshot = cut, .key = @splat(3) };
        try source.learnFrom(2, vote.slot, unsettled);
        var output = try WAL.open(candidate, options);
        defer output.abandonAfterCrash();
        var prepared = try pinned.prepare(a, &output, compaction);
        defer prepared.deinit();
        try std.testing.expectEqual(@as(u64, 1), prepared.log.committed);
        try source.retain(late, late_request, command);
        try source.retain(next, 3, "unresolved after staging");
        _ = try source.record(later_vote);
        const before_tail = output.statsSnapshot();
        try prepared.finish(&source);
        const after_tail = output.statsSnapshot();
        try std.testing.expectEqual(before_tail.append_batch_calls + 1, after_tail.append_batch_calls);
        try std.testing.expectEqual(before_tail.logical_entries + 3, after_tail.logical_entries);
        try device.device().crash();
    }

    var wal = try WAL.open(candidate, options);
    defer wal.close();
    var voter = try Log.recoverCompactedVoter(a, &wal, config, cut, compaction);
    defer voter.deinit();
    try std.testing.expectError(error.SnapshotRequired, voter.record(vote));
    try voter.confirmCompactedApplication(compaction.snapshot);
    try std.testing.expectError(error.MissingPayload, voter.fetch(a, losing));
    try std.testing.expectError(error.MissingPayload, voter.fetch(a, late));
    try std.testing.expectEqual(@as(u64, 3), try voter.readUpperBound());
    try std.testing.expectEqual(@as(?u64, 1), try voter.receipt(1, decided));
    try std.testing.expectEqual(@as(?u64, 2), try voter.receipt(2, unsettled));
    const reply = try voter.record(later_vote);
    try std.testing.expectEqualDeep(later_vote.proposal, reply.first);
    try voter.learnFrom(2, later_vote.slot, next);
    try std.testing.expectEqual(@as(?u64, 3), try voter.receipt(3, next));
}

test "QuePaxa batches compacted decisions during checkpoint rewrites and donor recovery" {
    try checkCompactedCatchUp(null, true);
}

const CatchUpFault = enum { device_full, no_space, disk_quota, torn_write, sync_failure };

test "QuePaxa partial snapshot catch-up cannot displace a durable recipient after power loss" {
    for (std.enums.values(CatchUpFault)) |fault| {
        for ([_]bool{ false, true }) |no_sync| try checkCompactedCatchUp(fault, no_sync);
    }
}

fn checkCompactedCatchUp(fault: ?CatchUpFault, no_sync: bool) !void {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, WAL);
    const donor_config: Log.Config = .{ .group = 7, .node = 1, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true };
    var recipient_config = donor_config;
    recipient_config.node = 2;
    var device = @import("wal").storage_sim.ModeledDevice.init(a);
    defer device.deinit();
    const options: @import("wal").WalOptions = .{ .backend = .lsm, .storage = device.storage(), .no_sync = no_sync };

    const Fingerprints = struct {
        fn absent(_: []const u8) !?Log.RequestFingerprint {
            return null;
        }

        fn fail(_: []const u8) !?Log.RequestFingerprint {
            return error.UnexpectedPayloadRead;
        }
    };
    const count = 35;
    const original_path = "/quepaxa/batched/recipient-original";
    const donor_path = "/quepaxa/batched/donor-replacement";
    const path = "/quepaxa/batched/recipient-replacement";
    var compaction: Log.Compaction = undefined;
    {
        var original = try WAL.open("/quepaxa/batched/donor-original", options);
        defer original.abandonAfterCrash();
        var source = try Log.create(a, &original, donor_config);
        defer source.deinit();
        for (1..count + 1) |index| {
            const value = Log.digest(index, "data");
            try source.catchUp(3, try source.slot(index), value, index, "data");
        }
        compaction = .{
            .snapshot = .{ .index = count, .hash = try source.prefixHash(count) },
            .key = @splat(36),
            .fingerprint = Fingerprints.absent,
        };
        var archive = try WAL.open(donor_path, options);
        defer archive.abandonAfterCrash();
        const cut = try source.writeCompactedVoter(a, &archive, compaction);
        // Three groups of compacted receipts and the full boundary command.
        try std.testing.expectEqual(@as(u64, 4), archive.statsSnapshot().append_batch_calls);
        var donor = try Log.recoverCompactedVoter(a, &archive, donor_config, cut, compaction);
        defer donor.deinit();
        try donor.confirmCompactedApplication(cut);

        var old_wal = try WAL.open(original_path, options);
        defer old_wal.abandonAfterCrash();
        var recipient = try Log.create(a, &old_wal, recipient_config);
        defer recipient.deinit();
        if (fault) |failure| {
            try recipient.catchUp(1, try recipient.slot(1), Log.digest(1, "data"), 1, "data");
            const Interrupted = struct {
                source: *Log,
                storage: *@TypeOf(device),
                failure: CatchUpFault,

                pub fn voterHistoryConfig(self: *@This()) !Log.Config {
                    return self.source.voterHistoryConfig();
                }

                pub fn compactedVoterHistoryEntry(self: *@This(), alloc: std.mem.Allocator, index: u64) !Log.CompactedHistoryEntry {
                    // The first page is durable. Interrupt the following append.
                    if (index == 18) switch (self.failure) {
                        .device_full => self.storage.setCapacityBytes(self.storage.usedBytes()),
                        .no_space => self.storage.setCapacityFailure(self.storage.usedBytes(), error.NoSpaceLeft),
                        .disk_quota => self.storage.setCapacityFailure(self.storage.usedBytes(), error.DiskQuota),
                        .torn_write => self.storage.injectPartialWrite(11),
                        .sync_failure => self.storage.injectSyncFailure(),
                    };
                    return self.source.compactedVoterHistoryEntry(alloc, index);
                }
            };
            var interrupted = Interrupted{ .source = &donor, .storage = &device, .failure = failure };
            var partial = try WAL.open("/quepaxa/batched/interrupted", options);
            defer partial.abandonAfterCrash();
            const expected = switch (failure) {
                .device_full => error.InjectedDeviceFull,
                .no_space => error.NoSpaceLeft,
                .disk_quota => error.DiskQuota,
                .torn_write => error.InjectedPartialWriteFault,
                .sync_failure => error.InjectedSyncFault,
            };
            try std.testing.expectError(expected, recipient.writeCaughtUpVoter(a, &partial, &interrupted, compaction));
            // A failed replacement WAL must not fence the serving generation.
            try std.testing.expectEqual(1, try recipient.readUpperBound());
            try std.testing.expectEqual(@as(?u64, 1), try recipient.receipt(1, Log.digest(1, "data")));
            try std.testing.expect(partial.lastLsn() > 1);
        } else {
            var replacement = try WAL.open(path, options);
            defer replacement.abandonAfterCrash();
            try recipient.writeCaughtUpVoter(a, &replacement, &donor, compaction);
            try std.testing.expectEqual(@as(u64, 3), replacement.statsSnapshot().append_batch_calls);
        }
        try device.device().crash();
    }
    if (fault != null) {
        device.setCapacityBytes(null);
        var partial = try WAL.open("/quepaxa/batched/interrupted", options);
        defer partial.abandonAfterCrash();
        try std.testing.expect(partial.lastLsn() > 1);
        try std.testing.expectError(error.IncompleteVoterCompaction, Log.recoverCompactedVoter(a, &partial, recipient_config, compaction.snapshot, compaction));

        var original = try WAL.open(original_path, options);
        defer original.abandonAfterCrash();
        var recipient = try Log.recover(a, &original, recipient_config);
        defer recipient.deinit();
        try std.testing.expectEqual(@as(?u64, 1), try recipient.receipt(1, Log.digest(1, "data")));
        var archive = try WAL.open(donor_path, options);
        defer archive.abandonAfterCrash();
        var donor = try Log.recoverCompactedVoter(a, &archive, donor_config, compaction.snapshot, compaction);
        defer donor.deinit();
        try donor.confirmCompactedApplication(compaction.snapshot);
        var replacement = try WAL.open(path, options);
        defer replacement.abandonAfterCrash();
        try recipient.writeCaughtUpVoter(a, &replacement, &donor, compaction);
        try device.device().crash();
    }
    var wal = try WAL.open(path, options);
    defer wal.close();
    var recovered = try Log.recoverCompactedVoter(a, &wal, recipient_config, compaction.snapshot, compaction);
    defer recovered.deinit();
    try recovered.confirmCompactedApplication(compaction.snapshot);
    try std.testing.expectEqual(null, try recovered.requestFingerprint(a, Log.digest(1, "data"), Fingerprints.fail));
    for (1..count + 1) |index| {
        try std.testing.expectEqual(@as(?u64, index), try recovered.receipt(index, Log.digest(index, "data")));
    }
}

test "QuePaxa WAL recovery requires a writable filesystem after quota or capacity failures" {
    const canAttemptRecovery = @import("wal").voter_wal.canAttemptRecovery;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const pressure: qp.WalCapacityFailure = .{ .bytes = 1 << 20, .cause = .quota };
    const available = 2 << 20;
    const Fault = struct {
        fn quota(_: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
            const len = file.length(std.testing.io) catch return error.InputOutput;
            if (len != 64 * 1024) return error.InputOutput;
            return error.DiskQuota;
        }
        fn fullDisk(_: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
            const len = file.length(std.testing.io) catch return error.InputOutput;
            if (len != 512) return error.InputOutput;
            return error.NoSpaceLeft;
        }

        fn broken(_: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
            return error.InputOutput;
        }
    };
    var vtable = io.vtable.*;
    var injected = io;
    injected.vtable = &vtable;
    vtable.fileSync = Fault.quota;
    try std.testing.expect(!try canAttemptRecovery(injected, path, available, pressure));
    vtable.fileSync = Fault.broken;
    try std.testing.expectError(error.InputOutput, canAttemptRecovery(injected, path, available, pressure));
    try std.testing.expect(!try canAttemptRecovery(injected, path, 0, pressure));
    // ENOSPC uses the original free-space delta without issuing a test write.
    const full: qp.WalCapacityFailure = .{ .bytes = 512, .cause = .{ .filesystem = available } };
    try std.testing.expect(!try canAttemptRecovery(injected, path, available + 511, full));
    try std.testing.expectError(error.InputOutput, canAttemptRecovery(injected, path, available + 512, full));
    vtable.fileSync = Fault.fullDisk;
    try std.testing.expect(!try canAttemptRecovery(injected, path, available + 512, full));
    try std.testing.expect(!try canAttemptRecovery(injected, path, available, .{ .bytes = 512, .cause = .{ .filesystem = null } }));
    try std.testing.expect(try canAttemptRecovery(io, path, available + 512, full));
    try std.testing.expect(try canAttemptRecovery(io, path, available, pressure));
    var entries = tmp.dir.iterate();
    try std.testing.expect(try entries.next(io) == null);
}

// Run the actual directory and file operations up to one failed barrier.
// Other threads and the recovery reads keep the unmodified testing IO.
const PublicationFault = struct {
    threadlocal var remaining: usize = 0;

    fn sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
        if (remaining == 0) return error.NoSpaceLeft;
        remaining -= 1;
        try std.testing.io.vtable.fileSync(userdata, file);
    }
};

test "QuePaxa rejects wrong WAL path types without falling back to initial enrollment" {
    const io = std.testing.io;
    const voter_wal = @import("wal").voter_wal;
    const Generation = voter_wal.Generation;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = voter_wal.wal_name, .data = "invalid" });
    for ([_]bool{ false, true }) |pending|
        try std.testing.expectError(error.InvalidVoterWalGeneration, voter_wal.checkInitialWal(io, tmp.dir, pending));
    try tmp.dir.createDir(io, voter_wal.selected_name, .default_dir);
    try std.testing.expectError(error.InvalidVoterWalGeneration, Generation.read(io, tmp.dir));
    try tmp.dir.deleteDir(io, voter_wal.selected_name);
    try tmp.dir.symLink(io, "absent-selector", voter_wal.selected_name, .{});
    try std.testing.expectError(error.InvalidVoterWalGeneration, Generation.read(io, tmp.dir));

    const cut: qp.membership.Anchor = .{ .index = 1, .hash = @splat(7) };
    const selected = try Generation.stage(io, tmp.dir, cut, cut);
    {
        const dir = try selected.openDir(io, tmp.dir);
        defer dir.close(io);
        try dir.writeFile(io, .{ .sub_path = voter_wal.wal_name, .data = "invalid" });
        try std.testing.expectError(error.InvalidVoterWalGeneration, selected.openForReplay(io, tmp.dir));
    }
    try std.Io.Dir.rename(tmp.dir, &selected.name(), tmp.dir, "preserved", io);
    try tmp.dir.symLink(io, "preserved", &selected.name(), .{ .is_directory = true });
    try std.testing.expectError(error.InvalidVoterWalGeneration, selected.openDir(io, tmp.dir));
    try tmp.dir.deleteFile(io, &selected.name());
    try tmp.dir.writeFile(io, .{ .sub_path = &selected.name(), .data = "invalid" });
    try std.testing.expectError(error.InvalidVoterWalGeneration, selected.openDir(io, tmp.dir));
}

// This selector fixture uses an opaque payload and a plaintext test WAL.
fn publishFixture(generation: @import("wal").voter_wal.Generation, io: std.Io, root: std.Io.Dir) !void {
    const voter_wal = @import("wal").voter_wal;
    const dir = try generation.openDir(io, root);
    defer dir.close(io);
    const journal = try dir.openDir(io, voter_wal.wal_name, .{ .follow_symlinks = false });
    defer journal.close(io);
    try generation.publish(io, root, &.{
        .journal = try voter_wal.JournalPin.capture(io, journal, false),
        .snapshot = try dir.statFile(io, voter_wal.snapshot_name, .{ .follow_symlinks = false }),
    });
}

test "QuePaxa voter WAL publication selects a complete generation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Generation = @import("wal").voter_wal.Generation;
    const voter_wal = @import("wal").voter_wal;
    const Log = qp.ReplicaLog(3, WAL);
    const config: Log.Config = .{ .group = 7, .node = 1, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    const original = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
    defer a.free(original);
    const value = Log.digest(1, "before publication");
    const next = Log.digest(2, "after publication");
    var selected: Generation = undefined;
    const key: [32]u8 = @splat(3);
    {
        var source_wal = try WAL.open(original, .{ .backend = .lsm });
        defer source_wal.close();
        var source = try Log.create(a, &source_wal, config);
        defer source.deinit();
        try source.catchUp(2, try source.slot(1), value, 1, "before publication");
        const cut: qp.membership.Anchor = .{ .index = 1, .hash = try source.prefixHash(1) };
        const abandoned = try Generation.stage(io, tmp.dir, cut, cut);
        try Generation.reclaimSuperseded(null, io, tmp.dir);
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, &abandoned.name(), .{}));
        try tmp.dir.access(io, voter_wal.wal_name, .{});
        try std.testing.expectEqual(@as(?u64, 1), try source.receipt(1, value));
        selected = try Generation.stage(io, tmp.dir, cut, cut);
        const path = try selected.walPath(a, root);
        defer a.free(path);
        var candidate = try WAL.open(path, .{ .backend = .lsm });
        defer candidate.close();
        try std.testing.expectEqual(cut, try source.writeCompactedVoter(a, &candidate, .{ .snapshot = cut, .key = key }));
        try std.testing.expectError(error.FileNotFound, publishFixture(selected, io, tmp.dir));
        try std.testing.expectEqual(@as(?Generation, null), try Generation.read(io, tmp.dir));
    }
    {
        const generation_dir = try selected.openDir(io, tmp.dir);
        defer generation_dir.close(io);
        // The data host separately authenticates the native snapshot package.
        const snapshot = try generation_dir.createFile(io, voter_wal.snapshot_name, .{ .exclusive = true });
        defer snapshot.close(io);
        try std.testing.expectError(error.InvalidVoterWalGeneration, publishFixture(selected, io, tmp.dir));
        try std.testing.expectEqual(@as(?Generation, null), try Generation.read(io, tmp.dir));
        try snapshot.writeStreamingAll(io, "test snapshot");
        try snapshot.sync(io);
        try publishFixture(selected, io, tmp.dir);
    }
    try std.Io.Dir.rename(tmp.dir, voter_wal.selected_name, tmp.dir, "pointer", io);
    try std.Io.Dir.rename(tmp.dir, voter_wal.wal_name, tmp.dir, "original", io);
    try voter_wal.checkInitialWal(io, tmp.dir, true);
    try std.testing.expectError(error.MissingReplicaLog, voter_wal.checkInitialWal(io, tmp.dir, false));
    try std.testing.expectError(error.MissingReplicaLog, Generation.reclaimSuperseded(null, io, tmp.dir));
    try tmp.dir.access(io, &selected.name(), .{});
    try std.Io.Dir.rename(tmp.dir, "original", tmp.dir, voter_wal.wal_name, io);
    try std.Io.Dir.rename(tmp.dir, "pointer", tmp.dir, voter_wal.selected_name, io);
    const reopened = (try Generation.read(io, tmp.dir)).?;
    try std.testing.expectEqualDeep(selected, reopened);
    const path = try reopened.walPath(a, root);
    defer a.free(path);
    {
        var candidate = try WAL.open(path, .{ .backend = .lsm });
        defer candidate.close();
        var voter = try Log.recoverCompactedVoter(a, &candidate, config, reopened.cut, .{ .snapshot = reopened.snapshot, .key = key });
        defer voter.deinit();
        try voter.confirmCompactedApplication(reopened.snapshot);
        try voter.catchUp(2, try voter.slot(2), next, 2, "after publication");
    }
    const successor = published: {
        const replacement = try Generation.stage(io, tmp.dir, reopened.cut, reopened.snapshot);
        try std.testing.expectError(error.FileNotFound, publishFixture(replacement, io, tmp.dir));
        try std.testing.expectEqualDeep(reopened, (try Generation.read(io, tmp.dir)).?);
        var candidate = try WAL.open(path, .{ .backend = .lsm });
        defer candidate.close();
        var voter = try Log.recoverCompactedVoter(a, &candidate, config, reopened.cut, .{ .snapshot = reopened.snapshot, .key = key });
        defer voter.deinit();
        try std.testing.expectEqual(@as(?u64, 2), try voter.receipt(2, next));
        try voter.confirmCompactedApplication(reopened.snapshot);
        const later_cut: qp.membership.Anchor = .{ .index = 2, .hash = try voter.prefixHash(2) };
        const later = try Generation.stage(io, tmp.dir, later_cut, later_cut);
        const later_path = try later.walPath(a, root);
        defer a.free(later_path);
        {
            var output = try WAL.open(later_path, .{ .backend = .lsm });
            defer output.close();
            try std.testing.expectEqual(later_cut, try voter.writeCompactedVoter(a, &output, .{ .snapshot = later_cut, .key = key }));
        }
        const dir = try later.openDir(io, tmp.dir);
        defer dir.close(io);
        const snapshot = try dir.createFile(io, voter_wal.snapshot_name, .{ .exclusive = true });
        defer snapshot.close(io);
        try snapshot.writeStreamingAll(io, "later test snapshot");
        try snapshot.sync(io);
        const journal = try dir.openDir(io, voter_wal.wal_name, .{ .follow_symlinks = false });
        defer journal.close(io);
        const files: voter_wal.StagedFiles = .{
            .journal = try voter_wal.JournalPin.capture(io, journal, false),
            .snapshot = try snapshot.stat(io),
        };
        var vtable = io.vtable.*;
        vtable.fileSync = PublicationFault.sync;
        var faulty = io;
        faulty.vtable = &vtable;
        // Journal, generation directory, root and temporary selector all
        // have to reach storage before the selector can be replaced.
        for (0..4) |barrier| {
            PublicationFault.remaining = barrier;
            var attempted = false;
            try std.testing.expectError(error.NoSpaceLeft, later.publishTracked(faulty, tmp.dir, &files, &attempted));
            try std.testing.expect(!attempted);
            try std.testing.expectEqualDeep(reopened, (try Generation.read(io, tmp.dir)).?);
            try tmp.dir.access(io, &later.name(), .{});
        }

        // The final root sync fails *after* replacement. A re-open can
        // observe the new selector, but cleanup must first settle it.
        PublicationFault.remaining = 4;
        var replaced = false;
        try std.testing.expectError(error.NoSpaceLeft, later.publishTracked(faulty, tmp.dir, &files, &replaced));
        try std.testing.expect(replaced);
        const visible = (try Generation.read(io, tmp.dir)).?;
        try std.testing.expectEqualDeep(later, visible);
        try std.testing.expectError(error.NoSpaceLeft, Generation.reclaimSuperseded(visible, faulty, tmp.dir));
        try tmp.dir.access(io, &reopened.name(), .{});
        try tmp.dir.access(io, voter_wal.wal_name, .{});
        break :published later;
    };

    try std.testing.expectEqualDeep(successor, (try Generation.read(io, tmp.dir)).?);
    // Reopen through the selected path, without repeating publication.
    {
        const active = try successor.walPath(a, root);
        defer a.free(active);
        var journal = try WAL.open(active, .{ .backend = .lsm });
        defer journal.close();
        var recovered = try Log.recoverCompactedVoter(a, &journal, config, successor.cut, .{ .snapshot = successor.snapshot, .key = key });
        defer recovered.deinit();
        try recovered.confirmCompactedApplication(successor.snapshot);
        try std.testing.expectEqual(@as(?u64, 1), try recovered.receipt(1, value));
        try std.testing.expectEqual(@as(?u64, 2), try recovered.receipt(2, next));
    }
    try std.testing.expectError(error.InvalidVoterWalGeneration, Generation.reclaimSuperseded(reopened, io, tmp.dir));
    try tmp.dir.access(io, &reopened.name(), .{});
    // The selector alone is insufficient authority to discard older WALs.
    try std.Io.Dir.rename(tmp.dir, &successor.name(), tmp.dir, "offline", io);
    try std.testing.expectError(error.FileNotFound, Generation.reclaimSuperseded(successor, io, tmp.dir));
    try std.Io.Dir.rename(tmp.dir, "offline", tmp.dir, &successor.name(), io);
    {
        const dir = try successor.openDir(io, tmp.dir);
        defer dir.close(io);
        for ([_][]const u8{ voter_wal.wal_name, voter_wal.snapshot_name }) |artifact| {
            try std.Io.Dir.rename(dir, artifact, dir, "offline", io);
            try std.testing.expectError(error.FileNotFound, Generation.reclaimSuperseded(successor, io, tmp.dir));
            try std.testing.expectError(error.FileNotFound, dir.access(io, artifact, .{}));
            try std.Io.Dir.rename(dir, "offline", dir, artifact, io);
        }
        try std.Io.Dir.rename(dir, voter_wal.snapshot_name, dir, "offline", io);
        try dir.writeFile(io, .{ .sub_path = voter_wal.snapshot_name, .data = "" });
        try std.testing.expectError(error.InvalidVoterWalGeneration, Generation.reclaimSuperseded(successor, io, tmp.dir));
        try std.Io.Dir.rename(dir, "offline", dir, voter_wal.snapshot_name, io);
    }
    try tmp.dir.access(io, &reopened.name(), .{});
    try tmp.dir.access(io, voter_wal.wal_name, .{});
    try tmp.dir.createDir(io, "quepaxa-wal-operator-file", .default_dir);
    try Generation.reclaimSuperseded(successor, io, tmp.dir);
    try Generation.reclaimSuperseded(successor, io, tmp.dir);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, &reopened.name(), .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, voter_wal.wal_name, .{}));
    try tmp.dir.access(io, "quepaxa-wal-operator-file", .{});
    try tmp.dir.deleteTree(io, &successor.name());
    const unavailable = (try Generation.read(io, tmp.dir)).?;
    try std.testing.expectError(error.FileNotFound, unavailable.openDir(io, tmp.dir));
    try tmp.dir.writeFile(io, .{ .sub_path = voter_wal.selected_name, .data = "incomplete pointer" });
    try std.testing.expectError(error.InvalidVoterWalGeneration, Generation.read(io, tmp.dir));
}

test "QuePaxa voter WAL publication pins protected enrollment and the verified snapshot until selection" {
    const voter_wal = @import("wal").voter_wal;
    const Generation = voter_wal.Generation;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const ring = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(ring);
    const root = std.fs.path.dirname(ring).?;
    const cut: qp.membership.Anchor = .{ .index = 5, .hash = @splat(7) };
    const prior = try Generation.stage(io, tmp.dir, cut, cut);
    {
        const dir = try prior.openDir(io, tmp.dir);
        defer dir.close(io);
        try dir.createDir(io, voter_wal.wal_name, .default_dir);
        try dir.writeFile(io, .{ .sub_path = voter_wal.snapshot_name, .data = "previous" });
        try publishFixture(prior, io, tmp.dir);
    }
    const Change = enum { key, marker, both_missing, half_missing, journal, snapshot, unchanged };
    for (std.enums.values(Change)) |change| {
        const next = try Generation.stageSnapshotInstall(io, tmp.dir, cut);
        const dir = try next.openDir(io, tmp.dir);
        defer dir.close(io);
        const path = try next.walPath(a, root);
        defer a.free(path);
        var files: voter_wal.StagedFiles = undefined;
        {
            var writer = try WAL.open(path, .{
                .backend = .lsm,
                .disable_compression = true,
                .directory_keyring = .{ .keyring_path = ring, .owner = "quepaxa-wal/qualification" },
            });
            defer writer.close();
            const journal = try dir.openDir(io, voter_wal.wal_name, .{ .follow_symlinks = false });
            defer journal.close(io);
            files.journal = try voter_wal.JournalPin.capture(io, journal, true);
            try std.testing.expectError(error.InvalidReplicaEnrollment, voter_wal.JournalPin.capture(io, journal, false));
            const snapshot = try dir.createFile(io, voter_wal.snapshot_name, .{ .exclusive = true });
            defer snapshot.close(io);
            try snapshot.writeStreamingAll(io, "checkpoint");
            try snapshot.sync(io);
            files.snapshot = try snapshot.stat(io);
            // A final suffix and a physical flush do not change enrollment.
            _ = try writer.appendSynced("final voter suffix");
            try writer.checkpointLsmWalAfterDurableBoundary();
            try files.requireCurrent(io, dir);
        }
        try files.requireCurrent(io, dir);
        switch (change) {
            .key, .marker, .snapshot => {
                // An atomic replacement with identical bytes is still a
                // different file from the one opened during verification.
                const name: []const u8 = switch (change) {
                    .key => "wal/directory.key",
                    .marker => "wal/wal.protection",
                    else => voter_wal.snapshot_name,
                };
                try dir.rename(name, dir, "previous-file", io);
                try std.Io.Dir.copyFile(dir, "previous-file", dir, name, io, .{ .replace = false });
            },
            .both_missing, .half_missing => {
                try dir.deleteFile(io, "wal/directory.key");
                if (change == .both_missing) try dir.deleteFile(io, "wal/wal.protection");
            },
            .journal => {
                try dir.rename(voter_wal.wal_name, dir, "previous-wal", io);
                try dir.createDir(io, voter_wal.wal_name, .default_dir);
            },
            .unchanged => {},
        }
        var attempted = false;
        if (change == .unchanged) {
            try next.publishTracked(io, tmp.dir, &files, &attempted);
            try std.testing.expect(attempted);
            try std.testing.expectEqualDeep(next, (try Generation.read(io, tmp.dir)).?);
        } else {
            const expected = switch (change) {
                .snapshot => error.InvalidApplicationSnapshot,
                .half_missing => error.InvalidReplicaEnrollment,
                else => error.SourceFileChanged,
            };
            try std.testing.expectError(expected, next.publishTracked(io, tmp.dir, &files, &attempted));
            try std.testing.expect(!attempted);
            try std.testing.expectEqualDeep(prior, (try Generation.read(io, tmp.dir)).?);
        }
    }
}

test "QuePaxa persists payload and initial consensus transition together" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, WAL);
    const config: Log.Config = .{ .node = 1, .group = 4, .epoch = 1, .members = .{ 1, 2, 3 } };
    const path = "/quepaxa/replicas/node-1/content";
    const proposed = Log.digest(1, "insert");
    const voted = Log.digest(2, "update");
    const later = Log.digest(3, "another update");
    var rng = std.Random.DefaultPrng.init(42);
    for ([_]bool{ false, true }) |no_sync| {
        var device = @import("wal").storage_sim.ModeledDevice.init(a);
        defer device.deinit();
        const options: @import("wal").WalOptions = .{
            .backend = .lsm,
            .storage = device.storage(),
            .no_sync = no_sync,
            .lsm_options = .{ .wal_segment_bytes = 32 },
        };
        const vote: Log.Request = .{ .slot = .{ .group = 4, .configuration = 1, .index = 2 }, .step = 4, .proposal = .{ .priority = 1, .author = 1, .value = voted } };
        const later_vote: Log.Request = .{ .slot = .{ .group = 4, .configuration = 1, .index = 3 }, .step = 4, .proposal = .{ .priority = 1, .author = 1, .value = later } };
        {
            var wal = try WAL.open(path, options);
            defer wal.abandonAfterCrash();
            var log = try Log.create(a, &wal, config);
            defer log.deinit();
            _ = try log.proposeWithPayload(1, proposed, 1, "insert");
            const reply = try log.recordWithContent(vote, .{ .value = voted, .request = 2, .bytes = "update" });
            try std.testing.expectEqualDeep(reply, try log.record(vote));
            try std.testing.expectEqual(@as(u64, 5), wal.lastLsn());
            try std.testing.expectEqual(@as(u64, 2), wal.statsSnapshot().append_batch_calls);
            device.injectSyncFailure();
            try std.testing.expectError(error.InjectedSyncFault, log.recordWithContent(later_vote, .{ .value = later, .request = 3, .bytes = "another update" }));
            try std.testing.expectError(error.RecoveryRequired, log.record(vote));
            try device.device().crash();
        }
        var wal = try WAL.open(path, options);
        defer wal.close();
        try std.testing.expect(wal.lastLsn() == 5 or wal.lastLsn() == 7);
        var log = try Log.recover(a, &wal, config);
        defer log.deinit();
        const payload = try log.fetch(a, voted);
        defer payload.deinit(a);
        try std.testing.expectEqualStrings("update", payload.bytes());
        try std.testing.expectEqualDeep(vote.proposal, (try log.record(vote)).first);
        var recovered = try log.proposeWithPayload(1, Log.digest(4, "retry"), 4, "retry");
        try std.testing.expectEqual(proposed, (try recovered.request(0, rng.random())).proposal.value);
        const reply = try log.recordWithContent(later_vote, .{ .value = later, .request = 3, .bytes = "another update" });
        try std.testing.expectEqualDeep(later_vote.proposal, reply.first);
    }
}

test "QuePaxa commits the predecessor decision and next vote in one transaction" {
    try verifyGroupedPredecessorVote(false);
    try verifyGroupedPredecessorVote(true);
}

fn voteContent(comptime Log: type, windowed: bool, nonce: u64, bytes: []const u8) Log.PeerProtocol.Content {
    const request = if (windowed) Log.windowedRequest(0, nonce) else nonce;
    return .{
        .value = if (windowed) Log.windowedDigest(request, bytes) else Log.digest(request, bytes),
        .request = request,
        .bytes = bytes,
    };
}

fn verifyGroupedPredecessorVote(windowed: bool) !void {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, WAL);
    const config: Log.Config = .{
        .node = 2,
        .group = 5,
        .epoch = 1,
        .members = .{ 1, 2, 3 },
        .ordered_membership = true,
        .incarnation = if (windowed) @as([32]u8, @splat(23)) else null,
    };
    const path = "/quepaxa/replicas/node-2/votes";
    const cmd = struct {
        fn request(index: u64, value: u256) Log.Request {
            return .{ .slot = .{ .group = 5, .configuration = 1, .index = index }, .step = 4, .proposal = .{ .priority = 1, .author = 0, .value = value } };
        }
    };
    const first = voteContent(Log, windowed, 11, "insert");
    const second = voteContent(Log, windowed, 12, "update");
    const third = voteContent(Log, windowed, 13, "another update");
    const fourth = voteContent(Log, windowed, 14, "delete");

    for ([_]bool{ false, true }) |no_sync| {
        var device = @import("wal").storage_sim.ModeledDevice.init(a);
        defer device.deinit();
        const options: @import("wal").WalOptions = .{ .backend = .lsm, .storage = device.storage(), .no_sync = no_sync, .lsm_options = .{ .wal_segment_bytes = 32 } };
        {
            var wal = try WAL.open(path, options);
            defer wal.abandonAfterCrash();
            var log = try Log.create(a, &wal, config);
            defer log.deinit();
            const vote = cmd.request(2, second.value);
            try std.testing.expectError(error.MissingPredecessorPayload, log.recordWithPredecessor(1, vote, second, first.value));
            _ = try log.recordWithContent(cmd.request(1, first.value), first);
            try std.testing.expectError(error.UnknownVoter, log.recordWithPredecessor(99, vote, second, first.value));
            var corrupted = second;
            corrupted.bytes = "different";
            try std.testing.expectError(error.PayloadDigestMismatch, log.recordWithPredecessor(1, vote, corrupted, first.value));
            try std.testing.expectEqual(@as(u64, 0), log.committed);
            try std.testing.expectEqual(@as(u64, 3), wal.lastLsn());
            const commits = wal.statsSnapshot().physical_commits;
            const reply = try log.recordWithPredecessor(1, vote, second, first.value);
            try std.testing.expectError(error.UnknownVoter, log.recordWithPredecessor(99, vote, second, first.value));
            try std.testing.expectError(error.UnknownVoter, log.recordWithPredecessor(99, vote, second, null));
            try std.testing.expectError(error.ConflictingDecision, log.recordWithPredecessor(1, vote, second, first.value ^ 1));
            try std.testing.expectEqualDeep(reply, try log.recordWithPredecessor(1, vote, second, first.value));
            try std.testing.expectEqual(@as(u64, 6), wal.lastLsn());
            try std.testing.expectEqual(commits + 1, wal.statsSnapshot().physical_commits);
            try std.testing.expectEqual(@as(u64, 1), log.committed);
            const later = cmd.request(3, third.value);
            device.injectSyncFailure();
            try std.testing.expectError(error.InjectedSyncFault, log.recordWithPredecessor(1, later, third, second.value));
            try std.testing.expectEqual(@as(u64, 1), log.committed);
            try std.testing.expectError(error.RecoveryRequired, log.record(vote));
            try device.device().crash();
        }
        var wal = try WAL.open(path, options);
        defer wal.close();
        try std.testing.expect(wal.lastLsn() == 6 or wal.lastLsn() == 9);
        var log = try Log.recover(a, &wal, config);
        defer log.deinit();
        try std.testing.expectEqual(first.value, (try log.decision(try log.slot(1))).?);
        try std.testing.expectEqual(second.value, (try log.recordedValue(try log.slot(2))).?);
        const retained = try log.fetch(a, second.value);
        defer retained.deinit(a);
        try std.testing.expectEqualStrings(second.bytes, retained.bytes());
        _ = try log.recordWithPredecessor(1, cmd.request(3, third.value), third, second.value);
        try std.testing.expectEqual(@as(u64, 2), log.committed);
        try std.testing.expectEqual(third.value, (try log.recordedValue(try log.slot(3))).?);

        const separate_commits = wal.statsSnapshot().physical_commits;
        try log.learnFrom(1, try log.slot(3), third.value);
        _ = try log.recordWithContent(cmd.request(4, fourth.value), fourth);
        try std.testing.expectEqual(separate_commits + 2, wal.statsSnapshot().physical_commits);
    }
}

test "QuePaxa failed sync, full or torn WAL rejects a grouped vote and preserves the acknowledged prefix" {
    try verifyGroupedVoteWithStorageFault(false);
    try verifyGroupedVoteWithStorageFault(true);
}

fn verifyGroupedVoteWithStorageFault(windowed: bool) !void {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, WAL);
    const config: Log.Config = .{
        .node = 2,
        .group = 5,
        .epoch = 1,
        .members = .{ 1, 2, 3 },
        .ordered_membership = true,
        .incarnation = if (windowed) @as([32]u8, @splat(23)) else null,
    };
    const path = "/quepaxa/replicas/node-2/full-wal";
    const Command = struct {
        fn vote(cfg: Log.Config, index: u64, content: Log.PeerProtocol.Content) Log.Request {
            return .{
                .slot = .{ .group = cfg.group, .configuration = cfg.epoch, .index = index },
                .step = 4,
                .proposal = .{ .priority = 1, .author = 0, .value = content.value },
            };
        }
    };
    const first = voteContent(Log, windowed, 1, "insert");
    const second = voteContent(Log, windowed, 2, "update");
    const third = voteContent(Log, windowed, 3, "delete");
    const second_vote = Command.vote(config, 2, second);
    const third_vote = Command.vote(config, 3, third);

    const Fault = enum { device_full, no_space, disk_quota, torn_write, sync_failure };
    for (std.enums.values(Fault)) |fault| {
        for ([_]bool{ false, true }) |no_sync| {
            var device = @import("wal").storage_sim.ModeledDevice.init(a);
            defer device.deinit();
            const options: @import("wal").WalOptions = .{
                .backend = .lsm,
                .storage = device.storage(),
                .no_sync = no_sync,
                .lsm_options = .{ .wal_segment_bytes = 32 },
            };
            const acknowledged_lsn = faulted: {
                var wal = try WAL.open(path, options);
                defer wal.abandonAfterCrash();
                var log = try Log.create(a, &wal, config);
                defer log.deinit();

                _ = try log.recordWithContent(Command.vote(config, 1, first), first);
                _ = try log.recordWithPredecessor(1, second_vote, second, first.value);
                const last_lsn = wal.lastLsn();
                const expected = switch (fault) {
                    .sync_failure => failed: {
                        device.injectSyncFailure();
                        break :failed error.InjectedSyncFault;
                    },
                    .device_full => full: {
                        device.setCapacityBytes(device.usedBytes());
                        break :full error.InjectedDeviceFull;
                    },
                    .no_space, .disk_quota => full: {
                        const failure = if (fault == .disk_quota) error.DiskQuota else error.NoSpaceLeft;
                        device.setCapacityFailure(device.usedBytes(), failure);
                        break :full failure;
                    },
                    .torn_write => torn: {
                        device.injectPartialWrite(11);
                        break :torn error.InjectedPartialWriteFault;
                    },
                };
                try std.testing.expectError(expected, log.recordWithPredecessor(1, third_vote, third, second.value));
                try std.testing.expectEqual(fault == .no_space or fault == .disk_quota, log.store.capacity_failure != null);
                switch (fault) {
                    .device_full, .no_space, .disk_quota => try std.testing.expectEqual(@as(u64, 1), device.deviceFullFaultsConsumed()),
                    .torn_write => try std.testing.expectEqual(@as(u64, 1), device.partialWriteFaultsConsumed()),
                    .sync_failure => try std.testing.expect(!device.fail_next_sync),
                }
                try std.testing.expectEqual(@as(u64, 1), log.committed);
                try std.testing.expectError(error.RecoveryRequired, log.readUpperBound());
                try std.testing.expectError(error.RecoveryRequired, log.record(second_vote));
                try device.device().crash();
                break :faulted last_lsn;
            };
            device.setCapacityBytes(null);
            {
                var wal = try WAL.open(path, options);
                defer wal.abandonAfterCrash();
                try std.testing.expectEqual(acknowledged_lsn, wal.lastLsn());
                var log = try Log.recover(a, &wal, config);
                defer log.deinit();
                try std.testing.expectEqual(@as(u64, 1), log.committed);
                try std.testing.expectEqual(first.value, (try log.decision(try log.slot(1))).?);
                try std.testing.expectEqual(second.value, (try log.recordedValue(second_vote.slot)).?);
                try std.testing.expectEqual(@as(?u256, null), try log.recordedValue(third_vote.slot));
                const reply = try log.recordWithPredecessor(1, third_vote, third, second.value);
                try std.testing.expectEqualDeep(third_vote.proposal, reply.first);
                try device.device().crash();
            }
            var wal = try WAL.open(path, options);
            defer wal.close();
            try std.testing.expectEqual(acknowledged_lsn + 3, wal.lastLsn());
            var log = try Log.recover(a, &wal, config);
            defer log.deinit();
            try std.testing.expectEqual(second.value, (try log.decision(second_vote.slot)).?);
            try std.testing.expectEqual(third.value, (try log.recordedValue(third_vote.slot)).?);
            const recovered = try log.fetch(a, third.value);
            defer recovered.deinit(a);
            try std.testing.expectEqualStrings(third.bytes, recovered.bytes());
        }
    }
}

test "QuePaxa WAL retries a failed directory barrier on an asynchronous handle" {
    const a = std.testing.allocator;
    var device = @import("wal").storage_sim.ModeledDevice.init(a);
    defer device.deinit();
    const path = "regions/west/shard-7/replica";
    const opts: @import("wal").WalOptions = .{ .backend = .lsm, .no_sync = true, .storage = device.storage() };
    {
        var wal = try WAL.open(path, opts);
        defer wal.abandonAfterCrash();
        const lsn = try wal.append("payload");
        device.injectSyncFailure();
        try std.testing.expectError(error.InjectedSyncFault, wal.sync(true));
        try wal.sync(true);
        try std.testing.expectEqual(@as(u64, 1), lsn);
        try device.device().crash();
    }
    var reopened = try WAL.open(path, opts);
    defer reopened.close();
    const entry = (try reopened.readAt(a, 1)) orelse return error.MissingAcknowledgedEntry;
    defer a.free(entry.data);
    try std.testing.expectEqualStrings("payload", entry.data);
}

fn ReplicaFiles(comptime n: usize) type {
    return struct {
        const Self = @This();
        const Log = qp.ReplicaLog(n, WAL);
        const a = std.testing.allocator;
        tmp: std.testing.TmpDir,
        members: [n]u64 = undefined,
        wals: [n]WAL = undefined,
        devices: [n]?*@import("wal").storage_sim.ModeledDevice = @splat(null),
        no_sync: bool = false,
        incarnation: ?[32]u8 = null,
        logs: [n]?Log = @splat(null),

        fn init() Self {
            var self = Self{ .tmp = std.testing.tmpDir(.{}) };
            for (&self.members, 0..) |*m, i| m.* = 1001 + i;
            return self;
        }
        fn open(self: *Self, i: usize, fresh: bool) !void {
            const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/replica-{d}", .{ self.tmp.sub_path, i }, 0);
            defer a.free(path);
            self.wals[i] = try WAL.open(path.ptr, .{
                .backend = .lsm,
                .no_sync = self.no_sync,
                .storage = if (self.devices[i]) |device| device.storage() else null,
            });
            errdefer self.wals[i].abandonAfterCrash();
            const cfg: Log.Config = .{
                .node = self.members[i],
                .group = 10,
                .epoch = 1,
                .members = self.members,
                .ordered_membership = self.incarnation != null,
                .incarnation = self.incarnation,
            };
            self.logs[i] = if (fresh) try Log.create(a, &self.wals[i], cfg) else try Log.recover(a, &self.wals[i], cfg);
        }
        fn crash(self: *Self, i: usize) void {
            if (self.logs[i]) |*log| {
                log.deinit();
                self.logs[i] = null;
                self.wals[i].abandonAfterCrash();
            }
        }
        fn deinit(self: *Self) void {
            for (0..n) |i| self.crash(i);
            self.tmp.cleanup();
        }

        fn powerCycle(self: *Self, survivors: u8) !void {
            // Lose every unsynced device write before releasing any handle.
            for (self.devices) |device| try device.?.device().crash();
            for (0..n) |i| self.crash(i);
            for (0..n) |i| {
                if (survivors & (@as(u8, 1) << @intCast(i)) != 0) try self.open(i, false);
            }
        }

        fn repairFrom(self: *Self, source: usize) !void {
            const log = &self.logs[source].?;
            for (&self.logs) |*maybe| {
                const dest = if (maybe.*) |*live| live else continue;
                var after: u64 = 0;
                while (try log.next(a, after)) |entry| {
                    defer entry.content.deinit(a);
                    try dest.catchUp(self.members[source], entry.slot, entry.value, entry.content.request, entry.content.bytes());
                    after = entry.slot.index;
                }
            }
        }

        fn copyPayload(self: *Self, to: usize, value: u256) !void {
            for (&self.logs) |*maybe| {
                const log = if (maybe.*) |*l| l else continue;
                const payload = log.fetch(a, value) catch |err| switch (err) {
                    error.MissingPayload => continue,
                    else => return err,
                };
                defer payload.deinit(a);
                return self.logs[to].?.retain(value, payload.request, payload.bytes());
            }
            return error.NoSurvivingPayload;
        }

        // Deliver a record to each live peer. A receiver that lacks the
        // proposal's content must fetch from an actual surviving replica
        // before contributing a quorum reply.
        fn decide(self: *Self, proposer: usize, index: u64, value: u256, rng: std.Random) !u256 {
            const log = &self.logs[proposer].?;
            var p = try log.propose(index, value);
            for (0..32) |_| {
                for (&self.logs, 0..) |*maybe, i| {
                    const peer = if (maybe.*) |*l| l else continue;
                    const req = try p.request(i, rng);
                    const reply = peer.record(req) catch |err| switch (err) {
                        error.MissingPayload => blk: {
                            try self.copyPayload(i, req.proposal.value);
                            break :blk try peer.record(req);
                        },
                        else => return err,
                    };
                    const action = log.receive(&p, self.members[i], reply) catch |err| switch (err) {
                        error.MissingPayload => blk: {
                            try self.copyPayload(proposer, p.decided.?);
                            break :blk try log.receive(&p, self.members[i], reply);
                        },
                        else => return err,
                    };
                    switch (action) {
                        .wait => {},
                        .broadcast => break,
                        .decide => |outcome| return outcome,
                    }
                }
            }
            return error.NoQuorumDecision;
        }
    };
}

test "QuePaxa ordered command bytes survive lost announcements and minority loss on real WALs" {
    inline for (.{ 3, 5 }) |n| {
        const Cluster = ReplicaFiles(n);
        const Log = Cluster.Log;
        var cluster = Cluster.init();
        defer cluster.deinit();
        for (0..n) |i| try cluster.open(i, true);
        var rng = std.Random.DefaultPrng.init(18);
        const commands = [_][]const u8{ "increment", "append\x00bytes", "increment", "delete", "", "increment", "restore", "restore" };
        const ids = [_]u128{ 100, 200, 100, 100, 201, 202, 203, 203 };
        for (commands, ids, 1..) |cmd, id, index| {
            const value = Log.digest(id, cmd);
            try cluster.logs[0].?.retain(value, id, cmd);
            try std.testing.expectEqual(value, try cluster.decide(0, index, value, rng.random()));
        }
        // Only the proposer learned decisions. The other quorum members
        // retained recorder state and content. Drop all process memory.
        for (0..n) |i| cluster.crash(i);
        for (n / 2..n) |i| try cluster.open(i, false);
        const backup = n - 1;
        const candidate = Log.digest(42, "different");
        try cluster.logs[backup].?.retain(candidate, 42, "different");
        for (0..commands.len) |offset| {
            const index = commands.len - offset;
            const chosen = try cluster.decide(backup, index, candidate, rng.random());
            try std.testing.expectEqual(Log.digest(ids[index - 1], commands[index - 1]), chosen);
            if (index > 1) try std.testing.expectEqual(@as(u64, 0), cluster.logs[backup].?.committed);
        }
        // Rejoin all previously unavailable nodes and repair their missing
        // decisions using only the recovered backup's contiguous prefix.
        for (0..n / 2) |i| try cluster.open(i, false);
        try cluster.repairFrom(backup);
        for (0..n) |i| {
            cluster.crash(i);
            try cluster.open(i, false);
            const log = &cluster.logs[i].?;
            try std.testing.expectEqual(@as(u64, commands.len), log.committed);
            for (commands, 0..) |cmd, cursor| {
                const entry = (try log.next(std.testing.allocator, cursor)).?;
                defer entry.content.deinit(std.testing.allocator);
                try std.testing.expectEqualStrings(cmd, entry.content.bytes());
                try std.testing.expectEqual(ids[cursor], entry.content.request);
                switch (cursor) {
                    0, 1, 4, 5, 6 => try std.testing.expect(entry.disposition == .execute),
                    2, 7 => try std.testing.expect(entry.disposition == .duplicate),
                    3 => try std.testing.expect(entry.disposition == .request_conflict),
                    else => unreachable,
                }
            }
        }
    }
}

test "QuePaxa every cold majority preserves the acknowledged prefix and an unconfirmed quorum vote after device power loss" {
    inline for (.{ 3, 5 }) |n| {
        for ([_]bool{ false, true }) |no_sync| {
            for (1..1 << n) |mask| {
                if (@popCount(mask) != n / 2 + 1) continue;
                // The highest voter proposes after recovery. Rotate every
                // other member through the sole intersection of two quorums.
                var followers = mask;
                while (@popCount(followers) > 1) : (followers &= followers - 1) {
                    try checkColdMajority(n, @intCast(mask), @ctz(followers), no_sync);
                }
            }
        }
    }
}

fn checkColdMajority(comptime n: usize, survivors: u8, witness: usize, no_sync: bool) !void {
    const t = std.testing;
    const Device = @import("wal").storage_sim.ModeledDevice;
    const Cluster = ReplicaFiles(n);
    const Log = Cluster.Log;
    const quorum = n / 2 + 1;
    var disks: [n]Device = undefined;
    for (&disks) |*disk| disk.* = Device.init(t.allocator);
    defer for (&disks) |*disk| disk.deinit();
    var cluster = Cluster.init();
    defer cluster.deinit();
    cluster.incarnation = @splat(23);
    cluster.no_sync = no_sync;
    for (&disks, 0..) |*disk, i| {
        cluster.devices[i] = disk;
        try cluster.open(i, true);
    }

    // The two request namespaces intentionally use the same numeric ID.
    const first = voteContent(Log, false, 7, "insert");
    const second = voteContent(Log, true, 7, "update");
    const key = qp.WindowedKey{ .group = 10, .incarnation = cluster.incarnation.?, .request = second.request };
    var rng = std.Random.DefaultPrng.init(57);
    const proposer = &cluster.logs[0].?;
    const commands = [_]Log.PeerProtocol.Content{ first, second };
    for (commands, 1..) |cmd, index| {
        var p = try proposer.proposeWithPayload(index, cmd.value, cmd.request, cmd.bytes);
        for (0..quorum) |i| {
            // Only the first quorum hears either proposal. Its followers
            // learn slot one with their vote for slot two.
            const vote = try p.request(i, rng.random());
            const reply = try cluster.logs[i].?.recordWithPredecessor(cluster.members[0], vote, cmd, if (index == 1) null else first.value);
            if (i + 1 != quorum) {
                try t.expectEqual(.wait, try proposer.receive(&p, cluster.members[i], reply));
            } else if (index == 1) {
                try t.expectEqual(first.value, (try proposer.receive(&p, cluster.members[i], reply)).decide);
                try t.expectEqual(@as(?u64, 1), try proposer.receipt(first.request, first.value));
            } else {
                // A majority voted, but the proposer cannot acknowledge
                // or announce the decision after its local sync fails.
                disks[0].injectSyncFailure();
                try t.expectError(error.InjectedSyncFault, proposer.receive(&p, cluster.members[i], reply));
                try t.expectError(error.RecoveryRequired, proposer.scopedWindowedReceipt(key));
            }
        }
    }

    try cluster.powerCycle(survivors);
    // The highest surviving voter never proposed either command. Some
    // majorities have just one copy of the original votes and payloads.
    const backup: usize = 7 - @clz(survivors);
    const source = &cluster.logs[backup].?;
    for (commands, 1..) |cmd, index| {
        const alternative = voteContent(Log, false, 100 + index, "competing");
        try source.retain(alternative.value, alternative.request, alternative.bytes);
        try t.expectEqual(cmd.value, try cluster.decide(backup, index, alternative.value, rng.random()));
        for (&cluster.logs) |*maybe| {
            const dest = if (maybe.*) |*log| log else continue;
            try dest.catchUp(cluster.members[backup], try source.slot(index), cmd.value, cmd.request, cmd.bytes);
        }
    }
    const prefix = try source.prefixHash(2);
    try cluster.powerCycle(survivors);
    for (&cluster.logs) |*maybe| {
        const log = if (maybe.*) |*live| live else continue;
        try t.expectEqual(@as(u64, 2), log.committed);
        try t.expectEqual(prefix, try log.prefixHash(2));
        try t.expectEqual(@as(?u64, 1), try log.receipt(first.request, first.value));
        try t.expectEqual(second.value, (try log.scopedWindowedReceipt(key)).?.value);
        try t.expectEqual(@as(u64, 2), (try log.proposeWindowedAfter(2, key, second.bytes)).committed);
        try t.expectError(error.RequestConflict, log.proposeWindowedAfter(2, key, "changed"));
        for (commands, 0..) |cmd, cursor| {
            const entry = (try log.next(t.allocator, cursor)).?;
            defer entry.content.deinit(t.allocator);
            try t.expectEqual(.execute, entry.disposition);
            try t.expectEqualStrings(cmd.bytes, entry.content.bytes());
        }
    }

    // Accept another client write on just the recovered majority. Lose
    // every decision announcement and the proposer itself. Only one
    // follower with a vote and the payload rejoins the returning voters.
    const third = voteContent(Log, false, 8, "after recovery");
    const writer = &cluster.logs[backup].?;
    try writer.retain(third.value, third.request, third.bytes);
    try t.expectEqual(third.value, try cluster.decide(backup, 3, third.value, rng.random()));
    try t.expectEqual(@as(?u64, 3), try writer.receipt(third.request, third.value));
    const acknowledged = try writer.prefixHash(3);
    const outsiders = @as(u8, (1 << n) - 1) ^ survivors;
    const returning = outsiders | (@as(u8, 1) << @intCast(witness));
    try cluster.powerCycle(returning);
    try t.expect(cluster.logs[backup] == null);
    try t.expectEqual(2, cluster.logs[witness].?.committed);
    try cluster.repairFrom(witness);
    for (&cluster.logs, 0..) |*maybe, i| {
        const log = if (maybe.*) |*live| live else continue;
        try t.expectEqual(prefix, try log.prefixHash(2));
        try t.expectEqual(null, try log.receipt(third.request, third.value));
        if (i == witness) {
            const payload = try log.fetch(t.allocator, third.value);
            defer payload.deinit(t.allocator);
            try t.expectEqual(third.request, payload.request);
            try t.expectEqualStrings(third.bytes, payload.bytes());
        } else {
            try t.expectError(error.MissingPayload, log.fetch(t.allocator, third.value));
        }
    }

    // The new proposer never saw slot three. It has to recover the
    // chosen bytes through a recorder, even when it prefers another value.
    const next: usize = @ctz(outsiders);
    const alternate = voteContent(Log, false, 9, "competing after recovery");
    try cluster.logs[next].?.retain(alternate.value, alternate.request, alternate.bytes);
    try t.expectEqual(third.value, try cluster.decide(next, 3, alternate.value, rng.random()));
    try cluster.repairFrom(next);
    try cluster.powerCycle(returning);
    for (&cluster.logs) |*maybe| {
        const log = if (maybe.*) |*live| live else continue;
        try t.expectEqual(acknowledged, try log.prefixHash(3));
        try t.expectEqual(@as(?u64, 1), try log.receipt(first.request, first.value));
        try t.expectEqual(@as(u64, 2), (try log.proposeWindowedAfter(3, key, second.bytes)).committed);
        try t.expectEqual(@as(?u64, 3), try log.receipt(third.request, third.value));
        try t.expectEqual(null, try log.receipt(alternate.request, alternate.value));
        const entry = (try log.next(t.allocator, 2)).?;
        defer entry.content.deinit(t.allocator);
        try t.expectEqual(.execute, entry.disposition);
        try t.expectEqualStrings(third.bytes, entry.content.bytes());
    }
}

const AppendFailure = enum {
    disk_full,
    torn_record,
    complete_record,

    fn arm(failure: AppendFailure, device: *@import("wal").storage_sim.ModeledDevice) anyerror {
        if (failure == .disk_full) {
            device.setCapacityBytes(device.usedBytes());
            return error.InjectedDeviceFull;
        }
        // The physical WAL syncs the chosen number of bytes and simulates a
        // process crash before it can repair the tail or return success.
        @import("wal").physical_wal_test.test_append_fault = .{
            .bytes = if (failure == .torn_record) 7 else std.math.maxInt(usize),
            .crash = true,
        };
        return error.TestCrashAfterPartialAppend;
    }
};

test "QuePaxa recovers an exhausted proposer at payload vote and decision writes" {
    try checkAppendFailure(.disk_full);
}

test "QuePaxa recovers a torn physical WAL record at payload vote and decision writes" {
    try checkAppendFailure(.torn_record);
}

test "QuePaxa recovers a complete unacknowledged WAL record at payload vote and decision writes" {
    try checkAppendFailure(.complete_record);
}

fn checkAppendFailure(failure: AppendFailure) !void {
    defer @import("wal").physical_wal_test.test_append_fault = null;
    const Cluster = ReplicaFiles(3);
    const Log = Cluster.Log;
    const Stage = enum { payload, vote, decision };
    const a = std.testing.allocator;
    for ([_]Stage{ .payload, .vote, .decision }) |stage| {
        var device = @import("wal").storage_sim.ModeledDevice.init(a);
        defer device.deinit();
        var cluster = Cluster.init();
        defer cluster.deinit();
        cluster.devices[0] = &device;
        for (0..3) |i| try cluster.open(i, true);
        var rng = std.Random.DefaultPrng.init(57);
        const leader = &cluster.logs[0].?;
        const first = Log.digest(1, "acknowledged");
        try leader.retain(first, 1, "acknowledged");
        try std.testing.expectEqual(first, try cluster.decide(0, 1, first, rng.random()));
        for (1..3) |i| try cluster.logs[i].?.catchUp(cluster.members[0], try leader.slot(1), first, 1, "acknowledged");

        const command = "uncertain";
        const value = Log.digest(2, command);
        const second = try leader.slot(2);
        if (stage == .payload) {
            const expected = failure.arm(&device);
            try std.testing.expectError(expected, leader.retain(value, 2, command));
        } else {
            try leader.retain(value, 2, command);
            var p = try leader.propose(2, value);
            const vote = try p.request(0, rng.random());
            if (stage == .vote) {
                const expected = failure.arm(&device);
                try std.testing.expectError(expected, leader.record(vote));
            } else {
                const local = try leader.record(vote);
                try std.testing.expectEqual(.wait, try leader.receive(&p, cluster.members[0], local));
                const other = &cluster.logs[1].?;
                try other.retain(value, 2, command);
                const remote = try other.record(try p.request(1, rng.random()));
                const expected = failure.arm(&device);
                // A majority has recorded the value before the proposer can
                // acknowledge or announce its decision.
                try std.testing.expectError(expected, leader.receive(&p, cluster.members[1], remote));
            }
        }
        if (failure == .disk_full) try std.testing.expect(device.deviceFullFaultsConsumed() > 0);
        try std.testing.expectError(error.RecoveryRequired, leader.decision(second));
        try device.device().crash();
        for (0..3) |i| cluster.crash(i);
        for (1..3) |i| try cluster.open(i, false);
        const backup = &cluster.logs[1].?;
        try std.testing.expectEqual(@as(?u64, 1), try backup.receipt(1, first));
        const alternate = Log.digest(3, "competing");
        const candidate = if (stage == .decision) alternate else value;
        if (stage == .decision) try backup.retain(alternate, 3, "competing") else try backup.retain(value, 2, command);
        try std.testing.expectEqual(value, try cluster.decide(1, 2, candidate, rng.random()));
        try cluster.logs[2].?.catchUp(cluster.members[1], second, value, 2, command);

        device.setCapacityBytes(null);
        try cluster.open(0, false);
        const persisted_decision: ?u256 = if (stage == .decision and failure == .complete_record) value else null;
        try std.testing.expectEqual(persisted_decision, try leader.decision(second));
        const persisted_vote: ?u256 = if (stage == .decision or
            (stage == .vote and failure == .complete_record)) value else null;
        try std.testing.expectEqual(persisted_vote, try leader.recordedValue(second));
        if (stage != .payload or failure == .complete_record) {
            const recovered = try leader.fetch(a, value);
            defer recovered.deinit(a);
            try std.testing.expectEqual(@as(u128, 2), recovered.request);
            try std.testing.expectEqualStrings(command, recovered.bytes());
        } else try std.testing.expectError(error.MissingPayload, leader.fetch(a, value));
        try leader.catchUp(cluster.members[1], second, value, 2, command);
        cluster.crash(0);
        try cluster.open(0, false);
        for (&cluster.logs) |*replica| {
            try std.testing.expectEqual(@as(?u64, 1), try replica.*.?.receipt(1, first));
            try std.testing.expectEqual(@as(?u64, 2), try replica.*.?.receipt(2, value));
            try std.testing.expectEqual(null, try replica.*.?.receipt(3, alternate));
            try std.testing.expectEqual(try backup.prefixHash(2), try replica.*.?.prefixHash(2));
        }
    }
}
