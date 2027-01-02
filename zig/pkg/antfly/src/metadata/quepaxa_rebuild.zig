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

//! Offline three-voter catalog replacement. No peer listener or background
//! application runs here. The caller isolates the two enrolled disks, a
//! new empty disk and a fresh transport generation for the entire group.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const fs = @import("antfly_runtime_fs").fs_paths;
const wal = @import("../storage/wal_runtime.zig");
const qp = @import("quepaxa");
const runtime = @import("quepaxa_catalog_runtime.zig");
const catalog = @import("quepaxa_catalog.zig");
const Profile = @import("quepaxa_catalog_host.zig").Profile;
const replica = @import("quepaxa_replica_host.zig");
const storage = @import("storage/mod.zig");
const files = @import("../storage/snapshot_files.zig");
const snapshots = @import("quepaxa_snapshot.zig");
const voter_wal = @import("../quepaxa/voter_wal.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const Host = runtime.Server(3).Host;
const Log = qp.ReplicaLog(3, wal.WAL);
const Genesis = @import("../quepaxa/genesis.zig").Genesis(Log);
const Anchor = qp.membership.Anchor;
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;
const Generation = [32]u8;
const pending_name = "quepaxa-rebuild.pending";
const Plan = struct {
    prior: ?Generation = null,
    sources: [2]struct { node: u64, root: []const u8 },
};

fn generation(a: Allocator, io: std.Io, root: []const u8) !?Generation {
    const path = try std.fs.path.join(a, &.{ root, "quepaxa-generation.v1" });
    defer a.free(path);
    var buf: [33]u8 = undefined;
    const raw = Dir.cwd().readFile(io, path, &buf) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    if (raw.len != 32) return error.InvalidReplicaEnrollment;
    return raw[0..32].*;
}

fn publish(io: std.Io, dir: Dir, next: Generation) !void {
    try files.replaceControl(io, dir, "quepaxa-generation.v1", &next, null);
}

pub fn peerKey(a: Allocator, io: std.Io, root: []const u8, profile: Profile, key: [32]u8) ![32]u8 {
    if (!std.meta.eql(try generation(a, io, root), profile.voter_generation)) return error.WrongVoterGeneration;
    if (Dir.cwd().openDir(io, root, .{ .follow_symlinks = false })) |dir| {
        defer dir.close(io);
        if (try voter_wal.Generation.read(io, dir)) |selected| {
            const active = try selected.openDir(io, dir);
            defer active.close(io);
            if (active.statFile(io, pending_name, .{ .follow_symlinks = false })) |_| {
                return error.CatalogRebuildPending;
            } else |err| if (err != error.FileNotFound) return err;
        }
    } else |err| if (err != error.FileNotFound) return err;
    return scopedKey(profile, key);
}

fn scopedKey(profile: Profile, key: [32]u8) ![32]u8 {
    const next = profile.voter_generation orelse return key;
    if (profile.mode != .recover or !incarnation.isValid(next)) return error.InvalidReplicaEnrollment;
    var h = std.crypto.hash.Blake3.init(.{ .key = key });
    h.update("QuePaxa catalog voter replacement v1");
    h.update(&profile.incarnation);
    h.update(&next);
    var derived: [32]u8 = undefined;
    h.final(&derived);
    return derived;
}

/// The selector atomically publishes the WAL, snapshot and an intent naming
/// exactly one planned transport generation. A crash before selection leaves
/// an unselected stage. After selection the ordinary host refuses to serve
/// until this same rebuild authenticates the new WAL and image and syncs the
/// transport marker. Never retry authentication using a different secret.
const Rebuild = struct {
    profile: Profile,
    prior: ?Generation,
    replacement: u64,
    // Runtime owns the replacement lock for the full command. Keep both
    // source locks across every host close, reopen and selector change.
    destination: *const runtime.MetadataRootLock,
    sources: [2]runtime.MetadataRootLock,

    fn acquire(a: Allocator, io: std.Io, plan: Plan, profile: Profile, replacement: u64, destination: *const runtime.MetadataRootLock) !Rebuild {
        try destination.requireCurrent(io);
        const first = try runtime.lockMetadataRoot(a, io, plan.sources[0].root, .quepaxa);
        errdefer first.close(io);
        const second = try runtime.lockMetadataRoot(a, io, plan.sources[1].root, .quepaxa);
        return .{
            .profile = profile,
            .prior = plan.prior,
            .replacement = replacement,
            .destination = destination,
            .sources = .{ first, second },
        };
    }

    fn release(self: Rebuild, io: std.Io) void {
        for (self.sources) |lock| lock.close(io);
    }

    fn requireCurrent(self: Rebuild, io: std.Io) !void {
        try self.destination.requireCurrent(io);
        for (self.sources) |lock| try lock.requireCurrent(io);
    }

    fn intent(self: Rebuild, buf: *[288]u8, node: u64, selected: voter_wal.Generation) ![]const u8 {
        const prior = self.prior orelse incarnation.zero;
        if (!std.meta.eql(selected.cut, selected.snapshot)) return error.WrongApplicationHistory;
        return std.fmt.bufPrint(buf, "AFQRB1/{s}/{s}/{s}/{d}/{d}/{x}/{d}/{x}", .{
            &self.profile.incarnation, &prior,             &self.profile.voter_generation.?,
            self.replacement,          node,               &selected.id,
            selected.cut.index,        &selected.cut.hash,
        });
    }

    fn pending(self: Rebuild, io: std.Io, dir: Dir, node: u64, selected: voter_wal.Generation) !bool {
        const pin = files.Published.openFile(io, dir, pending_name, 288, error.WrongVoterGeneration) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        defer pin.file.close(io);
        var expected: [288]u8 = undefined;
        const required = try self.intent(&expected, node, selected);
        var actual: [288]u8 = undefined;
        if (pin.before.size != required.len or try pin.file.readPositionalAll(io, &actual, 0) != required.len or
            !std.mem.eql(u8, actual[0..required.len], required)) return error.WrongVoterGeneration;
        try pin.requireCurrent(io, dir);
        return true;
    }

    fn offline(self: Rebuild, current: ?Generation) Profile {
        var profile = self.profile;
        profile.voter_generation = current;
        // No donor RPCs or incidental compaction while a cold majority is
        // being settled. Re-sealing is an explicit offline transition below.
        profile.compact_after_entries = null;
        return profile;
    }

    fn recoverProfile(self: Rebuild, a: Allocator, io: std.Io, root: []const u8, node: u64) !Profile {
        const current = try generation(a, io, root);
        const fresh = node == self.replacement;
        const expected = if (fresh) null else self.prior;
        if (!std.meta.eql(current, expected) and !std.meta.eql(current, self.profile.voter_generation))
            return error.WrongVoterGeneration;
        const dir = try Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
        defer dir.close(io);
        if (try voter_wal.Generation.read(io, dir)) |selected| {
            if (selected.checkpoint == .copied) return error.InvalidVoterWalGeneration;
            const active = try selected.openForReplay(io, dir);
            defer active.close(io);
            if (try self.pending(io, active, node, selected)) return self.offline(self.profile.voter_generation);
            if (fresh and current == null) return error.WrongVoterGeneration;
        }
        return self.offline(current);
    }

    fn open(self: Rebuild, a: Allocator, io: std.Io, root: []const u8, node: u64, peers: anytype, key: [32]u8, context: ?*anyopaque) !*Host {
        try self.requireCurrent(io);
        const profile = try self.recoverProfile(a, io, root, node);
        var scoped = try scopedKey(profile, key);
        defer std.crypto.secureZero(u8, &scoped);
        const host = try Host.open(a, io, profile, node, peers, root, scoped, context);
        errdefer host.deinit();
        try self.requireCurrent(io);
        const locked = try self.recoverProfile(a, io, root, node);
        if (!std.meta.eql(locked.voter_generation, profile.voter_generation)) return error.WrongVoterGeneration;
        return host;
    }

    fn finish(self: Rebuild, io: std.Io, host: *Host, anchor: Anchor) !void {
        try self.requireCurrent(io);
        const root = host.genesis.dir;
        if (try voter_wal.Generation.read(io, root)) |selected| {
            if (!std.meta.eql(host.profile.voter_generation, self.profile.voter_generation) or
                !std.meta.eql(host.log.compacted_snapshot, @as(?Anchor, selected.snapshot)))
                return error.WrongVoterGeneration;
            const dir = try selected.openForReplay(io, root);
            defer dir.close(io);
            if (try self.pending(io, dir, host.log.config.node, selected)) {
                if (!std.meta.eql(selected.cut, anchor)) return error.WrongApplicationHistory;
                try publish(io, root, self.profile.voter_generation.?);
                try self.requireCurrent(io);
                try dir.deleteFile(io, pending_name);
                try fs.syncDirectoryHandlePortable(io, dir);
                return;
            }
        }
        try publish(io, root, self.profile.voter_generation.?);
    }
};

fn present(io: std.Io, path: []const u8) !bool {
    Dir.cwd().access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

fn applyThrough(host: *Host, anchor: Anchor) !void {
    const log = &host.log;
    if (anchor.index == 0 or log.committed != anchor.index or try log.readUpperBound() != anchor.index or
        !std.meta.eql(log.prefix_hash, anchor.hash)) return error.WrongApplicationHistory;
    while (try log.applyOne(host.a, &host.voter.catalog)) {}
    if (try host.voter.catalog.appliedIndex(log.config.group) != anchor.index) return error.IncompleteHandoff;
    try host.store.requireMetadataIncarnation(log.config.group, log.config.incarnation);
}

/// Read the published format through the same verifier used at cold startup.
/// A private replacement also needs a complete, confirmed log to finish its
/// genesis claim, even if it crashed immediately after writing its selector.
fn verifyCandidate(a: Allocator, io: std.Io, path: [:0]const u8, dir: Dir, cfg: Log.Config, cut: Anchor, signing: [32]u8, enrollment: ?*Genesis) !std.Io.File.Stat {
    var owner: [128]u8 = undefined;
    var image = try snapshots.Snapshot.openGeneration(a, io, dir, voter_wal.snapshot_name, cfg.group, cut.index, cfg.epoch, signing, Log.PeerProtocol.max_handoff_snapshot_bytes, try snapshots.protection(&owner, cfg));
    defer image.deinit();
    if (image.snapshot.index != cut.index or !std.meta.eql(image.snapshot.prefix, cut.hash))
        return error.WrongApplicationHistory;
    var journal = try replica_wal.readRetained(io, path.ptr, cfg, .wal);
    defer journal.close();
    var recovered = try Log.recoverCompactedVoter(a, &journal, cfg, cut, .{ .snapshot = cut, .key = signing });
    defer recovered.deinit();
    try recovered.confirmCompactedApplication(cut);
    if (recovered.committed != cut.index or try recovered.readUpperBound() != cut.index or
        !std.meta.eql(recovered.prefix_hash, cut.hash)) return error.WrongApplicationHistory;
    if (enrollment) |genesis| try genesis.finishReplacement(&recovered, cut);
    return image.verified_stat;
}

/// Catch-up is a repair at the current identity, before majority settlement.
/// Only the explicit successor transition changes the peer authentication
/// key, and it always leaves a pending intent with the selected generation.
const Stage = union(enum) { catch_up: *Host, successor: [32]u8 };

fn stageGeneration(a: Allocator, io: std.Io, plan: Rebuild, root: []const u8, genesis: *Genesis, source: *Log, donor: *Host, anchor: Anchor, phase: Stage) !void {
    const cfg = genesis.config;
    const transfer = cfg.node != donor.log.config.node;
    if (genesis.pending != (transfer and phase == .successor) or !std.meta.eql(source.config, cfg))
        return error.InvalidReplicaEnrollment;
    const key = switch (phase) {
        .successor => |next| next,
        .catch_up => |recipient| current: {
            if (!transfer or &recipient.genesis != genesis or &recipient.log != source)
                return error.InvalidReplicaEnrollment;
            if (!std.meta.eql(recipient.profile.voter_generation, plan.prior) or !std.meta.eql(donor.profile.voter_generation, plan.prior))
                return error.WrongVoterGeneration;
            break :current recipient.voter.peer.config.key;
        },
    };
    const root_dir = genesis.dir;
    const previous = try voter_wal.Generation.read(io, root_dir);
    const prior_snapshot: ?Anchor = if (previous) |selected| selected.snapshot else null;
    if ((genesis.pending and previous != null) or (!transfer and previous == null) or
        !std.meta.eql(source.compacted_snapshot, prior_snapshot))
        return error.InvalidVoterWalGeneration;
    const captured = try snapshots.pinSnapshot(&donor.voter.catalog);
    defer captured.deinit();
    if (captured.index != anchor.index or !std.meta.eql(captured.prefix, anchor.hash))
        return error.WrongApplicationHistory;
    const selected = if (transfer)
        try voter_wal.Generation.stageSnapshotInstall(io, root_dir, anchor)
    else
        try voter_wal.Generation.stage(io, root_dir, anchor, anchor);
    var publishing = false;
    errdefer if (!publishing) root_dir.deleteTree(io, &selected.name()) catch {};
    const dir = try selected.openDir(io, root_dir);
    defer dir.close(io);
    var signing = cfg.peerKey(key);
    defer std.crypto.secureZero(u8, &signing);
    {
        const file = try files.create(io, dir, voter_wal.snapshot_name, .exclusive);
        defer file.close(io);
        var owner: [128]u8 = undefined;
        const policy = try snapshots.protection(&owner, cfg);
        if (donor.voter.peer.catalog_snapshot) |retained| {
            if (retained.envelope != null and policy == null) return error.InvalidReplicaEnrollment;
        }
        try captured.writeGeneration(a, io, file, cfg.epoch, signing, Log.PeerProtocol.max_handoff_snapshot_bytes, policy);
        try file.sync(io);
    }
    const path = try selected.walPath(a, root);
    defer a.free(path);
    var staged: voter_wal.StagedFiles = undefined;
    {
        var writer = try replica_wal.openStaged(io, dir, path.ptr, cfg, &staged.journal);
        defer writer.close();
        const compaction: Log.Compaction = .{ .snapshot = anchor, .key = signing };
        if (transfer) {
            try source.writeCaughtUpVoter(a, &writer, &donor.log, compaction);
        } else if (!std.meta.eql(try source.writeCompactedVoter(a, &writer, compaction), anchor)) {
            return error.WrongApplicationHistory;
        }
        try writer.sync(true);
    }
    try staged.journal.requireCurrent(io, dir);
    staged.snapshot = try verifyCandidate(a, io, path, dir, cfg, anchor, signing, null);
    if (phase == .successor) {
        var intent: [288]u8 = undefined;
        try files.replaceControl(io, dir, pending_name, try plan.intent(&intent, cfg.node, selected), null);
        if (!try plan.pending(io, dir, cfg.node, selected)) return error.WrongVoterGeneration;
    }
    if (!std.meta.eql(previous, try voter_wal.Generation.read(io, root_dir))) return error.SourceFileChanged;
    try plan.requireCurrent(io);
    try io.checkCancel();
    try selected.publishTracked(io, root_dir, &staged, &publishing);
    try plan.requireCurrent(io);
}

fn seed(a: Allocator, io: std.Io, stage: []const u8, plan: Rebuild, donor: *Host, anchor: Anchor, successor: [32]u8, context: ?*anyopaque) !void {
    var config = donor.log.config;
    config.node = plan.replacement;
    const parent = try Dir.cwd().openDir(io, std.fs.path.dirname(stage) orelse ".", .{});
    defer parent.close(io);
    var genesis = try Genesis.open(io, parent, std.fs.path.basename(stage), config, .provision);
    defer genesis.deinit();
    if (!genesis.pending) return;
    const projection = try std.fs.path.join(a, &.{ stage, "metadata" });
    defer a.free(projection);
    if (!try present(io, projection)) {
        const scratch = try std.fs.path.join(a, &.{ stage, "projection.pending" });
        defer a.free(scratch);
        // Only discard an unpublished partial copy on this replacement disk.
        if (try present(io, scratch)) try Dir.cwd().deleteTree(io, scratch);
        {
            var fresh = try replica.openProjection(a, scratch, config, context, genesis.pending);
            defer fresh.deinit();
            try fresh.copyHotStandbyCheckpoint(io, &donor.store);
            if (try catalog.verifiedAppliedIndex(&donor.log, &fresh, config.group) != anchor.index)
                return error.WrongApplicationHistory;
        }
        try Dir.rename(Dir.cwd(), scratch, Dir.cwd(), projection, io);
        try fs.syncDirPortable(io, stage);
    }
    if (try voter_wal.Generation.read(io, genesis.dir) == null) {
        const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{stage}, 0);
        defer a.free(path);
        var journal = try replica_wal.open(io, path.ptr, config, genesis.pending);
        defer journal.close();
        var log = if (journal.lastLsn() == 0) try Log.create(a, &journal, config) else try Log.recover(a, &journal, config);
        defer log.deinit();
        if (donor.log.compacted_snapshot == null) {
            try log.copyDecisions(a, &donor.log, anchor.index);
            try journal.sync(true);
            return genesis.finishReplacement(&log, anchor);
        }
        try stageGeneration(a, io, plan, stage, &genesis, &log, donor, anchor, .{ .successor = successor });
    }
    const selected = try voter_wal.Generation.read(io, genesis.dir) orelse return error.InvalidVoterWalGeneration;
    if (selected.checkpoint != .install_snapshot or !std.meta.eql(selected.snapshot, anchor))
        return error.WrongApplicationHistory;
    const dir = try selected.openForReplay(io, genesis.dir);
    defer dir.close(io);
    if (!try plan.pending(io, dir, config.node, selected)) return error.WrongVoterGeneration;
    const path = try selected.walPath(a, stage);
    defer a.free(path);
    var signing = config.peerKey(successor);
    defer std.crypto.secureZero(u8, &signing);
    _ = try verifyCandidate(a, io, path, dir, config, anchor, signing, &genesis);
}

pub fn rebuild(a: Allocator, io: std.Io, file: []const u8, profile: Profile, node: u64, peers: anytype, root: []const u8, destination: *const runtime.MetadataRootLock, key: [32]u8, context: ?*anyopaque) !void {
    const bytes = try Dir.cwd().readFileAlloc(io, file, a, .limited(16384));
    defer a.free(bytes);
    const parsed = try record_reader.parseFromSlice(Plan, a, bytes, .{});
    defer parsed.deinit();
    const plan = parsed.value;
    return rebuildPlanned(a, io, plan, profile, node, peers, root, destination, key, context);
}

fn rebuildPlanned(a: Allocator, io: std.Io, plan: Plan, profile: Profile, node: u64, peers: anytype, root: []const u8, destination: *const runtime.MetadataRootLock, key: [32]u8, context: ?*anyopaque) !void {
    const next = profile.voter_generation orelse return error.InvalidArguments;
    if (profile.mode != .recover or !incarnation.isValid(next) or std.meta.eql(plan.prior, profile.voter_generation) or peers.len != 3) return error.InvalidArguments;
    if (plan.prior) |prior| if (!incarnation.isValid(prior)) return error.InvalidArguments;
    if (plan.sources[0].node >= plan.sources[1].node or node == plan.sources[0].node or node == plan.sources[1].node) return error.InvalidArguments;
    const operation = try Rebuild.acquire(a, io, plan, profile, node, destination);
    defer operation.release(io);
    const published = try present(io, root);
    if (published and !std.meta.eql(try generation(a, io, root), profile.voter_generation))
        return error.ExistingReplicaLog;
    var successor = try scopedKey(profile, key);
    defer std.crypto.secureZero(u8, &successor);
    var survivors: [2]?*Host = @splat(null);
    defer for (survivors) |host| if (host) |live| live.deinit();
    for (plan.sources, 0..) |source, i| {
        survivors[i] = try operation.open(a, io, source.root, source.node, peers, key, context);
    }
    try catchUpSurvivor(a, io, operation, plan, &survivors, peers, key, context);
    const entropy: std.Random.IoSource = .{ .io = io };
    const anchor = try survivors[0].?.log.settleOfflinePair(a, &survivors[1].?.log, entropy.interface());
    for (survivors) |host| try applyThrough(host.?, anchor);

    // A replacement must not fetch command bodies already pruned on the
    // majority. Transfer compacted identities and the exact applied image.
    const stage = try std.fmt.allocPrint(a, "{s}.staging-{s}", .{ root, next });
    defer a.free(stage);
    if (!published) {
        const donor = if (survivors[0].?.log.compacted_snapshot != null) survivors[0].? else survivors[1].?;
        try seed(a, io, stage, operation, donor, anchor, successor, context);
    }
    {
        const rebuilt = try operation.open(a, io, if (published) root else stage, node, peers, key, context);
        defer rebuilt.deinit();
        try applyThrough(rebuilt, anchor);
        try operation.finish(io, rebuilt, anchor);
    }
    try operation.requireCurrent(io);
    if (!published) try Dir.renamePreserve(Dir.cwd(), stage, Dir.cwd(), root, io);
    try fs.syncDirPortable(io, std.fs.path.dirname(root) orelse ".");

    // Publish a new selector only for voters whose durable prefix already
    // depends on the old peer generation. Keep both metadata locks while
    // reopening each changed survivor before clearing its recovery intent.
    for (plan.sources, &survivors) |source, *slot| {
        const host = slot.*.?;
        if (host.log.compacted_snapshot != null and !std.meta.eql(host.profile.voter_generation, profile.voter_generation)) {
            try stageGeneration(a, io, operation, source.root, &host.genesis, &host.log, host, anchor, .{ .successor = successor });
            slot.* = null;
            host.deinit();
            slot.* = try operation.open(a, io, source.root, source.node, peers, key, context);
        }
        try applyThrough(slot.*.?, anchor);
        try operation.finish(io, slot.*.?, anchor);
    }
    try operation.requireCurrent(io);
    std.log.info("rebuilt catalog voter {d} through verified slot {d}", .{ node, anchor.index });
}

/// Startup can prune commands while another voter is offline. Copying
/// decisions one by one would then stop before quorum settlement. Install
/// just the donor's applied prefix first. The usual pair protocol still
/// settles the unpruned suffix and any outstanding recorder choice.
fn catchUpSurvivor(a: Allocator, io: std.Io, operation: Rebuild, plan: Plan, survivors: *[2]?*Host, peers: anytype, key: [32]u8, context: ?*anyopaque) !void {
    const behind: usize = if (survivors[0].?.log.committed < survivors[1].?.log.committed) 0 else 1;
    const recipient = survivors[behind].?;
    const donor = survivors[1 - behind].?;
    const floor = donor.log.compacted_snapshot orelse return;
    if (floor.index <= recipient.log.committed) return;
    if (recipient.log.sealed != null or donor.log.sealed != null) return error.ConfigurationSealed;
    const applied = try donor.voter.catalog.appliedIndex(donor.log.config.group);
    if (applied < floor.index or applied < try recipient.log.readUpperBound()) return error.InvalidArchiveSnapshot;
    const anchor = Anchor{ .index = applied, .hash = try donor.log.prefixHash(applied) };
    const source = plan.sources[behind];
    try stageGeneration(a, io, operation, source.root, &recipient.genesis, &recipient.log, donor, anchor, .{ .catch_up = recipient });
    survivors[behind] = null;
    recipient.deinit();
    survivors[behind] = try operation.open(a, io, source.root, source.node, peers, key, context);
    try applyThrough(survivors[behind].?, anchor);
}

test "file checkpoint preserves metadata snapshot through interrupted compacted catalog voter rebuild" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    const Endpoint = struct { node_id: u64, raft_url: []const u8 };
    const peers = [_]Endpoint{
        .{ .node_id = 1, .raft_url = "http://127.0.0.1:31301" },
        .{ .node_id = 2, .raft_url = "http://127.0.0.1:31302" },
        .{ .node_id = 3, .raft_url = "http://127.0.0.1:31303" },
    };
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const identity = "abcdef0123456789abcdef0123456789".*;
    const requested: Profile = .{
        .group = group,
        .incarnation = identity,
        .compact_after_entries = 1,
        .voter_generation = "1234567890abcdef1234567890abcdef".*,
    };
    const key: [32]u8 = @splat(77);
    const activation = try storage.encodeTransitionCommand(a, .{ .initialize_metadata_incarnation = identity });
    defer a.free(activation);
    const job = try storage.encodeTransitionCommand(a, .{ .compare_and_set_job_state = .{
        .key = "rebuild-job",
        .value = "survived",
        .expected_hash = "",
    } });
    defer a.free(job);
    const boundary = try storage.encodeTransitionCommand(a, .{ .compare_and_set_job_state = .{
        .key = "boundary",
        .value = "third",
        .expected_hash = "",
    } });
    defer a.free(boundary);
    const losing = try storage.encodeTransitionCommand(a, .{ .compare_and_set_job_state = .{
        .key = "uncommitted-job",
        .value = "losing",
        .expected_hash = "",
    } });
    defer a.free(losing);
    const losing_value = Log.digest(42, losing);

    for ([_]bool{ false, true }) |lagging| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const parent = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(parent);
        const first = try std.fs.path.join(a, &.{ parent, "voter-1" });
        defer a.free(first);
        const second = try std.fs.path.join(a, &.{ parent, "voter-2" });
        defer a.free(second);
        const third = try std.fs.path.join(a, &.{ parent, "voter-3" });
        defer a.free(third);
        const prior: ?Generation = if (lagging) null else "9876543210abcdef9876543210abcdef".*;
        const old: Profile = .{ .group = group, .incarnation = identity, .voter_generation = prior };
        const previous = try scopedKey(old, key);
        const successor = try scopedKey(requested, key);
        try std.testing.expect(!std.meta.eql(previous, successor));
        const plan: Plan = .{ .prior = prior, .sources = .{
            .{ .node = 1, .root = first },
            .{ .node = 2, .root = second },
        } };
        const destination = try runtime.lockMetadataRoot(a, io, third, .quepaxa);
        defer destination.close(io);
        var cut: Anchor = undefined;
        for (plan.sources) |source| {
            // No listeners run. A startup checkpoint can cover slots a stopped
            // peer has never learned, including its competing vote for slot two.
            const host = try Host.open(a, io, .{ .group = group, .incarnation = identity, .mode = .provision }, source.node, &peers, source.root, previous, null);
            defer host.deinit();
            const commands = [_][]const u8{ activation, job, boundary };
            const through: usize = if (!lagging) 2 else if (source.node == 1) 3 else 1;
            for (commands[0..through], 0..) |bytes, request| {
                try host.log.catchUp(3, try host.log.slot(request + 1), Log.digest(request, bytes), request, bytes);
                try std.testing.expect(try host.log.applyOne(a, &host.voter.catalog));
            }
            if (through == 1) {
                const entropy: std.Random.IoSource = .{ .io = io };
                var proposal = try host.log.proposeWithPayload(2, losing_value, 42, losing);
                _ = try host.log.record(try proposal.request(host.log.local, entropy.interface()));
                try std.testing.expectEqual(2, try host.log.readUpperBound());
                continue;
            }
            const captured = try snapshots.pinSnapshot(&host.voter.catalog);
            defer captured.deinit();
            cut = .{ .index = captured.index, .hash = captured.prefix };
            const selected = try voter_wal.Generation.stage(io, host.genesis.dir, cut, cut);
            const dir = try selected.openDir(io, host.genesis.dir);
            defer dir.close(io);
            const cfg = host.log.config;
            const signing = cfg.peerKey(previous);
            const path = try selected.walPath(a, source.root);
            defer a.free(path);
            var staged: voter_wal.StagedFiles = undefined;
            {
                const file = try files.create(io, dir, voter_wal.snapshot_name, .exclusive);
                defer file.close(io);
                var owner: [128]u8 = undefined;
                try captured.writeGeneration(a, io, file, cfg.epoch, signing, Log.PeerProtocol.max_handoff_snapshot_bytes, try snapshots.protection(&owner, cfg));
                try file.sync(io);
            }
            {
                var writer = try replica_wal.openStaged(io, dir, path.ptr, cfg, &staged.journal);
                defer writer.close();
                try std.testing.expectEqualDeep(cut, try host.log.writeCompactedVoter(a, &writer, .{ .snapshot = cut, .key = signing }));
                try writer.sync(true);
            }
            staged.snapshot = try verifyCandidate(a, io, path, dir, cfg, cut, signing, null);
            try selected.publish(io, host.genesis.dir, &staged);
            if (prior) |installed| try publish(io, host.genesis.dir, installed);
        }
        {
            const operation = try Rebuild.acquire(a, io, plan, requested, 3, &destination);
            defer operation.release(io);
            if (lagging) {
                const donor = try operation.open(a, io, first, 1, &peers, key, null);
                defer donor.deinit();
                try std.testing.expectError(error.SnapshotRequired, donor.log.next(a, 1));
            } else {
                {
                    const host = try operation.open(a, io, first, 1, &peers, key, null);
                    defer host.deinit();
                    try std.testing.expect(host.profile.compact_after_entries == null);
                    try std.testing.expectError(error.SnapshotRequired, host.log.next(a, 0));
                    try applyThrough(host, cut);
                    try stageGeneration(a, io, operation, first, &host.genesis, &host.log, host, cut, .{ .successor = successor });
                    // Lose the process here, before the separate transport marker.
                }
                try std.testing.expectError(error.CatalogRebuildPending, peerKey(a, io, first, old, key));
                try std.testing.expectError(error.WrongVoterGeneration, peerKey(a, io, first, requested, key));
                var unrelated = operation;
                unrelated.profile.voter_generation = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".*;
                try std.testing.expectError(error.WrongVoterGeneration, unrelated.recoverProfile(a, io, first, 1));
            }
            // Losing either survivor's sibling lock invalidates admission
            // even if the other survivor still has an intact enrollment.
            try Dir.renamePreserve(tmp.dir, "voter-2.metadata-runtime.lock", tmp.dir, "prior.lock", io);
            const other_lock = try runtime.lockMetadataRoot(a, io, second, .quepaxa);
            defer other_lock.close(io);
            try std.testing.expectError(error.SourceFileChanged, operation.open(a, io, first, 1, &peers, key, null));
        }
        var offline = requested;
        offline.compact_after_entries = null;
        var selected_ids: [3][16]u8 = undefined;
        for (0..2) |attempt| {
            try rebuildPlanned(a, io, plan, requested, 3, &peers, third, &destination, key, null);
            for ([_][]const u8{ first, second, third }, 0..) |root, i| {
                try std.testing.expectError(error.WrongVoterGeneration, peerKey(a, io, root, old, key));
                const active = try peerKey(a, io, root, requested, key);
                try std.testing.expectEqual(successor, active);
                const host = try Host.open(a, io, offline, i + 1, &peers, root, active, null);
                defer host.deinit();
                try applyThrough(host, cut);
                const selected = (try voter_wal.Generation.read(io, host.genesis.dir)).?;
                try std.testing.expectEqualDeep(cut, selected.cut);
                try std.testing.expectEqualDeep(cut, selected.snapshot);
                try std.testing.expect((selected.checkpoint == .install_snapshot) == (i == 2));
                if (attempt == 0) selected_ids[i] = selected.id else try std.testing.expectEqual(selected_ids[i], selected.id);
                const value = (try host.store.getJobState(a, group, "rebuild-job")).?;
                defer a.free(value);
                try std.testing.expectEqualStrings("survived", value);
                if (lagging and i == 1) {
                    const retained = try host.log.fetch(a, losing_value);
                    defer retained.deinit(a);
                    try std.testing.expectEqualStrings(losing, retained.bytes());
                    try std.testing.expect(try host.store.getJobState(a, group, "uncommitted-job") == null);
                }
            }
        }
    }
}
