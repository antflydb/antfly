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

//! Durable read-only donors retained when a sealed table voter retires.
const std = @import("std");
const snapshot_files = @import("../storage/snapshot_files.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const qp = @import("quepaxa");
const replicas = @import("quepaxa_replica.zig");
const replica_root = @import("../replication/replica_root.zig");
const protection = @import("../storage/replica_protection.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const Checkpoint = @import("../quepaxa/checkpoint.zig").CheckpointedApply;
const Snapshot = @import("../quepaxa/application_snapshot.zig").Snapshot;
const Results = @import("../quepaxa/results.zig").Results;
const voter_wal = @import("../quepaxa/voter_wal.zig");
const rejection = @import("runtime.zig").RaftTableApplyStateMachine.QuePaxaResults.rejection;
const CatalogIdentity = @import("../metadata/api.zig").CatalogIdentity;

const managed = @import("storage/managed_apply_snapshot.zig");

// Cold donors have no application projection. Resolve the same transfer
// policy as a live projection before accepting or publishing a package.
fn retainedPolicy() !Snapshot.NativePolicy {
    const transfer = try protection.Backend.quepaxa.transfer(@import("../storage/wal_runtime.zig").keyringPath);
    return Snapshot.NativePolicy.forTransfer(transfer != null);
}

/// A peer-authenticated checkpoint can still require historical transfer keys.
/// Only the offline audit opens the nested payload, witness and native stores.
const TransferAudit = struct {
    checkpoint: *managed.RetainedCheckpoint,
    index: u64 = 0,

    fn begin(a: std.mem.Allocator, io: std.Io, journal: ?[]const u8, has_package: bool) !managed.RetainedCheckpoint {
        var options: managed.RetainedCheckpoint.Options = .{ .journal = journal };
        if (has_package) {
            const transfer = try protection.Backend.quepaxa.transfer(@import("../storage/wal_runtime.zig").keyringPath) orelse return error.InvalidConfiguration;
            options.transfer = .{ .keyring = transfer.keyring_path, .scope = transfer.scope };
        }
        return managed.RetainedCheckpoint.begin(a, io, .quepaxa, options);
    }

    pub fn jsonStringify(self: TransferAudit, stream: anytype) @TypeOf(stream.*).Error!void {
        const keys = self.checkpoint.keys.?;
        try stream.write(.{
            .index = self.index,
            .transfer_scope = std.fmt.bytesToHex(self.checkpoint.transfer.?.scope, .lower),
            .transfer_ciphers = keys.ciphers,
            .transfer_dependencies = keys.descriptors(),
            .transfer_materialization = std.fmt.bytesToHex(keys.materialization, .lower),
            .payload_key_id = keys.payload.key_id,
            .primary_key_id = keys.primary.?.key_id,
            .witness_key_id = keys.witness.?.key_id,
            .frozen_key_id = if (keys.frozen) |dep| dep.key_id else null,
        });
    }

    fn verify(self: *TransferAudit, io: std.Io, file: std.Io.File, image: Snapshot.NativeFile, epoch: u64) !void {
        if (!image.protected_native) return error.InvalidApplicationSnapshot;
        const witness = try self.checkpoint.alloc.alloc(u8, image.native_offset - Snapshot.header_len);
        defer self.checkpoint.alloc.free(witness);
        if (try file.readPositionalAll(io, witness, Snapshot.header_len) != witness.len) return error.InvalidApplicationSnapshot;
        var buffer: [32 * 1024]u8 = undefined;
        var input = file.reader(io, &buffer);
        try input.seekTo(image.native_offset);
        var frame_buffer: [8192]u8 = undefined;
        var native = input.interface.limited(.limited(image.results_offset - image.native_offset), &frame_buffer);
        try self.checkpoint.verifyTransfer(image.cut.group, image.cut.index, epoch, &native.interface, witness, std.math.maxInt(u64));
        const keys = self.checkpoint.keys.?;
        if (keys.witness == null or keys.primary == null or native.remaining != .nothing or native.interface.bufferedLen() != 0) return error.InvalidApplicationSnapshot;
        self.index = image.cut.index;
    }
};

const directory = "quepaxa-history-archives";
const manifest_name = "archive.v1.json";
const staging_prefix = ".pending-";
pub const reclaimed_prefix = ".reclaimed-";
const wal_name = voter_wal.wal_name;

pub const SnapshotSource = union(enum) {
    mounted,
    pinned: ?*const Checkpoint.NativeSnapshotPin,
};

pub fn retiredWalName(buf: []u8, cut: qp.membership.Anchor) ![]const u8 {
    const digest = std.fmt.bytesToHex(cut.hash, .lower);
    return std.fmt.bufPrint(buf, "quepaxa-retired-wal-{s}", .{&digest});
}

fn directoryExists(io: std.Io, parent: std.Io.Dir, name: []const u8) !bool {
    const dir = parent.openDir(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    dir.close(io);
    return true;
}

/// The caller owns the source replica root lock. A selected generation
/// supersedes the original journal even after its own WAL has been retired.
const SourceWal = struct {
    generation: ?voter_wal.Generation,
    dir: std.Io.Dir,

    fn open(io: std.Io, root: std.Io.Dir) !SourceWal {
        const generation = try voter_wal.Generation.read(io, root);
        return .{
            .generation = generation,
            .dir = if (generation) |selected| try selected.openDir(io, root) else root,
        };
    }

    fn deinit(self: SourceWal, io: std.Io) void {
        if (self.generation != null) self.dir.close(io);
    }

    fn path(self: SourceWal, a: std.mem.Allocator, root: []const u8) ![:0]u8 {
        if (self.generation) |selected| return selected.walPath(a, root);
        return std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ root, wal_name }, 0);
    }
};

pub fn catalogPath(a: std.mem.Allocator, root: []const u8, catalog: CatalogIdentity) ![]u8 {
    const incarnation = std.fmt.bytesToHex(catalog.metadata_incarnation, .lower);
    return std.fs.path.join(a, &.{ root, directory, &incarnation });
}

pub fn nameFor(buf: []u8, group: u64, epoch: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{d}-{d}", .{ group, epoch });
}

fn isPrivateArchiveName(name: []const u8) bool {
    const suffix = if (std.mem.startsWith(u8, name, staging_prefix))
        name[staging_prefix.len..]
    else if (std.mem.startsWith(u8, name, reclaimed_prefix))
        name[reclaimed_prefix.len..]
    else
        return false;
    const separator = std.mem.indexOfScalar(u8, suffix, '-') orelse return false;
    const group = std.fmt.parseInt(u64, suffix[0..separator], 10) catch return false;
    const epoch = std.fmt.parseInt(u64, suffix[separator + 1 ..], 10) catch return false;
    var canonical: [48]u8 = undefined;
    return std.mem.eql(u8, suffix, nameFor(&canonical, group, epoch) catch unreachable);
}

/// Settle published renames and reclaim interrupted publications and removals.
/// Staging directories never own the only copy. Reclaimed directories were
/// renamed only after a later catalog activation displaced their successor.
pub fn settlePublications(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir) !void {
    const lock = try replica_root.lockReplica(io, dir);
    defer lock.close(io);
    try fs.syncDirectoryHandlePortable(io, dir);

    var pending: std.ArrayList([]u8) = .empty;
    defer {
        for (pending.items) |name| a.free(name);
        pending.deinit(a);
    }
    var entries = dir.iterate();
    while (try entries.next(io)) |entry| {
        if (entry.kind != .directory or !isPrivateArchiveName(entry.name)) continue;
        try pending.ensureUnusedCapacity(a, 1);
        pending.appendAssumeCapacity(try a.dupe(u8, entry.name));
    }
    for (pending.items) |name| {
        dir.deleteTree(io, name) catch |err| {
            std.log.warn("QuePaxa abandoned history archive reclamation failed name={s} err={s}", .{ name, @errorName(err) });
        };
    }
    if (pending.items.len != 0) try fs.syncDirectoryHandlePortable(io, dir);
}

/// The archive manifest retains the original roster as an ordered JSON array.
/// Inspect its length before opening the typed WAL and peer.
pub fn voterCount(a: std.mem.Allocator, io: std.Io, root: []const u8, name: []const u8, catalog: CatalogIdentity) !usize {
    const base = try catalogPath(a, root, catalog);
    defer a.free(base);
    const path = try std.fs.path.join(a, &.{ base, name });
    defer a.free(path);
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const file = try dir.openFile(io, manifest_name, .{ .follow_symlinks = false });
    defer file.close(io);
    var buffer: [4096]u8 = undefined;
    const len = try file.readPositionalAll(io, &buffer, 0);
    if (len == buffer.len) return error.InvalidHistoryArchiveManifest;
    const shape = try std.json.parseFromSlice(struct { config: struct { members: []const u64 } }, a, buffer[0..len], .{ .ignore_unknown_fields = true });
    defer shape.deinit();
    return shape.value.config.members.len;
}

const sameFile = @import("antfly_local_sources").api_local_backups.localArtifactStatsEqual;
const ReadyCut = @import("../metadata/quepaxa_successor_plan.zig").ReadyCut;

/// Audit the selected data voter's encrypted transfer. This verifies the
/// package and its key dependencies. Voter recovery separately replays the
/// WAL and checks the selected prefix against consensus history.
pub fn verifyCompaction(a: std.mem.Allocator, io: std.Io, path: []const u8, incarnation: [32]u8, application: u64, group: u64, epoch: u64, limit: u64) ![]u8 {
    const root = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer root.close(io);
    // A successor can retain its predecessor's verified base beside its
    // initial WAL. Only later local compactions publish a selector.
    const generation = try voter_wal.Generation.read(io, root);
    if (generation == null and epoch == 1) return error.InvalidVoterWalGeneration;
    const dir = if (generation) |g| try g.openDir(io, root) else root;
    defer if (generation != null) dir.close(io);
    const file = try dir.openFile(io, voter_wal.snapshot_name, .{ .follow_symlinks = false });
    defer file.close(io);
    const initial = try file.stat(io);
    if (initial.kind != .file) return error.InvalidApplicationSnapshot;
    var key: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &key);
    try loadPeerKey(&key);
    var checkpoint = try TransferAudit.begin(a, io, null, true);
    defer checkpoint.deinit();
    const Log = @FieldType(replicas.Replica(3), "log");
    const image = try Snapshot.NativePolicy.require_protected.openFile(io, file, key, incarnation, @intCast(@min(limit, Log.PeerProtocol.max_handoff_snapshot_bytes)));
    if (image.cut.group != group or image.cut.application != application) return error.WrongApplicationHistory;
    if (generation) |g| {
        if (image.cut.index != g.snapshot.index or !std.meta.eql(image.cut.prefix, g.snapshot.hash)) return error.WrongApplicationHistory;
    }
    var transfer = TransferAudit{ .checkpoint = &checkpoint };
    try transfer.verify(io, file, image, epoch);
    const current = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer current.close(io);
    if (!std.meta.eql(try voter_wal.Generation.read(io, current), generation)) return error.SourceFileChanged;
    const selected = if (generation) |g| try g.openDir(io, current) else current;
    defer if (generation != null) selected.close(io);
    if (!sameFile(initial, try selected.statFile(io, voter_wal.snapshot_name, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
    try checkpoint.requireStable(false);
    return std.json.Stringify.valueAlloc(a, .{
        .version = 1,
        .incarnation = std.fmt.bytesToHex(incarnation, .lower),
        .application = application,
        .group = group,
        .epoch = epoch,
        .id = if (generation) |g| std.fmt.bytesToHex(g.id, .lower) else null,
        .cut_index = if (generation) |g| g.cut.index else null,
        .cut_hash = if (generation) |g| std.fmt.bytesToHex(g.cut.hash, .lower) else null,
        .snapshot_index = image.cut.index,
        .snapshot_hash = std.fmt.bytesToHex(image.cut.prefix, .lower),
        .transfer = transfer,
    }, .{});
}

fn loadPeerKey(key: *[32]u8) !void {
    const encoded = @import("antfly_platform").env.getenvSlice("ANTFLY_QUEPAXA_PEER_KEY") orelse return error.MissingQuePaxaPeerKey;
    if (encoded.len != 64) return error.InvalidQuePaxaPeerKey;
    _ = std.fmt.hexToBytes(key, encoded) catch return error.InvalidQuePaxaPeerKey;
}

/// Inspect a closed, immutable copy. The operator supplies both a trusted
/// manifest hash (physical origin and roster) and the catalog's ready cut
/// (approved successor and sealed history). No live voter is mounted.
pub fn verifyRetained(a: std.mem.Allocator, io: std.Io, path: []const u8, ring: []const u8, manifest_hash: [32]u8, ready_json: []const u8) ![]u8 {
    const ready = try ReadyCut.decode(a, ready_json);
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const file = try dir.openFile(io, manifest_name, .{ .follow_symlinks = false });
    defer file.close(io);
    const initial = try file.stat(io);
    if (initial.kind != .file) return error.InvalidHistoryArchiveManifest;
    var buffer: [4096]u8 = undefined;
    const len = try file.readPositionalAll(io, &buffer, 0);
    if (len == buffer.len) return error.InvalidHistoryArchiveManifest;
    const bytes = buffer[0..len];
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    if (!std.mem.eql(u8, &hash, &manifest_hash)) return error.InvalidHistoryArchiveManifest;
    const shape = try std.json.parseFromSlice(struct { config: struct { members: []const u64 } }, a, bytes, .{ .ignore_unknown_fields = true });
    defer shape.deinit();
    const report = try switch (shape.value.config.members.len) {
        inline 3, 5 => |n| Archive(replicas.Replica(n)).audit(a, io, dir, path, ring, bytes, hash, ready),
        else => return error.InvalidHistoryArchiveManifest,
    };
    errdefer a.free(report);
    const selected = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer selected.close(io);
    if (!sameFile(initial, try selected.statFile(io, manifest_name, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
    return report;
}

pub fn Archive(comptime Replica: type) type {
    const Log = @FieldType(Replica, "log");
    const Wal = @FieldType(Replica, "journal");
    const Genesis = @import("../quepaxa/mod.zig").Genesis(Log);
    const Peer = @FieldType(Replica, "peer");
    const Manifest = struct {
        catalog: CatalogIdentity,
        config: Log.Config,
        cut: qp.membership.Anchor,
        snapshot: ?qp.membership.Anchor = null,
        // A full journal may also retain a transfer for future handoffs.
        // It does not change the base used to replay the journal.
        handoff: ?qp.membership.Anchor = null,

        fn package(self: @This(), io: std.Io, dir: std.Io.Dir) !?qp.membership.Anchor {
            if (self.snapshot != null and self.handoff != null) return error.InvalidHistoryArchiveManifest;
            const anchor = self.snapshot orelse self.handoff;
            if ((anchor != null) != try hasPackage(io, dir)) return error.InvalidHistoryArchiveManifest;
            return anchor;
        }

        fn hasPackage(io: std.Io, dir: std.Io.Dir) !bool {
            const stat = dir.statFile(io, Peer.archive_name, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            if (stat.kind != .file) return error.InvalidHistoryArchiveManifest;
            return true;
        }
    };
    return struct {
        const Self = @This();
        dir: std.Io.Dir,
        native_policy: Snapshot.NativePolicy,
        journal: Wal,
        log: Log,
        peer: Peer,
        registration: ?replicas.Router.Registration = null,

        /// Drop the retired consensus journal and redundant transfer images.
        /// The source enrollment, application checkpoint and result journal
        /// still belong to this root.
        pub fn reclaimOriginalRecoveryFiles(self: *Self, a: std.mem.Allocator, path: []const u8) !void {
            const io = self.peer.io;
            try self.peer.mutex.lock(io);
            defer self.peer.mutex.unlock(io);
            const cut = (try self.log.handoffInfo(a)).anchor;
            const config = self.log.config;
            const parent = std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(path) orelse ".", .{}) catch |err| switch (err) {
                error.FileNotFound => return,
                else => return err,
            };
            defer parent.close(io);
            const name = std.fs.path.basename(path);
            var genesis = (if (config.parent == null)
                Genesis.open(io, parent, name, config, .recover)
            else
                Genesis.openSuccessor(io, parent, name, config, .recover)) catch |err| switch (err) {
                error.MissingReplicaLog => return,
                else => return err,
            };
            defer genesis.deinit();
            if (genesis.pending) return error.InvalidReplicaEnrollment;
            const source = try SourceWal.open(io, genesis.dir);
            defer source.deinit(io);
            const dir = source.dir;

            var retired_buf: [96]u8 = undefined;
            const retired = try retiredWalName(&retired_buf, cut);
            const has_original = try directoryExists(io, dir, wal_name);
            const has_retired = try directoryExists(io, dir, retired);
            const has_compaction_image = try isRegularFile(io, dir, Peer.compaction_snapshot_name);
            const has_handoff_image = try isRegularFile(io, dir, Peer.archive_name);
            if (!has_original and !has_retired and !has_compaction_image and !has_handoff_image) return;
            const image = if (self.log.compacted_snapshot) |snapshot| verified: {
                const verified = try verifySnapshot(self.native_policy, io, self.dir, &self.log, self.peer.config.key, cut, null);
                if (!std.meta.eql(snapshotAnchor(verified), snapshot)) return error.WrongApplicationHistory;
                break :verified verified;
            } else null;
            Replica.reclaimLearnerSource(io, genesis.dir, config.group);
            if (has_original) {
                if (has_retired) return error.ConflictingRetiredWal;
                const journal_path = try source.path(a, path);
                defer a.free(journal_path);
                {
                    var original = try replica_wal.readRetained(io, journal_path.ptr, config, .wal);
                    defer original.close();
                    var log = try recoverSource(a, &original, config, cut, self.peer.config.key, source.generation);
                    defer log.deinit();
                    if (!std.meta.eql(cut, (try log.handoffInfo(a)).anchor)) return error.WrongPredecessorHistory;
                }
                try std.Io.Dir.renamePreserve(dir, wal_name, dir, retired, io);
            }
            // Settle the move before unlinking any segment. A restart can finish
            // deleting a partially reclaimed directory without reopening its WAL.
            try fs.syncDirectoryHandlePortable(io, dir);
            if (has_compaction_image or has_handoff_image) {
                // A full-history archive may omit its optional image. Keep the
                // source package if we cannot verify custody of that image.
                const verified: ?Snapshot.NativeFile = if (image) |compacted| compacted else verifySnapshot(self.native_policy, io, self.dir, &self.log, self.peer.config.key, cut, null) catch |err| switch (err) {
                    error.FileNotFound => null,
                    error.Canceled => return err,
                    else => failed: {
                        std.log.warn("QuePaxa optional retired snapshot verification failed group_id={d} err={s}", .{ config.group, @errorName(err) });
                        break :failed null;
                    },
                };
                if (verified) |snapshot| {
                    if (has_compaction_image) try removeSnapshotCopy(io, dir, Peer.compaction_snapshot_name, snapshot);
                    if (has_handoff_image) try removeSnapshotCopy(io, dir, Peer.archive_name, snapshot);
                }
            }
            if (has_original or has_retired) try dir.deleteTree(io, retired);
            try fs.syncDirectoryHandlePortable(io, dir);
        }

        fn isRegularFile(io: std.Io, dir: std.Io.Dir, name: []const u8) !bool {
            const stat = dir.statFile(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            return stat.kind == .file;
        }

        fn removeSnapshotCopy(io: std.Io, dir: std.Io.Dir, name: []const u8, image: Snapshot.NativeFile) !void {
            const matches = matches: {
                const candidate = try dir.openFile(io, name, .{ .follow_symlinks = false });
                defer candidate.close(io);
                break :matches try image.matchesTrailer(io, candidate);
            };
            if (matches) try dir.deleteFile(io, name);
        }

        pub fn deinit(self: *Self, a: std.mem.Allocator) void {
            if (self.registration) |registration| registration.unmount() catch unreachable;
            self.log.deinit();
            self.journal.close();
            self.dir.close(self.peer.io);
            a.destroy(self);
        }

        pub fn open(a: std.mem.Allocator, io: std.Io, root: []const u8, name: []const u8, node: u64, catalog: CatalogIdentity, peer: Peer.Config, executor: @import("../common/http/mod.zig").RequestExecutor) !?*Self {
            const base = try catalogPath(a, root, catalog);
            defer a.free(base);
            const path = try std.fs.path.join(a, &.{ base, name });
            defer a.free(path);
            const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
            errdefer dir.close(io);
            const manifest_file = try dir.openFile(io, manifest_name, .{ .follow_symlinks = false });
            defer manifest_file.close(io);
            var buffer: [4096]u8 = undefined;
            const len = try manifest_file.readPositionalAll(io, &buffer, 0);
            if (len == buffer.len) return error.InvalidHistoryArchiveManifest;
            const parsed = try std.json.parseFromSlice(Manifest, a, buffer[0..len], .{});
            defer parsed.deinit();
            const manifest = parsed.value;
            if (manifest.config.node != node or !std.meta.eql(manifest.catalog, catalog)) {
                dir.close(io);
                return null;
            }
            if (!std.meta.eql(manifest.config.incarnation, @as(?[32]u8, catalog.metadata_incarnation)))
                return error.InvalidHistoryArchiveManifest;
            var expected_name: [48]u8 = undefined;
            if (!std.mem.eql(u8, name, try nameFor(&expected_name, manifest.config.group, manifest.config.epoch)))
                return error.InvalidHistoryArchiveManifest;
            const journal_path = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ path, wal_name }, 0);
            defer a.free(journal_path);
            const archive = try a.create(Self);
            errdefer a.destroy(archive);
            archive.journal = try replica_wal.readRetained(io, journal_path.ptr, manifest.config, .history);
            errdefer archive.journal.close();
            archive.native_policy = try retainedPolicy();
            archive.log = try recoverHistory(a, io, dir, &archive.journal, manifest, peer.key, null, archive.native_policy, null);
            errdefer archive.log.deinit();
            archive.dir = dir;
            archive.peer = .{ .io = io, .alloc = a, .log = &archive.log, .config = peer, .transport = executor, .handoff_archive_dir = dir };
            archive.registration = null;
            return archive;
        }

        fn recoverHistory(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, journal: *Wal, manifest: Manifest, key: [32]u8, expected_plan: ?[32]u8, policy: Snapshot.NativePolicy, transfer: ?*TransferAudit) !Log {
            var log = if (manifest.snapshot) |snapshot|
                try Log.recoverCompactedArchive(a, journal, manifest.config, manifest.cut, Peer.archiveCompaction(snapshot, key))
            else
                try Log.recoverSealedArchive(a, journal, manifest.config, manifest.cut);
            errdefer log.deinit();
            // Even a full journal can serve an optional handoff image.
            // Protected mounts must verify that package before serving it.
            const package = if (policy == .require_protected) try manifest.package(io, dir) else manifest.snapshot;
            if (package) |snapshot| {
                const verified = try verifySnapshot(policy, io, dir, &log, key, manifest.cut, transfer);
                if (!std.meta.eql(snapshotAnchor(verified), snapshot)) return error.WrongApplicationHistory;
            }
            const plan = try log.successorPlanDigest(a) orelse return error.WrongSuccessor;
            if (expected_plan) |expected| if (!std.mem.eql(u8, &expected, &plan)) return error.WrongSuccessor;
            return log;
        }

        fn audit(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, path: []const u8, ring: []const u8, bytes: []const u8, hash: [32]u8, ready: ReadyCut) ![]u8 {
            const parsed = try std.json.parseFromSlice(Manifest, a, bytes, .{});
            defer parsed.deinit();
            const manifest = parsed.value;
            const config = manifest.config;
            if (config.group != ready.group or config.epoch != ready.predecessor_epoch or
                !std.meta.eql(config.incarnation, @as(?[32]u8, manifest.catalog.metadata_incarnation)) or
                manifest.cut.index != ready.cut.index or !std.mem.eql(u8, &manifest.cut.hash, &ready.cut.hash))
                return error.WrongPredecessorHistory;
            var key: [32]u8 = @splat(0);
            defer std.crypto.secureZero(u8, &key);
            const has_package = try manifest.package(io, dir) != null;
            if (has_package) try loadPeerKey(&key);
            const wal_dir = try dir.openDir(io, wal_name, .{ .follow_symlinks = false });
            defer wal_dir.close(io);
            const enrolled = try protection.Journal.enrollment(io, wal_dir, .retained) orelse return error.InvalidHistoryArchiveManifest;
            var checkpoint = try TransferAudit.begin(a, io, ring, has_package);
            defer checkpoint.deinit();
            var owner_buf: protection.OwnerBuffer = undefined;
            var options: @import("../storage/wal_runtime.zig").WalOptions = .{ .backend = .lsm };
            try replica_wal.bindJournal(&options, &owner_buf, config, .history, ring, .retained);
            const owner = options.directory_keyring.?.owner;
            const journal_path = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ path, wal_name }, 0);
            defer a.free(journal_path);
            var journal = try Wal.open(journal_path.ptr, options);
            defer journal.close();
            var transfer = TransferAudit{ .checkpoint = &checkpoint };
            var log = try recoverHistory(a, io, dir, &journal, manifest, key, ready.plan_digest, .require_protected, &transfer);
            defer log.deinit();
            const envelope_path = try std.fs.path.join(a, &.{ journal_path, "directory.key" });
            defer a.free(envelope_path);
            const envelope = try @import("antfly_local_sources").common_backup_files.verifyDirectoryKey(a, io, envelope_path, owner, ring);
            defer a.free(envelope);
            if (!sameFile(enrolled.key, try std.Io.Dir.cwd().statFile(io, envelope_path, .{ .follow_symlinks = false })) or
                !sameFile(enrolled.marker, try wal_dir.statFile(io, "wal.protection", .{ .follow_symlinks = false }))) return error.SourceFileChanged;
            const verified = try std.json.parseFromSlice(std.json.Value, a, envelope, .{});
            defer verified.deinit();
            try checkpoint.requireStable(false);
            return std.json.Stringify.valueAlloc(a, .{
                .version = 1,
                .node = config.node,
                .voters = config.members.len,
                .manifest_sha256 = std.fmt.bytesToHex(hash, .lower)[0..],
                .ready = ready,
                .compacted = manifest.snapshot != null,
                .transfer = if (checkpoint.keys != null) transfer else null,
                .envelope = verified.value,
            }, .{});
        }

        /// Recover a sealed predecessor whose server stopped before retiring its
        /// live mount. The active catalog supplies both the cut and the plan digest.
        pub fn publishRetired(a: std.mem.Allocator, io: std.Io, root: []const u8, source: []const u8, catalog: CatalogIdentity, config: Log.Config, cut: qp.membership.Anchor, plan_digest: [32]u8, peer_config: Peer.Config, transport: @import("../common/http/mod.zig").RequestExecutor, name_buf: []u8) !?[]const u8 {
            const parent = std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(source) orelse ".", .{}) catch |err| switch (err) {
                error.FileNotFound => return null,
                else => return err,
            };
            defer parent.close(io);
            const name = std.fs.path.basename(source);
            var genesis = (if (config.parent == null)
                Genesis.open(io, parent, name, config, .recover)
            else
                Genesis.openSuccessor(io, parent, name, config, .recover)) catch |err| switch (err) {
                error.MissingReplicaLog => return null,
                else => return err,
            };
            defer genesis.deinit();
            if (genesis.pending) return null;
            const journal_source = try SourceWal.open(io, genesis.dir);
            defer journal_source.deinit(io);
            if (!try directoryExists(io, journal_source.dir, wal_name)) return null;
            const path = try journal_source.path(a, source);
            defer a.free(path);
            var journal = try replica_wal.readRetained(io, path.ptr, config, .wal);
            defer journal.close();
            var original = recoverSource(a, &journal, config, cut, peer_config.key, journal_source.generation) catch |err| switch (err) {
                error.ParentNotSealed => return null,
                else => return err,
            };
            defer original.deinit();
            if (original.sealed == null) return null;
            if (!std.meta.eql(cut, (try original.handoffInfo(a)).anchor) or
                !std.meta.eql(@as(?[32]u8, plan_digest), try original.successorPlanDigest(a))) return error.WrongPredecessorHistory;
            var peer: Peer = .{ .alloc = a, .io = io, .log = &original, .config = peer_config, .transport = transport };
            return publishWithSnapshotSource(a, io, root, try retainedPolicy(), &peer, catalog, name_buf, journal_source.dir, .{ .pinned = null });
        }

        fn recoverSource(a: std.mem.Allocator, journal: *Wal, config: Log.Config, cut: qp.membership.Anchor, key: [32]u8, generation: ?voter_wal.Generation) !Log {
            if (generation) |selected|
                return Log.recoverCompactedVoter(a, journal, config, selected.cut, Peer.archiveCompaction(selected.snapshot, key));
            const snapshot = (try Log.compactedSuccessorSnapshot(a, journal)) orelse return Log.recover(a, journal, config);
            return Log.recoverSealedCompactedSuccessor(a, journal, config, cut, Peer.archiveCompaction(snapshot, key));
        }

        fn verifySnapshot(policy: Snapshot.NativePolicy, io: std.Io, dir: std.Io.Dir, log: *const Log, key: [32]u8, seal: qp.membership.Anchor, transfer: ?*TransferAudit) !Snapshot.NativeFile {
            const limit = Log.PeerProtocol.max_handoff_snapshot_bytes;
            const file = try dir.openFile(io, Peer.archive_name, .{ .follow_symlinks = false });
            defer file.close(io);
            const initial = if (transfer != null) try file.stat(io) else undefined;
            const image = try policy.openFile(io, file, key, log.config.incarnation, limit);
            try Checkpoint.verifySnapshotCut(log, image.cut, seal.index);
            try Results.verifySnapshotFile(log, image.cut.index, io, file, image.results_offset, image.results_len, image.results_encoding, rejection);
            if (transfer) |audit_context| {
                try audit_context.verify(io, file, image, log.config.epoch);
                if (!sameFile(initial, try dir.statFile(io, Peer.archive_name, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
            }
            return image;
        }

        fn snapshotAnchor(image: Snapshot.NativeFile) qp.membership.Anchor {
            return .{ .index = image.cut.index, .hash = image.cut.prefix };
        }

        pub fn publish(a: std.mem.Allocator, io: std.Io, root: []const u8, replica: *Replica, catalog: CatalogIdentity, name_buf: []u8, capture: SnapshotSource) !?[]const u8 {
            const source = try SourceWal.open(io, replica.genesis.dir);
            defer source.deinit(io);
            return publishWithSnapshotSource(a, io, root, replica.native_policy, &replica.peer, catalog, name_buf, source.dir, capture);
        }

        fn publishWithSnapshotSource(a: std.mem.Allocator, io: std.Io, root: []const u8, policy: Snapshot.NativePolicy, peer: *Peer, catalog: CatalogIdentity, name_buf: []u8, source: ?std.Io.Dir, capture: SnapshotSource) !?[]const u8 {
            try peer.mutex.lock(io);
            defer peer.mutex.unlock(io);
            if (peer.log.sealed == null or try peer.log.successorPlanDigest(a) == null) return null;
            if (!std.meta.eql(peer.log.config.incarnation, @as(?[32]u8, catalog.metadata_incarnation))) return error.WrongPredecessorIncarnation;
            const history = try peer.log.handoffInfo(a);
            var manifest: Manifest = .{
                .catalog = catalog,
                .config = peer.log.config,
                .cut = history.anchor,
            };
            const name = try nameFor(name_buf, manifest.config.group, manifest.config.epoch);
            const base = try catalogPath(a, root, manifest.catalog);
            defer a.free(base);
            try fs.createDirPathPortable(io, base);
            const parent = try std.Io.Dir.cwd().openDir(io, base, .{ .follow_symlinks = false });
            defer parent.close(io);
            const lock = try replica_root.lockReplica(io, parent);
            defer lock.close(io);
            if (parent.access(io, name, .{})) |_| {
                try fs.syncDirectoryHandlePortable(io, parent);
                return name;
            } else |err| if (err != error.FileNotFound) return err;

            const staging = try std.fmt.allocPrint(a, staging_prefix ++ "{s}", .{name});
            defer a.free(staging);
            // This name is reserved for this publisher while it holds the lock.
            // A crash can leave an unpublished archive under it.
            try parent.deleteTree(io, staging);
            try parent.createDir(io, staging, .default_dir);
            defer parent.deleteTree(io, staging) catch {};
            const dir = try parent.openDir(io, staging, .{ .follow_symlinks = false });
            defer dir.close(io);
            if (peer.log.compacted_snapshot != null) {
                // The compacted WAL can only be published with a complete recovery
                // package. The resident package survives a cold retirement.
                const copied = if (source) |original|
                    try linkSnapshot(policy, io, original, Peer.compaction_snapshot_name, dir)
                else
                    false;
                if (!copied) try preserveSnapshot(a, io, policy, peer, source, dir, capture);
                manifest.snapshot = snapshotAnchor(try verifySnapshot(policy, io, dir, peer.log, peer.config.key, manifest.cut, null));
            }
            {
                const journal_path = try std.fmt.allocPrintSentinel(a, "{s}/{s}/{s}", .{ base, staging, wal_name }, 0);
                defer a.free(journal_path);
                var journal = try replica_wal.createArchive(io, journal_path.ptr, manifest.config);
                defer journal.close();
                if (manifest.snapshot) |snapshot| {
                    try peer.log.writeCompactedArchive(a, &journal, Peer.archiveCompaction(snapshot, peer.config.key));
                } else {
                    try peer.log.writeSealedArchive(a, &journal);
                }
            }
            if (manifest.snapshot == null) preserveSnapshot(a, io, policy, peer, source, dir, capture) catch |err| {
                std.log.warn("QuePaxa retired snapshot publication failed group_id={d} err={s}", .{ manifest.config.group, @errorName(err) });
            };
            if (manifest.snapshot == null and try Manifest.hasPackage(io, dir)) {
                manifest.handoff = snapshotAnchor(try verifySnapshot(policy, io, dir, peer.log, peer.config.key, manifest.cut, null));
            }
            const encoded = try std.json.Stringify.valueAlloc(a, manifest, .{ .emit_null_optional_fields = false });
            defer a.free(encoded);
            const file = try snapshot_files.create(io, dir, manifest_name, .exclusive);
            defer file.close(io);
            try file.writeStreamingAll(io, encoded);
            try file.sync(io);
            try fs.syncDirectoryHandlePortable(io, dir);
            try std.Io.Dir.renamePreserve(parent, staging, parent, name, io);
            try fs.syncDirectoryHandlePortable(io, parent);
            return name;
        }

        fn linkSnapshot(policy: Snapshot.NativePolicy, io: std.Io, source: std.Io.Dir, name: []const u8, destination: std.Io.Dir) !bool {
            policy.requireSource(io, source, name) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            snapshot_files.retain(io, source, name, destination, Peer.archive_name) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            return true;
        }

        /// Hand off custody of the immutable package along with the consensus history.
        fn preserveSnapshot(a: std.mem.Allocator, io: std.Io, policy: Snapshot.NativePolicy, peer: *Peer, source: ?std.Io.Dir, destination: std.Io.Dir, capture: SnapshotSource) !void {
            if (source) |dir| if (try linkSnapshot(policy, io, dir, Peer.archive_name, destination)) return;
            const limit = Log.PeerProtocol.max_handoff_snapshot_bytes;
            const owned = if (capture == .mounted) try peer.pinSealedApplication(a, limit) else null;
            defer if (owned) |pin| pin.deinit();
            const pin = switch (capture) {
                .mounted => if (owned) |*pin| pin else return,
                .pinned => |pin| pin orelse return,
            };
            const scratch_name = Peer.archive_name ++ ".partial";
            const file = try snapshot_files.create(io, destination, scratch_name, .exclusive);
            defer file.close(io);
            defer destination.deleteFile(io, scratch_name) catch {};
            pin.writeFile(io, file, peer.config.key, limit) catch |err| switch (err) {
                error.SnapshotTooLarge, error.ApplicationSnapshotUnavailable => return,
                else => return err,
            };
            try file.sync(io);
            try std.Io.Dir.renamePreserve(destination, scratch_name, destination, Peer.archive_name, io);
        }
    };
}
