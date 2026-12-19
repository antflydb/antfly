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
const fs = @import("antfly_runtime_fs").fs_paths;
const qp = @import("quepaxa");
const replicas = @import("quepaxa_replica.zig");
const replica_root = @import("../replication/replica_root.zig");
const WalOptions = @import("../storage/wal_runtime.zig").WalOptions;
const Checkpoint = @import("../quepaxa/checkpoint.zig").CheckpointedApply;
const Snapshot = @import("../quepaxa/application_snapshot.zig").Snapshot;
const Results = @import("../quepaxa/results.zig").Results;
const voter_wal = @import("../quepaxa/voter_wal.zig");
const rejection = @import("runtime.zig").RaftTableApplyStateMachine.QuePaxaResults.rejection;
const CatalogIdentity = @import("../metadata/api.zig").CatalogIdentity;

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
    };
    return struct {
        const Self = @This();
        dir: std.Io.Dir,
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
            Replica.reclaimLearnerSource(io, genesis.dir, config.group);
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
                const verified = try verifySnapshot(io, self.dir, &self.log, self.peer.config.key, cut);
                if (!std.meta.eql(snapshotAnchor(verified), snapshot)) return error.WrongApplicationHistory;
                break :verified verified;
            } else null;
            if (has_original) {
                if (has_retired) return error.ConflictingRetiredWal;
                const journal_path = try source.path(a, path);
                defer a.free(journal_path);
                {
                    var original = try Wal.open(journal_path.ptr, WalOptions{ .backend = .lsm, .read_only = true });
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
                const verified: ?Snapshot.NativeFile = if (image) |compacted| compacted else verifySnapshot(io, self.dir, &self.log, self.peer.config.key, cut) catch |err| switch (err) {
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

        pub fn open(a: std.mem.Allocator, io: std.Io, root: []const u8, name: []const u8, node: u64, catalog: CatalogIdentity, peer: Peer.Config, executor: @import("../raft/transport/mod.zig").RequestExecutor) !?*Self {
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
            archive.journal = try Wal.open(journal_path.ptr, WalOptions{ .backend = .lsm, .read_only = true });
            errdefer archive.journal.close();
            archive.log = if (manifest.snapshot) |snapshot|
                try Log.recoverCompactedArchive(a, &archive.journal, manifest.config, manifest.cut, Peer.archiveCompaction(snapshot, peer.key))
            else
                try Log.recoverSealedArchive(a, &archive.journal, manifest.config, manifest.cut);
            errdefer archive.log.deinit();
            if (manifest.snapshot) |snapshot| {
                const verified = try verifySnapshot(io, dir, &archive.log, peer.key, manifest.cut);
                if (!std.meta.eql(snapshotAnchor(verified), snapshot)) return error.WrongApplicationHistory;
            }
            if (try archive.log.successorPlanDigest(a) == null) return error.WrongSuccessor;
            archive.dir = dir;
            archive.peer = .{ .io = io, .alloc = a, .log = &archive.log, .config = peer, .transport = executor, .handoff_archive_dir = dir };
            archive.registration = null;
            return archive;
        }

        /// Recover a sealed predecessor whose server stopped before retiring its
        /// live mount. The active catalog supplies both the cut and the plan digest.
        pub fn publishRetired(a: std.mem.Allocator, io: std.Io, root: []const u8, source: []const u8, catalog: CatalogIdentity, config: Log.Config, cut: qp.membership.Anchor, plan_digest: [32]u8, peer_config: Peer.Config, transport: @import("../raft/transport/mod.zig").RequestExecutor, name_buf: []u8) !?[]const u8 {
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
            var journal = try Wal.open(path.ptr, WalOptions{ .backend = .lsm, .read_only = true });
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
            return publishWithSnapshotSource(a, io, root, &peer, catalog, name_buf, journal_source.dir, .{ .pinned = null });
        }

        fn recoverSource(a: std.mem.Allocator, journal: *Wal, config: Log.Config, cut: qp.membership.Anchor, key: [32]u8, generation: ?voter_wal.Generation) !Log {
            if (generation) |selected|
                return Log.recoverCompactedVoter(a, journal, config, selected.cut, Peer.archiveCompaction(selected.snapshot, key));
            const snapshot = (try Log.compactedSuccessorSnapshot(a, journal)) orelse return Log.recover(a, journal, config);
            return Log.recoverSealedCompactedSuccessor(a, journal, config, cut, Peer.archiveCompaction(snapshot, key));
        }

        fn verifySnapshot(io: std.Io, dir: std.Io.Dir, log: *const Log, key: [32]u8, seal: qp.membership.Anchor) !Snapshot.NativeFile {
            const limit = Log.PeerProtocol.max_handoff_snapshot_bytes;
            const file = try dir.openFile(io, Peer.archive_name, .{ .follow_symlinks = false });
            defer file.close(io);
            const image = try Snapshot.openNativeFile(io, file, key, log.config.incarnation, limit);
            try Checkpoint.verifySnapshotCut(log, image.cut, seal.index);
            try Results.verifySnapshotFile(log, image.cut.index, io, file, image.results_offset, image.results_len, image.results_encoding, rejection);
            return image;
        }

        fn snapshotAnchor(image: Snapshot.NativeFile) qp.membership.Anchor {
            return .{ .index = image.cut.index, .hash = image.cut.prefix };
        }

        pub fn publish(a: std.mem.Allocator, io: std.Io, root: []const u8, replica: *Replica, catalog: CatalogIdentity, name_buf: []u8, capture: SnapshotSource) !?[]const u8 {
            const source = try SourceWal.open(io, replica.genesis.dir);
            defer source.deinit(io);
            return publishWithSnapshotSource(a, io, root, &replica.peer, catalog, name_buf, source.dir, capture);
        }

        fn publishWithSnapshotSource(a: std.mem.Allocator, io: std.Io, root: []const u8, peer: *Peer, catalog: CatalogIdentity, name_buf: []u8, source: ?std.Io.Dir, capture: SnapshotSource) !?[]const u8 {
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
                    try linkSnapshot(io, original, Peer.compaction_snapshot_name, dir)
                else
                    false;
                if (!copied) try preserveSnapshot(a, io, peer, source, dir, capture);
                manifest.snapshot = snapshotAnchor(try verifySnapshot(io, dir, peer.log, peer.config.key, manifest.cut));
            }
            {
                const journal_path = try std.fmt.allocPrintSentinel(a, "{s}/{s}/{s}", .{ base, staging, wal_name }, 0);
                defer a.free(journal_path);
                var journal = try Wal.open(journal_path.ptr, WalOptions{ .backend = .lsm });
                defer journal.close();
                if (manifest.snapshot) |snapshot| {
                    try peer.log.writeCompactedArchive(a, &journal, Peer.archiveCompaction(snapshot, peer.config.key));
                } else {
                    try peer.log.writeSealedArchive(a, &journal);
                }
            }
            if (manifest.snapshot == null) preserveSnapshot(a, io, peer, source, dir, capture) catch |err| {
                std.log.warn("QuePaxa retired snapshot publication failed group_id={d} err={s}", .{ manifest.config.group, @errorName(err) });
            };
            const encoded = try std.json.Stringify.valueAlloc(a, manifest, .{ .emit_null_optional_fields = false });
            defer a.free(encoded);
            const file = try dir.createFile(io, manifest_name, .{ .exclusive = true });
            defer file.close(io);
            try file.writeStreamingAll(io, encoded);
            try file.sync(io);
            try fs.syncDirectoryHandlePortable(io, dir);
            try std.Io.Dir.renamePreserve(parent, staging, parent, name, io);
            try fs.syncDirectoryHandlePortable(io, parent);
            return name;
        }

        fn linkSnapshot(io: std.Io, source: std.Io.Dir, name: []const u8, destination: std.Io.Dir) !bool {
            std.Io.Dir.hardLink(source, name, destination, Peer.archive_name, io, .{}) catch |err| switch (err) {
                error.FileNotFound => return false,
                else => return err,
            };
            return true;
        }

        /// Hand off custody of the immutable package along with the consensus history.
        fn preserveSnapshot(a: std.mem.Allocator, io: std.Io, peer: *Peer, source: ?std.Io.Dir, destination: std.Io.Dir, capture: SnapshotSource) !void {
            if (source) |dir| if (try linkSnapshot(io, dir, Peer.archive_name, destination)) return;
            const limit = Log.PeerProtocol.max_handoff_snapshot_bytes;
            const owned = if (capture == .mounted) try peer.pinSealedApplication(a, limit) else null;
            defer if (owned) |pin| pin.deinit();
            const pin = switch (capture) {
                .mounted => if (owned) |*pin| pin else return,
                .pinned => |pin| pin orelse return,
            };
            const scratch_name = Peer.archive_name ++ ".partial";
            const file = try destination.createFile(io, scratch_name, .{ .read = true, .exclusive = true });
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
