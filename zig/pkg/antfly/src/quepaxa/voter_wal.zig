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

//! Selects the durable WAL of a QuePaxa voter under its replica root lock.
const std = @import("std");
const Anchor = @import("quepaxa").membership.Anchor;
const fs = @import("antfly_runtime_fs").fs_paths;
const snapshot_files = @import("../storage/snapshot_files.zig");
const Journal = @import("../storage/replica_protection.zig").Journal;

pub const selected_name = "quepaxa-voter-wal.v1";
pub const snapshot_name = "quepaxa-compaction-snapshot.v1";
pub const wal_name = "wal";
const shared_checkpoint_magic = "QWG1";
const install_snapshot_magic = "QWG2";
const copied_checkpoint_magic = "QWG3";

/// A positive result permits a replay attempt only. Never publish a probe
/// file into the WAL or use this observation as proof of a durable append.
pub fn canAttemptRecovery(io: std.Io, path: []const u8, available: u64, failure: @import("quepaxa").WalCapacityFailure) !bool {
    const usable = switch (failure.cause) {
        .filesystem => |before| available -| (before orelse 0),
        .quota => available,
    };
    if (usable < failure.bytes) return false;

    // Small metadata updates can free enough blocks for a logical
    // record while the filesystem still refuses allocation or sync.
    // Keep the mounted voter until this directory accepts a write.
    probeWritable(io, path, failure.bytes) catch |err| switch (err) {
        error.DiskQuota, error.NoSpaceLeft => return false,
        else => return err,
    };
    return true;
}

fn probeWritable(io: std.Io, path: []const u8, bytes: usize) !void {
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    var tmp = try dir.createFileAtomic(io, "quepaxa-capacity-probe", .{ .permissions = snapshot_files.permissions });
    defer tmp.deinit(io);
    // Bound work even for a very large failed snapshot or history page.
    // Force delayed allocation errors to surface before draining the voter.
    var remaining = std.math.clamp(bytes, 1, 64 * 1024);
    var buffer: [4096]u8 = undefined;
    while (remaining != 0) {
        const page = buffer[0..@min(remaining, buffer.len)];
        io.random(page);
        try tmp.file.writeStreamingAll(io, page);
        remaining -= page.len;
    }
    try tmp.file.sync(io);
}

// Distinguish a malformed replica layout from a missing file or an IO
// failure. Only the affected voter must stay offline during reconciliation.
fn openWalDirectory(io: std.Io, parent: std.Io.Dir, path: []const u8) !std.Io.Dir {
    return parent.openDir(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.NotDir, error.SymLinkLoop => error.InvalidVoterWalGeneration,
        else => err,
    };
}

/// Only an unfinished enrollment may create its initial journal. In
/// particular, losing the selector and the original WAL must not recreate
/// a directory that looks like the pre-compaction layout.
pub fn checkInitialWal(io: std.Io, root: std.Io.Dir, pending: bool) !void {
    const journal = openWalDirectory(io, root, wal_name) catch |err| switch (err) {
        error.FileNotFound => if (pending) return else return error.MissingReplicaLog,
        else => return err,
    };
    journal.close(io);
}

/// Captured on the private WAL directory held across the storage owner's
/// authenticated open. A rewrite can append a suffix and flush new runs.
/// Only the directory identity and enrollment files are immutable here.
pub const JournalPin = struct {
    inode: @FieldType(std.Io.File.Stat, "inode"),
    enrollment: ?Journal.Enrollment,

    pub fn capture(io: std.Io, journal: std.Io.Dir, protected: bool) !JournalPin {
        const enrollment = try Journal.enrollment(io, journal, .retained);
        if ((enrollment != null) != protected) return error.InvalidReplicaEnrollment;
        return .{ .inode = (try journal.stat(io)).inode, .enrollment = enrollment };
    }

    pub fn requireCurrent(self: *const JournalPin, io: std.Io, dir: std.Io.Dir) !void {
        const journal = try openWalDirectory(io, dir, wal_name);
        defer journal.close(io);
        if ((try journal.stat(io)).inode != self.inode) return error.SourceFileChanged;
        const current = try Journal.enrollment(io, journal, .retained);
        if (self.enrollment) |original| {
            const selected = current orelse return error.SourceFileChanged;
            if (!snapshot_files.sameVersion(original.key, selected.key) or
                !snapshot_files.sameVersion(original.marker, selected.marker)) return error.SourceFileChanged;
        } else if (current != null) return error.SourceFileChanged;
    }
};

/// Local evidence for one pending selector change. Keep it outside the
/// logical generation and never infer a fresh pin from a retry's pathname.
pub const StagedFiles = struct {
    journal: JournalPin,
    snapshot: std.Io.File.Stat,

    pub fn requireCurrent(self: *const StagedFiles, io: std.Io, dir: std.Io.Dir) !void {
        const current = dir.statFile(io, snapshot_name, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return error.InvalidApplicationSnapshot,
            else => return err,
        };
        if (current.kind != .file or !snapshot_files.sameVersion(self.snapshot, current))
            return error.InvalidApplicationSnapshot;
        try self.journal.requireCurrent(io, dir);
    }
};

pub const Generation = struct {
    id: [16]u8,
    cut: Anchor,
    snapshot: Anchor,
    checkpoint: enum { root, install_snapshot, copied } = .root,

    const prefix = "quepaxa-wal-";
    const Name = [prefix.len + 32]u8;
    const encoded_size = 132;

    pub fn name(self: Generation) Name {
        return prefix.* ++ std.fmt.bytesToHex(self.id, .lower);
    }

    pub fn read(io: std.Io, root: std.Io.Dir) !?Generation {
        // Under the root lock only an absent entry permits the initial
        // layout. Reject links, directories and special files before open.
        const stat = root.statFile(io, selected_name, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        if (stat.kind != .file) return error.InvalidVoterWalGeneration;
        const file = try root.openFile(io, selected_name, .{ .follow_symlinks = false });
        defer file.close(io);
        var bytes: [encoded_size]u8 = undefined;
        if (try file.length(io) != bytes.len or try file.readPositionalAll(io, &bytes, 0) != bytes.len)
            return error.InvalidVoterWalGeneration;
        const checkpoint: @FieldType(Generation, "checkpoint") = if (std.mem.eql(u8, bytes[0..4], shared_checkpoint_magic))
            .root
        else if (std.mem.eql(u8, bytes[0..4], install_snapshot_magic))
            .install_snapshot
        else if (std.mem.eql(u8, bytes[0..4], copied_checkpoint_magic))
            .copied
        else
            return error.InvalidVoterWalGeneration;
        var checksum: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(bytes[0..100], &checksum, .{});
        if (!std.mem.eql(u8, &checksum, bytes[100..])) return error.InvalidVoterWalGeneration;
        const result: Generation = .{
            .id = bytes[4..20].*,
            .cut = .{ .index = std.mem.readInt(u64, bytes[20..28], .little), .hash = bytes[28..60].* },
            .snapshot = .{ .index = std.mem.readInt(u64, bytes[60..68], .little), .hash = bytes[68..100].* },
            .checkpoint = checkpoint,
        };
        try result.validate();
        return result;
    }

    fn validate(self: Generation) !void {
        if (self.snapshot.index == 0 or self.snapshot.index > self.cut.index)
            return error.InvalidVoterWalGeneration;
        if (self.checkpoint == .install_snapshot and self.snapshot.index != self.cut.index)
            return error.InvalidVoterWalGeneration;
        if (self.snapshot.index == self.cut.index and !std.mem.eql(u8, &self.snapshot.hash, &self.cut.hash))
            return error.InvalidVoterWalGeneration;
    }

    /// Create a private directory while holding the root lock.
    pub fn stage(io: std.Io, root: std.Io.Dir, cut: Anchor, snapshot: Anchor) !Generation {
        return createStagingDirectory(io, root, .{ .id = undefined, .cut = cut, .snapshot = snapshot });
    }

    /// This generation owns the checkpoint and results for the restored image.
    pub fn stageSnapshotInstall(io: std.Io, root: std.Io.Dir, snapshot: Anchor) !Generation {
        return createStagingDirectory(io, root, .{ .id = undefined, .cut = snapshot, .snapshot = snapshot, .checkpoint = .install_snapshot });
    }

    pub fn stageCheckpointCopy(io: std.Io, root: std.Io.Dir, cut: Anchor, snapshot: Anchor) !Generation {
        return createStagingDirectory(io, root, .{ .id = undefined, .cut = cut, .snapshot = snapshot, .checkpoint = .copied });
    }

    fn createStagingDirectory(io: std.Io, root: std.Io.Dir, staged: Generation) !Generation {
        var generation = staged;
        try generation.validate();
        io.random(&generation.id);
        try root.createDir(io, &generation.name(), .default_dir);
        return generation;
    }

    pub fn openDir(self: Generation, io: std.Io, root: std.Io.Dir) !std.Io.Dir {
        return openWalDirectory(io, root, &self.name());
    }

    // WAL.open can create a new journal. A selected generation must already
    // exist in full before opening the backend. The host still authenticates
    // the snapshot and verifies the replayed prefix.
    pub fn openForReplay(self: Generation, io: std.Io, root: std.Io.Dir) !std.Io.Dir {
        const dir = try self.openDir(io, root);
        errdefer dir.close(io);
        const journal = try openWalDirectory(io, dir, wal_name);
        defer journal.close(io);
        try checkSnapshot(io, dir);
        return dir;
    }

    fn checkSnapshot(io: std.Io, dir: std.Io.Dir) !void {
        const stat = try dir.statFile(io, snapshot_name, .{ .follow_symlinks = false });
        if (stat.kind != .file or stat.size == 0) return error.InvalidVoterWalGeneration;
    }

    pub fn walPath(self: Generation, a: std.mem.Allocator, root: []const u8) ![:0]u8 {
        return std.fmt.allocPrintSentinel(a, "{s}/{s}/" ++ wal_name, .{ root, &self.name() }, 0);
    }

    /// Publish after the caller syncs and verifies the candidate WAL and
    /// snapshot with voting stopped. The caller keeps the root locked and
    /// closes the source without any further consensus operations. An error
    /// after replacement can be ambiguous. Reopen via read before serving
    /// again and leave the candidate in place.
    pub fn publish(self: Generation, io: std.Io, root: std.Io.Dir, files: *const StagedFiles) !void {
        var attempted = false;
        try self.publishTracked(io, root, files, &attempted);
    }

    /// The caller owns a fresh, unselected stage and an initially false latch.
    /// Before rename it can discard the stage and continue with the old WAL.
    /// Once rename starts, preserve both generations even on an error.
    pub fn publishTracked(self: Generation, io: std.Io, root: std.Io.Dir, files: *const StagedFiles, replacement_attempted: *bool) !void {
        std.debug.assert(!replacement_attempted.*);
        try self.validate();
        const dir = try self.openDir(io, root);
        defer dir.close(io);
        const journal = try openWalDirectory(io, dir, wal_name);
        defer journal.close(io);
        if ((try journal.stat(io)).inode != files.journal.inode) return error.SourceFileChanged;
        try checkSnapshot(io, dir);
        const snapshot = try dir.openFile(io, snapshot_name, .{ .follow_symlinks = false });
        defer snapshot.close(io);
        if (!snapshot_files.sameVersion(files.snapshot, try snapshot.stat(io))) return error.InvalidApplicationSnapshot;
        try fs.syncDirectoryHandlePortable(io, journal);
        try fs.syncDirectoryHandlePortable(io, dir);
        try fs.syncDirectoryHandlePortable(io, root);

        var bytes: [encoded_size]u8 = undefined;
        bytes[0..4].* = switch (self.checkpoint) {
            .root => shared_checkpoint_magic.*,
            .install_snapshot => install_snapshot_magic.*,
            .copied => copied_checkpoint_magic.*,
        };
        bytes[4..20].* = self.id;
        std.mem.writeInt(u64, bytes[20..28], self.cut.index, .little);
        bytes[28..60].* = self.cut.hash;
        std.mem.writeInt(u64, bytes[60..68], self.snapshot.index, .little);
        bytes[68..100].* = self.snapshot.hash;
        std.crypto.hash.Blake3.hash(bytes[0..100], bytes[100..132], .{});
        // Re-resolve from the selector's parent after all directory barriers.
        const selected = try self.openDir(io, root);
        defer selected.close(io);
        try files.requireCurrent(io, selected);
        try snapshot_files.replaceControl(io, root, selected_name, &bytes, replacement_attempted);
    }

    /// Called under the root lock after startup verifies the active WAL and
    /// application. An unselected stage can survive a crash even when the
    /// voter still uses its initial WAL.
    pub fn reclaimSuperseded(active: ?Generation, io: std.Io, root: std.Io.Dir) !void {
        if (!std.meta.eql(try read(io, root), active)) return error.InvalidVoterWalGeneration;
        if (active) |generation| {
            const dir = try generation.openForReplay(io, root);
            dir.close(io);
        }
        const scan = try root.openDir(io, ".", .{ .iterate = true });
        defer scan.close(io);
        const selected = if (active) |generation| generation.name() else null;
        var entries = scan.iterate();
        var settled = active != null;
        if (settled) try fs.syncDirectoryHandlePortable(io, root);
        while (try entries.next(io)) |entry| {
            if (entry.kind != .directory) continue;
            if (selected) |selected_name_bytes| if (std.mem.eql(u8, entry.name, &selected_name_bytes)) continue;
            const original_wal = std.mem.eql(u8, entry.name, wal_name);
            if (!(active != null and original_wal) and !isGenerationName(entry.name)) continue;
            // Settle the selection before deleting even an unpublished stage.
            if (!settled) {
                try checkInitialWal(io, root, false);
                try fs.syncDirectoryHandlePortable(io, root);
                settled = true;
            }
            try root.deleteTree(io, entry.name);
        }
        if (settled) try fs.syncDirectoryHandlePortable(io, root);
    }

    fn isGenerationName(candidate: []const u8) bool {
        if (candidate.len != @sizeOf(Name) or !std.mem.startsWith(u8, candidate, prefix)) return false;
        for (candidate[prefix.len..]) |digit| switch (digit) {
            '0'...'9', 'a'...'f' => {},
            else => return false,
        };
        return true;
    }
};
