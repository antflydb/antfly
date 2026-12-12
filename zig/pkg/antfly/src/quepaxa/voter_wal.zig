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

pub const selected_name = "quepaxa-voter-wal.v1";
pub const snapshot_name = "quepaxa-compaction-snapshot.v1";
pub const wal_name = "wal";
const shared_checkpoint_magic = "QWG1";
const local_checkpoint_magic = "QWG2";

pub const Generation = struct {
    id: [16]u8,
    cut: Anchor,
    snapshot: Anchor,
    installs_snapshot: bool = false,

    const prefix = "quepaxa-wal-";
    const Name = [prefix.len + 32]u8;
    const encoded_size = 132;

    pub fn name(self: Generation) Name {
        return prefix.* ++ std.fmt.bytesToHex(self.id, .lower);
    }

    pub fn read(io: std.Io, root: std.Io.Dir) !?Generation {
        const file = root.openFile(io, selected_name, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => {
                // A dangling symlink can also report FileNotFound. It must
                // never implicitly select a stale WAL.
                if (root.statFile(io, selected_name, .{ .follow_symlinks = false })) |_| {
                    return error.InvalidVoterWalGeneration;
                } else |link_err| switch (link_err) {
                    error.FileNotFound => return null,
                    else => return link_err,
                }
            },
            else => return err,
        };
        defer file.close(io);
        var bytes: [encoded_size]u8 = undefined;
        if (try file.length(io) != bytes.len or try file.readPositionalAll(io, &bytes, 0) != bytes.len)
            return error.InvalidVoterWalGeneration;
        const installs_snapshot = if (std.mem.eql(u8, bytes[0..4], local_checkpoint_magic))
            true
        else if (std.mem.eql(u8, bytes[0..4], shared_checkpoint_magic))
            false
        else
            return error.InvalidVoterWalGeneration;
        var checksum: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(bytes[0..100], &checksum, .{});
        if (!std.mem.eql(u8, &checksum, bytes[100..])) return error.InvalidVoterWalGeneration;
        const result: Generation = .{
            .id = bytes[4..20].*,
            .cut = .{ .index = std.mem.readInt(u64, bytes[20..28], .little), .hash = bytes[28..60].* },
            .snapshot = .{ .index = std.mem.readInt(u64, bytes[60..68], .little), .hash = bytes[68..100].* },
            .installs_snapshot = installs_snapshot,
        };
        try result.validate();
        return result;
    }

    fn validate(self: Generation) !void {
        if (self.snapshot.index == 0 or self.snapshot.index > self.cut.index)
            return error.InvalidVoterWalGeneration;
        if (self.installs_snapshot and self.snapshot.index != self.cut.index)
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
        return createStagingDirectory(io, root, .{ .id = undefined, .cut = snapshot, .snapshot = snapshot, .installs_snapshot = true });
    }

    fn createStagingDirectory(io: std.Io, root: std.Io.Dir, staged: Generation) !Generation {
        var generation = staged;
        try generation.validate();
        io.random(&generation.id);
        try root.createDir(io, &generation.name(), .default_dir);
        return generation;
    }

    pub fn openDir(self: Generation, io: std.Io, root: std.Io.Dir) !std.Io.Dir {
        return root.openDir(io, &self.name(), .{ .follow_symlinks = false });
    }

    pub fn walPath(self: Generation, a: std.mem.Allocator, root: []const u8) ![:0]u8 {
        return std.fmt.allocPrintSentinel(a, "{s}/{s}/" ++ wal_name, .{ root, &self.name() }, 0);
    }

    /// Publish after the caller syncs and verifies the candidate WAL and
    /// snapshot with voting stopped. The caller keeps the root locked and
    /// closes the source without any further consensus operations. An error
    /// after replacement can be ambiguous. Reopen via read before serving
    /// again and leave the candidate in place.
    pub fn publish(self: Generation, io: std.Io, root: std.Io.Dir) !void {
        try self.validate();
        const dir = try self.openDir(io, root);
        defer dir.close(io);
        const journal = try dir.openDir(io, wal_name, .{ .follow_symlinks = false });
        defer journal.close(io);
        const snapshot = try dir.openFile(io, snapshot_name, .{ .follow_symlinks = false });
        defer snapshot.close(io);
        try fs.syncDirectoryHandlePortable(io, journal);
        try fs.syncDirectoryHandlePortable(io, dir);
        try fs.syncDirectoryHandlePortable(io, root);

        var bytes: [encoded_size]u8 = undefined;
        bytes[0..4].* = if (self.installs_snapshot) local_checkpoint_magic.* else shared_checkpoint_magic.*;
        bytes[4..20].* = self.id;
        std.mem.writeInt(u64, bytes[20..28], self.cut.index, .little);
        bytes[28..60].* = self.cut.hash;
        std.mem.writeInt(u64, bytes[60..68], self.snapshot.index, .little);
        bytes[68..100].* = self.snapshot.hash;
        std.crypto.hash.Blake3.hash(bytes[0..100], bytes[100..132], .{});
        var atomic = try root.createFileAtomic(io, selected_name, .{ .replace = true });
        defer atomic.deinit(io);
        try atomic.file.writeStreamingAll(io, &bytes);
        try atomic.file.sync(io);
        try atomic.replace(io);
        try fs.syncDirectoryHandlePortable(io, root);
    }
};
