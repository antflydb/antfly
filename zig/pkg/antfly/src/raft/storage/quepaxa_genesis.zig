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

//! Startup for a QuePaxa voter in its own directory under a durable storage root.
//! Keep the claim locked until the listener, workers, application and WAL close.
const std = @import("std");
const fs = @import("antfly_runtime_fs").fs_paths;
const Checkpoint = @import("../state_machine/quepaxa_checkpoint.zig").CheckpointedApply;
const StateMachine = @import("raft_engine").runtime.storage_iface.StateMachine;
const claim_prefix = "quepaxa-genesis-v1-";
const ready_name = "quepaxa-serving.v1";
const lock_name = "quepaxa-replica.lock";

fn lockReplica(io: std.Io, dir: std.Io.Dir) !std.Io.File {
    return dir.createFile(io, lock_name, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
        error.WouldBlock => error.ReplicaAlreadyOpen,
        else => err,
    };
}

/// Raft shares the genesis lock so it cannot open a replica while QuePaxa
/// is enrolling it. Refuse an enrolled root before creating Raft files.
pub fn lockRaftRoot(io: std.Io, root: []const u8) !std.Io.File {
    try fs.createDirPathPortable(io, root);
    const dir = try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true });
    defer dir.close(io);
    const lock = try lockReplica(io, dir);
    errdefer lock.close(io);
    if (try hasEnrollment(io, dir)) return error.QuePaxaReplicaRoot;
    return lock;
}

/// Detect a claimed or serving QuePaxa directory without interpreting its WAL.
pub fn hasEnrollment(io: std.Io, dir: std.Io.Dir) !bool {
    var entries = dir.iterate();
    while (try entries.next(io)) |entry| {
        if (std.mem.startsWith(u8, entry.name, claim_prefix) or std.mem.eql(u8, entry.name, ready_name)) return true;
    }
    return false;
}

pub fn Genesis(comptime Log: type) type {
    return struct {
        const Self = @This();

        io: std.Io,
        dir: std.Io.Dir,
        lock: std.Io.File,
        config: Log.Config,
        pending: bool,

        pub const Mode = enum { provision, recover };

        /// Provision can claim an empty root. Either mode resumes a recorded
        /// installation. A pre-journal voter can only enter via strict recovery.
        pub fn open(io: std.Io, parent: std.Io.Dir, name: []const u8, config: Log.Config, mode: Mode) !Self {
            const claim = claim_prefix ++ std.fmt.bytesToHex(try config.genesisIdentity(), .lower);
            if (name.len == 0 or !std.mem.eql(u8, name, std.fs.path.basename(name)) or
                std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) return error.InvalidReplicaDirectory;
            if (mode == .provision) {
                parent.createDir(io, name, .default_dir) catch |err| switch (err) {
                    error.PathAlreadyExists => {},
                    else => return err,
                };
            }
            const dir = parent.openDir(io, name, .{ .iterate = true, .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => return error.MissingReplicaLog,
                else => return err,
            };
            errdefer dir.close(io);
            const lock = try lockReplica(io, dir);
            errdefer lock.close(io);
            var claimed = false;
            var ready = false;
            var occupied = false;
            var entries = dir.iterate();
            while (try entries.next(io)) |item| {
                if (std.mem.eql(u8, item.name, lock_name)) continue;
                occupied = true;
                if (std.mem.startsWith(u8, item.name, claim_prefix)) {
                    if (!std.mem.eql(u8, item.name, claim) or item.kind != .file) return error.ReplicaManifestMismatch;
                    claimed = true;
                } else if (std.mem.eql(u8, item.name, ready_name)) {
                    if (item.kind != .file) return error.InvalidReplicaEnrollment;
                    ready = true;
                }
            }
            if (!claimed) {
                if (ready) return error.InvalidReplicaEnrollment;
                if (mode == .provision) {
                    if (occupied) return error.ReplicaDirectoryOccupied;
                    try createMarker(io, dir, claim);
                    claimed = true;
                } else {
                    if (!occupied) return error.MissingReplicaLog;
                    if (config.incarnation != null) return error.MissingReplicaEnrollment;
                }
            }
            // Also settle a previous process's visible, unsynced directory entry.
            try fs.syncDirectoryHandlePortable(io, dir);
            try fs.syncDirectoryHandlePortable(io, parent);
            return .{ .io = io, .dir = dir, .lock = lock, .config = config, .pending = claimed and !ready };
        }

        fn createMarker(io: std.Io, dir: std.Io.Dir, name: []const u8) !void {
            const file = try dir.createFile(io, name, .{ .exclusive = true });
            defer file.close(io);
            try file.sync(io);
        }

        pub fn deinit(self: *Self) void {
            self.lock.close(self.io);
            self.dir.close(self.io);
            self.* = undefined;
        }

        pub fn openLog(self: *const Self, a: std.mem.Allocator, wal: anytype) !Log {
            if (self.pending) {
                if (wal.lastLsn() == 0) return Log.create(a, wal, self.config);
                // A vote or retained payload proves this replica already ran.
                if (wal.lastLsn() != 1) return error.ReplicaAlreadyParticipated;
            }
            return Log.recover(a, wal, self.config);
        }

        pub fn openApplication(self: *const Self, log: *Log, machine: StateMachine, observer: Checkpoint.Observer) !Checkpoint {
            if (self.pending) {
                if (Checkpoint.openWithResults(self.io, self.dir, log, machine, .create, observer)) |checkpoint| return checkpoint else |err| {
                    if (err != error.PathAlreadyExists) return err;
                }
            }
            return Checkpoint.openWithResults(self.io, self.dir, log, machine, .recover, observer);
        }

        /// Call before exposing a peer or starting any consensus worker.
        pub fn finish(self: *Self, log: *const Log, checkpoint: *const Checkpoint) !void {
            return self.finishAt(log, checkpoint.application, try checkpoint.appliedIndex(self.config.group));
        }

        /// The mounted application validates its durable checkpoint against
        /// this WAL before supplying its local cursor.
        pub fn finishAt(self: *Self, log: *const Log, application: u64, index: u64) !void {
            if (!std.meta.eql(log.config, self.config) or application != self.config.application) return error.InvalidReplicaEnrollment;
            if (!self.pending) return;
            if (log.store.last_lsn != 1 or index != 0) return error.InvalidReplicaEnrollment;
            try createMarker(self.io, self.dir, ready_name);
            try fs.syncDirectoryHandlePortable(self.io, self.dir);
            self.pending = false;
        }
    };
}
