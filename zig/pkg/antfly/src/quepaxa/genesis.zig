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
const Checkpoint = @import("checkpoint.zig").CheckpointedApply;
const StateMachine = @import("raft_engine").runtime.storage_iface.StateMachine;
const replica_root = @import("../replication/replica_root.zig");
const claim_prefix = replica_root.claim_prefix;
const ready_name = replica_root.ready_name;
const lock_name = replica_root.lock_name;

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
            return openClaim(io, parent, name, config, mode, try config.genesisIdentity());
        }

        /// The host authorizes the successor configuration before claiming its
        /// private directory. Its claim includes the sealed predecessor cut.
        pub fn openSuccessor(io: std.Io, parent: std.Io.Dir, name: []const u8, config: Log.Config, mode: Mode) !Self {
            if (config.parent == null) return error.ParentHistoryRequired;
            return openClaim(io, parent, name, config, mode, try config.enrollmentIdentity());
        }

        fn openClaim(io: std.Io, parent: std.Io.Dir, name: []const u8, config: Log.Config, mode: Mode, identity: [32]u8) !Self {
            const claim = claim_prefix ++ std.fmt.bytesToHex(identity, .lower);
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
                error.NotDir, error.SymLinkLoop => return error.InvalidReplicaEnrollment,
                else => return err,
            };
            errdefer dir.close(io);
            const lock = try replica_root.lockReplica(io, dir);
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
                    if (config.incarnation != null or config.parent != null) return error.MissingReplicaEnrollment;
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
            if (self.pending and self.config.parent == null) {
                if (wal.lastLsn() == 0) return Log.create(a, wal, self.config);
                // A vote or retained payload proves this replica already ran.
                if (wal.lastLsn() != 1) return error.ReplicaAlreadyParticipated;
            }
            return Log.recover(a, wal, self.config);
        }

        /// Resume installing authenticated predecessor history in the claimed
        /// root. An installed WAL can be opened without a donor via openLog.
        pub fn installSuccessorLog(self: *const Self, a: std.mem.Allocator, wal: anytype, predecessor: anytype) !Log {
            if (!self.pending) return error.ExistingReplicaLog;
            return Log.installAuthorizedSuccessor(a, wal, predecessor, self.config);
        }

        pub fn installPlannedSuccessorLog(self: *const Self, a: std.mem.Allocator, wal: anytype, predecessor: anytype, plan: [32]u8) !Log {
            if (!self.pending) return error.ExistingReplicaLog;
            return Log.installPlannedSuccessor(a, wal, predecessor, self.config, plan);
        }

        pub fn openApplication(self: *const Self, log: *Log, machine: StateMachine, observer: Checkpoint.Observer) !Checkpoint {
            if (self.pending) {
                if (self.config.snapshot_base != null) return error.ApplicationSnapshotRecoveryRequired;
                if (Checkpoint.openWithResults(self.io, self.dir, log, machine, .create, observer)) |checkpoint| return checkpoint else |err| {
                    if (err != error.PathAlreadyExists) return err;
                }
            }
            return Checkpoint.openWithResults(self.io, self.dir, log, machine, .recover, observer);
        }

        /// Resume an offline, independently authenticated migration. An
        /// ordinary open cannot finish a pending imported application.
        pub fn openRaftImport(self: *const Self, log: *Log, machine: StateMachine, observer: Checkpoint.Observer, input: Checkpoint.RaftImport) !Checkpoint {
            if (!std.meta.eql(log.config, self.config) or self.config.snapshot_base == null)
                return error.InvalidReplicaEnrollment;
            if (self.pending) {
                if (Checkpoint.openRaftImport(self.io, self.dir, log, machine, .create, observer, input)) |checkpoint| return checkpoint else |err| {
                    if (err != error.PathAlreadyExists) return err;
                }
            }
            return Checkpoint.openRaftImport(self.io, self.dir, log, machine, .recover, observer, input);
        }

        /// Call before exposing a peer or starting any consensus worker.
        pub fn finish(self: *Self, log: *const Log, checkpoint: *const Checkpoint) !void {
            const base = if (self.config.snapshot_base) |anchor| anchor.index else 0;
            if (checkpoint.base_index != base) return error.InvalidReplicaEnrollment;
            return self.finishVerified(log, checkpoint.application, try checkpoint.appliedIndex(self.config.group), base);
        }

        /// The mounted application validates its durable checkpoint against
        /// this WAL before supplying its local cursor.
        pub fn finishAt(self: *Self, log: *const Log, application: u64, index: u64) !void {
            if (self.config.snapshot_base != null) return error.InvalidReplicaEnrollment;
            return self.finishVerified(log, application, index, 0);
        }

        // The private staging root stays outside the configured serving
        // path until the host has verified and applied the remaining suffix.
        pub fn finishReplacement(self: *Self, log: *const Log, anchor: @import("quepaxa").membership.Anchor) !void {
            if (!self.pending or !std.meta.eql(log.config, self.config) or self.config.epoch != 1 or self.config.incarnation == null or
                anchor.index == 0 or log.committed != anchor.index or try log.readUpperBound() != anchor.index or
                !std.meta.eql(try log.prefixHash(anchor.index), anchor.hash)) return error.InvalidReplicaEnrollment;
            try createMarker(self.io, self.dir, ready_name);
            try fs.syncDirectoryHandlePortable(self.io, self.dir);
            self.pending = false;
        }

        fn finishVerified(self: *Self, log: *const Log, application: u64, index: u64, base_index: u64) !void {
            if (!std.meta.eql(log.config, self.config) or application != self.config.application) return error.InvalidReplicaEnrollment;
            if (self.config.parent) |parent| {
                if (index < parent.index) return error.InvalidReplicaEnrollment;
            }
            if (!self.pending) return;
            if (self.config.parent) |parent| {
                if (index != parent.index or try log.readUpperBound() != parent.index)
                    return error.InvalidReplicaEnrollment;
            } else if (log.store.last_lsn != 1 or index != base_index) return error.InvalidReplicaEnrollment;
            try createMarker(self.io, self.dir, ready_name);
            try fs.syncDirectoryHandlePortable(self.io, self.dir);
            self.pending = false;
        }
    };
}
