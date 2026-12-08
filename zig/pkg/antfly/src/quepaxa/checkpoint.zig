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

//! Local completion receipt for state machines with multiple durable outputs.
//! Each output must tolerate replay at the same group, original epoch and
//! index. The directory and every output form one application recovery unit.
const std = @import("std");
const fs = @import("antfly_runtime_fs").fs_paths;
const raft = @import("raft_engine");
const application_entry = @import("apply.zig");
const results_mod = @import("results.zig");
const Snapshot = @import("application_snapshot.zig").Snapshot;
const handoff = @import("../replication/handoff.zig");
const return_outcome = @import("../replication/return_outcome.zig");

pub const CheckpointedApply = struct {
    pub const Observer = results_mod.Observer;
    pub const Observation = results_mod.Observation;
    pub const SnapshotImages = Snapshot.Images;
    pub const SnapshotInstaller = struct {
        ptr: *anyopaque,
        /// Durably install both images. An interrupted call can resume with
        /// the identical images. The destination must be offline and fresh.
        install: *const fn (*anyopaque, SnapshotImages) anyerror!void,
    };
    pub const Mode = enum { create, recover };
    const filename = "quepaxa-applied.v1";
    const size = 92;
    const snapshot_size = size + SnapshotClaim.encoded_size;
    io: std.Io,
    dir: std.Io.Dir,
    lock: std.Io.File,
    machine: raft.runtime.storage_iface.StateMachine,
    group: u64,
    application: u64,
    index: u64 = 0,
    hash: [32]u8 = @splat(0),
    uncertain: bool = false,
    results: ?results_mod.Results = null,
    resume_result: bool = false,
    snapshot_state: union(enum) { none, pending: SnapshotClaim, restored: SnapshotClaim } = .none,

    /// Caller owns the directory handle and supplies the log while it is
    /// quiescent. Only provision an empty projection with create. Reopen an
    /// existing dataset with recover, even when its checkpoint is at zero.
    pub fn open(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode) !CheckpointedApply {
        return openInternal(io, dir, log, machine, mode, null, null);
    }

    pub fn openWithResults(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode, observer: Observer) !CheckpointedApply {
        return openInternal(io, dir, log, machine, mode, observer, null);
    }

    fn openInternal(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode, observer: ?Observer, restoring: ?SnapshotClaim) !CheckpointedApply {
        if (observer) |obs| if (obs.native_first_application) |application| {
            if (application == 0 or application != log.config.application) return error.WrongApplicationCheckpoint;
        };
        const lock = dir.createFile(io, "quepaxa-applied.lock", .{ .read = true, .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
            error.WouldBlock => return error.ApplicationAlreadyOpen,
            else => return err,
        };
        errdefer lock.close(io);
        var self = CheckpointedApply{ .io = io, .dir = dir, .lock = lock, .machine = machine, .group = log.config.group, .application = log.config.application };
        errdefer if (self.results) |results| results.file.close(io);
        if (mode == .create) {
            if (observer) |obs| {
                if (dir.openFile(io, filename, .{})) |existing| {
                    existing.close(io);
                    return error.PathAlreadyExists;
                } else |err| if (err != error.FileNotFound) return err;
                const file = try dir.createFile(io, results_mod.Results.filename, .{ .read = true, .truncate = false });
                self.results = .{ .io = io, .file = file, .observer = obs, .group = self.group, .application = self.application };
                if (try file.length(io) != 0) return error.ExistingApplicationResults;
                try file.sync(io);
                try fs.syncDirectoryHandlePortable(io, dir);
            }
            try self.publish(0, try log.prefixHash(0), false);
        } else {
            var buffer: [snapshot_size + 1]u8 = undefined;
            const bytes = try dir.readFile(io, filename, &buffer);
            if (bytes.len != size and bytes.len != snapshot_size) return error.InvalidApplicationCheckpoint;
            const digest_at = bytes.len - 32;
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(bytes[0..digest_at], &digest, .{});
            if (!std.mem.eql(u8, &digest, bytes[digest_at..])) return error.InvalidApplicationCheckpoint;
            if (std.mem.readInt(u64, bytes[4..12], .little) != self.group or std.mem.readInt(u64, bytes[12..20], .little) != self.application) return error.WrongApplicationCheckpoint;
            self.index = std.mem.readInt(u64, bytes[20..28], .little);
            self.hash = bytes[28..60].*;
            if (bytes.len == snapshot_size) {
                const obs = observer orelse return error.InvalidApplicationCheckpoint;
                if (obs.native_first_application != @as(?u64, self.application)) return error.WrongApplicationCheckpoint;
                const claim = try SnapshotClaim.decode(bytes[60..][0..SnapshotClaim.encoded_size]);
                if (restoring) |incoming| if (!std.meta.eql(claim, incoming)) return error.ConflictingApplicationSnapshot;
                if (std.mem.eql(u8, bytes[0..4], "QPR1")) {
                    if (self.index != 0) return error.InvalidApplicationCheckpoint;
                    if (restoring == null) return error.ApplicationSnapshotRecoveryRequired;
                    self.snapshot_state = .{ .pending = claim };
                } else if (std.mem.eql(u8, bytes[0..4], "QPC3")) {
                    if (self.index < claim.index) return error.InvalidApplicationCheckpoint;
                    self.snapshot_state = .{ .restored = claim };
                } else {
                    return error.InvalidApplicationCheckpoint;
                }
            } else if (!std.mem.eql(u8, bytes[0..4], if (observer != null) "QPC2" else "QPC1")) return error.InvalidApplicationCheckpoint;
            if (!std.meta.eql(self.hash, try log.prefixHash(self.index))) return error.WrongApplicationHistory;
            if (observer) |obs| {
                const file = try dir.openFile(io, results_mod.Results.filename, .{ .mode = .read_write });
                self.results = .{ .io = io, .file = file, .observer = obs, .group = self.group, .application = self.application };
                if (self.snapshot_state != .pending) self.resume_result = try self.results.?.recover(log, self.index, self.hash);
            }
            // A previous process may have stopped after rename and before
            // directory fsync. Settle that publication before serving a read.
            try fs.syncDirectoryHandlePortable(io, dir);
        }
        return self;
    }

    /// Call at a pinned application boundary before allowing another apply.
    /// The caller supplies images taken at the specified published index.
    pub fn exportSnapshot(self: *const CheckpointedApply, alloc: std.mem.Allocator, log: anytype, images: SnapshotImages, key: [32]u8, limit: usize) ![]u8 {
        const index = try self.appliedIndex(log.config.group);
        if (index == 0 or index != images.index or self.nativeFirstApplication() != @as(?u64, log.config.application))
            return error.InvalidApplicationSnapshot;
        if (!std.mem.eql(u8, &self.hash, &try log.prefixHash(index))) return error.WrongApplicationHistory;
        const results = self.results orelse return error.ApplicationResultsUnavailable;
        const count = try results_mod.Results.prefixBytes(index);
        if (try Snapshot.encodedSize(images.projection.len, images.native.len, count) > limit) return error.SnapshotTooLarge;
        const bytes = try alloc.alloc(u8, count);
        defer alloc.free(bytes);
        if (try results.file.readPositionalAll(self.io, bytes, 0) != count) return error.InvalidApplicationResultsLength;
        try results.validatePrefix(log, index, bytes);
        return Snapshot.seal(alloc, .{ .group = self.group, .application = self.application, .index = index, .prefix = self.hash }, images, bytes, key);
    }

    /// Offline installation into a provisioned index-zero checkpoint. The
    /// retained log and configured key must come from an independent source.
    /// A durable claim fences ordinary startup until both images and results
    /// are durable. Only this same authenticated package can resume a cut.
    pub fn restoreSnapshot(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, observer: Observer, encoded: []const u8, key: [32]u8, limit: usize, installer: SnapshotInstaller) !void {
        const snapshot = try Snapshot.open(encoded, key, limit);
        if (snapshot.cut.group != log.config.group or snapshot.cut.application != log.config.application or
            observer.native_first_application != @as(?u64, log.config.application)) return error.WrongApplicationCheckpoint;
        const index = snapshot.cut.index;
        if (!std.mem.eql(u8, &snapshot.cut.prefix, &try log.prefixHash(index))) return error.WrongApplicationHistory;
        const claim: SnapshotClaim = .{ .index = index, .tag = snapshot.tag };
        var self = try openInternal(io, dir, log, machine, .recover, observer, claim);
        defer self.deinit();
        const results = self.results.?;
        try results.validatePrefix(log, index, snapshot.results);
        switch (self.snapshot_state) {
            .restored => return,
            .pending => {},
            .none => {
                if (self.index != 0 or try results.file.length(io) != 0) return error.ExistingApplicationSnapshot;
                // Publish the package claim and the older-reader fence with
                // one rename, before modifying either application store.
                self.snapshot_state = .{ .pending = claim };
                try self.publish(0, self.hash, true);
            },
        }
        // The installer can resume a partially published image of this cut.
        // Do not make the result journal or shared cursor visible first.
        try installer.install(installer.ptr, snapshot.images);
        try results.file.writePositionalAll(io, snapshot.results, 0);
        try results.file.setLength(io, snapshot.results.len);
        try results.file.sync(io);
        self.snapshot_state = .{ .restored = claim };
        try self.publish(index, snapshot.cut.prefix, true);
    }

    const SnapshotClaim = struct {
        const encoded_size = 40;
        index: u64,
        tag: [32]u8,

        fn decode(bytes: *const [encoded_size]u8) !SnapshotClaim {
            const index = std.mem.readInt(u64, bytes[0..8], .big);
            if (index == 0) return error.InvalidApplicationCheckpoint;
            return .{ .index = index, .tag = bytes[8..40].* };
        }

        fn encode(self: SnapshotClaim, bytes: *[encoded_size]u8) void {
            std.mem.writeInt(u64, bytes[0..8], self.index, .big);
            bytes[8..40].* = self.tag;
        }
    };

    pub fn deinit(self: *CheckpointedApply) void {
        if (self.results) |results| results.file.close(self.io);
        self.lock.close(self.io);
        self.* = undefined;
    }

    pub fn appliedIndex(self: *const CheckpointedApply, group: u64) !u64 {
        if (self.uncertain) return error.ApplicationRecoveryRequired;
        if (self.group != group) return error.WrongApplicationCheckpoint;
        return self.index;
    }

    /// Invoked under the peer's apply lock. Errors from the state machine
    /// leave the old completion receipt available for exact-position replay.
    pub fn applyEntry(self: *CheckpointedApply, entry: anytype) !void {
        const before = try self.appliedIndex(entry.slot.group);
        if (entry.slot.index != try std.math.add(u64, before, 1)) return error.NoncontiguousApplication;
        const hash = entry.extendPrefix(self.hash);
        if (self.results) |results| {
            const already_recorded = self.resume_result and (results.recoverRecord(entry.slot.index, entry.value, hash) catch |err| {
                self.uncertain = true;
                return err;
            });
            if (!already_recorded) {
                const observation = results.observer.apply(results.observer.ptr, self.machine, self.group, application_entry.committedEntry(entry)) catch |err| {
                    if (!self.machine.isApplyRetryable(self.group, err)) self.uncertain = true;
                    return err;
                };
                results.append(entry.slot.index, entry.value, hash, observation) catch |err| {
                    self.uncertain = true;
                    return err;
                };
            }
            self.resume_result = false;
        } else try application_entry.deliver(self.machine, entry);
        self.publish(entry.slot.index, hash, true) catch |err| {
            self.uncertain = true;
            return err;
        };
        self.index = entry.slot.index;
        self.hash = hash;
    }

    pub fn supportsCommandResults(self: *const CheckpointedApply) bool {
        return self.results != null;
    }

    pub fn nativeFirstApplication(self: *const CheckpointedApply) ?u64 {
        return if (self.results) |results| results.observer.native_first_application else null;
    }

    pub fn commandResult(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) !@import("../common/replicated_write.zig").CommandResult {
        if (index > try self.appliedIndex(group)) return error.ApplicationResultPending;
        const results = self.results orelse return error.ApplicationResultsUnavailable;
        return results.outcome(index, value, hash);
    }

    pub fn checkResult(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) !void {
        _ = try (try self.commandResult(group, index, value, hash)).requireSuccess();
    }

    pub fn raftReturnAppliedCut(self: *const CheckpointedApply, group: u64, application: u64) !handoff.AppliedCut {
        if (application != self.application) return error.WrongApplicationCheckpoint;
        if (self.results == null) return error.ApplicationResultsUnavailable;
        return .{ .index = try self.appliedIndex(group), .hash = self.hash };
    }

    pub fn raftReturnOutcome(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) ![4]u8 {
        const result = try self.commandResult(group, index, value, hash);
        return return_outcome.encode(result.rejection);
    }

    pub fn prepareRaftReturnSnapshot(self: *const CheckpointedApply, group: u64, index: u64) !raft.runtime.storage_iface.SnapshotSource {
        if (index != try self.appliedIndex(group)) return error.ConflictingHandoff;
        return (try self.machine.prepareSnapshot(group, index)) orelse error.HandoffSnapshotUnavailable;
    }

    pub fn raftReturnSnapshotHash(self: *const CheckpointedApply, alloc: std.mem.Allocator, group: u64, index: u64) ![32]u8 {
        const source = try self.prepareRaftReturnSnapshot(group, index);
        defer source.deinit();
        var image = try source.materialize(alloc);
        defer image.deinit(alloc);
        var hashing: std.Io.Writer.Hashing(std.crypto.hash.sha2.Sha256) = .init(&.{});
        switch (image) {
            .bytes => |bytes| try hashing.writer.writeAll(bytes),
            .artifact => |artifact| {
                if (artifact.applicationManifest().len != 0) return error.UnsupportedHandoffSnapshot;
                try artifact.writeTo(&hashing.writer);
            },
        }
        try hashing.writer.flush();
        return hashing.hasher.finalResult();
    }

    fn publish(self: *CheckpointedApply, index: u64, hash: [32]u8, replace: bool) !void {
        var buffer: [snapshot_size]u8 = undefined;
        const bytes = buffer[0..if (self.snapshot_state == .none) size else snapshot_size];
        bytes[0..4].* = switch (self.snapshot_state) {
            .none => if (self.results != null) "QPC2".* else "QPC1".*,
            .pending => "QPR1".*,
            .restored => "QPC3".*,
        };
        std.mem.writeInt(u64, bytes[4..12], self.group, .little);
        std.mem.writeInt(u64, bytes[12..20], self.application, .little);
        std.mem.writeInt(u64, bytes[20..28], index, .little);
        bytes[28..60].* = hash;
        switch (self.snapshot_state) {
            .none => {},
            .pending, .restored => |claim| claim.encode(bytes[60..][0..SnapshotClaim.encoded_size]),
        }
        const digest_at = bytes.len - 32;
        std.crypto.hash.Blake3.hash(bytes[0..digest_at], bytes[digest_at..][0..32], .{});
        var atomic = try self.dir.createFileAtomic(self.io, filename, .{ .replace = replace });
        defer atomic.deinit(self.io);
        try atomic.file.writeStreamingAll(self.io, bytes);
        try atomic.file.sync(self.io);
        if (replace) try atomic.replace(self.io) else try atomic.link(self.io);
        try fs.syncDirectoryHandlePortable(self.io, self.dir);
    }
};
