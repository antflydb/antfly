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
const application_entry = @import("quepaxa_apply.zig");
const results_mod = @import("quepaxa_results.zig");

pub const CheckpointedApply = struct {
    pub const Observer = results_mod.Observer;
    pub const Observation = results_mod.Observation;
    pub const Mode = enum { create, recover };
    const filename = "quepaxa-applied.v1";
    const size = 92;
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

    /// Caller owns the directory handle and supplies the log while it is
    /// quiescent. Only provision an empty projection with create. Reopen an
    /// existing dataset with recover, even when its checkpoint is at zero.
    pub fn open(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode) !CheckpointedApply {
        return openInternal(io, dir, log, machine, mode, null);
    }

    pub fn openWithResults(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode, observer: Observer) !CheckpointedApply {
        return openInternal(io, dir, log, machine, mode, observer);
    }

    fn openInternal(io: std.Io, dir: std.Io.Dir, log: anytype, machine: raft.runtime.storage_iface.StateMachine, mode: Mode, observer: ?Observer) !CheckpointedApply {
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
            var buffer: [size + 1]u8 = undefined;
            const bytes = try dir.readFile(io, filename, &buffer);
            if (bytes.len != size or !std.mem.eql(u8, bytes[0..4], if (observer != null) "QPC2" else "QPC1")) return error.InvalidApplicationCheckpoint;
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(bytes[0..60], &digest, .{});
            if (!std.mem.eql(u8, &digest, bytes[60..92])) return error.InvalidApplicationCheckpoint;
            if (std.mem.readInt(u64, bytes[4..12], .little) != self.group or std.mem.readInt(u64, bytes[12..20], .little) != self.application) return error.WrongApplicationCheckpoint;
            self.index = std.mem.readInt(u64, bytes[20..28], .little);
            self.hash = bytes[28..60].*;
            if (!std.meta.eql(self.hash, try log.prefixHash(self.index))) return error.WrongApplicationHistory;
            if (observer) |obs| {
                const file = try dir.openFile(io, results_mod.Results.filename, .{ .mode = .read_write });
                self.results = .{ .io = io, .file = file, .observer = obs, .group = self.group, .application = self.application };
                self.resume_result = try self.results.?.recover(log, self.index, self.hash);
            }
            // A previous process may have stopped after rename and before
            // directory fsync. Settle that publication before serving a read.
            try fs.syncDirectoryHandlePortable(io, dir);
        }
        return self;
    }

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

    pub fn commandResult(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) !@import("../../common/replicated_write.zig").CommandResult {
        if (index > try self.appliedIndex(group)) return error.ApplicationResultPending;
        const results = self.results orelse return error.ApplicationResultsUnavailable;
        return results.outcome(index, value, hash);
    }

    pub fn checkResult(self: *const CheckpointedApply, group: u64, index: u64, value: u256, hash: [32]u8) !void {
        _ = try (try self.commandResult(group, index, value, hash)).requireSuccess();
    }

    fn publish(self: *CheckpointedApply, index: u64, hash: [32]u8, replace: bool) !void {
        var bytes: [size]u8 = undefined;
        bytes[0..4].* = if (self.results != null) "QPC2".* else "QPC1".*;
        std.mem.writeInt(u64, bytes[4..12], self.group, .little);
        std.mem.writeInt(u64, bytes[12..20], self.application, .little);
        std.mem.writeInt(u64, bytes[20..28], index, .little);
        bytes[28..60].* = hash;
        std.crypto.hash.Blake3.hash(bytes[0..60], bytes[60..92], .{});
        var atomic = try self.dir.createFileAtomic(self.io, filename, .{ .replace = replace });
        defer atomic.deinit(self.io);
        try atomic.file.writeStreamingAll(self.io, &bytes);
        try atomic.file.sync(self.io);
        if (replace) try atomic.replace(self.io) else try atomic.link(self.io);
        try fs.syncDirectoryHandlePortable(self.io, self.dir);
    }
};
