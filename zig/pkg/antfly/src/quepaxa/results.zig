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

//! One fixed-width record per completed command, including rejections. The
//! separately synced application checkpoint determines the published prefix.
const std = @import("std");
const raft = @import("raft_engine");

pub const Observation = struct {
    rejection: ?[]const u8 = null,
    primary_effect_absent: bool = false,
};

pub const Observer = struct {
    ptr: *anyopaque,
    native_first_application: ?u64 = null,
    // Apply the composite state machine once. Infrastructure errors propagate.
    apply: *const fn (*anyopaque, raft.runtime.storage_iface.StateMachine, u64, raft.core.Entry) anyerror!Observation,
    rejection: *const fn ([]const u8) anyerror,
};

pub const Results = struct {
    pub const filename = "quepaxa-results.v1";
    const Frame = [256]u8;
    const tag_max = 224 - 93;
    // Old QOR1 writers zero this padding. Old readers validate its checksum
    // and recover the original rejection tag regardless of this evidence.
    const primary_effect_absent_offset = 223;
    io: std.Io,
    file: std.Io.File,
    observer: Observer,
    group: u64,
    application: u64,
    base_index: u64 = 0,

    fn offset(self: Results, index: u64) !u64 {
        if (index <= self.base_index) return error.InvalidApplicationResult;
        return std.math.mul(u64, index - self.base_index - 1, @sizeOf(Frame));
    }

    fn endOffset(self: Results, index: u64) !u64 {
        if (index < self.base_index) return error.InvalidApplicationResult;
        return std.math.mul(u64, index - self.base_index, @sizeOf(Frame));
    }

    pub fn recover(self: Results, log: anytype, index: u64, hash: [32]u8) !bool {
        const end = try self.endOffset(index);
        const length = try self.file.length(self.io);
        if (length < end or length - end > @sizeOf(Frame)) return error.InvalidApplicationResultsLength;
        if (index > self.base_index) {
            var frame: Frame = undefined;
            try self.read(index, &frame);
            if (!std.mem.eql(u8, frame[60..92], &hash)) return error.WrongApplicationHistory;
        }
        if (length == end) return false;
        // Any suffix proves a later command reached application. Refuse a
        // truncated consensus history even when only part of the result
        // survived. A complete suffix must also match that exact history.
        const next = try std.math.add(u64, index, 1);
        const next_hash = try log.prefixHash(next);
        if (length - end != @sizeOf(Frame)) return false;
        var pending: Frame = undefined;
        if (try self.file.readPositionalAll(self.io, &pending, end) != pending.len) return error.InvalidApplicationResultsLength;
        if (!valid(&pending)) return false;
        if (!self.matches(next, &pending) or !std.mem.eql(u8, pending[60..92], &next_hash)) return error.WrongApplicationHistory;
        return true;
    }

    fn valid(frame: *const Frame) bool {
        var sum: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(frame[0..224], &sum, .{});
        return std.mem.eql(u8, &sum, frame[224..]) and std.mem.eql(u8, frame[0..4], "QOR1") and frame[92] <= tag_max;
    }

    fn matches(self: Results, index: u64, frame: *const Frame) bool {
        return matchesScope(self.group, self.application, index, frame);
    }

    fn matchesScope(group: u64, application: u64, index: u64, frame: *const Frame) bool {
        return std.mem.readInt(u64, frame[4..12], .little) == group and
            std.mem.readInt(u64, frame[12..20], .little) == application and
            std.mem.readInt(u64, frame[20..28], .little) == index;
    }

    fn read(self: Results, index: u64, frame: *Frame) !void {
        if (try self.file.readPositionalAll(self.io, frame, try self.offset(index)) != frame.len or
            !valid(frame) or !self.matches(index, frame)) return error.InvalidApplicationResult;
    }

    pub fn prefixBytes(self: Results, index: u64) !usize {
        return std.math.cast(usize, try self.endOffset(index)) orelse error.SnapshotTooLarge;
    }

    fn requireScope(self: Results, log: anytype) !void {
        const base = if (log.config.snapshot_base) |anchor| anchor.index else 0;
        if (self.base_index != base or self.group != log.config.group or self.application != log.config.application)
            return error.WrongApplicationHistory;
    }

    pub fn validatePrefix(self: Results, log: anytype, index: u64, bytes: []const u8) !void {
        try self.requireScope(log);
        try verifySnapshot(log, index, bytes, self.observer.rejection);
    }

    pub const SnapshotPrefix = struct {
        io: std.Io,
        file: std.Io.File,
        len: usize,
        digest: [32]u8,

        pub fn deinit(self: SnapshotPrefix) void {
            self.file.close(self.io);
        }

        pub fn writeTo(self: SnapshotPrefix, writer: *std.Io.Writer) !void {
            var buffer: [64 * 1024]u8 = undefined;
            var hash = std.crypto.hash.Blake3.init(.{});
            var position: usize = 0;
            while (position < self.len) {
                const chunk = buffer[0..@min(buffer.len, self.len - position)];
                if (try self.file.readPositionalAll(self.io, chunk, position) != chunk.len)
                    return error.InvalidApplicationResultsLength;
                hash.update(chunk);
                try writer.writeAll(chunk);
                position += chunk.len;
            }
            var digest: [32]u8 = undefined;
            hash.final(&digest);
            if (!std.mem.eql(u8, &self.digest, &digest)) return error.InvalidApplicationResult;
        }
    };

    /// Call with the checkpoint pinned. Later appends can extend this inode,
    /// but neither those bytes nor a change to this prefix can be signed.
    pub fn pinSnapshotPrefix(self: Results, dir: std.Io.Dir, log: anytype, index: u64) !SnapshotPrefix {
        try self.requireScope(log);
        const len = try self.prefixBytes(index);
        const file = try dir.openFile(self.io, filename, .{ .follow_symlinks = false });
        errdefer file.close(self.io);
        var buffer: [64 * 1024]u8 = undefined;
        var reader = file.reader(self.io, &buffer);
        var digest = std.crypto.hash.Blake3.init(.{});
        verifySnapshotReader(log, index, len, &reader.interface, self.observer.rejection, &digest) catch |err| switch (err) {
            error.ReadFailed => return reader.err orelse err,
            else => return err,
        };
        var validated: [32]u8 = undefined;
        digest.final(&validated);
        return .{ .io = self.io, .file = file, .len = len, .digest = validated };
    }

    /// Verify a stored package without opening or mutating a result journal.
    pub fn verifySnapshot(log: anytype, index: u64, bytes: []const u8, rejection: *const fn ([]const u8) anyerror) !void {
        var reader = std.Io.Reader.fixed(bytes);
        try verifySnapshotReader(log, index, bytes.len, &reader, rejection, null);
    }

    pub fn verifySnapshotFile(log: anytype, index: u64, io: std.Io, file: std.Io.File, position: usize, len: usize, rejection: *const fn ([]const u8) anyerror) !void {
        var buffer: [64 * 1024]u8 = undefined;
        var reader = file.reader(io, &buffer);
        try reader.seekTo(position);
        verifySnapshotReader(log, index, len, &reader.interface, rejection, null) catch |err| switch (err) {
            error.ReadFailed => return reader.err orelse err,
            else => return err,
        };
    }

    fn verifySnapshotReader(log: anytype, index: u64, len: usize, reader: *std.Io.Reader, rejection: *const fn ([]const u8) anyerror, digest: ?*std.crypto.hash.Blake3) !void {
        const base = if (log.config.snapshot_base) |anchor| anchor.index else 0;
        if (index < base or len != try std.math.mul(u64, index - base, @sizeOf(Frame)))
            return error.InvalidApplicationResultsLength;
        var hash = try log.prefixHash(base);
        var slot = base;
        while (slot < index) {
            slot += 1;
            const frame = reader.takeArray(@sizeOf(Frame)) catch |err| switch (err) {
                error.EndOfStream => return error.InvalidApplicationResultsLength,
                else => return err,
            };
            if (!valid(frame) or !matchesScope(log.config.group, log.config.application, slot, frame))
                return error.InvalidApplicationResult;
            const committed = try log.extendCommittedPrefix(slot, hash);
            if (std.mem.readInt(u256, frame[28..60], .big) != committed.value or
                !std.mem.eql(u8, frame[60..92], &committed.hash)) return error.WrongApplicationHistory;
            if (frame[92] != 0 and rejection(frame[93..][0..frame[92]]) == error.UnsupportedApplicationResult)
                return error.UnsupportedApplicationResult;
            if (digest) |state| state.update(frame);
            hash = committed.hash;
        }
        if (!std.mem.eql(u8, &hash, &try log.prefixHash(index))) return error.WrongApplicationHistory;
    }

    pub fn outcome(self: Results, index: u64, value: u256, hash: [32]u8) !@import("../common/replicated_write.zig").CommandResult {
        var frame: Frame = undefined;
        try self.read(index, &frame);
        if (std.mem.readInt(u256, frame[28..60], .big) != value) return error.WrongApplicationResult;
        if (!std.mem.eql(u8, frame[60..92], &hash)) return error.WrongApplicationHistory;
        if (frame[92] == 0) return .{ .applied_index = index };
        const rejection = self.observer.rejection(frame[93..][0..frame[92]]);
        if (rejection == error.UnsupportedApplicationResult) return rejection;
        return .{
            .applied_index = index,
            .rejection = rejection,
            .primary_effect_absent = frame[92] < tag_max and frame[primary_effect_absent_offset] == 1,
        };
    }

    // An intact record beyond the checkpoint proves that all outputs of
    // this command completed before the process stopped. Sync it again in
    // case the previous writer stopped between its write and file fsync.
    pub fn recoverRecord(self: Results, index: u64, value: u256, hash: [32]u8) !bool {
        var frame: Frame = undefined;
        const n = try self.file.readPositionalAll(self.io, &frame, try self.offset(index));
        if (n != frame.len or !valid(&frame)) return false;
        if (!self.matches(index, &frame) or std.mem.readInt(u256, frame[28..60], .big) != value or
            !std.mem.eql(u8, frame[60..92], &hash)) return error.WrongApplicationHistory;
        try self.file.sync(self.io);
        return true;
    }

    pub fn append(self: Results, index: u64, value: u256, hash: [32]u8, result: Observation) !void {
        var frame: Frame = @splat(0);
        frame[0..4].* = "QOR1".*;
        std.mem.writeInt(u64, frame[4..12], self.group, .little);
        std.mem.writeInt(u64, frame[12..20], self.application, .little);
        std.mem.writeInt(u64, frame[20..28], index, .little);
        std.mem.writeInt(u256, frame[28..60], value, .big);
        frame[60..92].* = hash;
        if (result.rejection) |tag| {
            if (tag.len == 0 or tag.len > tag_max) return error.InvalidApplicationResult;
            frame[92] = @intCast(tag.len);
            @memcpy(frame[93..][0..tag.len], tag);
            if (result.primary_effect_absent and tag.len < tag_max) frame[primary_effect_absent_offset] = 1;
        }
        std.crypto.hash.Blake3.hash(frame[0..224], frame[224..], .{});
        try self.file.writePositionalAll(self.io, &frame, try self.offset(index));
        try self.file.sync(self.io);
    }
};
