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
const PrefixProof = @import("quepaxa").membership.PrefixProof;

pub const Observation = struct {
    rejection: ?[]const u8 = null,
    primary_effect_absent: bool = false,
};

pub const SnapshotEncoding = enum { frames, outcomes };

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
        packed_len: usize,
        digest: [32]u8,

        pub fn writePackedTo(self: SnapshotPrefix, writer: *std.Io.Writer) !void {
            var buffer: [64 * 1024]u8 = undefined;
            var hash = std.crypto.hash.Blake3.init(.{});
            var position: usize = 0;
            while (position < self.len) {
                const chunk = buffer[0..@min(buffer.len, self.len - position)];
                if (try self.file.readPositionalAll(self.io, chunk, position) != chunk.len)
                    return error.InvalidApplicationResultsLength;
                hash.update(chunk);
                var frame_start: usize = 0;
                while (frame_start < chunk.len) : (frame_start += @sizeOf(Frame)) {
                    const frame = chunk[frame_start..][0..@sizeOf(Frame)];
                    const len = frame[92];
                    if (len > tag_max) return error.InvalidApplicationResult;
                    try writePackedOutcome(writer, frame, len);
                }
                position += chunk.len;
            }
            var digest: [32]u8 = undefined;
            hash.final(&digest);
            if (!std.mem.eql(u8, &self.digest, &digest)) return error.InvalidApplicationResult;
        }

        fn writePackedOutcome(writer: *std.Io.Writer, frame: *const Frame, len: u8) !void {
            if (len == 0) return writer.writeByte(0);
            const absent = len < tag_max and frame[primary_effect_absent_offset] == 1;
            try writer.writeAll(&.{ if (absent) 2 else 1, len });
            try writer.writeAll(frame[93..][0..len]);
        }
    };

    pub const PinnedPrefix = struct {
        alloc: std.mem.Allocator,
        io: std.Io,
        file: std.Io.File,
        len: usize,
        group: u64,
        application: u64,
        proof: PrefixProof,
        rejection: *const fn ([]const u8) anyerror,

        pub fn deinit(self: PinnedPrefix) void {
            self.proof.deinit(self.alloc);
            self.file.close(self.io);
        }

        /// Validate the fixed prefix off the peer lock. Reconstruct the
        /// history commitment from the frame digests and pinned epochs. The
        /// verified terminal anchor binds every frame to the chosen history.
        pub fn validate(self: PinnedPrefix) !SnapshotPrefix {
            var buffer: [64 * 1024]u8 = undefined;
            var reader = self.file.reader(self.io, &buffer);
            var digest = std.crypto.hash.Blake3.init(.{});
            var packed_len: usize = 0;
            var hash = self.proof.base.hash;
            var slot = self.proof.base.index;
            while (slot < self.proof.end.index) {
                slot += 1;
                const frame = reader.interface.takeArray(@sizeOf(Frame)) catch |err| switch (err) {
                    error.EndOfStream => return error.InvalidApplicationResultsLength,
                    error.ReadFailed => return reader.err orelse err,
                };
                if (!valid(frame) or !matchesScope(self.group, self.application, slot, frame)) return error.InvalidApplicationResult;
                hash = self.proof.extendAt(slot, hash, std.mem.readInt(u256, frame[28..60], .big));
                if (!std.mem.eql(u8, &hash, frame[60..92])) return error.WrongApplicationHistory;
                try requireKnownRejection(frame, self.rejection);
                packed_len += if (frame[92] == 0) 1 else @as(usize, frame[92]) + 2;
                digest.update(frame);
            }
            if (!std.mem.eql(u8, &hash, &self.proof.end.hash)) return error.WrongApplicationHistory;
            var validated: [32]u8 = undefined;
            digest.final(&validated);
            return .{ .io = self.io, .file = self.file, .len = self.len, .packed_len = packed_len, .digest = validated };
        }
    };

    /// Pin the receipt inode and history proof while application is locked.
    /// Later appends are outside the pinned length.
    pub fn pinSnapshotPrefix(self: Results, a: std.mem.Allocator, dir: std.Io.Dir, log: anytype, index: u64) !PinnedPrefix {
        try self.requireScope(log);
        const len = try self.prefixBytes(index);
        const file = try dir.openFile(self.io, filename, .{ .follow_symlinks = false });
        errdefer file.close(self.io);
        return .{
            .alloc = a,
            .io = self.io,
            .file = file,
            .len = len,
            .group = self.group,
            .application = self.application,
            .proof = try log.pinPrefixProof(a, index),
            .rejection = self.observer.rejection,
        };
    }

    /// Verify a stored package without opening or mutating a result journal.
    pub fn verifySnapshot(log: anytype, index: u64, bytes: []const u8, rejection: *const fn ([]const u8) anyerror) !void {
        var reader = std.Io.Reader.fixed(bytes);
        try verifySnapshotReader(log, index, bytes.len, &reader, rejection);
    }

    pub fn verifySnapshotFile(log: anytype, index: u64, io: std.Io, file: std.Io.File, position: usize, len: usize, encoding: SnapshotEncoding, rejection: *const fn ([]const u8) anyerror) !void {
        var buffer: [64 * 1024]u8 = undefined;
        var reader = file.reader(io, &buffer);
        try reader.seekTo(position);
        verifyEncodedReader(log, index, len, &reader.interface, encoding, rejection) catch |err| switch (err) {
            error.ReadFailed => return reader.err orelse err,
            else => return err,
        };
    }

    fn verifyEncodedReader(log: anytype, index: u64, len: usize, reader: *std.Io.Reader, encoding: SnapshotEncoding, rejection: *const fn ([]const u8) anyerror) !void {
        switch (encoding) {
            .frames => try verifySnapshotReader(log, index, len, reader, rejection),
            .outcomes => try unpackSnapshot(log, index, len, reader, rejection, null),
        }
    }

    pub fn validateEncodedPrefix(self: Results, log: anytype, index: u64, bytes: []const u8, encoding: SnapshotEncoding) !void {
        try self.requireScope(log);
        var reader = std.Io.Reader.fixed(bytes);
        try verifyEncodedReader(log, index, bytes.len, &reader, encoding, self.observer.rejection);
    }

    /// The pending snapshot claim fences concurrent access to this journal.
    /// Rebuild the original frames from the independently verified log.
    pub fn installSnapshotPrefix(self: Results, log: anytype, index: u64, bytes: []const u8, encoding: SnapshotEncoding) !void {
        switch (encoding) {
            .frames => try self.file.writePositionalAll(self.io, bytes, 0),
            .outcomes => {
                var reader = std.Io.Reader.fixed(bytes);
                var buffer: [64 * 1024]u8 = undefined;
                var writer = self.file.writer(self.io, &buffer);
                unpackSnapshot(log, index, bytes.len, &reader, self.observer.rejection, &writer.interface) catch |err| return writer.err orelse err;
                writer.interface.flush() catch |err| return writer.err orelse err;
            },
        }
        try self.file.setLength(self.io, try self.endOffset(index));
        try self.file.sync(self.io);
    }

    fn unpackSnapshot(log: anytype, index: u64, len: usize, reader: *std.Io.Reader, rejection: *const fn ([]const u8) anyerror, writer: ?*std.Io.Writer) !void {
        const base = if (log.config.snapshot_base) |anchor| anchor.index else 0;
        if (index < base or index - base > len) return error.InvalidApplicationResultsLength;
        var hash = try log.prefixHash(base);
        var remaining = len;
        var slot = base;
        while (slot < index) {
            slot += 1;
            if (remaining == 0) return error.InvalidApplicationResultsLength;
            const marker = try reader.takeByte();
            remaining -= 1;
            const observation: Observation = switch (marker) {
                0 => .{},
                1, 2 => blk: {
                    if (remaining == 0) return error.InvalidApplicationResultsLength;
                    const size = try reader.takeByte();
                    remaining -= 1;
                    if (size == 0 or size > tag_max or size > remaining or (marker == 2 and size == tag_max))
                        return error.InvalidApplicationResult;
                    const tag = try reader.take(size);
                    remaining -= size;
                    if (rejection(tag) == error.UnsupportedApplicationResult) return error.UnsupportedApplicationResult;
                    break :blk .{ .rejection = tag, .primary_effect_absent = marker == 2 };
                },
                else => return error.InvalidApplicationResult,
            };
            const committed = try log.extendCommittedPrefix(slot, hash);
            if (writer) |out| {
                const frame = try encodeFrame(log.config.group, log.config.application, slot, committed.value, committed.hash, observation);
                try out.writeAll(&frame);
            }
            hash = committed.hash;
        }
        if (remaining != 0) return error.InvalidApplicationResultsLength;
        if (!std.mem.eql(u8, &hash, &try log.prefixHash(index))) return error.WrongApplicationHistory;
    }

    fn requireKnownRejection(frame: *const Frame, rejection: *const fn ([]const u8) anyerror) !void {
        if (frame[92] != 0 and rejection(frame[93..][0..frame[92]]) == error.UnsupportedApplicationResult)
            return error.UnsupportedApplicationResult;
    }

    fn verifySnapshotReader(log: anytype, index: u64, len: usize, reader: *std.Io.Reader, rejection: *const fn ([]const u8) anyerror) !void {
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
            try requireKnownRejection(frame, rejection);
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

    fn encodeFrame(group: u64, application: u64, index: u64, value: u256, hash: [32]u8, result: Observation) !Frame {
        var frame: Frame = @splat(0);
        frame[0..4].* = "QOR1".*;
        std.mem.writeInt(u64, frame[4..12], group, .little);
        std.mem.writeInt(u64, frame[12..20], application, .little);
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
        return frame;
    }

    pub fn append(self: Results, index: u64, value: u256, hash: [32]u8, result: Observation) !void {
        const frame = try encodeFrame(self.group, self.application, index, value, hash, result);
        try self.file.writePositionalAll(self.io, &frame, try self.offset(index));
        try self.file.sync(self.io);
    }
};

test "packed receipt snapshots reconstruct original success and rejection outcomes" {
    const Log = struct {
        config: struct { group: u64 = 7, application: u64 = 8, snapshot_base: ?struct { index: u64 } = .{ .index = 4 } } = .{},

        fn prefixHash(self: @This(), index: u64) ![32]u8 {
            var hash: [32]u8 = @splat(4);
            var slot: u64 = 4;
            while (slot < index) {
                slot += 1;
                hash = (try self.extendCommittedPrefix(slot, hash)).hash;
            }
            return hash;
        }

        fn extendCommittedPrefix(_: @This(), index: u64, prior: [32]u8) !struct { value: u256, hash: [32]u8 } {
            return .{ .value = index * 2, .hash = @import("quepaxa").membership.extend(prior, if (index <= 5) 1 else 2, index * 2) };
        }

        fn rejection(tag: []const u8) anyerror {
            return if (std.mem.eql(u8, tag, "Conflict")) error.Conflict else error.UnsupportedApplicationResult;
        }
    };
    const log: Log = .{};
    const original = (try Results.encodeFrame(7, 8, 5, 10, try log.prefixHash(5), .{})) ++
        (try Results.encodeFrame(7, 8, 6, 12, try log.prefixHash(6), .{ .rejection = "Conflict" })) ++
        (try Results.encodeFrame(7, 8, 7, 14, try log.prefixHash(7), .{ .rejection = "Conflict", .primary_effect_absent = true }));
    try Results.verifySnapshot(log, 7, &original, Log.rejection);

    const io = std.testing.io;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const file = try dir.dir.createFile(io, "results", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, &original, 0);
    const pin: Results.PinnedPrefix = .{
        .alloc = std.testing.allocator,
        .io = io,
        .file = file,
        .len = original.len,
        .group = 7,
        .application = 8,
        .proof = .{
            .base = .{ .index = 4, .hash = try log.prefixHash(4) },
            .end = .{ .index = 7, .hash = try log.prefixHash(7) },
            .current_epoch = 2,
            .parent_index = 5,
            .inherited_cuts = &.{5},
        },
        .rejection = Log.rejection,
    };
    try file.writePositionalAll(io, "later append", original.len);
    const prefix = try pin.validate();
    var wrong = pin;
    wrong.proof.end.hash = @splat(0);
    try std.testing.expectError(error.WrongApplicationHistory, wrong.validate());
    var packed_buffer: [21]u8 = undefined;
    var packed_writer = std.Io.Writer.fixed(&packed_buffer);
    try prefix.writePackedTo(&packed_writer);
    try std.testing.expectEqual(prefix.packed_len, packed_writer.buffered().len);
    const encoded = packed_writer.buffered();
    var packed_reader = std.Io.Reader.fixed(encoded);
    var restored: [original.len]u8 = undefined;
    var writer = std.Io.Writer.fixed(&restored);
    try Results.unpackSnapshot(log, 7, encoded.len, &packed_reader, Log.rejection, &writer);
    try std.testing.expectEqualSlices(u8, &original, writer.buffered());

    var short = std.Io.Reader.fixed(encoded[0 .. encoded.len - 1]);
    try std.testing.expectError(error.InvalidApplicationResult, Results.unpackSnapshot(log, 7, encoded.len - 1, &short, Log.rejection, null));
    packed_buffer[0] = 3;
    var invalid = std.Io.Reader.fixed(&packed_buffer);
    try std.testing.expectError(error.InvalidApplicationResult, Results.unpackSnapshot(log, 7, packed_buffer.len, &invalid, Log.rejection, null));

    const changed = try Results.encodeFrame(7, 8, 5, 10, try log.prefixHash(5), .{ .rejection = "Conflict" });
    try file.writePositionalAll(io, &changed, 0);
    var changed_writer: std.Io.Writer.Discarding = .init(&.{});
    try std.testing.expectError(error.InvalidApplicationResult, prefix.writePackedTo(&changed_writer.writer));
}
