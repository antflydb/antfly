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

//! The result journal records each completed command, including rejections.
//! The separately synced checkpoint determines its published prefix.
const std = @import("std");
const snapshot_files = @import("../storage/snapshot_files.zig");
const CheckpointFile = @import("checkpoint_file.zig").Kind;
const raft = @import("raft_engine");
const membership = @import("quepaxa").membership;
const PrefixProof = membership.PrefixProof;

pub const Observation = struct {
    rejection: ?[]const u8 = null,
    primary_effect_absent: bool = false,
    expired: bool = false,
};

pub const SnapshotEncoding = enum { frames, outcomes };

pub const JournalFormat = enum {
    legacy,
    compact,

    fn size(self: JournalFormat) usize {
        return switch (self) {
            .legacy => @sizeOf(Results.Frame),
            .compact => @sizeOf(Results.CompactFrame),
        };
    }
};

pub const TagCodec = struct {
    encode: *const fn ([]const u8) ?u31,
    decode: *const fn (u31) ?[]const u8,

    /// IDs are independent of enum order and additions. Refuse collisions
    /// during compilation rather than giving an existing ID a new meaning.
    pub fn fromEnum(comptime Tags: type) TagCodec {
        const Codec = struct {
            const entries = blk: {
                @setEvalBranchQuota(200_000);
                const names = @typeInfo(Tags).@"enum".field_names;
                var items: [names.len]struct { []const u8, u31 } = undefined;
                for (names, 0..) |name, i| {
                    const code: u31 = @truncate(@import("antfly_hash").Crc32.hash(name));
                    if (code == 0) @compileError("QuePaxa rejection tag uses the success ID");
                    for (items[0..i]) |previous| if (code == previous[1]) @compileError("QuePaxa rejection tag ID collision");
                    items[i] = .{ name, code };
                }
                break :blk items;
            };
            const codes = std.StaticStringMap(u31).initComptime(entries);

            fn encode(name: []const u8) ?u31 {
                return codes.get(name);
            }

            fn decode(code: u31) ?[]const u8 {
                for (entries) |entry| if (entry[1] == code) return entry[0];
                return null;
            }
        };
        return .{ .encode = Codec.encode, .decode = Codec.decode };
    }
};

pub const Observer = struct {
    ptr: *anyopaque,
    // The projection and its result stream travel together through reopen,
    // compaction and installation. A new observer must choose a transfer policy.
    native_policy: @import("application_snapshot.zig").Snapshot.NativePolicy,
    /// Recheck the live snapshot owner before a return can materialize a
    /// file. A protected cursor cannot rely on a clear or missing producer.
    native_return_protected: ?*const fn (*anyopaque) bool = null,
    native_first_application: ?u64 = null,
    // Apply the composite state machine once. Infrastructure errors propagate.
    apply: *const fn (*anyopaque, raft.runtime.storage_iface.StateMachine, u64, raft.core.Entry) anyerror!Observation,
    rejection: *const fn ([]const u8) anyerror,
    compact_tags: ?TagCodec = null,
};

pub const Results = struct {
    pub const filename = "quepaxa-results.v1";
    const compact_filename = "quepaxa-results.v2";
    const Frame = [256]u8;
    const CompactFrame = [128]u8;
    const tag_max = 224 - 93;
    // Old QOR1 writers zero this padding. Old readers validate its checksum
    // and recover the original rejection tag regardless of this evidence.
    const primary_effect_absent_offset = 223;
    // A zero tag with the effect bit set was invalid in compact records.
    const expired_code: u32 = 1 << 31;
    const expired_marker: u8 = 3;
    io: std.Io,
    file: std.Io.File,
    observer: Observer,
    group: u64,
    application: u64,
    base_index: u64 = 0,
    format: JournalFormat = .legacy,
    archive: ?Archive = null,

    pub fn filenameFor(format: JournalFormat) []const u8 {
        return if (format == .compact) compact_filename else filename;
    }

    pub fn tailBase(self: Results) u64 {
        return if (self.archive) |archive| archive.index else self.base_index;
    }

    pub fn close(self: Results) void {
        if (self.archive) |archive| archive.file.close(self.io);
        self.file.close(self.io);
    }

    fn offset(self: Results, index: u64) !u64 {
        if (index <= self.tailBase()) return error.InvalidApplicationResult;
        return std.math.mul(u64, index - self.tailBase() - 1, self.format.size());
    }

    fn endOffset(self: Results, index: u64) !u64 {
        if (index < self.tailBase()) return error.InvalidApplicationResult;
        return std.math.mul(u64, index - self.tailBase(), self.format.size());
    }

    pub fn recover(self: Results, log: anytype, index: u64, hash: [32]u8) !bool {
        const end = try self.endOffset(index);
        const length = try self.file.length(self.io);
        if (length < end or length - end > self.format.size()) return error.InvalidApplicationResultsLength;
        if (index > self.base_index) {
            var frame: Frame = undefined;
            try self.read(index, hash, &frame);
            if (!std.mem.eql(u8, frame[60..92], &hash)) return error.WrongApplicationHistory;
        }
        if (length == end) return false;
        // Any suffix proves a later command reached application. Refuse a
        // truncated consensus history even when only part of the result
        // survived. A complete suffix must also match that exact history.
        const next = try std.math.add(u64, index, 1);
        const next_hash = try log.prefixHash(next);
        if (length - end != self.format.size()) return false;
        var pending: Frame = undefined;
        if (!try self.readAt(end, &pending)) return false;
        if (!self.matches(next, &pending) or !std.mem.eql(u8, pending[60..92], &next_hash)) return error.WrongApplicationHistory;
        return true;
    }

    fn valid(frame: *const Frame) bool {
        var sum: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(frame[0..224], &sum, .{});
        return std.mem.eql(u8, &sum, frame[224..]) and
            ((std.mem.eql(u8, frame[0..4], "QOR1") and frame[92] <= tag_max) or
                (isExpired(frame) and std.mem.allEqual(u8, frame[92..224], 0)));
    }

    fn isExpired(frame: *const Frame) bool {
        return std.mem.eql(u8, frame[0..4], "QOX1");
    }

    fn matches(self: Results, index: u64, frame: *const Frame) bool {
        return matchesScope(self.group, self.application, index, frame);
    }

    fn matchesScope(group: u64, application: u64, index: u64, frame: *const Frame) bool {
        return std.mem.readInt(u64, frame[4..12], .little) == group and
            std.mem.readInt(u64, frame[12..20], .little) == application and
            std.mem.readInt(u64, frame[20..28], .little) == index;
    }

    fn read(self: Results, index: u64, hash: [32]u8, frame: *Frame) !void {
        if (self.archive) |archive| if (index <= archive.index) {
            frame.* = try archive.read(self.io, self.group, self.application, self.base_index, index, hash, self.observer.compact_tags);
            return;
        };
        if (!try self.readAt(try self.offset(index), frame) or !self.matches(index, frame)) return error.InvalidApplicationResult;
    }

    fn readAt(self: Results, position: u64, frame: *Frame) !bool {
        switch (self.format) {
            .legacy => return try self.file.readPositionalAll(self.io, frame, position) == frame.len and valid(frame),
            .compact => {
                var compact: CompactFrame = undefined;
                if (try self.file.readPositionalAll(self.io, &compact, position) != compact.len) return false;
                frame.* = decodeCompact(&compact, self.observer.compact_tags) catch |err| switch (err) {
                    error.InvalidApplicationResult => return false,
                    else => return err,
                };
                return true;
            },
        }
    }

    pub fn prefixBytes(self: Results, index: u64) !usize {
        return std.math.cast(usize, try self.endOffset(index)) orelse error.SnapshotTooLarge;
    }

    pub fn readLegacyPrefix(self: Results, a: std.mem.Allocator, log: anytype, index: u64, limit: usize) ![]u8 {
        if (index <= self.base_index) return error.InvalidApplicationSnapshot;
        const count = std.math.cast(usize, index - self.base_index) orelse return error.SnapshotTooLarge;
        if (count > limit / @sizeOf(Frame)) return error.SnapshotTooLarge;
        const bytes = try a.alloc(u8, count * @sizeOf(Frame));
        errdefer a.free(bytes);
        var buffer: [64 * 1024]u8 = undefined;
        var file_reader = self.file.reader(self.io, &buffer);
        const proof = if (self.archive != null and self.archive.?.layout != .full_prefix)
            try log.pinPrefixProof(a, index)
        else
            null;
        defer if (proof) |history| history.deinit(a);
        var reader: JournalReader = .{
            .reader = &file_reader.interface,
            .format = self.format,
            .tags = self.observer.compact_tags,
            .archive = self.archive,
            .group = self.group,
            .application = self.application,
            .base = self.base_index,
            .io = self.io,
            .proof = proof,
        };
        var remaining = bytes;
        while (remaining.len != 0) : (remaining = remaining[@sizeOf(Frame)..]) {
            remaining[0..@sizeOf(Frame)].* = reader.take() catch |err| return journalReadError(file_reader, err);
        }
        return bytes;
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

    /// The source must be immutable through validation and serialization.
    pub const SnapshotExpiry = struct {
        ptr: *const anyopaque,
        check: *const fn (*const anyopaque, u64, u64) anyerror!bool,

        pub fn fromLog(log: anytype) SnapshotExpiry {
            const Log = @typeInfo(@TypeOf(log)).pointer.child;
            const Adapter = struct {
                fn check(ptr: *const anyopaque, slot: u64, cut: u64) anyerror!bool {
                    const source: *const Log = @ptrCast(@alignCast(ptr));
                    return source.windowedOutcomeExpiredAt(slot, cut);
                }
            };
            return .{ .ptr = log, .check = Adapter.check };
        }
    };

    pub const SnapshotPrefix = struct {
        io: std.Io,
        file: std.Io.File,
        packed_len: usize,
        proof: PrefixProof,
        digest: [32]u8,
        format: JournalFormat = .legacy,
        tags: ?TagCodec = null,
        archive: ?Archive = null,
        group: u64 = 0,
        application: u64 = 0,
        expiry: ?SnapshotExpiry = null,

        pub fn writePackedTo(self: SnapshotPrefix, writer: *std.Io.Writer) !void {
            var buffer: [64 * 1024]u8 = undefined;
            var hash = std.crypto.hash.Blake3.init(.{});
            var file_reader = self.file.reader(self.io, &buffer);
            var reader: JournalReader = .{
                .reader = &file_reader.interface,
                .format = self.format,
                .tags = self.tags,
                .archive = self.archive,
                .group = self.group,
                .application = self.application,
                .base = self.proof.base.index,
                .io = self.io,
                .proof = self.proof,
            };
            var slot = self.proof.base.index;
            while (slot < self.proof.end.index) {
                slot += 1;
                const frame = reader.take() catch |err| return journalReadError(file_reader, err);
                hash.update(&frame);
                if (try frameExpiredAt(&frame, self.expiry, slot, self.proof.end.index)) {
                    try writer.writeByte(expired_marker);
                } else {
                    try writePackedOutcome(writer, &frame, frame[92]);
                }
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

    fn frameExpiredAt(frame: *const Frame, expiry: ?SnapshotExpiry, slot: u64, cut: u64) !bool {
        if (isExpired(frame)) return true;
        const source = expiry orelse return false;
        return source.check(source.ptr, slot, cut);
    }

    pub const PinnedPrefix = struct {
        alloc: std.mem.Allocator,
        io: std.Io,
        file: std.Io.File,
        group: u64,
        application: u64,
        proof: PrefixProof,
        rejection: *const fn ([]const u8) anyerror,
        format: JournalFormat = .legacy,
        tags: ?TagCodec = null,
        archive: ?Archive = null,

        pub fn deinit(self: PinnedPrefix) void {
            self.proof.deinit(self.alloc);
            if (self.archive) |archive| archive.file.close(self.io);
            self.file.close(self.io);
        }

        /// Validate the fixed prefix off the peer lock. Reconstruct the
        /// history commitment from the frame digests and pinned epochs. The
        /// verified terminal anchor binds every frame to the chosen history.
        pub fn validate(self: PinnedPrefix) !SnapshotPrefix {
            return self.validateWithExpiry(null);
        }

        pub fn validateWithExpiry(self: PinnedPrefix, expiry: ?SnapshotExpiry) !SnapshotPrefix {
            var buffer: [64 * 1024]u8 = undefined;
            var file_reader = self.file.reader(self.io, &buffer);
            var reader: JournalReader = .{
                .reader = &file_reader.interface,
                .format = self.format,
                .tags = self.tags,
                .archive = self.archive,
                .group = self.group,
                .application = self.application,
                .base = self.proof.base.index,
                .io = self.io,
                .proof = self.proof,
            };
            var digest = std.crypto.hash.Blake3.init(.{});
            var packed_len: usize = 0;
            var hash = self.proof.base.hash;
            var slot = self.proof.base.index;
            while (slot < self.proof.end.index) {
                slot += 1;
                const frame = reader.take() catch |err| return journalReadError(file_reader, err);
                if (!matchesScope(self.group, self.application, slot, &frame)) return error.InvalidApplicationResult;
                hash = reader.archive_hash orelse self.proof.extendAt(slot, hash, std.mem.readInt(u256, frame[28..60], .big));
                if (!std.mem.eql(u8, &hash, frame[60..92])) return error.WrongApplicationHistory;
                try requireKnownRejection(&frame, self.rejection);
                const expired = try frameExpiredAt(&frame, expiry, slot, self.proof.end.index);
                packed_len += if (expired or frame[92] == 0) 1 else @as(usize, frame[92]) + 2;
                digest.update(&frame);
            }
            if (!std.mem.eql(u8, &hash, &self.proof.end.hash)) return error.WrongApplicationHistory;
            var validated: [32]u8 = undefined;
            digest.final(&validated);
            return .{
                .io = self.io,
                .file = self.file,
                .packed_len = packed_len,
                .proof = self.proof,
                .digest = validated,
                .format = self.format,
                .tags = self.tags,
                .archive = self.archive,
                .group = self.group,
                .application = self.application,
                .expiry = expiry,
            };
        }
    };

    /// Pin the receipt inode and history proof while application is locked.
    /// Later appends are outside the pinned length.
    pub fn pinSnapshotPrefix(self: Results, a: std.mem.Allocator, dir: std.Io.Dir, log: anytype, index: u64) !PinnedPrefix {
        try self.requireScope(log);
        if (index < self.tailBase()) return error.InvalidApplicationResult;
        const file = try CheckpointFile.result.open(self.io, dir, filenameFor(self.format), .read_only);
        errdefer file.close(self.io);
        const archive: ?Archive = if (self.archive) |existing| .{
            .file = try CheckpointFile.result.open(self.io, dir, Archive.filename, .read_only),
            .index = existing.index,
            .layout = existing.layout,
            .scope = existing.scope,
            .sparse_tail_bytes = existing.sparse_tail_bytes,
        } else null;
        errdefer if (archive) |value| value.file.close(self.io);
        return .{
            .alloc = a,
            .io = self.io,
            .file = file,
            .group = self.group,
            .application = self.application,
            .proof = try log.pinPrefixProof(a, index),
            .rejection = self.observer.rejection,
            .format = self.format,
            .tags = self.observer.compact_tags,
            .archive = archive,
        };
    }

    const JournalReader = struct {
        const archive_buffer_len = 128 * Archive.Layout.full_prefix.recordLen();
        const blocks_per_read = archive_buffer_len / Archive.Block.max_bytes;

        reader: *std.Io.Reader,
        format: JournalFormat,
        tags: ?TagCodec,
        archive: ?Archive = null,
        group: u64 = 0,
        application: u64 = 0,
        base: u64 = 0,
        io: std.Io = undefined,
        archived_frames_read: u64 = 0,
        proof: ?PrefixProof = null,
        archive_hash: ?[32]u8 = null,
        archive_buffer: [archive_buffer_len]u8 = undefined,
        buffered_frames: usize = 0,
        next_frame: usize = 0,
        sparse_block: [Archive.Block.max_bytes]u8 = undefined,
        sparse_codes: [blocks_per_read * Archive.Block.capacity * 4]u8 = undefined,
        sparse_base: u64 = 0,
        sparse_next: usize = 0,
        sparse_len: usize = 0,

        fn take(self: *JournalReader) !Frame {
            if (self.archive) |archive| if (self.archived_frames_read < archive.index - self.base) {
                const record_len = archive.layout.recordLen();
                if (self.next_frame == self.buffered_frames) {
                    const first = self.base + self.archived_frames_read;
                    const remaining = archive.index - first;
                    self.next_frame = 0;
                    const limit = if (archive.layout.isBlocked()) blocks_per_read * Archive.Block.capacity else 128;
                    self.buffered_frames = @intCast(@min(limit, remaining));
                    const position = try archive.layout.length(self.base, first);
                    const end = try archive.layout.length(self.base, first + self.buffered_frames);
                    const buffer = self.archive_buffer[0..@intCast(end - position)];
                    if (try archive.file.readPositionalAll(self.io, buffer, position) != buffer.len)
                        return error.InvalidApplicationResultsLength;
                    if (archive.layout == .sparse_prefix) {
                        const last_start = ((self.buffered_frames - 1) / Archive.Block.capacity) * archive.layout.blockLength(Archive.Block.capacity);
                        const last = Archive.SparseCodes.fromBlock(buffer[last_start..]);
                        const code_end = try std.math.add(u64, last.offset, last.len);
                        self.sparse_base = try std.math.add(u64, self.sparse_base, self.sparse_next);
                        if (code_end < self.sparse_base or code_end - self.sparse_base > self.sparse_codes.len)
                            return error.InvalidApplicationResultsLength;
                        self.sparse_len = @intCast(code_end - self.sparse_base);
                        self.sparse_next = 0;
                        try archive.readSparseCodes(self.io, self.base, self.sparse_base, self.sparse_codes[0..self.sparse_len]);
                    }
                }
                const record = if (archive.layout.isBlocked()) blk: {
                    const block = self.next_frame / Archive.Block.capacity;
                    const within = self.next_frame % Archive.Block.capacity;
                    const start = block * archive.layout.blockLength(Archive.Block.capacity);
                    const count = @min(Archive.Block.capacity, self.buffered_frames - block * Archive.Block.capacity);
                    const encoded = self.archive_buffer[start..][0..archive.layout.blockLength(count)];
                    if (within == 0) {
                        const first = self.base + self.archived_frames_read;
                        if (archive.layout == .sparse_prefix) {
                            const range = Archive.SparseCodes.fromBlock(encoded);
                            if (range.offset != self.sparse_base + self.sparse_next) return error.InvalidApplicationResult;
                            if (range.len > self.sparse_len - self.sparse_next) return error.InvalidApplicationResultsLength;
                            const codes = self.sparse_codes[self.sparse_next..][0..range.len];
                            try archive.expandSparseBlock(self.base, first, count, encoded, codes, &self.sparse_block);
                            self.sparse_next += range.len;
                        } else {
                            try Archive.Block.verify(archive.scope, first, encoded);
                        }
                    }
                    const records = if (archive.layout == .sparse_prefix) &self.sparse_block else encoded;
                    break :blk records[Archive.Block.header_size + within * Archive.Block.record_size ..][0..Archive.Block.record_size];
                } else self.archive_buffer[self.next_frame * record_len ..][0..record_len];
                const index = self.base + self.archived_frames_read + 1;
                const hash = if (archive.layout != .full_prefix) blk: {
                    const proof = self.proof orelse return error.WrongApplicationHistory;
                    const prior = self.archive_hash orelse proof.base.hash;
                    self.archive_hash = proof.extendAt(index, prior, std.mem.readInt(u256, record[0..32], .big));
                    break :blk self.archive_hash;
                } else null;
                self.next_frame += 1;
                self.archived_frames_read += 1;
                return archive.decodeRecord(record, self.group, self.application, index, hash, self.tags);
            };
            self.archive_hash = null;
            return switch (self.format) {
                .legacy => blk: {
                    const frame = try self.reader.takeArray(@sizeOf(Frame));
                    if (!valid(frame)) return error.InvalidApplicationResult;
                    break :blk frame.*;
                },
                .compact => decodeCompact(try self.reader.takeArray(@sizeOf(CompactFrame)), self.tags),
            };
        }
    };

    fn journalReadError(reader: std.Io.File.Reader, err: anyerror) anyerror {
        return switch (err) {
            error.EndOfStream => error.InvalidApplicationResultsLength,
            error.ReadFailed => reader.err orelse err,
            else => err,
        };
    }

    /// Verify a stored package without opening or mutating a result journal.
    pub fn verifySnapshot(log: anytype, index: u64, bytes: []const u8, rejection: *const fn ([]const u8) anyerror) !void {
        var reader = std.Io.Reader.fixed(bytes);
        try verifySnapshotReader(log, index, bytes.len, &reader, rejection, null);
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
            .frames => try verifySnapshotReader(log, index, len, reader, rejection, null),
            .outcomes => try unpackSnapshot(log, index, len, reader, rejection, null),
        }
    }

    /// Fold the authenticated snapshot into an immutable prefix in the
    /// private generation. Its scoped header certifies the cut, and each
    /// record independently checks its position, decision, and outcome.
    pub fn stageArchive(log: anytype, index: u64, io: std.Io, dir: std.Io.Dir, source: std.Io.File, position: usize, len: usize, encoding: SnapshotEncoding, observer: Observer) !void {
        var input_buffer: [64 * 1024]u8 = undefined;
        var input = source.reader(io, &input_buffer);
        try input.seekTo(position);
        const file = try snapshot_files.create(io, dir, Archive.filename, .exclusive);
        defer file.close(io);
        writeArchive(log, index, io, file, &input.interface, len, encoding, observer, .sparse_prefix) catch |err|
            return journalReadError(input, err);
    }

    /// Build the archive before publishing the restored cursor. On recovery,
    /// a pending claim can replace an archive left by the same snapshot.
    pub fn installSnapshotArchive(self: *Results, dir: std.Io.Dir, log: anytype, index: u64, bytes: []const u8, encoding: SnapshotEncoding) !void {
        var atomic = try dir.createFileAtomic(self.io, Archive.filename, .{ .permissions = snapshot_files.permissions, .replace = true });
        defer atomic.deinit(self.io);
        var input = std.Io.Reader.fixed(bytes);
        try writeArchive(log, index, self.io, atomic.file, &input, bytes.len, encoding, self.observer, .sparse_prefix);
        try atomic.replace(self.io);
        const archive = try Archive.open(self.io, dir, log);
        errdefer archive.file.close(self.io);
        // A pending claim may have been written by a process that populated
        // the journal before archive installation was supported.
        try self.file.setLength(self.io, 0);
        try self.file.sync(self.io);
        self.archive = archive;
    }

    fn writeArchive(log: anytype, index: u64, io: std.Io, file: std.Io.File, input: *std.Io.Reader, len: usize, encoding: SnapshotEncoding, observer: Observer, layout: Archive.Layout) !void {
        const base = if (log.config.snapshot_base) |anchor| anchor.index else 0;
        if (index <= base or observer.compact_tags == null) return error.InvalidApplicationResult;
        var header: [Archive.header_size]u8 = undefined;
        header[0..4].* = layout.magic();
        std.mem.writeInt(u64, header[4..12], log.config.group, .little);
        std.mem.writeInt(u64, header[12..20], log.config.application, .little);
        std.mem.writeInt(u64, header[20..28], base, .little);
        std.mem.writeInt(u64, header[28..36], index, .little);
        header[36..68].* = try log.prefixHash(index);
        std.crypto.hash.Blake3.hash(header[0..68], header[68..100], .{});
        var output_buffer: [64 * 1024]u8 = undefined;
        var output = file.writer(io, &output_buffer);
        const block_end = try layout.length(base, index);
        var code_buffer: [16 * 1024]u8 = undefined;
        var codes = file.writer(io, &code_buffer);
        if (layout == .sparse_prefix) try codes.seekTo(block_end);
        var block: Archive.Block.Writer = .{
            .scope = header[68..100].*,
            .first = base,
            .codes = if (layout == .sparse_prefix) &codes.interface else null,
        };
        const writer: JournalWriter = .{
            .writer = &output.interface,
            .format = .compact,
            .tags = observer.compact_tags,
            .archive = layout,
            .block = if (layout.isBlocked()) &block else null,
        };
        output.interface.writeAll(&header) catch |err| return output.err orelse err;
        (switch (encoding) {
            .frames => verifySnapshotReader(log, index, len, input, observer.rejection, writer),
            .outcomes => unpackSnapshot(log, index, len, input, observer.rejection, writer),
        }) catch |err| switch (err) {
            error.WriteFailed => return output.err orelse (codes.err orelse err),
            else => return err,
        };
        if (writer.block) |buffered| buffered.flush(writer.writer) catch |err| return output.err orelse (codes.err orelse err);
        output.interface.flush() catch |err| return output.err orelse err;
        if (layout == .sparse_prefix) codes.interface.flush() catch |err| return codes.err orelse err;
        if (try file.length(io) != try std.math.add(u64, block_end, block.code_bytes)) return error.InvalidApplicationResultsLength;
        try file.sync(io);
    }

    pub const Archive = struct {
        pub const filename = "quepaxa-results-prefix.v1";
        const header_size = 100;
        file: std.Io.File,
        index: u64,
        layout: Layout,
        scope: [32]u8,
        sparse_tail_bytes: u64 = 0,

        const Layout = enum {
            full_prefix,
            derived_prefix,
            blocked_prefix,
            sparse_prefix,

            fn isBlocked(self: Layout) bool {
                return self == .blocked_prefix or self == .sparse_prefix;
            }

            fn blockOverhead(self: Layout) usize {
                const header: usize = if (self == .sparse_prefix) Block.sparse_header_size else Block.header_size;
                return header + Block.tag_size;
            }

            fn blockLength(self: Layout, count: usize) usize {
                return self.blockOverhead() + count * self.recordLen();
            }

            fn magic(self: Layout) [4]u8 {
                return switch (self) {
                    .full_prefix => "QRA1".*,
                    .derived_prefix => "QRA2".*,
                    .blocked_prefix => "QRA3".*,
                    .sparse_prefix => "QRA4".*,
                };
            }

            fn recordLen(self: Layout) usize {
                return switch (self) {
                    .full_prefix => 84,
                    .derived_prefix => 52,
                    .blocked_prefix => Block.record_size,
                    .sparse_prefix => 32,
                };
            }

            fn length(self: Layout, base: u64, end: u64) !u64 {
                const records = end - base;
                const bytes = try std.math.mul(u64, records, self.recordLen());
                if (!self.isBlocked()) return std.math.add(u64, header_size, bytes);
                const blocks = records / Block.capacity + @intFromBool(records % Block.capacity != 0);
                const overhead = try std.math.mul(u64, blocks, self.blockOverhead());
                return std.math.add(u64, header_size, try std.math.add(u64, bytes, overhead));
            }
        };

        /// Each block stores the predecessor prefix and first epoch. An epoch
        /// can advance by one at a slot boundary in an inherited history.
        /// This preserves independent prefix verification for random retries.
        const Block = struct {
            const capacity = 16;
            const record_size = 36;
            const header_size = 42;
            // Two bitsets mark rejections and expiry. The offset addresses
            // only nonzero rejection codes after the fixed history blocks.
            const sparse_header_size = 54;
            const tag_size = 32;
            const max_bytes = Block.header_size + capacity * record_size + tag_size;

            fn encodedLen(count: usize) usize {
                return Block.header_size + count * record_size + tag_size;
            }

            fn verify(scope: [32]u8, first: u64, bytes: []const u8) !void {
                const end = bytes.len - tag_size;
                if (!std.mem.eql(u8, bytes[end..], &tag(scope, first, bytes[0..end], &.{})))
                    return error.InvalidApplicationResult;
            }

            fn tag(scope: [32]u8, first: u64, payload: []const u8, codes: []const u8) [tag_size]u8 {
                var hash = std.crypto.hash.Blake3.init(.{});
                hash.update("antfly/quepaxa/result-archive-block/v1");
                hash.update(&scope);
                var index: [8]u8 = undefined;
                std.mem.writeInt(u64, &index, first, .little);
                hash.update(&index);
                hash.update(payload);
                hash.update(codes);
                var digest: [tag_size]u8 = undefined;
                hash.final(&digest);
                return digest;
            }

            const Writer = struct {
                scope: [32]u8,
                first: u64,
                count: usize = 0,
                epoch: u64 = 0,
                cuts: u16 = 0,
                buffer: [max_bytes]u8 = undefined,
                codes: ?*std.Io.Writer = null,
                code_bytes: u64 = 0,

                fn append(self: *Writer, output: *std.Io.Writer, value: u256, code: u32, epoch: u64, prior: [32]u8) !void {
                    if (self.count == 0) {
                        self.buffer[0..32].* = prior;
                        std.mem.writeInt(u64, self.buffer[32..40], epoch, .little);
                        self.cuts = 0;
                    } else if (self.epoch != epoch) {
                        if (epoch == 0 or self.epoch != epoch - 1) return error.WrongApplicationHistory;
                        self.cuts |= @as(u16, 1) << @intCast(self.count);
                    }
                    self.epoch = epoch;
                    const record = self.buffer[Block.header_size + self.count * record_size ..][0..record_size];
                    std.mem.writeInt(u256, record[0..32], value, .big);
                    std.mem.writeInt(u32, record[32..36], code, .little);
                    self.count += 1;
                    if (self.count == capacity) try self.flush(output);
                }

                fn flush(self: *Writer, output: *std.Io.Writer) !void {
                    if (self.count == 0) return;
                    std.mem.writeInt(u16, self.buffer[40..42], self.cuts, .little);
                    if (self.codes) |codes| {
                        try self.flushSparse(output, codes);
                    } else {
                        const end = Block.header_size + self.count * record_size;
                        self.buffer[end..][0..tag_size].* = tag(self.scope, self.first, self.buffer[0..end], &.{});
                        try output.writeAll(self.buffer[0 .. end + tag_size]);
                    }
                    self.first += self.count;
                    self.count = 0;
                }

                fn flushSparse(self: *Writer, output: *std.Io.Writer, codes: *std.Io.Writer) !void {
                    var scratch: [max_bytes]u8 = undefined;
                    var encoded_codes: [capacity * 4]u8 = undefined;
                    var rejected: u16 = 0;
                    var expired: u16 = 0;
                    var code_len: usize = 0;
                    scratch[0..Block.header_size].* = self.buffer[0..Block.header_size].*;
                    for (0..self.count) |slot| {
                        const record = self.buffer[Block.header_size + slot * record_size ..][0..record_size];
                        scratch[sparse_header_size + slot * 32 ..][0..32].* = record[0..32].*;
                        const code = std.mem.readInt(u32, record[32..36], .little);
                        const bit = @as(u16, 1) << @intCast(slot);
                        if (code == expired_code) {
                            expired |= bit;
                        } else if (code != 0) {
                            rejected |= bit;
                            encoded_codes[code_len..][0..4].* = record[32..36].*;
                            code_len += 4;
                        }
                    }
                    std.mem.writeInt(u16, scratch[42..44], rejected, .little);
                    std.mem.writeInt(u16, scratch[44..46], expired, .little);
                    std.mem.writeInt(u64, scratch[46..54], self.code_bytes, .little);
                    const end = sparse_header_size + self.count * 32;
                    const code_slice = encoded_codes[0..code_len];
                    scratch[end..][0..tag_size].* = tag(self.scope, self.first, scratch[0..end], code_slice);
                    try output.writeAll(scratch[0 .. end + tag_size]);
                    try codes.writeAll(code_slice);
                    self.code_bytes = try std.math.add(u64, self.code_bytes, code_len);
                }
            };
        };

        pub fn open(io: std.Io, dir: std.Io.Dir, log: anytype) !Archive {
            const file = try CheckpointFile.result.open(io, dir, Archive.filename, .read_only);
            errdefer file.close(io);
            var header: [header_size]u8 = undefined;
            if (try file.readPositionalAll(io, &header, 0) != header.len) return error.InvalidApplicationResult;
            const layout: Layout = if (std.mem.eql(u8, header[0..4], "QRA4"))
                .sparse_prefix
            else if (std.mem.eql(u8, header[0..4], "QRA3"))
                .blocked_prefix
            else if (std.mem.eql(u8, header[0..4], "QRA2"))
                .derived_prefix
            else if (std.mem.eql(u8, header[0..4], "QRA1"))
                .full_prefix
            else
                return error.InvalidApplicationResult;
            var checksum: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(header[0..68], &checksum, .{});
            if (!std.mem.eql(u8, &checksum, header[68..100])) return error.InvalidApplicationResult;
            const base = if (log.config.snapshot_base) |anchor| anchor.index else 0;
            const index = std.mem.readInt(u64, header[28..36], .little);
            if (std.mem.readInt(u64, header[4..12], .little) != log.config.group or
                std.mem.readInt(u64, header[12..20], .little) != log.config.application or
                std.mem.readInt(u64, header[20..28], .little) != base or index <= base or
                !std.mem.eql(u8, header[36..68], &try log.prefixHash(index))) return error.WrongApplicationHistory;
            const expected = try layout.length(base, index);
            const actual = try file.length(io);
            if (actual < expected) return error.InvalidApplicationResultsLength;
            const tail = actual - expected;
            if (if (layout == .sparse_prefix) tail % 4 != 0 or tail / 4 > index - base else tail != 0)
                return error.InvalidApplicationResultsLength;
            const archive: Archive = .{ .file = file, .index = index, .layout = layout, .scope = checksum, .sparse_tail_bytes = tail };
            if (layout == .sparse_prefix) {
                // The last block certifies the exact end of the code stream.
                // Reject a partial or extra code even when recovery has a
                // newer journal entry and will read that entry first.
                const last = index - 1 - (index - base - 1) % Block.capacity;
                var block: [Block.max_bytes]u8 = undefined;
                _ = try archive.readBlock(io, base, last, &block);
            }
            return archive;
        }

        pub fn reuse(io: std.Io, source: std.Io.Dir, target: std.Io.Dir) !void {
            try snapshot_files.retain(io, source, Archive.filename, target, Archive.filename);
        }

        const SparseCodes = struct {
            offset: u64,
            len: usize,

            fn fromBlock(block: []const u8) SparseCodes {
                const rejected = std.mem.readInt(u16, block[42..44], .little);
                return .{
                    .offset = std.mem.readInt(u64, block[46..54], .little),
                    .len = @as(usize, @popCount(rejected)) * 4,
                };
            }
        };

        fn readSparseCodes(self: Archive, io: std.Io, base: u64, offset_bytes: u64, codes: []u8) !void {
            if (offset_bytes % 4 != 0 or offset_bytes > self.sparse_tail_bytes or codes.len > self.sparse_tail_bytes - offset_bytes)
                return error.InvalidApplicationResultsLength;
            if (codes.len == 0) return;
            const start = try std.math.add(u64, try self.layout.length(base, self.index), offset_bytes);
            if (try self.file.readPositionalAll(io, codes, start) != codes.len) return error.InvalidApplicationResultsLength;
        }

        fn expandSparseBlock(self: Archive, base: u64, first: u64, count: usize, packed_bytes: []const u8, codes: []const u8, expanded: []u8) !void {
            const rejected = std.mem.readInt(u16, packed_bytes[42..44], .little);
            const expired = std.mem.readInt(u16, packed_bytes[44..46], .little);
            const active = @as(u16, std.math.maxInt(u16)) >> @as(u4, @intCast(Block.capacity - count));
            if ((rejected & expired) != 0 or ((rejected | expired) & ~active) != 0) return error.InvalidApplicationResult;
            const range = SparseCodes.fromBlock(packed_bytes);
            if ((first == base and range.offset != 0) or range.len != codes.len or
                (first + count == self.index and range.offset + range.len != self.sparse_tail_bytes))
                return error.InvalidApplicationResultsLength;
            const end = packed_bytes.len - Block.tag_size;
            if (!std.mem.eql(u8, packed_bytes[end..], &Block.tag(self.scope, first, packed_bytes[0..end], codes)))
                return error.InvalidApplicationResult;
            expanded[0..Block.header_size].* = packed_bytes[0..Block.header_size].*;
            var cursor: usize = 0;
            for (0..count) |slot| {
                const bit = @as(u16, 1) << @intCast(slot);
                const record = expanded[Block.header_size + slot * Block.record_size ..][0..Block.record_size];
                record[0..32].* = packed_bytes[Block.sparse_header_size + slot * 32 ..][0..32].*;
                const code = if (expired & bit != 0) expired_code else if (rejected & bit != 0) code: {
                    const value = std.mem.readInt(u32, codes[cursor..][0..4], .little);
                    if (value == 0 or value == expired_code) return error.InvalidApplicationResult;
                    cursor += 4;
                    break :code value;
                } else 0;
                std.mem.writeInt(u32, record[32..36], code, .little);
            }
        }

        fn readBlock(self: Archive, io: std.Io, base: u64, first: u64, buffer: []u8) ![]const u8 {
            const count: usize = @intCast(@min(Block.capacity, self.index - first));
            var encoded: [Block.max_bytes]u8 = undefined;
            const bytes = encoded[0..self.layout.blockLength(count)];
            if (try self.file.readPositionalAll(io, bytes, try self.layout.length(base, first)) != bytes.len)
                return error.InvalidApplicationResultsLength;
            const expanded = buffer[0 .. Block.encodedLen(count) - Block.tag_size];
            if (self.layout == .sparse_prefix) {
                const range = SparseCodes.fromBlock(bytes);
                var codes: [Block.capacity * 4]u8 = undefined;
                try self.readSparseCodes(io, base, range.offset, codes[0..range.len]);
                try self.expandSparseBlock(base, first, count, bytes, codes[0..range.len], expanded);
            } else {
                try Block.verify(self.scope, first, bytes);
                @memcpy(expanded, bytes[0..expanded.len]);
            }
            return expanded;
        }

        fn read(self: Archive, io: std.Io, group: u64, application: u64, base: u64, index: u64, hash: [32]u8, tags: ?TagCodec) !Frame {
            if (index <= base or index > self.index) return error.InvalidApplicationResult;
            if (self.layout.isBlocked()) {
                const within: usize = @intCast((index - base - 1) % Block.capacity);
                const first = index - within - 1;
                var buffer: [Block.max_bytes]u8 = undefined;
                const bytes = try self.readBlock(io, base, first, &buffer);
                var prefix: [32]u8 = bytes[0..32].*;
                var epoch = std.mem.readInt(u64, bytes[32..40], .little);
                const cuts = std.mem.readInt(u16, bytes[40..42], .little);
                for (0..within + 1) |slot| {
                    epoch = try std.math.add(u64, epoch, (cuts >> @as(u4, @intCast(slot))) & 1);
                    const record = bytes[Block.header_size + slot * Block.record_size ..][0..Block.record_size];
                    prefix = membership.extend(prefix, epoch, std.mem.readInt(u256, record[0..32], .big));
                    if (slot == within) {
                        if (!std.mem.eql(u8, &prefix, &hash)) return error.WrongApplicationHistory;
                        return self.decodeRecord(record, group, application, index, prefix, tags);
                    }
                }
                unreachable;
            }
            var buffer: [Layout.full_prefix.recordLen()]u8 = undefined;
            const record = buffer[0..self.layout.recordLen()];
            if (try self.file.readPositionalAll(io, record, try self.layout.length(base, index - 1)) != record.len)
                return error.InvalidApplicationResultsLength;
            return self.decodeRecord(record, group, application, index, hash, tags);
        }

        fn decodeRecord(self: Archive, record: []const u8, group: u64, application: u64, index: u64, hash: ?[32]u8, tags: ?TagCodec) !Frame {
            var compact: CompactFrame = undefined;
            compact[0..4].* = "QOR2".*;
            std.mem.writeInt(u64, compact[4..12], group, .little);
            std.mem.writeInt(u64, compact[12..20], application, .little);
            std.mem.writeInt(u64, compact[20..28], index, .little);
            compact[28..60].* = record[0..32].*;
            compact[60..92].* = switch (self.layout) {
                .full_prefix => record[32..64].*,
                .derived_prefix, .blocked_prefix, .sparse_prefix => hash orelse return error.WrongApplicationHistory,
            };
            if (self.layout.isBlocked()) {
                compact[92..96].* = record[32..36].*;
                return decodeCompactBody(&compact, tags);
            }
            const observation = record[record.len - 20 ..];
            compact[92..96].* = observation[0..4].*;
            std.crypto.hash.Blake3.hash(compact[0..96], compact[96..128], .{});
            if (!std.mem.eql(u8, compact[96..112], observation[4..20])) return error.InvalidApplicationResult;
            return decodeCompactBody(&compact, tags);
        }
    };

    pub fn validateEncodedPrefix(self: Results, log: anytype, index: u64, bytes: []const u8, encoding: SnapshotEncoding) !void {
        try self.requireScope(log);
        var reader = std.Io.Reader.fixed(bytes);
        try verifyEncodedReader(log, index, bytes.len, &reader, encoding, self.observer.rejection);
    }

    /// The pending snapshot claim fences concurrent access to this journal.
    /// Rebuild the original frames from the independently verified log.
    pub fn installSnapshotPrefix(self: Results, log: anytype, index: u64, bytes: []const u8, encoding: SnapshotEncoding) !void {
        if (encoding == .frames and self.format == .legacy) {
            try self.file.writePositionalAll(self.io, bytes, 0);
        } else {
            var reader = std.Io.Reader.fixed(bytes);
            var buffer: [64 * 1024]u8 = undefined;
            var writer = self.file.writer(self.io, &buffer);
            const target: JournalWriter = .{ .writer = &writer.interface, .format = self.format, .tags = self.observer.compact_tags };
            switch (encoding) {
                .frames => {
                    var source: JournalReader = .{ .reader = &reader, .format = .legacy, .tags = null };
                    var slot = self.base_index;
                    while (slot < index) : (slot += 1) {
                        const frame = try source.take();
                        target.write(&frame) catch |err| return writer.err orelse err;
                    }
                },
                .outcomes => unpackSnapshot(log, index, bytes.len, &reader, self.observer.rejection, target) catch |err| return writer.err orelse err,
            }
            writer.interface.flush() catch |err| return writer.err orelse err;
        }
        try self.file.setLength(self.io, try self.endOffset(index));
        try self.file.sync(self.io);
    }

    const JournalWriter = struct {
        writer: *std.Io.Writer,
        format: JournalFormat,
        tags: ?TagCodec,
        archive: ?Archive.Layout = null,
        block: ?*Archive.Block.Writer = null,

        fn writeOutcome(self: JournalWriter, group: u64, application: u64, index: u64, value: u256, hash: [32]u8, observation: Observation, epoch: u64, prior: [32]u8) !void {
            if (self.block) |block|
                return block.append(self.writer, value, try compactCode(observation, self.tags), epoch, prior);
            switch (self.format) {
                .legacy => try self.writer.writeAll(&try encodeFrame(group, application, index, value, hash, observation)),
                .compact => try self.writeCompact(&try encodeCompactOutcome(group, application, index, value, hash, observation, self.tags)),
            }
        }

        fn write(self: JournalWriter, frame: *const Frame) !void {
            switch (self.format) {
                .legacy => try self.writer.writeAll(frame),
                .compact => try self.writeCompact(&try encodeCompact(frame, self.tags)),
            }
        }

        fn writeCompact(self: JournalWriter, compact: *const CompactFrame) !void {
            switch (self.archive orelse return self.writer.writeAll(compact)) {
                .full_prefix => try self.writer.writeAll(compact[28..112]),
                .derived_prefix => {
                    // Keep the checksum over the original full frame.
                    // The reader supplies the prefix from the consensus history.
                    try self.writer.writeAll(compact[28..60]);
                    try self.writer.writeAll(compact[92..112]);
                },
                .blocked_prefix, .sparse_prefix => unreachable,
            }
        }
    };

    fn unpackSnapshot(log: anytype, index: u64, len: usize, reader: *std.Io.Reader, rejection: *const fn ([]const u8) anyerror, writer: ?JournalWriter) !void {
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
                expired_marker => .{ .expired = true },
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
            try restoreVerifiedOutcome(log, index, slot, hash, committed, observation, writer);
            hash = committed.hash;
        }
        if (remaining != 0) return error.InvalidApplicationResultsLength;
        if (!std.mem.eql(u8, &hash, &try log.prefixHash(index))) return error.WrongApplicationHistory;
    }

    fn requireKnownRejection(frame: *const Frame, rejection: *const fn ([]const u8) anyerror) !void {
        if (frame[92] != 0 and rejection(frame[93..][0..frame[92]]) == error.UnsupportedApplicationResult)
            return error.UnsupportedApplicationResult;
    }

    fn verifySnapshotReader(log: anytype, index: u64, len: usize, reader: *std.Io.Reader, rejection: *const fn ([]const u8) anyerror, writer: ?JournalWriter) !void {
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
            try restoreVerifiedOutcome(log, index, slot, hash, committed, frameObservation(frame), writer);
            hash = committed.hash;
        }
        if (!std.mem.eql(u8, &hash, &try log.prefixHash(index))) return error.WrongApplicationHistory;
    }

    fn restoreVerifiedOutcome(log: anytype, cut: u64, slot: u64, prior: [32]u8, committed: anytype, observation: Observation, writer: ?JournalWriter) !void {
        const pruning = if (writer) |out| out.block != null else false;
        const expired = (pruning or observation.expired) and try log.windowedOutcomeExpiredAt(slot, cut);
        if (observation.expired and !expired) return error.InvalidApplicationResult;
        if (writer) |out| try out.writeOutcome(
            log.config.group,
            log.config.application,
            slot,
            committed.value,
            committed.hash,
            if (expired) .{ .expired = true } else observation,
            committed.epoch,
            prior,
        );
    }

    pub fn outcome(self: Results, index: u64, value: u256, hash: [32]u8) !@import("../common/replicated_write.zig").CommandResult {
        var frame: Frame = undefined;
        try self.read(index, hash, &frame);
        if (std.mem.readInt(u256, frame[28..60], .big) != value) return error.WrongApplicationResult;
        if (!std.mem.eql(u8, frame[60..92], &hash)) return error.WrongApplicationHistory;
        if (isExpired(&frame)) return error.RequestExpired;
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
        if (!try self.readAt(try self.offset(index), &frame)) return false;
        if (!self.matches(index, &frame) or std.mem.readInt(u256, frame[28..60], .big) != value or
            !std.mem.eql(u8, frame[60..92], &hash)) return error.WrongApplicationHistory;
        try self.file.sync(self.io);
        return true;
    }

    fn encodeFrame(group: u64, application: u64, index: u64, value: u256, hash: [32]u8, result: Observation) !Frame {
        var frame = try buildFrame(group, application, index, value, hash, result);
        std.crypto.hash.Blake3.hash(frame[0..224], frame[224..], .{});
        return frame;
    }

    fn buildFrame(group: u64, application: u64, index: u64, value: u256, hash: [32]u8, result: Observation) !Frame {
        var frame: Frame = @splat(0);
        if (result.expired and (result.rejection != null or result.primary_effect_absent)) return error.InvalidApplicationResult;
        frame[0..4].* = if (result.expired) "QOX1".* else "QOR1".*;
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
        return frame;
    }

    fn frameObservation(frame: *const Frame) Observation {
        if (isExpired(frame)) return .{ .expired = true };
        const len = frame[92];
        if (len == 0) return .{};
        return .{
            .rejection = frame[93..][0..len],
            .primary_effect_absent = len < tag_max and frame[primary_effect_absent_offset] == 1,
        };
    }

    fn compactCode(result: Observation, tags: ?TagCodec) !u32 {
        if (result.expired) {
            if (result.rejection != null or result.primary_effect_absent) return error.InvalidApplicationResult;
            return expired_code;
        }
        const tag = result.rejection orelse return 0;
        if (tag.len == 0 or tag.len > tag_max) return error.InvalidApplicationResult;
        const codec = tags orelse return error.UnsupportedApplicationResult;
        const id = codec.encode(tag) orelse return error.UnsupportedApplicationResult;
        const absent = result.primary_effect_absent and tag.len < tag_max;
        return @as(u32, id) | (@as(u32, @intFromBool(absent)) << 31);
    }

    fn finishCompact(frame: *CompactFrame, code: u32) void {
        std.mem.writeInt(u32, frame[92..96], code, .little);
        std.crypto.hash.Blake3.hash(frame[0..96], frame[96..128], .{});
    }

    // A stable tag ID and effect flag replace the legacy padded tag area.
    fn encodeCompact(frame: *const Frame, tags: ?TagCodec) !CompactFrame {
        var compact: CompactFrame = undefined;
        compact[0..4].* = "QOR2".*;
        compact[4..92].* = frame[4..92].*;
        finishCompact(&compact, try compactCode(frameObservation(frame), tags));
        return compact;
    }

    fn encodeCompactOutcome(group: u64, application: u64, index: u64, value: u256, hash: [32]u8, observation: Observation, tags: ?TagCodec) !CompactFrame {
        var compact: CompactFrame = undefined;
        compact[0..4].* = "QOR2".*;
        std.mem.writeInt(u64, compact[4..12], group, .little);
        std.mem.writeInt(u64, compact[12..20], application, .little);
        std.mem.writeInt(u64, compact[20..28], index, .little);
        std.mem.writeInt(u256, compact[28..60], value, .big);
        compact[60..92].* = hash;
        finishCompact(&compact, try compactCode(observation, tags));
        return compact;
    }

    fn decodeCompact(compact: *const CompactFrame, tags: ?TagCodec) !Frame {
        var sum: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(compact[0..96], &sum, .{});
        if (!std.mem.eql(u8, &sum, compact[96..]) or !std.mem.eql(u8, compact[0..4], "QOR2")) return error.InvalidApplicationResult;
        return decodeCompactBody(compact, tags);
    }

    fn decodeCompactBody(compact: *const CompactFrame, tags: ?TagCodec) !Frame {
        const code = std.mem.readInt(u32, compact[92..96], .little);
        const id: u31 = @truncate(code);
        const observation: Observation = if (code == expired_code) .{ .expired = true } else if (code == 0) .{} else blk: {
            if (id == 0) return error.InvalidApplicationResult;
            const codec = tags orelse return error.UnsupportedApplicationResult;
            break :blk .{ .rejection = codec.decode(id) orelse return error.UnsupportedApplicationResult, .primary_effect_absent = code >> 31 == 1 };
        };
        return encodeFrame(
            std.mem.readInt(u64, compact[4..12], .little),
            std.mem.readInt(u64, compact[12..20], .little),
            std.mem.readInt(u64, compact[20..28], .little),
            std.mem.readInt(u256, compact[28..60], .big),
            compact[60..92].*,
            observation,
        );
    }

    pub const PendingFrame = union(JournalFormat) {
        legacy: Frame,
        compact: CompactFrame,

        pub fn bytes(self: *const PendingFrame) []const u8 {
            return switch (self.*) {
                inline else => |*frame| frame,
            };
        }
    };

    pub fn encodeAppend(self: Results, index: u64, value: u256, hash: [32]u8, result: Observation) !PendingFrame {
        if (result.expired) return error.InvalidApplicationResult;
        return switch (self.format) {
            .legacy => .{ .legacy = try encodeFrame(self.group, self.application, index, value, hash, result) },
            .compact => .{ .compact = try encodeCompactOutcome(self.group, self.application, index, value, hash, result, self.observer.compact_tags) },
        };
    }

    pub fn writeAppend(self: Results, index: u64, frame: *const PendingFrame) !void {
        std.debug.assert(std.meta.activeTag(frame.*) == self.format);
        try self.file.writePositionalAll(self.io, frame.bytes(), try self.offset(index));
        try self.file.sync(self.io);
    }

    pub fn append(self: Results, index: u64, value: u256, hash: [32]u8, result: Observation) !void {
        const frame = try self.encodeAppend(index, value, hash, result);
        try self.writeAppend(index, &frame);
    }
};

test "packed receipt snapshots reconstruct original success and rejection outcomes" {
    const Log = struct {
        config: struct { group: u64 = 7, application: u64 = 8, snapshot_base: ?struct { index: u64 } = .{ .index = 4 } } = .{},
        expire_slot: ?u64 = null,

        fn prefixHash(self: @This(), index: u64) ![32]u8 {
            var hash: [32]u8 = @splat(4);
            var slot: u64 = 4;
            while (slot < index) {
                slot += 1;
                hash = (try self.extendCommittedPrefix(slot, hash)).hash;
            }
            return hash;
        }

        fn extendCommittedPrefix(_: @This(), index: u64, prior: [32]u8) !struct { value: u256, hash: [32]u8, epoch: u64 } {
            const epoch: u64 = if (index <= 5) 1 else 2;
            return .{ .value = index * 2, .hash = membership.extend(prior, epoch, index * 2), .epoch = epoch };
        }

        fn windowedOutcomeExpiredAt(self: @This(), slot: u64, cut: u64) !bool {
            return self.expire_slot == slot and cut >= 7;
        }

        fn pinPrefixProof(self: @This(), a: std.mem.Allocator, index: u64) !PrefixProof {
            return .{
                .base = .{ .index = 4, .hash = try self.prefixHash(4) },
                .end = .{ .index = index, .hash = try self.prefixHash(index) },
                .current_epoch = 2,
                .parent_index = 5,
                .inherited_cuts = try a.dupe(u64, &.{5}),
            };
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
    try Results.unpackSnapshot(log, 7, encoded.len, &packed_reader, Log.rejection, .{ .writer = &writer, .format = .legacy, .tags = null });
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

    const tags = TagCodec.fromEnum(enum { Conflict });
    const expanded = TagCodec.fromEnum(enum { Busy, Conflict, Timeout });
    try std.testing.expectEqual(@as(?u31, 0x340cfff9), tags.encode("Conflict"));
    try std.testing.expectEqual(tags.encode("Conflict"), expanded.encode("Conflict"));
    try std.testing.expectEqualStrings("Conflict", expanded.decode(0x340cfff9).?);
    try std.testing.expectEqual(null, tags.encode("Busy"));
    try std.testing.expectEqual(null, expanded.decode(0));
    const compact_file = try dir.dir.createFile(io, "compact", .{ .read = true });
    defer compact_file.close(io);
    var compact_buffer: [128]u8 = undefined;
    var compact_file_writer = compact_file.writer(io, &compact_buffer);
    const compact_writer: Results.JournalWriter = .{ .writer = &compact_file_writer.interface, .format = .compact, .tags = tags };
    for (0..3) |i| try compact_writer.write(original[i * 256 ..][0..256]);
    try compact_file_writer.interface.flush();
    try std.testing.expectEqual(384, try compact_file.length(io));
    const ObserverStub = struct {
        fn apply(_: *anyopaque, _: raft.runtime.storage_iface.StateMachine, _: u64, _: raft.core.Entry) anyerror!Observation {
            unreachable;
        }
    };
    var context: u8 = 0;
    const compact_results: Results = .{
        .io = io,
        .file = compact_file,
        .observer = .{ .ptr = &context, .native_policy = .allow_native, .apply = ObserverStub.apply, .rejection = Log.rejection, .compact_tags = tags },
        .group = 7,
        .application = 8,
        .base_index = 4,
        .format = .compact,
    };
    try std.testing.expectError(error.InvalidApplicationResult, compact_results.encodeAppend(5, 10, try log.prefixHash(5), .{ .expired = true }));
    var expected_compact: [384]u8 = undefined;
    try std.testing.expectEqual(expected_compact.len, try compact_file.readPositionalAll(io, &expected_compact, 0));
    try compact_results.append(5, 10, try log.prefixHash(5), .{});
    try compact_results.append(6, 12, try log.prefixHash(6), .{ .rejection = "Conflict" });
    try compact_results.append(7, 14, try log.prefixHash(7), .{ .rejection = "Conflict", .primary_effect_absent = true });
    var direct_compact: @TypeOf(expected_compact) = undefined;
    try std.testing.expectEqual(direct_compact.len, try compact_file.readPositionalAll(io, &direct_compact, 0));
    try std.testing.expectEqualSlices(u8, &expected_compact, &direct_compact);
    try std.testing.expect((try compact_results.outcome(7, 14, try log.prefixHash(7))).primary_effect_absent);
    try std.testing.expectError(error.WrongApplicationResult, compact_results.outcome(7, 13, try log.prefixHash(7)));
    try std.testing.expectError(error.WrongApplicationHistory, compact_results.outcome(7, 14, try log.prefixHash(6)));
    try std.testing.expect(try compact_results.recover(log, 6, try log.prefixHash(6)));
    try std.testing.expect(try compact_results.recoverRecord(7, 14, try log.prefixHash(7)));
    try std.testing.expect(!(try compact_results.recover(log, 7, try log.prefixHash(7))));
    const allocator_bytes = try compact_results.readLegacyPrefix(std.testing.allocator, log, 7, original.len);
    defer std.testing.allocator.free(allocator_bytes);
    try std.testing.expectEqualSlices(u8, &original, allocator_bytes);

    packed_buffer[0] = 0;
    const packed_file = try dir.dir.createFile(io, "packed", .{ .read = true });
    defer packed_file.close(io);
    try packed_file.writePositionalAll(io, &packed_buffer, 0);
    try Results.stageArchive(log, 7, io, dir.dir, packed_file, 0, packed_buffer.len, .outcomes, compact_results.observer);
    const archive = try Results.Archive.open(io, dir.dir, log);
    defer archive.file.close(io);
    const tail_file = try dir.dir.createFile(io, "tail", .{ .read = true });
    defer tail_file.close(io);
    var rotated = compact_results;
    rotated.file = tail_file;
    rotated.archive = archive;
    try std.testing.expectEqual(.sparse_prefix, archive.layout);
    try std.testing.expectEqual(100 + 54 + 3 * 32 + 32 + 2 * 4, try archive.file.length(io));
    // The compact archive is identical whether its source is a packed
    // outcome stream or the original checksummed journal frames.
    const framed_archive = try dir.dir.createFile(io, "framed-archive", .{ .read = true });
    defer framed_archive.close(io);
    var framed_input = std.Io.Reader.fixed(&original);
    try Results.writeArchive(log, 7, io, framed_archive, &framed_input, original.len, .frames, compact_results.observer, .sparse_prefix);
    var archived_bytes: [100 + 54 + 3 * 32 + 32 + 2 * 4]u8 = undefined;
    var framed_bytes: @TypeOf(archived_bytes) = undefined;
    try std.testing.expectEqual(archived_bytes.len, try archive.file.readPositionalAll(io, &archived_bytes, 0));
    try std.testing.expectEqual(framed_bytes.len, try framed_archive.readPositionalAll(io, &framed_bytes, 0));
    try std.testing.expectEqualSlices(u8, &archived_bytes, &framed_bytes);
    try std.testing.expect(!(try rotated.recover(log, 7, try log.prefixHash(7))));
    try std.testing.expect((try rotated.outcome(7, 14, try log.prefixHash(7))).primary_effect_absent);
    try std.testing.expectError(error.WrongApplicationHistory, rotated.outcome(7, 14, try log.prefixHash(6)));
    try rotated.append(8, 16, try log.prefixHash(8), .{});
    try std.testing.expect(try rotated.recover(log, 7, try log.prefixHash(7)));
    try std.testing.expectEqual(128, try tail_file.length(io));
    const combined = try rotated.readLegacyPrefix(std.testing.allocator, log, 8, original.len + 256);
    defer std.testing.allocator.free(combined);
    try std.testing.expectEqualSlices(u8, &original, combined[0..original.len]);
    const newest = try Results.encodeFrame(7, 8, 8, 16, try log.prefixHash(8), .{});
    try std.testing.expectEqualSlices(u8, &newest, combined[original.len..]);
    var archive_pin = pin;
    archive_pin.proof.end = .{ .index = 8, .hash = try log.prefixHash(8) };
    archive_pin.file = tail_file;
    archive_pin.archive = archive;
    archive_pin.format = .compact;
    archive_pin.tags = tags;
    const archive_prefix = try archive_pin.validate();
    var packed_again: [22]u8 = undefined;
    var packed_again_writer = std.Io.Writer.fixed(&packed_again);
    try archive_prefix.writePackedTo(&packed_again_writer);
    try std.testing.expectEqualSlices(u8, &packed_buffer, packed_again[0..21]);
    try std.testing.expectEqual(0, packed_again[21]);
    const retention_log: Log = .{ .expire_slot = 6 };
    const filtered = try archive_pin.validateWithExpiry(Results.SnapshotExpiry.fromLog(&retention_log));
    var filtered_buffer: [13]u8 = undefined;
    var filtered_writer = std.Io.Writer.fixed(&filtered_buffer);
    try filtered.writePackedTo(&filtered_writer);
    try std.testing.expectEqual(filtered_buffer.len, filtered.packed_len);

    const pruned_file = try dir.dir.createFile(io, "pruned", .{ .read = true });
    defer pruned_file.close(io);
    var to_prune = std.Io.Reader.fixed(&original);
    try Results.writeArchive(retention_log, 7, io, pruned_file, &to_prune, original.len, .frames, compact_results.observer, .sparse_prefix);
    var pruned = rotated;
    pruned.archive.?.file = pruned_file;
    pruned.archive.?.sparse_tail_bytes = 4;
    try std.testing.expectEqual(archived_bytes.len - 4, try pruned_file.length(io));
    try std.testing.expectError(error.RequestExpired, pruned.outcome(6, 12, try log.prefixHash(6)));
    try std.testing.expect((try pruned.outcome(7, 14, try log.prefixHash(7))).primary_effect_absent);
    var pruned_pin = archive_pin;
    pruned_pin.archive = pruned.archive;
    const pruned_prefix = try pruned_pin.validate();
    var pruned_bytes: [22]u8 = undefined;
    var pruned_writer = std.Io.Writer.fixed(&pruned_bytes);
    try pruned_prefix.writePackedTo(&pruned_writer);
    const pruned_encoding = pruned_writer.buffered();
    try std.testing.expectEqual(13, pruned_encoding.len);
    try std.testing.expectEqual(Results.expired_marker, pruned_encoding[1]);
    try std.testing.expectEqualSlices(u8, pruned_encoding, filtered_writer.buffered());
    var pruned_reader = std.Io.Reader.fixed(pruned_encoding);
    try Results.verifyEncodedReader(retention_log, 8, pruned_encoding.len, &pruned_reader, .outcomes, Log.rejection);
    pruned_reader = std.Io.Reader.fixed(pruned_encoding);
    try std.testing.expectError(error.InvalidApplicationResult, Results.verifyEncodedReader(log, 8, pruned_encoding.len, &pruned_reader, .outcomes, Log.rejection));

    try dir.dir.createDir(io, "reused", .default_dir);
    const reused_dir = try dir.dir.openDir(io, "reused", .{});
    defer reused_dir.close(io);
    try std.testing.expect(snapshot_files.canLink(try archive.file.stat(io)));
    if (@import("builtin").os.tag != .windows) try archive.file.setPermissions(io, .fromMode(0o644));
    try Results.Archive.reuse(io, dir.dir, reused_dir);
    const reused = try Results.Archive.open(io, reused_dir, log);
    defer reused.file.close(io);
    try std.testing.expect(snapshot_files.canLink(try reused.file.stat(io)));
    if (@import("builtin").os.tag != .windows) try std.testing.expect(!snapshot_files.canLink(try archive.file.stat(io)));
    const retained = try reused.read(io, 7, 8, 4, 7, try log.prefixHash(7), tags);
    try std.testing.expectEqualSlices(u8, original[512..768], &retained);
    try dir.dir.createDir(io, "legacy-archive", .default_dir);
    const legacy_dir = try dir.dir.openDir(io, "legacy-archive", .{});
    defer legacy_dir.close(io);
    {
        const legacy_file = try legacy_dir.createFile(io, Results.Archive.filename, .{});
        defer legacy_file.close(io);
        var input = std.Io.Reader.fixed(&packed_buffer);
        try Results.writeArchive(log, 7, io, legacy_file, &input, packed_buffer.len, .outcomes, compact_results.observer, .full_prefix);
    }
    const legacy = try Results.Archive.open(io, legacy_dir, log);
    defer legacy.file.close(io);
    try std.testing.expectEqual(.full_prefix, legacy.layout);
    try std.testing.expectEqual(100 + 3 * 84, try legacy.file.length(io));
    archive_pin.archive = legacy;
    var legacy_packed: [22]u8 = undefined;
    var legacy_writer = std.Io.Writer.fixed(&legacy_packed);
    try (try archive_pin.validate()).writePackedTo(&legacy_writer);
    try std.testing.expectEqualSlices(u8, &packed_again, &legacy_packed);

    try dir.dir.createDir(io, "derived-archive", .default_dir);
    const derived_dir = try dir.dir.openDir(io, "derived-archive", .{});
    defer derived_dir.close(io);
    {
        const derived_file = try derived_dir.createFile(io, Results.Archive.filename, .{});
        defer derived_file.close(io);
        var input = std.Io.Reader.fixed(&packed_buffer);
        try Results.writeArchive(log, 7, io, derived_file, &input, packed_buffer.len, .outcomes, compact_results.observer, .derived_prefix);
    }
    const derived = try Results.Archive.open(io, derived_dir, log);
    defer derived.file.close(io);
    try std.testing.expectEqual(100 + 3 * 52, try derived.file.length(io));
    archive_pin.archive = derived;
    var derived_packed: [22]u8 = undefined;
    var derived_writer = std.Io.Writer.fixed(&derived_packed);
    try (try archive_pin.validate()).writePackedTo(&derived_writer);
    try std.testing.expectEqualSlices(u8, &packed_again, &derived_packed);

    try dir.dir.createDir(io, "multi-block", .default_dir);
    const multi_dir = try dir.dir.openDir(io, "multi-block", .{});
    defer multi_dir.close(io);
    const multi_file = try multi_dir.createFile(io, Results.Archive.filename, .{ .read = true });
    defer multi_file.close(io);
    const success: [15]u8 = @splat(0);
    const buffered_slots = Results.JournalReader.blocks_per_read * Results.Archive.Block.capacity;
    const trailing_success: [buffered_slots]u8 = @splat(0);
    const multi_results = [_]u8{ 1, 8 } ++ "Conflict".* ++ success ++ [_]u8{ 2, 8 } ++ "Conflict".* ++ trailing_success ++ [_]u8{ 1, 8 } ++ "Conflict".* ++ [_]u8{0};
    const archived_slots = 1 + success.len + 1 + trailing_success.len + 2;
    const end = 4 + archived_slots;
    var multi_input = std.Io.Reader.fixed(&multi_results);
    try Results.writeArchive(log, end, io, multi_file, &multi_input, multi_results.len, .outcomes, compact_results.observer, .sparse_prefix);
    const blocks = try Results.Archive.open(io, multi_dir, log);
    defer blocks.file.close(io);
    const block_count = archived_slots / 16 + 1;
    const code_start = 100 + archived_slots * 32 + block_count * (54 + 32);
    try std.testing.expectEqual(code_start + 12, try blocks.file.length(io));
    var last_code: [4]u8 = undefined;
    try std.testing.expectEqual(4, try multi_file.readPositionalAll(io, &last_code, code_start + 8));
    try multi_file.setLength(io, code_start + 8);
    try std.testing.expectError(error.InvalidApplicationResultsLength, Results.Archive.open(io, multi_dir, log));
    try multi_file.writePositionalAll(io, &last_code, code_start + 8);
    try multi_file.writePositionalAll(io, &last_code, code_start + 12);
    try std.testing.expectError(error.InvalidApplicationResultsLength, Results.Archive.open(io, multi_dir, log));
    try multi_file.setLength(io, code_start + 12);
    var scanned = rotated;
    scanned.archive = blocks;
    const exact_success = try scanned.outcome(20, 40, try log.prefixHash(20));
    try std.testing.expectEqual(null, exact_success.rejection);
    const exact_rejection = try scanned.outcome(21, 42, try log.prefixHash(21));
    try std.testing.expectEqual(error.Conflict, exact_rejection.rejection.?);
    try std.testing.expect(exact_rejection.primary_effect_absent);
    try std.testing.expectEqual(null, (try scanned.outcome(end, end * 2, try log.prefixHash(end))).rejection);
    try std.testing.expectEqual(error.Conflict, (try scanned.outcome(end - 1, (end - 1) * 2, try log.prefixHash(end - 1))).rejection.?);
    var multi_pin = archive_pin;
    multi_pin.archive = blocks;
    multi_pin.proof.end = .{ .index = end, .hash = try log.prefixHash(end) };
    const Reads = struct {
        var calls: usize = 0;

        fn read(raw: ?*anyopaque, handle: std.Io.File, data: []const []u8, offset: u64) std.Io.File.ReadPositionalError!usize {
            calls += 1;
            return std.testing.io.vtable.fileReadPositional(raw, handle, data, offset);
        }
    };
    var metered = io.vtable.*;
    metered.fileReadPositional = Reads.read;
    multi_pin.io = .{ .userdata = io.userdata, .vtable = &metered };
    Reads.calls = 0;
    const pinned_blocks = try multi_pin.validate();
    // Two proof windows and one contiguous code read per window.
    try std.testing.expectEqual(4, Reads.calls);
    var reencoded: [multi_results.len]u8 = undefined;
    var multi_writer = std.Io.Writer.fixed(&reencoded);
    try pinned_blocks.writePackedTo(&multi_writer);
    try std.testing.expectEqualSlices(u8, &multi_results, multi_writer.buffered());

    // Rejection codes are authenticated together with their fixed block.
    try multi_file.writePositionalAll(io, &.{last_code[0] ^ 1}, code_start + 8);
    try std.testing.expectError(error.InvalidApplicationResult, scanned.outcome(end - 1, (end - 1) * 2, try log.prefixHash(end - 1)));
    try std.testing.expectError(error.InvalidApplicationResult, multi_pin.validate());
    try multi_file.writePositionalAll(io, &last_code, code_start + 8);

    // The checksum also binds blocks read after the streaming buffer refills.
    var moved: [Results.Archive.Layout.sparse_prefix.blockLength(16)]u8 = undefined;
    try std.testing.expectEqual(moved.len, try multi_file.readPositionalAll(io, &moved, Results.Archive.header_size));
    try multi_file.writePositionalAll(io, &moved, Results.Archive.header_size + Results.JournalReader.blocks_per_read * moved.len);
    const relocated = 5 + buffered_slots;
    try std.testing.expectError(error.InvalidApplicationResult, scanned.outcome(relocated, relocated * 2, try log.prefixHash(relocated)));
    try std.testing.expectError(error.InvalidApplicationResult, multi_pin.validate());
    try std.testing.expectEqual(null, (try scanned.outcome(20, 40, try log.prefixHash(20))).rejection);

    const damaged_archive = try dir.dir.openFile(io, Results.Archive.filename, .{ .mode = .read_write });
    defer damaged_archive.close(io);
    try damaged_archive.writePositionalAll(io, &.{0xff}, Results.Archive.header_size);
    try std.testing.expectError(error.InvalidApplicationResult, rotated.outcome(5, 10, try log.prefixHash(5)));
    archive_pin.archive = archive;
    try std.testing.expectError(error.InvalidApplicationResult, archive_pin.validate());

    var pending = compact_results;
    try std.testing.expectError(error.InvalidApplicationResult, pending.installSnapshotArchive(dir.dir, log, 7, packed_buffer[0 .. packed_buffer.len - 1], .outcomes));
    try std.testing.expectEqual(384, try pending.file.length(io));
    try pending.installSnapshotArchive(dir.dir, log, 7, &packed_buffer, .outcomes);
    defer pending.archive.?.file.close(io);
    try std.testing.expectEqual(0, try pending.file.length(io));
    try std.testing.expect(!(try pending.recover(log, 7, try log.prefixHash(7))));
    try std.testing.expect((try pending.outcome(7, 14, try log.prefixHash(7))).primary_effect_absent);
    try std.testing.expectError(error.InvalidApplicationResult, rotated.outcome(5, 10, try log.prefixHash(5)));
}

test "QuePaxa sparse snapshot restores expired and retained outcomes against the compacted log" {
    const qp = @import("quepaxa");
    const Log = qp.ReplicaLog(3, qp.testing.MemoryWal);
    const a = std.testing.allocator;
    const io = std.testing.io;
    const base = Log.retry_window_slots - 1;
    const opaque_index = base + 3;
    const cut = opaque_index + 1;
    const config: Log.Config = .{
        .node = 1,
        .group = 7,
        .epoch = 1,
        .application = 8,
        .members = .{ 1, 2, 3 },
        .ordered_membership = true,
        .incarnation = @splat(41),
        .snapshot_base = .{ .index = base, .hash = @splat(42) },
    };
    var journal: qp.testing.MemoryWal = .{ .allocator = a };
    defer journal.deinit();
    var source = try Log.create(a, &journal, config);
    defer source.deinit();

    const expired = Log.windowedRequest(0, 11);
    const live = Log.windowedRequest(base, 12);
    const expired_value = Log.windowedDigest(expired, "expired");
    const live_value = Log.windowedDigest(live, "live");
    const opaque_value = Log.digest(expired, "opaque");
    try source.catchUp(2, try source.slot(base + 1), expired_value, expired, "expired");
    try source.catchUp(2, try source.slot(base + 2), live_value, live, "live");
    const boundary = Log.slotBoundRequest(cut, 13);
    const boundary_value = Log.slotBoundDigest(boundary, "boundary");
    try source.catchUp(2, try source.slot(opaque_index), opaque_value, expired, "opaque");
    try source.catchUp(2, try source.slot(cut), boundary_value, boundary, "boundary");

    const snapshot: Log.Compaction = .{
        .snapshot = .{ .index = cut, .hash = try source.prefixHash(cut) },
        .key = @splat(43),
    };
    var rewritten: qp.testing.MemoryWal = .{ .allocator = a };
    defer rewritten.deinit();
    const anchor = try source.writeCompactedVoter(a, &rewritten, snapshot);
    var cold = try Log.recoverCompactedVoter(a, &rewritten, config, anchor, snapshot);
    defer cold.deinit();

    const ObserverStub = struct {
        fn apply(_: *anyopaque, _: raft.runtime.storage_iface.StateMachine, _: u64, _: raft.core.Entry) anyerror!Observation {
            unreachable;
        }
        fn rejection(tag: []const u8) anyerror {
            return if (std.mem.eql(u8, tag, "Conflict")) error.Conflict else error.UnsupportedApplicationResult;
        }
    };
    var context: u8 = 0;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const source_file = try dir.dir.createFile(io, Results.filenameFor(.compact), .{ .read = true });
    defer source_file.close(io);
    const original: Results = .{
        .io = io,
        .file = source_file,
        .observer = .{ .ptr = &context, .native_policy = .allow_native, .apply = ObserverStub.apply, .rejection = ObserverStub.rejection, .compact_tags = TagCodec.fromEnum(enum { Conflict }) },
        .group = config.group,
        .application = config.application,
        .base_index = base,
        .format = .compact,
    };
    try original.append(base + 1, expired_value, try source.prefixHash(base + 1), .{ .rejection = "Conflict" });
    try original.append(base + 2, live_value, try source.prefixHash(base + 2), .{ .rejection = "Conflict", .primary_effect_absent = true });
    try original.append(opaque_index, opaque_value, try source.prefixHash(opaque_index), .{ .rejection = "Conflict" });
    try original.append(cut, boundary_value, snapshot.snapshot.hash, .{});
    const pin = try original.pinSnapshotPrefix(a, dir.dir, &source, cut);
    defer pin.deinit();
    const prefix = try pin.validateWithExpiry(Results.SnapshotExpiry.fromLog(&cold));
    var buffer: [22]u8 = undefined;
    var output = std.Io.Writer.fixed(&buffer);
    try prefix.writePackedTo(&output);
    try std.testing.expectEqual(buffer.len, prefix.packed_len);
    try std.testing.expectEqual(Results.expired_marker, output.buffered()[0]);

    var target = std.testing.tmpDir(.{});
    defer target.cleanup();
    var restored = original;
    restored.file = try target.dir.createFile(io, Results.filenameFor(.compact), .{ .read = true });
    defer restored.close();
    try restored.installSnapshotArchive(target.dir, &cold, cut, output.buffered(), .outcomes);
    try std.testing.expect(!try restored.recover(&cold, cut, snapshot.snapshot.hash));
    try std.testing.expectEqual(8, restored.archive.?.sparse_tail_bytes);
    try std.testing.expectError(error.RequestExpired, restored.outcome(base + 1, expired_value, try cold.prefixHash(base + 1)));
    const live_result = try restored.outcome(base + 2, live_value, try cold.prefixHash(base + 2));
    try std.testing.expectEqual(error.Conflict, live_result.rejection.?);
    try std.testing.expect(live_result.primary_effect_absent);
    try std.testing.expectEqual(@as(?u64, opaque_index), try cold.receipt(expired, opaque_value));
    try std.testing.expectEqual(error.Conflict, (try restored.outcome(opaque_index, opaque_value, try cold.prefixHash(opaque_index))).rejection.?);
    try std.testing.expectEqual(null, (try restored.outcome(cut, boundary_value, snapshot.snapshot.hash)).rejection);
}
