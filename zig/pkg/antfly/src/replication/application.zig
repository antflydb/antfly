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

//! Shared application and snapshot contracts for replicated shards.
const std = @import("std");
const raft_engine = @import("raft_engine");
const checkpoint_storage = @import("replication_checkpoint");

/// The application may defer a committed entry while retaining its cursor.
/// Only a replay-safe projection can translate ENOSPC or EDQUOT into
/// ApplyStorageFull. A raw storage error could instead be an uncertain WAL
/// write and must keep its original recovery requirements.
pub fn isRetryableDataApply(err: anyerror) bool {
    return switch (err) {
        error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending, error.ApplyStorageFull => true,
        else => false,
    };
}

pub const ApplyBatch = struct {
    group_id: u64,
    commit_index: u64,
    entries_bytes: []const u8 = &.{},
};

/// Persisted application frame tags. Keep these independent of protocol
/// enum ordering, including for configuration records retained for replay.
pub const EntryKind = enum(u8) {
    normal = 0,
    conf_change = 1,
    conf_change_v2 = 2,
};

pub const DecodedCommittedEntry = struct {
    term: u64,
    index: u64,
    entry_type: EntryKind = .normal,
    data: []const u8 = &.{},
};

pub const SnapshotBuilder = struct {
    /// Bound before the host starts. Only the owner that applies committed
    /// entries and installs snapshots can attest its durable checkpoint.
    pub fn proposalAdmission(self: SnapshotBuilder, group: u64) !?raft_engine.core.ProposalAdmission {
        const bind = self.vtable.proposal_admission orelse return null;
        return try bind(self.ptr, group);
    }

    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        proposal_admission: ?*const fn (*anyopaque, u64) anyerror!raft_engine.core.ProposalAdmission = null,
        build_snapshot: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) anyerror![]u8,
        prepare_snapshot: ?*const fn (
            ptr: *anyopaque,
            group_id: u64,
            applied_index: u64,
        ) anyerror!?checkpoint_storage.Pin = null,
        install_snapshot: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            commit_index: u64,
            snapshot: []const u8,
        ) anyerror!void = null,
        apply_batch: *const fn (ptr: *anyopaque, batch: ApplyBatch) anyerror!void,
        snapshot_compacted: ?*const fn (*anyopaque, u64, u64, u64) anyerror!void = null,
        /// A projection with native-owned effects cannot publish applied state
        /// without its second store. This is an immutable mount requirement,
        /// not a permission or a bit supplied by the replicated command.
        requires_apply_delegate: ?*const fn (ptr: *anyopaque) bool = null,
        /// Opt in only for errors that leave a retained Ready safe to replay,
        /// including an already installed snapshot. Never classify corruption
        /// or arbitrary resource failures as expected preparation backpressure.
        is_apply_retryable: ?*const fn (ptr: *anyopaque, group_id: u64, err: anyerror) bool = null,
    };

    pub fn buildSnapshot(self: SnapshotBuilder, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
        return try self.vtable.build_snapshot(self.ptr, alloc, group_id);
    }

    pub fn prepareSnapshot(
        self: SnapshotBuilder,
        group_id: u64,
        applied_index: u64,
    ) !?checkpoint_storage.Pin {
        const prepare = self.vtable.prepare_snapshot orelse return null;
        return try prepare(self.ptr, group_id, applied_index);
    }

    pub fn snapshotCompacted(self: SnapshotBuilder, group_id: u64, compact_index: u64, snapshot_index: u64) !void {
        const notify = self.vtable.snapshot_compacted orelse return;
        try notify(self.ptr, group_id, compact_index, snapshot_index);
    }

    pub fn applyBatch(self: SnapshotBuilder, batch: ApplyBatch) !void {
        return try self.vtable.apply_batch(self.ptr, batch);
    }

    pub fn requiresApplyDelegate(self: SnapshotBuilder) bool {
        const required = self.vtable.requires_apply_delegate orelse return false;
        return required(self.ptr);
    }

    pub fn isApplyRetryable(self: SnapshotBuilder, group_id: u64, err: anyerror) bool {
        const classify = self.vtable.is_apply_retryable orelse return false;
        return classify(self.ptr, group_id, err);
    }

    pub fn installSnapshot(
        self: SnapshotBuilder,
        alloc: std.mem.Allocator,
        group_id: u64,
        commit_index: u64,
        snapshot: []const u8,
    ) !bool {
        const install = self.vtable.install_snapshot orelse return false;
        try install(self.ptr, alloc, group_id, commit_index, snapshot);
        return true;
    }
};

pub fn encodeCommittedEntries(alloc: std.mem.Allocator, entries: []const DecodedCommittedEntry) ![]u8 {
    return encodeBatch(DecodedCommittedEntry, alloc, entries, asEntry);
}

fn asEntry(entry: DecodedCommittedEntry) DecodedCommittedEntry {
    return entry;
}

/// Adapters project borrowed entries without allocating an intermediate
/// array. The projection must be pure, as sizing precedes encoding.
pub fn encodeBatch(
    comptime T: type,
    alloc: std.mem.Allocator,
    entries: []const T,
    comptime project: fn (T) DecodedCommittedEntry,
) ![]u8 {
    const count = std.math.cast(u32, entries.len) orelse return error.InvalidCommittedEntriesEncoding;
    var size: usize = 4;
    for (entries) |source| {
        const len = project(source).data.len;
        if (len > std.math.maxInt(u32)) return error.InvalidCommittedEntriesEncoding;
        size = try std.math.add(usize, size, entry_header_len);
        size = try std.math.add(usize, size, len);
    }
    const out = try alloc.alloc(u8, size);
    std.mem.writeInt(u32, out[0..4], count, .little);
    var pos: usize = 4;
    for (entries) |source| {
        const entry = project(source);
        writeEntryHeader(out[pos..][0..entry_header_len], entry.term, entry.index, @backingInt(entry.entry_type), @intCast(entry.data.len));
        pos += entry_header_len;
        @memcpy(out[pos..][0..entry.data.len], entry.data);
        pos += entry.data.len;
    }
    return out;
}

const entry_header_len = 21;

/// Build the existing application batch envelope for one command. Callers
/// supply an ordered position; the apply store only sees the frame bytes.
pub fn encodeSingleCommand(alloc: std.mem.Allocator, epoch: u64, index: u64, data: []const u8) ![]u8 {
    const len = std.math.cast(u32, data.len) orelse return error.InvalidCommittedEntriesEncoding;
    const payload_offset = 4 + entry_header_len;
    const out = try alloc.alloc(u8, try std.math.add(usize, payload_offset, data.len));
    std.mem.writeInt(u32, out[0..4], 1, .little);
    writeEntryHeader(out[4..payload_offset], epoch, index, @backingInt(EntryKind.normal), len);
    @memcpy(out[payload_offset..], data);
    return out;
}

fn writeEntryHeader(header: *[entry_header_len]u8, epoch: u64, index: u64, kind: u8, len: u32) void {
    std.mem.writeInt(u64, header[0..8], epoch, .little);
    std.mem.writeInt(u64, header[8..16], index, .little);
    header[16] = kind;
    std.mem.writeInt(u32, header[17..21], len, .little);
}

pub fn decodeCommittedEntries(alloc: std.mem.Allocator, encoded: []const u8) ![]DecodedCommittedEntry {
    if (encoded.len < @sizeOf(u32)) return error.InvalidCommittedEntriesEncoding;

    var pos: usize = 0;
    const entry_count = try readInt(encoded, &pos, u32);
    const remaining = encoded.len - pos;
    if (entry_count > 0 and remaining / entry_header_len < entry_count) {
        return error.InvalidCommittedEntriesEncoding;
    }
    const decoded = try alloc.alloc(DecodedCommittedEntry, entry_count);
    errdefer alloc.free(decoded);

    for (decoded) |*entry| {
        const term = try readInt(encoded, &pos, u64);
        const index = try readInt(encoded, &pos, u64);
        if (pos >= encoded.len) return error.InvalidCommittedEntriesEncoding;
        const entry_type = std.enums.fromInt(EntryKind, encoded[pos]) orelse return error.InvalidCommittedEntriesEncoding;
        pos += 1;
        const data_len = try readInt(encoded, &pos, u32);
        if (data_len > encoded.len - pos) return error.InvalidCommittedEntriesEncoding;
        entry.* = .{
            .term = term,
            .index = index,
            .entry_type = entry_type,
            .data = encoded[pos .. pos + data_len],
        };
        pos += data_len;
    }

    if (pos != encoded.len) return error.InvalidCommittedEntriesEncoding;
    return decoded;
}

fn readInt(encoded: []const u8, pos: *usize, comptime T: type) !T {
    if (@sizeOf(T) > encoded.len - pos.*) return error.InvalidCommittedEntriesEncoding;
    const bytes: *const [@sizeOf(T)]u8 = @ptrCast(encoded[pos.* .. pos.* + @sizeOf(T)]);
    const value = std.mem.readInt(T, bytes, .little);
    pos.* += @sizeOf(T);
    return value;
}

test "single committed commands preserve the Ready batch frame" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "alpha\x00\xff", "" }) |data| {
        const expected = try encodeCommittedEntries(alloc, &.{.{ .term = 2, .index = 7, .data = data }});
        defer alloc.free(expected);
        const single = try encodeSingleCommand(alloc, 2, 7, data);
        defer alloc.free(single);
        try std.testing.expectEqualSlices(u8, expected, single);
        const decoded = try decodeCommittedEntries(alloc, single);
        defer alloc.free(decoded);
        try std.testing.expectEqual(@as(usize, 1), decoded.len);
        try std.testing.expectEqual(@as(u64, 2), decoded[0].term);
        try std.testing.expectEqual(@as(u64, 7), decoded[0].index);
        try std.testing.expectEqual(.normal, decoded[0].entry_type);
        try std.testing.expectEqualSlices(u8, data, decoded[0].data);
    }
}

test "committed frames reject unknown entry kinds and truncated payloads" {
    const alloc = std.testing.allocator;
    const frame = try encodeSingleCommand(alloc, 1, 2, "row");
    defer alloc.free(frame);
    for (0..frame.len) |length| {
        try std.testing.expectError(error.InvalidCommittedEntriesEncoding, decodeCommittedEntries(alloc, frame[0..length]));
    }
    for ([_]u8{ 0, 1, 2 }) |valid| {
        frame[20] = valid;
        const entries = try decodeCommittedEntries(alloc, frame);
        defer alloc.free(entries);
        try std.testing.expectEqual(valid, @as(u8, @backingInt(entries[0].entry_type)));
    }
    for ([_]u8{ 3, 255 }) |invalid| {
        frame[20] = invalid;
        try std.testing.expectError(error.InvalidCommittedEntriesEncoding, decodeCommittedEntries(alloc, frame));
    }
    frame[20] = 0;
    std.mem.writeInt(u32, frame[21..25], std.math.maxInt(u32), .little);
    try std.testing.expectError(error.InvalidCommittedEntriesEncoding, decodeCommittedEntries(alloc, frame));
}
