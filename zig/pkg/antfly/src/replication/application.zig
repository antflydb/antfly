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

pub const ApplyBatch = struct {
    group_id: u64,
    commit_index: u64,
    entries_bytes: []const u8 = &.{},
};

pub const DecodedCommittedEntry = struct {
    term: u64,
    index: u64,
    entry_type: @import("raft_engine").core.types.EntryType,
    data: []const u8,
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
        ) anyerror!?raft_engine.runtime.storage_iface.SnapshotSource = null,
        install_snapshot: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            commit_index: u64,
            snapshot: []const u8,
        ) anyerror!void = null,
        apply_batch: *const fn (ptr: *anyopaque, batch: ApplyBatch) anyerror!void,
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
    ) !?raft_engine.runtime.storage_iface.SnapshotSource {
        const prepare = self.vtable.prepare_snapshot orelse return null;
        return try prepare(self.ptr, group_id, applied_index);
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

pub fn encodeCommittedEntries(alloc: std.mem.Allocator, entries: []const @import("raft_engine").core.Entry) ![]u8 {
    return encodeEntries(alloc, entries);
}

pub fn encodeDecodedEntries(alloc: std.mem.Allocator, entries: []const DecodedCommittedEntry) ![]u8 {
    return encodeEntries(alloc, entries);
}

fn encodeEntries(alloc: std.mem.Allocator, entries: anytype) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);

    try appendInt(alloc, &out, u32, @intCast(entries.len));
    for (entries) |entry| {
        try appendInt(alloc, &out, u64, entry.term);
        try appendInt(alloc, &out, u64, entry.index);
        try out.append(alloc, @backingInt(entry.entry_type));
        try appendInt(alloc, &out, u32, @intCast(entry.data.len));
        try out.appendSlice(alloc, entry.data);
    }
    return try out.toOwnedSlice(alloc);
}

pub fn decodeCommittedEntries(alloc: std.mem.Allocator, encoded: []const u8) ![]DecodedCommittedEntry {
    if (encoded.len < @sizeOf(u32)) return error.InvalidCommittedEntriesEncoding;

    var pos: usize = 0;
    const entry_count = try readInt(encoded, &pos, u32);
    const remaining = encoded.len - pos;
    const min_entry_bytes = (@sizeOf(u64) * 2) + 1 + @sizeOf(u32);
    if (entry_count > 0 and remaining / min_entry_bytes < entry_count) {
        return error.InvalidCommittedEntriesEncoding;
    }
    const decoded = try alloc.alloc(DecodedCommittedEntry, entry_count);
    errdefer alloc.free(decoded);

    for (decoded) |*entry| {
        const term = try readInt(encoded, &pos, u64);
        const index = try readInt(encoded, &pos, u64);
        if (pos >= encoded.len) return error.InvalidCommittedEntriesEncoding;
        const entry_type: @import("raft_engine").core.types.EntryType = @fromBackingInt(@intCast(encoded[pos]));
        pos += 1;
        const data_len = try readInt(encoded, &pos, u32);
        if (pos + data_len > encoded.len) return error.InvalidCommittedEntriesEncoding;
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

fn appendInt(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), comptime T: type, value: T) !void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    try out.appendSlice(alloc, &bytes);
}

fn readInt(encoded: []const u8, pos: *usize, comptime T: type) !T {
    if (pos.* + @sizeOf(T) > encoded.len) return error.InvalidCommittedEntriesEncoding;
    const bytes: *const [@sizeOf(T)]u8 = @ptrCast(encoded[pos.* .. pos.* + @sizeOf(T)]);
    const value = std.mem.readInt(T, bytes, .little);
    pos.* += @sizeOf(T);
    return value;
}
