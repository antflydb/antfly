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

//! Storage-free client for a complete durable WAL owned by the compiled
//! storage kernel. Calls remain at logical WAL-operation granularity; no
//! backend transaction, cursor, key, or LSM record crosses this ABI.

const std = @import("std");
const builtin = @import("builtin");
const abi = @import("kernel_owner_abi");
const error_identity = @import("kernel_error_identity");
const wire = @import("kernel_wal_wire.zig");

pub const WalEntry = struct {
    lsn: u64,
    data: []const u8,
};

pub const WalScanAction = enum {
    @"continue",
    stop,
};

pub const WalStats = abi.WalStats;

pub const CommitBackend = enum { sync, worker_thread, async_io, adaptive };
pub const StorageBackend = enum { lsm, lsm_memory };
pub const DirectoryKeyringOptions = struct {
    owner: []const u8,
    keyring_path: []const u8,
    wrapping_key_id: ?[]const u8 = null,
    create_if_missing: bool = true,
};

/// The opaque owner accepts logical WAL policy, not native backend handles.
/// Keep the control-side options independent of LMDB and physical LSM types.
pub const WalOptions = struct {
    directory_keyring: ?DirectoryKeyringOptions = null,
    no_sync: bool = false,
    disable_compression: bool = false,
    artificial_sync_delay_ns: u64 = 0,
    group_commit_window_ns: u64 = 0,
    group_commit_max_requests: usize = 64,
    commit_backend: CommitBackend = .adaptive,
    backend: ?StorageBackend = null,
    read_only: bool = false,
    clock: @import("antfly_local_sources").storage_sim_runtime.Clock = @import("antfly_local_sources").storage_sim_runtime.real_clock,
    model_commit_backend_completions: bool = false,

    pub fn resolvedBackend(self: WalOptions) StorageBackend {
        return self.backend orelse .lsm;
    }
};

pub const WAL = struct {
    pub fn recordQuePaxaFrame(size: usize) void {
        @import("wal_runtime.zig").recordReplication(0, 0, size);
    }

    clock: @import("antfly_local_sources").storage_sim_runtime.Clock,
    handle: ?*anyopaque = null,

    pub const ScanAction = WalScanAction;

    pub fn open(path: [*:0]const u8, opts: anytype) !WAL {
        try validateOptions(opts);
        const directory_keyring: ?DirectoryKeyringOptions = if (@hasField(@TypeOf(opts), "directory_keyring") and opts.directory_keyring != null)
            .{
                .owner = opts.directory_keyring.?.owner,
                .keyring_path = opts.directory_keyring.?.keyring_path,
                .wrapping_key_id = if (@hasField(@TypeOf(opts.directory_keyring.?), "wrapping_key_id")) opts.directory_keyring.?.wrapping_key_id else null,
                .create_if_missing = if (@hasField(@TypeOf(opts.directory_keyring.?), "create_if_missing")) opts.directory_keyring.?.create_if_missing else true,
            }
        else
            null;
        var result = abi.WalOpenResult{};
        try statusToError(abi.antfly_storage_wal_open(&.{
            .path = .fromSlice(std.mem.span(path)),
            .has_directory_keyring = if (directory_keyring) |keys| if (keys.create_if_missing) 1 else 2 else 0,
            .directory_owner = if (directory_keyring) |keys| .fromSlice(keys.owner) else .{},
            .keyring_path = if (directory_keyring) |keys| .fromSlice(keys.keyring_path) else .{},
            .wrapping_key_id = if (directory_keyring) |keys| .fromSlice(keys.wrapping_key_id orelse "") else .{},
            .artificial_sync_delay_ns = opts.artificial_sync_delay_ns,
            .group_commit_window_ns = opts.group_commit_window_ns,
            .group_commit_max_requests = @intCast(opts.group_commit_max_requests),
            .commit_backend = commitBackendRaw(opts.commit_backend),
            .no_sync = @intFromBool(opts.no_sync),
            .disable_compression = @intFromBool(opts.disable_compression),
            .read_only = @intFromBool(opts.read_only),
            .model_commit_backend_completions = @intFromBool(opts.model_commit_backend_completions),
        }, &result));
        return .{
            .handle = result.handle orelse return error.StorageKernelFailure,
            .clock = opts.clock,
        };
    }

    pub fn close(self: *WAL) void {
        abi.antfly_storage_wal_close(self.handle);
        self.* = undefined;
    }

    /// Release a fenced WAL owner without flushing its in-memory state.
    pub fn abandonAfterCrash(self: *WAL) void {
        abi.antfly_storage_wal_abandon(self.handle);
        self.* = undefined;
    }

    pub fn admitAppendBytes(self: *const WAL, data_len: usize) !void {
        try statusToError(abi.antfly_storage_wal_admit_append_bytes(self.handle, abi.abi_version, @intCast(data_len)));
    }

    pub fn append(self: *WAL, data: []const u8) !u64 {
        return self.appendWithMode(data, .ordinary);
    }

    pub fn appendSynced(self: *WAL, data: []const u8) !u64 {
        return self.appendWithMode(data, .synced);
    }

    pub fn appendSyncedPair(self: *WAL, first: []const u8, second: []const u8) !u64 {
        const alloc = std.heap.c_allocator;
        const bytes = try alloc.alloc(u8, try std.math.add(usize, first.len, second.len));
        defer alloc.free(bytes);
        @memcpy(bytes[0..first.len], first);
        @memcpy(bytes[first.len..], second);
        var result = abi.WalAppendResult{};
        try statusToError(abi.antfly_storage_wal_append(self.handle, &.{
            .mode = .synced_pair,
            .expected_next_lsn = @intCast(first.len),
            .data = .fromSlice(bytes),
        }, &result));
        if (result.assigned_lsn == 0 or result.next_lsn != try std.math.add(u64, result.assigned_lsn, 2))
            return error.StorageKernelFailure;
        return result.assigned_lsn;
    }

    pub fn appendSyncedTriple(self: *WAL, first: []const u8, second: []const u8, third: []const u8) !u64 {
        const first_end = try std.math.add(usize, 8, first.len);
        const second_end = try std.math.add(usize, first_end, second.len);
        const alloc = std.heap.c_allocator;
        const bytes = try alloc.alloc(u8, try std.math.add(usize, second_end, third.len));
        defer alloc.free(bytes);
        std.mem.writeInt(u64, bytes[0..8], @intCast(second.len), .little);
        @memcpy(bytes[8..first_end], first);
        @memcpy(bytes[first_end..second_end], second);
        @memcpy(bytes[second_end..], third);
        var result = abi.WalAppendResult{};
        try statusToError(abi.antfly_storage_wal_append(self.handle, &.{
            .mode = .synced_triple,
            .expected_next_lsn = @intCast(first.len),
            .data = .fromSlice(bytes),
        }, &result));
        if (result.assigned_lsn == 0 or result.next_lsn != try std.math.add(u64, result.assigned_lsn, 3))
            return error.StorageKernelFailure;
        return result.assigned_lsn;
    }

    pub fn appendSyncedEntries(self: *WAL, entries: []const []const u8) !u64 {
        if (entries.len == 0 or entries.len > abi.wal_append_max_entries) return error.InvalidArgument;
        const lengths_len = entries.len * @sizeOf(u64);
        var total = lengths_len;
        for (entries) |entry| total = try std.math.add(usize, total, entry.len);
        const bytes = try std.heap.c_allocator.alloc(u8, total);
        defer std.heap.c_allocator.free(bytes);
        var offset = lengths_len;
        for (entries, 0..) |entry, i| {
            std.mem.writeInt(u64, bytes[i * @sizeOf(u64) ..][0..@sizeOf(u64)], @intCast(entry.len), .little);
            @memcpy(bytes[offset..][0..entry.len], entry);
            offset += entry.len;
        }
        var result = abi.WalAppendResult{};
        const status = abi.antfly_storage_wal_append(self.handle, &.{
            .mode = .synced_entries,
            .expected_next_lsn = @intCast(entries.len),
            .data = .fromSlice(bytes),
        }, &result);
        // Legacy owners reject this unknown mode before appending anything.
        if (status == .invalid_argument) return error.SyncedBatchUnsupported;
        try statusToError(status);
        if (result.assigned_lsn == 0 or result.next_lsn != try std.math.add(u64, result.assigned_lsn, entries.len))
            return error.StorageKernelFailure;
        return result.assigned_lsn;
    }

    fn appendWithMode(self: *WAL, data: []const u8, mode: abi.WalAppendMode) !u64 {
        var result = abi.WalAppendResult{};
        try statusToError(abi.antfly_storage_wal_append(self.handle, &.{
            .mode = mode,
            .expected_next_lsn = 0,
            .data = .fromSlice(data),
        }, &result));
        const expected_next_lsn = try std.math.add(u64, result.assigned_lsn, 1);
        if (result.next_lsn != expected_next_lsn)
            return error.StorageKernelFailure;
        return result.assigned_lsn;
    }

    pub fn appendAt(self: *WAL, expected_lsn: u64, data: []const u8) !u64 {
        const expected_next_lsn = try std.math.add(u64, expected_lsn, 1);
        var result = abi.WalAppendResult{};
        try statusToError(abi.antfly_storage_wal_append(self.handle, &.{
            .mode = .positioned,
            .expected_next_lsn = expected_lsn,
            .data = .fromSlice(data),
        }, &result));
        if (result.assigned_lsn != expected_lsn or result.next_lsn != expected_next_lsn)
            return error.StorageKernelFailure;
        return result.assigned_lsn;
    }

    pub fn sync(self: *WAL, force: bool) !void {
        try statusToError(abi.antfly_storage_wal_sync(self.handle, &.{
            .force = @intFromBool(force),
        }));
    }

    pub fn appendIdempotent(self: *WAL, key: []const u8, digest: []const u8, data: []const u8) !struct { lsn: u64, appended: bool } {
        var result = abi.WalIdempotentAppendResult{};
        try statusToError(abi.antfly_storage_wal_append_idempotent(self.handle, &.{
            .key = .fromSlice(key),
            .digest = .fromSlice(digest),
            .data = .fromSlice(data),
        }, &result));
        if (result.lsn == 0 or result.appended > 1) return error.StorageKernelFailure;
        return .{ .lsn = result.lsn, .appended = result.appended != 0 };
    }

    pub fn truncate(self: *WAL, up_to_lsn: u64) !void {
        try statusToError(abi.antfly_storage_wal_truncate_prefix(self.handle, &.{
            .lsn = up_to_lsn,
        }));
    }

    pub fn truncateAfter(self: *WAL, keep_lsn: u64) !void {
        _ = try std.math.add(u64, keep_lsn, 1);
        var next_lsn: u64 = 0;
        try statusToError(abi.antfly_storage_wal_truncate_suffix(self.handle, &.{
            .lsn = keep_lsn,
        }, &next_lsn));
        if (next_lsn == 0) return error.StorageKernelFailure;
    }

    pub fn statsSnapshot(self: *WAL) WalStats {
        var stats = WalStats{};
        statusToError(abi.antfly_storage_wal_stats_snapshot(self.handle, &stats)) catch |err|
            std.debug.panic("storage WAL stats snapshot failed: {s}", .{@errorName(err)});
        return stats;
    }

    pub fn iterateFrom(self: *WAL, alloc: std.mem.Allocator, from_lsn: u64) ![]WalEntry {
        var entries = std.ArrayListUnmanaged(WalEntry).empty;
        errdefer {
            for (entries.items) |entry| alloc.free(@constCast(entry.data));
            entries.deinit(alloc);
        }
        var cursor = from_lsn;
        while (true) {
            var page = try self.scanPage(cursor);
            defer abi.antfly_storage_owner_buffer_destroy(&page.entries);
            const parsed = try parsePage(alloc, page.entries.slice());
            defer alloc.free(parsed);
            for (parsed) |source| {
                const data = try alloc.dupe(u8, source.data);
                errdefer alloc.free(data);
                try entries.append(alloc, .{ .lsn = source.lsn, .data = data });
            }
            if (page.done != 0) break;
            if (page.next_lsn <= cursor) return error.StorageKernelFailure;
            cursor = page.next_lsn;
        }
        return entries.toOwnedSlice(alloc);
    }

    pub fn readAt(self: *WAL, alloc: std.mem.Allocator, lsn: u64) !?WalEntry {
        var result = abi.WalReadResult{};
        try statusToError(abi.antfly_storage_wal_read(self.handle, &.{
            .lsn = lsn,
        }, &result));
        defer abi.antfly_storage_owner_buffer_destroy(&result.buffer);
        if (result.found == 0) {
            if (result.buffer.len != 0) return error.StorageKernelFailure;
            return null;
        }
        if (result.found != 1) return error.StorageKernelFailure;
        return .{
            .lsn = lsn,
            .data = try alloc.dupe(u8, result.buffer.slice()),
        };
    }

    pub fn iterateFromStreaming(
        self: *WAL,
        from_lsn: u64,
        callback: *const fn (entry: WalEntry) anyerror!ScanAction,
    ) !void {
        var cursor = from_lsn;
        while (true) {
            var page = try self.scanPage(cursor);
            defer abi.antfly_storage_owner_buffer_destroy(&page.entries);
            const entries = try parsePage(std.heap.page_allocator, page.entries.slice());
            defer std.heap.page_allocator.free(entries);
            for (entries) |entry| if (try callback(.{ .lsn = entry.lsn, .data = entry.data }) == .stop) return;
            if (page.done != 0) return;
            if (page.next_lsn <= cursor) return error.StorageKernelFailure;
            cursor = page.next_lsn;
        }
    }

    pub fn iterateFromStreamingWithContext(
        self: *WAL,
        from_lsn: u64,
        context: anytype,
        comptime callback: fn (@TypeOf(context), WalEntry) anyerror!ScanAction,
    ) !void {
        var cursor = from_lsn;
        while (true) {
            var page = try self.scanPage(cursor);
            defer abi.antfly_storage_owner_buffer_destroy(&page.entries);
            const entries = try parsePage(std.heap.page_allocator, page.entries.slice());
            defer std.heap.page_allocator.free(entries);
            for (entries) |entry| if (try callback(context, .{ .lsn = entry.lsn, .data = entry.data }) == .stop) return;
            if (page.done != 0) return;
            if (page.next_lsn <= cursor) return error.StorageKernelFailure;
            cursor = page.next_lsn;
        }
    }

    pub fn directoryStoreId(self: *const WAL) !?[16]u8 {
        var present: u8 = 0;
        var id: [16]u8 = undefined;
        try statusToError(abi.antfly_storage_wal_directory_store_id(self.handle, abi.abi_version, &present, &id));
        return switch (present) {
            0 => null,
            1 => id,
            else => error.StorageKernelFailure,
        };
    }

    pub fn lastLsn(self: *const WAL) u64 {
        var last_lsn: u64 = 0;
        statusToError(abi.antfly_storage_wal_last_lsn(self.handle, &last_lsn)) catch |err|
            std.debug.panic("storage WAL last-LSN read failed: {s}", .{@errorName(err)});
        return last_lsn;
    }

    fn scanPage(self: *WAL, from_lsn: u64) !abi.WalScanResult {
        var result = abi.WalScanResult{};
        try statusToError(abi.antfly_storage_wal_iterate(self.handle, &.{
            .from_lsn = from_lsn,
            .max_entries = if (builtin.is_test) 1 else 512,
            .max_bytes = 4 * 1024 * 1024,
        }, &result));
        if (result.done > 1) return error.StorageKernelFailure;
        return result;
    }
};

fn freeEntries(alloc: std.mem.Allocator, entries: []WalEntry) void {
    for (entries) |entry| alloc.free(@constCast(entry.data));
    alloc.free(entries);
}

fn parsePage(alloc: std.mem.Allocator, encoded: []const u8) ![]wire.Entry {
    return wire.parseEntriesAlloc(alloc, encoded) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.StorageKernelFailure,
    };
}

fn statusToError(status: abi.Status) !void {
    return error_identity.statusToError(status);
}

fn commitBackendRaw(value: anytype) u32 {
    return switch (value) {
        .sync => 0,
        .worker_thread => 1,
        .async_io => 2,
        .adaptive => 3,
    };
}

fn validateOptions(opts: anytype) !void {
    if (opts.resolvedBackend() != .lsm)
        return error.UnsupportedKernelWalOptions;
    if (@hasField(@TypeOf(opts), "storage")) {
        if (opts.storage != null) return error.UnsupportedKernelWalOptions;
    }

    // Every supported scalar is copied into the ABI request above. Reject
    // simulation hooks and non-default physical-LSM tuning rather than
    // silently changing their semantics at the compiled boundary.
    if (@hasField(@TypeOf(opts), "lsm_options")) {
        if (!std.meta.eql(opts.lsm_options, @TypeOf(opts.lsm_options){})) return error.UnsupportedKernelWalOptions;
    }
    if (@hasField(@TypeOf(opts), "commit_scheduler")) {
        if (!std.meta.eql(opts.commit_scheduler, @import("antfly_local_sources").storage_sim_runtime.real_completion_scheduler)) return error.UnsupportedKernelWalOptions;
    }
    if (!std.meta.eql(opts.clock, @import("antfly_local_sources").storage_sim_runtime.real_clock)) return error.UnsupportedKernelWalOptions;
}
