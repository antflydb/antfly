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

//! Physical provider for the opaque runtime WAL boundary.

const std = @import("std");
const abi = @import("kernel_owner_abi");
const error_identity = @import("kernel_error_identity");
const wal_mod = @import("antfly_local_sources").storage_wal;
const wire = @import("kernel_wal_wire.zig");

const alloc = std.heap.c_allocator;

const Handle = struct {
    wal: wal_mod.WAL,
};

pub fn open(
    request: *const abi.WalOpenRequest,
    out_result: *abi.WalOpenResult,
) callconv(.c) abi.Status {
    out_result.* = .{};
    if (request.version != abi.abi_version) return .invalid_abi;
    if (!validBool(request.no_sync) or !validBool(request.read_only) or !validBool(request.disable_compression) or
        !validBool(request.model_commit_backend_completions) or request.has_directory_keyring > 2 or
        request.path.ptr == null or request.path.len == 0 or request.path.len > std.math.maxInt(usize))
        return .invalid_argument;

    const directory_keyring: ?wal_mod.DirectoryKeyringOptions = if (request.has_directory_keyring != 0) blk: {
        if (request.directory_owner.ptr == null or request.directory_owner.len == 0 or
            request.keyring_path.ptr == null or request.keyring_path.len == 0 or
            request.directory_owner.len > std.math.maxInt(usize) or request.keyring_path.len > std.math.maxInt(usize)) return .invalid_argument;
        if (request.wrapping_key_id.len != 0 and
            (request.wrapping_key_id.ptr == null or request.wrapping_key_id.len > @import("antfly_local_sources").common_secret_contract.max_identity_bytes)) return .invalid_argument;
        break :blk .{
            .owner = request.directory_owner.slice(),
            .keyring_path = request.keyring_path.slice(),
            .wrapping_key_id = if (request.wrapping_key_id.len == 0) null else request.wrapping_key_id.slice(),
            .create_if_missing = request.has_directory_keyring == 1,
        };
    } else blk: {
        if (request.directory_owner.len != 0 or request.keyring_path.len != 0 or request.wrapping_key_id.len != 0) return .invalid_argument;
        break :blk null;
    };

    const path = alloc.dupeSentinel(u8, request.path.slice(), 0) catch return .out_of_memory;
    defer alloc.free(path);
    const group_commit_max_requests = std.math.cast(usize, request.group_commit_max_requests) orelse
        return .invalid_argument;
    const commit_backend = decodeCommitBackend(request.commit_backend) orelse
        return .invalid_argument;
    const handle = alloc.create(Handle) catch return .out_of_memory;
    var success = false;
    defer if (!success) alloc.destroy(handle);
    handle.* = .{
        .wal = wal_mod.WAL.open(path.ptr, .{
            .backend = .lsm,
            .directory_keyring = directory_keyring,
            .no_sync = request.no_sync != 0,
            .disable_compression = request.disable_compression != 0,
            .read_only = request.read_only != 0,
            .artificial_sync_delay_ns = request.artificial_sync_delay_ns,
            .group_commit_window_ns = request.group_commit_window_ns,
            .group_commit_max_requests = group_commit_max_requests,
            .commit_backend = commit_backend,
            .model_commit_backend_completions = request.model_commit_backend_completions != 0,
        }) catch |err| return statusFromError(err),
    };
    success = true;
    out_result.* = .{
        .handle = handle,
        .next_lsn = handle.wal.nextLsn(),
    };
    return .ok;
}

pub fn close(raw: ?*anyopaque) callconv(.c) void {
    const handle = asHandle(raw) orelse return;
    handle.wal.close();
    alloc.destroy(handle);
}

pub fn abandon(raw: ?*anyopaque) callconv(.c) void {
    const handle = asHandle(raw) orelse return;
    handle.wal.abandonAfterCrash();
    alloc.destroy(handle);
}

pub fn admitAppendBytes(raw: ?*anyopaque, version: u32, data_len: u64) callconv(.c) abi.Status {
    if (version != abi.abi_version) return .invalid_abi;
    const handle = asHandle(raw) orelse return .invalid_argument;
    const len = std.math.cast(usize, data_len) orelse return .invalid_argument;
    handle.wal.admitAppendBytes(len) catch |err| return statusFromError(err);
    return .ok;
}

pub fn append(
    raw: ?*anyopaque,
    request: *const abi.WalAppendRequest,
    out_result: *abi.WalAppendResult,
) callconv(.c) abi.Status {
    out_result.* = .{};
    if (request.version != abi.abi_version) return .invalid_abi;
    if (request.mode == .positioned and request.expected_next_lsn == 0) return .invalid_argument;
    const handle = asHandle(raw) orelse return .invalid_argument;

    const len = std.math.cast(usize, request.data.len) orelse return .invalid_argument;
    if (len != 0 and request.data.ptr == null) return .invalid_argument;
    const data = request.data.slice();
    const assigned_lsn = (switch (request.mode) {
        .ordinary => handle.wal.append(data),
        .positioned => handle.wal.appendAt(request.expected_next_lsn, data),
        .synced => handle.wal.appendSynced(data),
        .synced_pair => pair: {
            if (request.expected_next_lsn > data.len) return .invalid_argument;
            const first_len: usize = @intCast(request.expected_next_lsn);
            break :pair handle.wal.appendSyncedPair(data[0..first_len], data[first_len..]);
        },
        .synced_triple => triple: {
            if (data.len < 8 or request.expected_next_lsn > data.len - 8) return .invalid_argument;
            const first_end: usize = 8 + @as(usize, @intCast(request.expected_next_lsn));
            const second_len = std.mem.readInt(u64, data[0..8], .little);
            if (second_len > data.len - first_end) return .invalid_argument;
            const second_end = first_end + @as(usize, @intCast(second_len));
            break :triple handle.wal.appendSyncedTriple(data[8..first_end], data[first_end..second_end], data[second_end..]);
        },
        .synced_entries => entries: {
            if (request.expected_next_lsn == 0 or request.expected_next_lsn > abi.wal_append_max_entries) return .invalid_argument;
            const count: usize = @intCast(request.expected_next_lsn);
            const lengths_len = count * @sizeOf(u64);
            if (data.len < lengths_len) return .invalid_argument;
            var entries: [abi.wal_append_max_entries][]const u8 = undefined;
            var offset = lengths_len;
            for (entries[0..count], 0..) |*entry, i| {
                const size = std.mem.readInt(u64, data[i * @sizeOf(u64) ..][0..@sizeOf(u64)], .little);
                if (size > data.len - offset) return .invalid_argument;
                entry.* = data[offset..][0..@intCast(size)];
                offset += @intCast(size);
            }
            if (offset != data.len) return .invalid_argument;
            break :entries handle.wal.appendSyncedEntries(entries[0..count]);
        },
        _ => return .invalid_argument,
    }) catch |err| {
        if (err == error.WalLsnMismatch) return .wal_lsn_mismatch;
        // For this mode the control side treats invalid_argument as an old
        // provider's pre-append rejection. Never report a write-path error
        // with that status because its durability could be ambiguous.
        if (request.mode == .synced_entries and err == error.InvalidArgument) return .internal;
        return statusFromError(err);
    };
    const count: u64 = switch (request.mode) {
        .synced_pair => 2,
        .synced_triple => 3,
        .synced_entries => request.expected_next_lsn,
        else => 1,
    };
    const assigned_next_lsn = std.math.add(u64, assigned_lsn, count) catch return .arithmetic_overflow;
    out_result.* = .{
        .assigned_lsn = assigned_lsn,
        .next_lsn = assigned_next_lsn,
    };
    return .ok;
}

pub fn sync(raw: ?*anyopaque, request: *const abi.WalSyncRequest) callconv(.c) abi.Status {
    if (request.version != abi.abi_version) return .invalid_abi;
    if (!validBool(request.force)) return .invalid_argument;
    const handle = asHandle(raw) orelse return .invalid_argument;
    handle.wal.sync(request.force != 0) catch |err| return statusFromError(err);
    return .ok;
}

test "storage owner synced WAL append survives loss of unsynced device state for both frames" {
    const a = std.testing.allocator;
    const path = "/metadata/agents/voter/wal";
    for ([_]bool{ false, true }) |no_sync| {
        var device = @import("antfly_local_sources").storage_sim_runtime.ModeledDevice.init(a);
        defer device.deinit();
        const options: wal_mod.WalOptions = .{ .backend = .lsm, .no_sync = no_sync, .storage = device.storage() };
        {
            var voter: Handle = .{ .wal = try wal_mod.WAL.open(path, options) };
            defer voter.wal.abandonAfterCrash();
            var receipt: abi.WalAppendResult = .{};
            try std.testing.expectEqual(abi.Status.invalid_argument, append(&voter, &.{
                .mode = .synced_pair,
                .expected_next_lsn = 100,
                .data = .fromSlice("payloadvote"),
            }, &receipt));
            for ([_]abi.WalAppendMode{ .ordinary, .positioned, .synced, .synced_pair, .synced_triple }) |mode| {
                try std.testing.expectEqual(abi.Status.invalid_argument, append(&voter, &.{
                    .mode = mode,
                    .data = .{ .len = 1 },
                }, &receipt));
            }
            try std.testing.expectEqual(@as(u64, 0), voter.wal.lastLsn());
            try std.testing.expectEqual(abi.Status.ok, append(&voter, &.{
                .mode = .synced_pair,
                .expected_next_lsn = "payload".len,
                .data = .fromSlice("payloadvote"),
            }, &receipt));
            try std.testing.expectEqual(@as(u64, 1), receipt.assigned_lsn);
            try std.testing.expectEqual(@as(u64, 3), receipt.next_lsn);
            try device.device().crash();
        }
        {
            var voter: Handle = .{ .wal = try wal_mod.WAL.open(path, options) };
            defer voter.wal.abandonAfterCrash();
            try std.testing.expectEqual(@as(u64, 2), voter.wal.lastLsn());
            var receipt: abi.WalAppendResult = .{ .assigned_lsn = 1 };
            device.injectSyncFailure();
            try std.testing.expect(append(&voter, &.{
                .mode = .synced_pair,
                .expected_next_lsn = "later".len,
                .data = .fromSlice("latervote"),
            }, &receipt) != .ok);
            try std.testing.expectEqual(@as(u64, 0), receipt.assigned_lsn);
            try device.device().crash();
        }
        var reopened = try wal_mod.WAL.open(path, options);
        defer reopened.close();
        const payload = (try reopened.readAt(a, 1)) orelse return error.LostAcknowledgedPayload;
        defer a.free(payload.data);
        try std.testing.expectEqualStrings("payload", payload.data);
        const vote = (try reopened.readAt(a, 2)) orelse return error.LostAcknowledgedVote;
        defer a.free(vote.data);
        try std.testing.expectEqualStrings("vote", vote.data);
    }
}

pub fn truncatePrefix(raw: ?*anyopaque, request: *const abi.WalPositionRequest) callconv(.c) abi.Status {
    if (request.version != abi.abi_version) return .invalid_abi;
    const handle = asHandle(raw) orelse return .invalid_argument;
    handle.wal.truncate(request.lsn) catch |err| return statusFromError(err);
    return .ok;
}

pub fn truncateSuffix(
    raw: ?*anyopaque,
    request: *const abi.WalPositionRequest,
    out_next_lsn: *u64,
) callconv(.c) abi.Status {
    out_next_lsn.* = 0;
    if (request.version != abi.abi_version) return .invalid_abi;
    const handle = asHandle(raw) orelse return .invalid_argument;
    handle.wal.truncateAfter(request.lsn) catch |err| return statusFromError(err);
    out_next_lsn.* = handle.wal.nextLsn();
    return .ok;
}

pub fn iterate(
    raw: ?*anyopaque,
    request: *const abi.WalScanRequest,
    out_result: *abi.WalScanResult,
) callconv(.c) abi.Status {
    out_result.* = .{};
    if (request.version != abi.abi_version) return .invalid_abi;
    const max_entries = std.math.cast(usize, request.max_entries) orelse return .invalid_argument;
    const max_bytes = std.math.cast(usize, request.max_bytes) orelse return .invalid_argument;
    if (max_entries == 0 or max_entries > 4096 or max_bytes < 16 or max_bytes > 16 * 1024 * 1024)
        return .invalid_argument;
    const handle = asHandle(raw) orelse return .invalid_argument;
    var encoder = wire.Encoder{};
    defer encoder.deinit(alloc);
    encoder.init(alloc) catch |err| return statusFromError(err);
    var context = ScanContext{
        .encoder = &encoder,
        .max_entries = request.max_entries,
        .max_bytes = max_bytes,
        .next_lsn = request.from_lsn,
    };
    handle.wal.iterateFromStreamingWithContext(
        request.from_lsn,
        &context,
        appendScanEntry,
    ) catch |err| return statusFromError(err);
    const encoded = encoder.finish(alloc) catch |err| return statusFromError(err);
    out_result.* = .{
        .entries = .{
            .ptr = if (encoded.len == 0) null else encoded.ptr,
            .len = @intCast(encoded.len),
        },
        .next_lsn = context.next_lsn,
        .done = @intFromBool(context.done),
    };
    return .ok;
}

const ScanContext = struct {
    encoder: *wire.Encoder,
    max_entries: u64,
    max_bytes: usize,
    next_lsn: u64,
    done: bool = true,
};

fn appendScanEntry(context: *ScanContext, entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
    const encoded_len = try wire.encodedEntryLen(entry.data.len);
    const next_encoded_len: ?usize = std.math.add(usize, context.encoder.bytes.items.len, encoded_len) catch null;
    if (context.encoder.count != 0 and
        (context.encoder.count >= context.max_entries or
            next_encoded_len == null or next_encoded_len.? > context.max_bytes))
    {
        context.next_lsn = entry.lsn;
        context.done = false;
        return .stop;
    }
    try context.encoder.append(alloc, .{ .lsn = entry.lsn, .data = entry.data });
    context.next_lsn = try std.math.add(u64, entry.lsn, 1);
    return .@"continue";
}

pub fn read(
    raw: ?*anyopaque,
    request: *const abi.WalPositionRequest,
    out_result: *abi.WalReadResult,
) callconv(.c) abi.Status {
    out_result.* = .{};
    if (request.version != abi.abi_version) return .invalid_abi;
    const handle = asHandle(raw) orelse return .invalid_argument;
    const entry = (handle.wal.readAt(alloc, request.lsn) catch |err| return statusFromError(err)) orelse
        return .ok;
    out_result.* = .{
        .buffer = .{
            .ptr = if (entry.data.len == 0) null else @constCast(entry.data.ptr),
            .len = @intCast(entry.data.len),
        },
        .found = 1,
    };
    return .ok;
}

pub fn statsSnapshot(
    raw: ?*anyopaque,
    out_stats: *abi.WalStats,
) callconv(.c) abi.Status {
    out_stats.* = .{};
    const handle = asHandle(raw) orelse return .invalid_argument;
    const stats = handle.wal.statsSnapshot();
    out_stats.* = .{
        .append_calls = stats.append_calls,
        .append_batch_calls = stats.append_batch_calls,
        .logical_entries = stats.logical_entries,
        .physical_commits = stats.physical_commits,
        .grouped_commits = stats.grouped_commits,
        .grouped_requests = stats.grouped_requests,
        .max_requests_per_commit = stats.max_requests_per_commit,
        .max_entries_per_commit = stats.max_entries_per_commit,
        .total_wait_ns = stats.total_wait_ns,
        .total_coalesce_ns = stats.total_coalesce_ns,
        .total_txn_open_ns = stats.total_txn_open_ns,
        .total_put_ns = stats.total_put_ns,
        .total_commit_ns = stats.total_commit_ns,
        .inner_segment_syncs = stats.inner_segment_syncs,
        .inner_index_syncs = stats.inner_index_syncs,
        .post_commit_segment_syncs = stats.post_commit_segment_syncs,
        .post_commit_index_syncs = stats.post_commit_index_syncs,
    };
    return .ok;
}

pub fn directoryStoreId(raw: ?*anyopaque, version: u32, present: *u8, store_id: *[16]u8) callconv(.c) abi.Status {
    present.* = 0;
    store_id.* = @splat(0);
    if (version != abi.abi_version) return .invalid_abi;
    const handle = asHandle(raw) orelse return .invalid_argument;
    const scope = handle.wal.directoryStoreId() catch |err| return statusFromError(err);
    if (scope) |id| {
        store_id.* = id;
        present.* = 1;
    }
    return .ok;
}

pub fn lastLsn(raw: ?*anyopaque, out_last_lsn: *u64) callconv(.c) abi.Status {
    out_last_lsn.* = 0;
    const handle = asHandle(raw) orelse return .invalid_argument;
    out_last_lsn.* = handle.wal.lastLsnSnapshot();
    return .ok;
}

fn asHandle(raw: ?*anyopaque) ?*Handle {
    return @ptrCast(@alignCast(raw orelse return null));
}

fn validBool(value: u8) bool {
    return value <= 1;
}

fn decodeCommitBackend(raw: u32) ?wal_mod.CommitBackend {
    return switch (raw) {
        0 => .sync,
        1 => .worker_thread,
        2 => .async_io,
        3 => .adaptive,
        else => null,
    };
}

fn statusFromError(err: anyerror) abi.Status {
    return error_identity.statusFromError(err);
}

pub fn appendIdempotent(
    raw: ?*anyopaque,
    request: *const abi.WalIdempotentAppendRequest,
    result: *abi.WalIdempotentAppendResult,
) callconv(.c) abi.Status {
    result.* = .{};
    if (request.version != abi.abi_version) return .invalid_abi;
    const handle = asHandle(raw) orelse return .invalid_argument;
    const appended = handle.wal.appendIdempotent(request.key.slice(), request.digest.slice(), request.data.slice()) catch |err| return statusFromError(err);
    result.* = .{ .lsn = appended.lsn, .appended = @intFromBool(appended.appended) };
    return .ok;
}
