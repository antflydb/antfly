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

const std = @import("std");
const Allocator = std.mem.Allocator;
const backend_erased = @import("../backend_erased.zig");
const docstore_mod = @import("../docstore.zig");
const lsm_backend = @import("../lsm_backend.zig");
const mem_backend = @import("../mem_backend.zig");

pub const range_key = "\x00\x00__metadata__:range";
pub const InitialOwnerRange = struct {
    range: docstore_mod.ByteRange,
    namespace: @import("doc_identity.zig").Namespace,
    cancellation: @import("antfly_cancellation").CancellationToken = .none,
    deadline_ns: ?u64 = null,

    /// Borrow both owner-open controls for operations that accept a token.
    pub fn cancellationToken(self: *const @This()) @import("antfly_cancellation").CancellationToken {
        const Adapter = struct {
            fn check(raw: *const anyopaque) !void {
                const initial: *const InitialOwnerRange = @ptrCast(@alignCast(raw));
                try initial.check();
            }
        };
        return .{ .ptr = self, .check_fn = Adapter.check };
    }

    fn check(self: @This()) !void {
        try self.cancellation.check();
        if (self.deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.DeadlineExceeded;
    }
};

/// Cold owner construction happens before the store is published to workers.
/// Persisted split/merge state wins over any historical descriptor hint.
/// Missing older metadata is reconciled with a streaming containment proof,
/// never by admitting existing out-of-range primary rows.
pub fn initializeOwnerRange(alloc: Allocator, store: *docstore_mod.DocStore, initial: InitialOwnerRange) !void {
    try initial.check();
    if (initial.range.end.len != 0 and std.mem.order(u8, initial.range.start, initial.range.end) != .lt) return error.InvalidRangeState;
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        const present = read.get(range_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (present != null) return;
    }
    var txn = try store.beginWriteTxn();
    var txn_open = true;
    defer if (txn_open) txn.abort();
    const present = txn.get(range_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (present != null) return;
    if (try @import("doc_identity.zig").loadNamespaceTxn(&txn)) |namespace|
        if (!namespace.eql(initial.namespace)) return error.IdentityNamespaceMismatch;
    try @import("relational/integrity/topology.zig").requireUnfenced(&txn);
    var scratch: std.ArrayListUnmanaged(u8) = .empty;
    defer scratch.deinit(alloc);
    {
        const keys = @import("../internal_keys.zig");
        var cursor = try txn.openCursor();
        defer cursor.close();
        var row = try cursor.seekAtOrAfter(&.{keys.user_namespace});
        while (row) |entry| : (row = try cursor.next()) {
            try initial.check();
            if (!keys.isInternalUserKey(entry.key)) break;
            if (try keys.decodeStoredDocumentRowKeyScratch(&scratch, alloc, entry.key)) |key|
                if (!initial.range.contains(key)) return error.KeyOutOfRange;
        }
    }
    try initial.check();
    const encoded = try encodeRangeAlloc(alloc, initial.range);
    defer alloc.free(encoded);
    try txn.put(range_key, encoded);
    try txn.commit();
    txn_open = false;
    try store.sync(true);
}
pub const split_delta_final_seq_key = "\x00\x00__metadata__:split_delta_final_seq";
/// A child publishes its copied producers only when installing the
/// ordered successor. Keep this private sidecar with its bootstrap marker.
pub const split_dag_key = "\x00\x00__metadata__:split_dag_bindings";
pub const split_bootstrap_marker_key = "\x00\x00__metadata__:split_bootstrap_marker";

pub const SplitBootstrapMarker = struct {
    transition_id: u64,
    attempt_epoch: u64,
    source_group_id: u64,
    destination_group_id: u64,
    bootstrap_complete: bool,
};

pub fn splitBootstrapMetadataWrites(
    encoded_range: []const u8,
    sequence: u64,
    marker: SplitBootstrapMarker,
    sequence_buf: *[8]u8,
    marker_buf: *[4 * @sizeOf(u64) + 1]u8,
) ![3]docstore_mod.KVPair {
    if (marker.transition_id == 0 or marker.attempt_epoch == 0 or
        marker.source_group_id == 0 or marker.destination_group_id == 0)
    {
        return error.InvalidSplitBootstrapMarker;
    }
    std.mem.writeInt(u64, sequence_buf, sequence, .little);
    std.mem.writeInt(u64, marker_buf[0..8], marker.transition_id, .little);
    std.mem.writeInt(u64, marker_buf[8..16], marker.attempt_epoch, .little);
    std.mem.writeInt(u64, marker_buf[16..24], marker.source_group_id, .little);
    std.mem.writeInt(u64, marker_buf[24..32], marker.destination_group_id, .little);
    marker_buf[32] = @intFromBool(marker.bootstrap_complete);
    return .{
        .{ .key = range_key, .value = encoded_range },
        .{ .key = split_delta_final_seq_key, .value = sequence_buf },
        .{ .key = split_bootstrap_marker_key, .value = marker_buf },
    };
}

pub fn loadRange(alloc: Allocator, store: anytype) !docstore_mod.ByteRange {
    return try loadRangeAtKey(alloc, store, range_key);
}

pub fn loadRangeAtKey(alloc: Allocator, store: anytype, key: []const u8) !docstore_mod.ByteRange {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginProbe();
    defer txn.abort();
    return loadRangeAtKeyTxn(alloc, &txn, key);
}

/// Coverage writers must use the range in their transaction. Split sources
/// retain moved primary rows, so an input revision alone cannot prove ownership.
/// Own both bounds since subsequent point reads can invalidate borrowed bytes.
pub fn loadRangeTxn(alloc: Allocator, txn: anytype) !docstore_mod.ByteRange {
    return loadRangeAtKeyTxn(alloc, txn, range_key);
}

fn loadRangeAtKeyTxn(alloc: Allocator, txn: anytype, key: []const u8) !docstore_mod.ByteRange {
    const borrowed = txn.get(key) catch |err| switch (err) {
        error.NotFound => return .{ .start = "", .end = "" },
        else => return err,
    };
    return decodeRangeAlloc(alloc, borrowed);
}

/// The returned bounds borrow raw; the caller must keep it alive until both
/// bounds have been consumed. Validate all lengths before exposing either span.
pub fn decodeRangeBorrowed(raw: []const u8) !docstore_mod.ByteRange {
    if (raw.len < 8) return error.InvalidRangeState;
    var pos: usize = 0;
    const start_len: usize = std.mem.readInt(u32, raw[pos..][0..4], .little);
    pos += 4;
    if (start_len > raw.len - pos or raw.len - pos - start_len < 4) return error.InvalidRangeState;
    const start = raw[pos .. pos + start_len];
    pos += start_len;

    const end_len: usize = std.mem.readInt(u32, raw[pos..][0..4], .little);
    pos += 4;
    if (end_len != raw.len - pos) return error.InvalidRangeState;
    const end = raw[pos .. pos + end_len];

    return .{
        .start = start,
        .end = end,
    };
}

pub fn decodeRangeAlloc(alloc: Allocator, raw: []const u8) !docstore_mod.ByteRange {
    const borrowed = try decodeRangeBorrowed(raw);
    const start = try alloc.dupe(u8, borrowed.start);
    errdefer alloc.free(start);
    const end = try alloc.dupe(u8, borrowed.end);
    return .{ .start = start, .end = end };
}

/// All posting aliases of a document sort within its encoded component.
/// Translate the cut once per batch, retaining escaped NULs and excluding
/// every descendant of the upper endpoint.
pub fn vectorMemberRange(alloc: Allocator, range: docstore_mod.ByteRange) !docstore_mod.ByteRange {
    const keys = @import("../internal_keys.zig");
    if (range.start.len == 0 and range.end.len == 0) return .{ .start = "", .end = "" };
    const lower = try keys.documentRangeLowerAlloc(alloc, range.start);
    errdefer alloc.free(lower);
    return .{ .start = lower, .end = (try keys.documentRangeEndAlloc(alloc, range.end)) orelse "" };
}

pub fn freeRange(alloc: Allocator, byte_range: docstore_mod.ByteRange) void {
    if (byte_range.start.len > 0) alloc.free(@constCast(byte_range.start));
    if (byte_range.end.len > 0) alloc.free(@constCast(byte_range.end));
}

pub fn saveRange(store: anytype, byte_range: docstore_mod.ByteRange) !void {
    try saveRangeAtKey(store, range_key, byte_range);
}

pub fn saveRangeAtKey(store: anytype, key: []const u8, byte_range: docstore_mod.ByteRange) !void {
    const buf = try encodeRangeAlloc(std.heap.page_allocator, byte_range);
    defer std.heap.page_allocator.free(buf);
    var runtime = try initRuntimeStore(std.heap.page_allocator, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginWrite();
    errdefer txn.abort();
    try txn.put(key, buf);
    try txn.commit();
}

pub fn encodeRangeAlloc(alloc: Allocator, byte_range: docstore_mod.ByteRange) ![]u8 {
    if (byte_range.start.len > std.math.maxInt(u32) or byte_range.end.len > std.math.maxInt(u32))
        return error.RangeTooLarge;
    const boundaries_len = std.math.add(usize, byte_range.start.len, byte_range.end.len) catch
        return error.RangeTooLarge;
    const total_len = std.math.add(usize, 8, boundaries_len) catch return error.RangeTooLarge;
    const buf = try alloc.alloc(u8, total_len);
    errdefer alloc.free(buf);

    var pos: usize = 0;
    std.mem.writeInt(u32, buf[pos..][0..4], @intCast(byte_range.start.len), .little);
    pos += 4;
    @memcpy(buf[pos..][0..byte_range.start.len], byte_range.start);
    pos += byte_range.start.len;
    std.mem.writeInt(u32, buf[pos..][0..4], @intCast(byte_range.end.len), .little);
    pos += 4;
    @memcpy(buf[pos..][0..byte_range.end.len], byte_range.end);
    return buf;
}

pub fn loadSplitDeltaFinalSeq(alloc: Allocator, store: anytype) !u64 {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginProbe();
    defer txn.abort();
    return (try readSplitDeltaFinalSeq(&txn)) orelse 0;
}

fn readSplitDeltaFinalSeq(txn: anytype) !?u64 {
    const raw = txn.get(split_delta_final_seq_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (raw.len != 8) return error.InvalidSplitDeltaFinalSeq;
    return std.mem.readInt(u64, raw[0..8], .little);
}

pub fn saveSplitDeltaFinalSeq(store: anytype, seq: u64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, seq, .little);
    var runtime = try initRuntimeStore(std.heap.page_allocator, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginWrite();
    errdefer txn.abort();
    try txn.put(split_delta_final_seq_key, &buf);
    try txn.commit();
}

pub fn clearSplitDeltaFinalSeq(store: anytype) !void {
    var runtime = try initRuntimeStore(std.heap.page_allocator, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginWrite();
    errdefer txn.abort();
    txn.delete(split_delta_final_seq_key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    try txn.commit();
}

pub fn loadSplitBootstrapMarker(alloc: Allocator, store: anytype) !?SplitBootstrapMarker {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginProbe();
    defer txn.abort();
    return readSplitBootstrapMarker(&txn);
}

pub const SplitImportProgress = struct {
    marker: SplitBootstrapMarker,
    sequence: u64,
};

/// Both facts must describe the same committed destination state.
pub fn loadSplitImportProgress(alloc: Allocator, store: anytype, expected: docstore_mod.ByteRange) !?SplitImportProgress {
    var runtime = try initRuntimeStore(alloc, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginProbe();
    defer txn.abort();
    return readSplitImportProgress(&txn, expected);
}

pub fn readSplitImportProgress(txn: anytype, expected: docstore_mod.ByteRange) !?SplitImportProgress {
    const marker = (try readSplitBootstrapMarker(txn)) orelse return null;
    const encoded_range = txn.get(range_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    const range = try decodeRangeBorrowed(encoded_range);
    if (!std.mem.eql(u8, range.start, expected.start) or !std.mem.eql(u8, range.end, expected.end))
        return null;
    const sequence = (try readSplitDeltaFinalSeq(txn)) orelse return null;
    return .{ .marker = marker, .sequence = sequence };
}

// Keep the pending bit in the fixed-width marker. Reading replay progress
// on every delta must not require fetching the complete producer roster.
const pending_dag = 2;
const BootstrapRecord = struct { marker: SplitBootstrapMarker, dag_pending: bool };

pub fn readSplitBootstrapMarker(txn: anytype) !?SplitBootstrapMarker {
    return (try readBootstrapRecord(txn) orelse return null).marker;
}

fn readBootstrapRecord(txn: anytype) !?BootstrapRecord {
    const borrowed = txn.get(split_bootstrap_marker_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (borrowed.len != 4 * @sizeOf(u64) + 1) return error.InvalidSplitBootstrapMarker;
    const bootstrap_complete = switch (borrowed[32]) {
        0 => false,
        1, pending_dag => true,
        else => return error.InvalidSplitBootstrapMarker,
    };
    return .{ .dag_pending = borrowed[32] == pending_dag, .marker = .{
        .transition_id = std.mem.readInt(u64, borrowed[0..8], .little),
        .attempt_epoch = std.mem.readInt(u64, borrowed[8..16], .little),
        .source_group_id = std.mem.readInt(u64, borrowed[16..24], .little),
        .destination_group_id = std.mem.readInt(u64, borrowed[24..32], .little),
        .bootstrap_complete = bootstrap_complete,
    } };
}

pub fn pendingSplitDag(txn: anytype) !?[]const u8 {
    const record = try readBootstrapRecord(txn) orelse return error.SplitBootstrapIncomplete;
    const roster = txn.get(split_dag_key) catch |err| switch (err) {
        error.NotFound => if (record.dag_pending) return error.SplitBootstrapIncomplete else return null,
        else => return err,
    };
    if (!record.dag_pending) return error.ConflictingSplitTransition;
    return roster;
}

/// Retire the roster and its pending bit with the successor, never during
/// a probe. The ordinary completed marker is still needed by replay.
pub fn finishSplitDag(txn: anytype, marker: SplitBootstrapMarker) !void {
    var buf: [4 * @sizeOf(u64) + 1]u8 = undefined;
    try txn.put(split_bootstrap_marker_key, encodeSplitBootstrapMarker(marker, &buf));
    try txn.delete(split_dag_key);
}

pub fn saveSplitBootstrapMarker(store: anytype, marker: SplitBootstrapMarker) !void {
    var buf: [4 * @sizeOf(u64) + 1]u8 = undefined;
    const encoded = encodeSplitBootstrapMarker(marker, &buf);
    var runtime = try initRuntimeStore(std.heap.page_allocator, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginWrite();
    errdefer txn.abort();
    try txn.put(split_bootstrap_marker_key, encoded);
    try txn.commit();
}

pub fn encodeSplitDeltaFinalSeq(seq: u64, buf: *[8]u8) []const u8 {
    std.mem.writeInt(u64, buf, seq, .little);
    return buf;
}

pub fn encodeSplitBootstrapMarker(marker: SplitBootstrapMarker, buf: *[4 * @sizeOf(u64) + 1]u8) []const u8 {
    return encodeSplitBootstrapRecord(marker, false, buf);
}

pub fn encodeSplitBootstrapRecord(marker: SplitBootstrapMarker, dag_pending: bool, buf: *[4 * @sizeOf(u64) + 1]u8) []const u8 {
    std.debug.assert(!dag_pending or marker.bootstrap_complete);
    std.mem.writeInt(u64, buf[0..8], marker.transition_id, .little);
    std.mem.writeInt(u64, buf[8..16], marker.attempt_epoch, .little);
    std.mem.writeInt(u64, buf[16..24], marker.source_group_id, .little);
    std.mem.writeInt(u64, buf[24..32], marker.destination_group_id, .little);
    buf[32] = if (dag_pending) pending_dag else @intFromBool(marker.bootstrap_complete);
    return buf;
}

pub fn clearSplitBootstrapMarker(store: anytype) !void {
    var runtime = try initRuntimeStore(std.heap.page_allocator, store);
    defer runtime.deinit();
    var txn = try runtime.store.beginWrite();
    errdefer txn.abort();
    txn.delete(split_dag_key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    txn.delete(split_bootstrap_marker_key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    try txn.commit();
}

const RuntimeStoreHandle = struct {
    store: backend_erased.Store,
    owned: bool,

    pub fn deinit(self: *@This()) void {
        if (self.owned) self.store.deinit();
    }
};

fn initRuntimeStore(alloc: Allocator, store: anytype) !RuntimeStoreHandle {
    const T = @TypeOf(store);
    if (T == backend_erased.Store) return .{ .store = store, .owned = false };
    if (T == *backend_erased.Store) return .{ .store = store.*, .owned = false };

    switch (@typeInfo(T)) {
        .pointer => |ptr| {
            if (@hasDecl(ptr.child, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
        else => {
            if (@hasDecl(T, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
    }

    return .{
        .store = try backend_erased.storeFrom(alloc, store),
        .owned = true,
    };
}

test "range state saves and loads namespaced ranges" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/range-state", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);

    var store = try docstore_mod.DocStore.open(std.testing.allocator, path_z.ptr, .{});
    defer store.close();

    try saveRangeAtKey(&store, "group-range:7", .{
        .start = "doc:b",
        .end = "doc:m",
    });

    const loaded = try loadRangeAtKey(std.testing.allocator, &store, "group-range:7");
    defer freeRange(std.testing.allocator, loaded);

    try std.testing.expectEqualStrings("doc:b", loaded.start);
    try std.testing.expectEqualStrings("doc:m", loaded.end);
}

test "range state persists multi-kibibyte split boundaries" {
    var backend = mem_backend.Backend.init(std.testing.allocator, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();

    const start = try std.testing.allocator.alloc(u8, 8 * 1024);
    defer std.testing.allocator.free(start);
    @memset(start, 'a');
    const end = try std.testing.allocator.alloc(u8, 12 * 1024);
    defer std.testing.allocator.free(end);
    @memset(end, 'z');

    try saveRangeAtKey(runtime, "group-range:large", .{ .start = start, .end = end });
    const loaded = try loadRangeAtKey(std.testing.allocator, runtime, "group-range:large");
    defer freeRange(std.testing.allocator, loaded);
    try std.testing.expectEqualSlices(u8, start, loaded.start);
    try std.testing.expectEqualSlices(u8, end, loaded.end);
}

test "range state returns empty range for missing namespaced key" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/range-state-empty", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);

    var store = try docstore_mod.DocStore.open(std.testing.allocator, path_z.ptr, .{});
    defer store.close();

    const loaded = try loadRangeAtKey(std.testing.allocator, &store, "group-range:missing");
    defer freeRange(std.testing.allocator, loaded);

    try std.testing.expectEqualStrings("", loaded.start);
    try std.testing.expectEqualStrings("", loaded.end);
}

test "range state saves and loads via memory backend store" {
    var backend = mem_backend.Backend.init(std.testing.allocator, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();

    try saveRangeAtKey(runtime, "group-range:9", .{
        .start = "doc:c",
        .end = "doc:q",
    });

    const loaded = try loadRangeAtKey(std.testing.allocator, runtime, "group-range:9");
    defer freeRange(std.testing.allocator, loaded);

    try std.testing.expectEqualStrings("doc:c", loaded.start);
    try std.testing.expectEqualStrings("doc:q", loaded.end);

    try saveSplitDeltaFinalSeq(runtime, 17);
    try std.testing.expectEqual(@as(u64, 17), try loadSplitDeltaFinalSeq(std.testing.allocator, runtime));
    try clearSplitDeltaFinalSeq(runtime);
    try std.testing.expectEqual(@as(u64, 0), try loadSplitDeltaFinalSeq(std.testing.allocator, runtime));
}

test "split bootstrap marker distinguishes reservation from completion" {
    var backend = mem_backend.Backend.init(std.testing.allocator, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();

    try saveSplitBootstrapMarker(runtime, .{
        .transition_id = 41,
        .attempt_epoch = 7,
        .source_group_id = 42,
        .destination_group_id = 43,
        .bootstrap_complete = false,
    });
    const reserved = (try loadSplitBootstrapMarker(std.testing.allocator, runtime)) orelse
        return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 41), reserved.transition_id);
    try std.testing.expectEqual(@as(u64, 7), reserved.attempt_epoch);
    try std.testing.expectEqual(@as(u64, 42), reserved.source_group_id);
    try std.testing.expectEqual(@as(u64, 43), reserved.destination_group_id);
    try std.testing.expect(!reserved.bootstrap_complete);

    try saveSplitBootstrapMarker(runtime, .{
        .transition_id = 41,
        .attempt_epoch = 7,
        .source_group_id = 42,
        .destination_group_id = 43,
        .bootstrap_complete = true,
    });
    const completed = (try loadSplitBootstrapMarker(std.testing.allocator, runtime)) orelse
        return error.TestUnexpectedResult;
    try std.testing.expect(completed.bootstrap_complete);

    try clearSplitBootstrapMarker(runtime);
    try std.testing.expect((try loadSplitBootstrapMarker(std.testing.allocator, runtime)) == null);
}

test "range state saves and loads via lsm backend store" {
    var backend = lsm_backend.Backend.init(std.testing.allocator, .{ .flush_threshold = 2 });
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();

    try saveRangeAtKey(runtime, "group-range:10", .{
        .start = "doc:d",
        .end = "doc:r",
    });

    const loaded = try loadRangeAtKey(std.testing.allocator, runtime, "group-range:10");
    defer freeRange(std.testing.allocator, loaded);

    try std.testing.expectEqualStrings("doc:d", loaded.start);
    try std.testing.expectEqualStrings("doc:r", loaded.end);

    try saveSplitDeltaFinalSeq(runtime, 21);
    try std.testing.expectEqual(@as(u64, 21), try loadSplitDeltaFinalSeq(std.testing.allocator, runtime));
    try clearSplitDeltaFinalSeq(runtime);
    try std.testing.expectEqual(@as(u64, 0), try loadSplitDeltaFinalSeq(std.testing.allocator, runtime));
}

test "range state lsm point loads do not clone mutable snapshot" {
    var backend = lsm_backend.Backend.init(std.testing.allocator, .{ .flush_threshold = 1024 });
    defer backend.close();

    var runtime = try backend.runtimeStore(std.testing.allocator, .{ .name = "docs" });
    defer runtime.deinit();

    try saveRangeAtKey(runtime, "group-range:11", .{
        .start = "doc:e",
        .end = "doc:s",
    });
    try saveSplitDeltaFinalSeq(runtime, 34);

    const before = backend.snapshotMaintenanceStats();
    const loaded = try loadRangeAtKey(std.testing.allocator, runtime, "group-range:11");
    defer freeRange(std.testing.allocator, loaded);
    try std.testing.expectEqualStrings("doc:e", loaded.start);
    try std.testing.expectEqualStrings("doc:s", loaded.end);
    try std.testing.expectEqual(@as(u64, 34), try loadSplitDeltaFinalSeq(std.testing.allocator, runtime));
    const after = backend.snapshotMaintenanceStats();
    try std.testing.expectEqual(before.mutable_snapshot_clone_calls, after.mutable_snapshot_clone_calls);
}

test "range state borrowed decode validates complete framing before allocation and retains binary bounds" {
    const raw = "\x02\x00\x00\x00\x00a\x02\x00\x00\x00\xff\x00";
    const borrowed = try decodeRangeBorrowed(raw);
    try std.testing.expectEqualStrings("\x00a", borrowed.start);
    try std.testing.expectEqualStrings("\xff\x00", borrowed.end);
    const owned = try decodeRangeAlloc(std.testing.allocator, raw);
    defer freeRange(std.testing.allocator, owned);
    try std.testing.expectEqualStrings(borrowed.start, owned.start);
    try std.testing.expectEqualStrings(borrowed.end, owned.end);
    var none = std.heap.FixedBufferAllocator.init(&.{});
    for (0..raw.len) |length| {
        try std.testing.expectError(error.InvalidRangeState, decodeRangeBorrowed(raw[0..length]));
        try std.testing.expectError(error.InvalidRangeState, decodeRangeAlloc(none.allocator(), raw[0..length]));
    }
    try std.testing.expectError(error.InvalidRangeState, decodeRangeBorrowed(raw ++ "extra"));
    try std.testing.expectError(error.InvalidRangeState, decodeRangeBorrowed("\xff\xff\xff\xff\x00\x00\x00\x00"));
}
