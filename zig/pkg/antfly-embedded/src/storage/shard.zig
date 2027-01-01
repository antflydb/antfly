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

//! Range-based shard splitting with a 5-phase state machine and delta tracking.
//!
//! Matches Go antfly's PrepareSplit/Split/FinalizeSplit lifecycle:
//!   - Split state persisted in the document store under `splitstate:current`
//!   - Split deltas stored under `splitdelta:<seq>` (u64 big-endian for sorted iteration)
//!   - streamRange for copying data between DocStores
//!   - validateKeyOwnership considering active split state

const std = @import("std");
const Allocator = std.mem.Allocator;
const platform_time = @import("antfly_platform").time;
const backend_erased = @import("backend_erased.zig");
const backend_scan = @import("backend_scan.zig");
const lsm_backend = @import("lsm_backend.zig");
const mem_backend = @import("mem_backend.zig");
const docstore = @import("docstore.zig");
const internal_keys = @import("internal_keys.zig");
const DocStore = docstore.DocStore;
const KVPair = docstore.KVPair;
const OwnedKVPair = docstore.OwnedKVPair;
const ByteRange = docstore.ByteRange;

// ============================================================================
// Split state machine
// ============================================================================

pub const SplitPhase = enum(u8) {
    none = 0,
    prepare = 1,
    splitting = 2,
    finalizing = 3,
    rolling_back = 4,
};

// A local copy has no participant streaming its deltas. Keep its progress
// in the parent's existing intent, private to this store. The distributed
// protocol uses its own bootstrap and applied-delta receipts.
const LocalCopy = enum { none, copying, ready };

pub const SplitState = struct {
    phase: SplitPhase,
    local_copy: LocalCopy = .none,
    split_key: []const u8,
    new_shard_id: u64,
    started_at: u64,
    original_range_end: []const u8,
};

pub const SplitDelta = struct {
    sequence: u64,
    timestamp: u64,
    writes: []OwnedKVPair,
    deletes: [][]u8,
};

// ============================================================================
// Binary encoding for SplitState
// ============================================================================

// Distinct disk tags preserve the public five-phase API and legacy wire
// format. An unmarked PREPARE never certifies that a copy finished.
const copying_tag: u8 = 0x80;
const ready_tag: u8 = 0x81;

/// Encode SplitState to binary:
/// [phase:u8][split_key_len:u32 LE][split_key][new_shard_id:u64 LE]
/// [started_at:u64 LE][orig_end_len:u32 LE][orig_end]
fn encodeSplitStateAlloc(alloc: Allocator, state: *const SplitState) ![]u8 {
    if (state.split_key.len > std.math.maxInt(u32) or state.original_range_end.len > std.math.maxInt(u32))
        return error.SplitStateTooLarge;
    const keys_len = std.math.add(usize, state.split_key.len, state.original_range_end.len) catch
        return error.SplitStateTooLarge;
    const encoded_len = std.math.add(usize, 1 + 4 + 8 + 8 + 4, keys_len) catch
        return error.SplitStateTooLarge;
    const buf = try alloc.alloc(u8, encoded_len);
    errdefer alloc.free(buf);
    var pos: usize = 0;
    std.debug.assert(state.local_copy == .none or state.phase == .prepare);
    buf[pos] = switch (state.local_copy) {
        .none => @backingInt(state.phase),
        .copying => copying_tag,
        .ready => ready_tag,
    };
    pos += 1;

    const sk_len: u32 = @intCast(state.split_key.len);
    @memcpy(buf[pos..][0..4], std.mem.asBytes(&std.mem.nativeToLittle(u32, sk_len)));
    pos += 4;
    @memcpy(buf[pos..][0..state.split_key.len], state.split_key);
    pos += state.split_key.len;

    @memcpy(buf[pos..][0..8], std.mem.asBytes(&std.mem.nativeToLittle(u64, state.new_shard_id)));
    pos += 8;
    @memcpy(buf[pos..][0..8], std.mem.asBytes(&std.mem.nativeToLittle(u64, state.started_at)));
    pos += 8;

    const oe_len: u32 = @intCast(state.original_range_end.len);
    @memcpy(buf[pos..][0..4], std.mem.asBytes(&std.mem.nativeToLittle(u32, oe_len)));
    pos += 4;
    @memcpy(buf[pos..][0..state.original_range_end.len], state.original_range_end);
    pos += state.original_range_end.len;

    std.debug.assert(pos == buf.len);
    return buf;
}

/// Decode SplitState from binary. Returned slices point into `data`.
fn decodeSplitState(data: []const u8) ?SplitState {
    if (data.len < 1 + 4 + 8 + 8 + 4) return null;
    var pos: usize = 0;

    const local_copy: LocalCopy = switch (data[pos]) {
        copying_tag => .copying,
        ready_tag => .ready,
        else => .none,
    };
    const phase: SplitPhase = if (local_copy == .none)
        std.enums.fromInt(SplitPhase, data[pos]) orelse return null
    else
        .prepare;
    pos += 1;

    const sk_len: usize = std.mem.readInt(u32, data[pos..][0..4], .little);
    pos += 4;
    if (sk_len > data.len - pos) return null;
    const split_key = data[pos..][0..sk_len];
    pos += sk_len;

    if (pos + 8 + 8 + 4 > data.len) return null;
    const new_shard_id = std.mem.littleToNative(u64, @as(*align(1) const u64, @ptrCast(data[pos..][0..8])).*);
    pos += 8;
    const started_at = std.mem.littleToNative(u64, @as(*align(1) const u64, @ptrCast(data[pos..][0..8])).*);
    pos += 8;

    const oe_len: usize = std.mem.readInt(u32, data[pos..][0..4], .little);
    pos += 4;
    if (oe_len != data.len - pos) return null;
    const original_range_end = data[pos..][0..oe_len];

    return .{
        .phase = phase,
        .local_copy = local_copy,
        .split_key = split_key,
        .new_shard_id = new_shard_id,
        .started_at = started_at,
        .original_range_end = original_range_end,
    };
}

// ============================================================================
// Delta encoding
// ============================================================================

/// Encode a delta: [timestamp:u64 LE][num_writes:u32 LE][num_deletes:u32 LE]
///   writes: [key_len:u32 LE][key][val_len:u32 LE][val] ...
///   deletes: [key_len:u32 LE][key] ...
pub fn encodeSplitDeltaAlloc(alloc: Allocator, timestamp: u64, writes: []const KVPair, deletes: []const []const u8) ![]u8 {
    return try encodeSplitDeltaCombinedAlloc(alloc, timestamp, writes, deletes, &.{}, null);
}

/// Encode ordinary writes plus values borrowed from promotion source keys in
/// the caller's write transaction. Only the final encoded delta is allocated;
/// document-sized promotion values are never copied into an intermediate list.
pub fn encodeSplitDeltaWithPromotionsAlloc(
    alloc: Allocator,
    timestamp: u64,
    writes: []const KVPair,
    deletes: []const []const u8,
    promotions: []const DocStore.KeyPromotion,
    txn: *DocStore.Batch.BatchTxn,
) ![]u8 {
    return try encodeSplitDeltaCombinedAlloc(alloc, timestamp, writes, deletes, promotions, txn);
}

pub fn splitDeltaWithPromotionsEncodedSize(
    writes: []const KVPair,
    deletes: []const []const u8,
    promotions: []const DocStore.KeyPromotion,
    txn: *DocStore.Batch.BatchTxn,
) !usize {
    return try splitDeltaCombinedEncodedSize(writes, deletes, promotions, txn);
}

fn splitDeltaCombinedEncodedSize(
    writes: []const KVPair,
    deletes: []const []const u8,
    promotions: []const DocStore.KeyPromotion,
    maybe_txn: ?*DocStore.Batch.BatchTxn,
) !usize {
    if (promotions.len > 0 and maybe_txn == null) return error.InvalidSplitDeltaPromotion;
    const write_count = std.math.add(usize, writes.len, promotions.len) catch
        return error.SplitDeltaTooLarge;
    if (write_count > std.math.maxInt(u32) or deletes.len > std.math.maxInt(u32))
        return error.SplitDeltaTooLarge;

    var size: usize = 16;
    for (writes) |kv| {
        if (kv.key.len > std.math.maxInt(u32) or kv.value.len > std.math.maxInt(u32))
            return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, 8) catch return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, kv.key.len) catch return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, kv.value.len) catch return error.SplitDeltaTooLarge;
    }
    for (promotions) |promotion| {
        const value = try maybe_txn.?.get(promotion.source_key);
        if (promotion.destination_key.len > std.math.maxInt(u32) or value.len > std.math.maxInt(u32))
            return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, 8) catch return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, promotion.destination_key.len) catch return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, value.len) catch return error.SplitDeltaTooLarge;
    }
    for (deletes) |key| {
        if (key.len > std.math.maxInt(u32)) return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, 4) catch return error.SplitDeltaTooLarge;
        size = std.math.add(usize, size, key.len) catch return error.SplitDeltaTooLarge;
    }
    return size;
}

fn encodeSplitDeltaCombinedAlloc(
    alloc: Allocator,
    timestamp: u64,
    writes: []const KVPair,
    deletes: []const []const u8,
    promotions: []const DocStore.KeyPromotion,
    maybe_txn: ?*DocStore.Batch.BatchTxn,
) ![]u8 {
    const write_count = std.math.add(usize, writes.len, promotions.len) catch
        return error.SplitDeltaTooLarge;
    const size = try splitDeltaCombinedEncodedSize(writes, deletes, promotions, maybe_txn);

    const buf = try alloc.alloc(u8, size);
    errdefer alloc.free(buf);
    var pos: usize = 0;
    std.mem.writeInt(u64, buf[pos..][0..8], timestamp, .little);
    pos += 8;
    std.mem.writeInt(u32, buf[pos..][0..4], @intCast(write_count), .little);
    pos += 4;
    std.mem.writeInt(u32, buf[pos..][0..4], @intCast(deletes.len), .little);
    pos += 4;

    for (writes) |kv| {
        std.mem.writeInt(u32, buf[pos..][0..4], @intCast(kv.key.len), .little);
        pos += 4;
        @memcpy(buf[pos..][0..kv.key.len], kv.key);
        pos += kv.key.len;
        std.mem.writeInt(u32, buf[pos..][0..4], @intCast(kv.value.len), .little);
        pos += 4;
        @memcpy(buf[pos..][0..kv.value.len], kv.value);
        pos += kv.value.len;
    }
    for (promotions) |promotion| {
        const value = try maybe_txn.?.get(promotion.source_key);
        std.mem.writeInt(u32, buf[pos..][0..4], @intCast(promotion.destination_key.len), .little);
        pos += 4;
        @memcpy(buf[pos..][0..promotion.destination_key.len], promotion.destination_key);
        pos += promotion.destination_key.len;
        std.mem.writeInt(u32, buf[pos..][0..4], @intCast(value.len), .little);
        pos += 4;
        @memcpy(buf[pos..][0..value.len], value);
        pos += value.len;
    }
    for (deletes) |key| {
        std.mem.writeInt(u32, buf[pos..][0..4], @intCast(key.len), .little);
        pos += 4;
        @memcpy(buf[pos..][0..key.len], key);
        pos += key.len;
    }
    std.debug.assert(pos == buf.len);
    return buf;
}

/// Consume the borrowed fields in wire order. Shape validation and the
/// owning decoder must agree, including on empty fields and trailing bytes.
const SplitDeltaReader = struct {
    timestamp: u64,
    writes_left: usize,
    deletes_left: usize,
    rest: []const u8,

    const Change = union(enum) { write: KVPair, delete: []const u8 };

    fn init(data: []const u8) error{InvalidDelta}!SplitDeltaReader {
        if (data.len < 16) return error.InvalidDelta;
        const writes: usize = std.mem.readInt(u32, data[8..12], .little);
        const deletes: usize = std.mem.readInt(u32, data[12..16], .little);
        const body = data[16..];
        // Reserve space for both sets of length words without overflowing.
        if (writes > body.len / 8 or deletes > (body.len - writes * 8) / 4) return error.InvalidDelta;
        return .{
            .timestamp = std.mem.readInt(u64, data[0..8], .little),
            .writes_left = writes,
            .deletes_left = deletes,
            .rest = body,
        };
    }

    fn field(self: *SplitDeltaReader) error{InvalidDelta}![]const u8 {
        if (self.rest.len < 4) return error.InvalidDelta;
        const n: usize = std.mem.readInt(u32, self.rest[0..4], .little);
        self.rest = self.rest[4..];
        if (n > self.rest.len) return error.InvalidDelta;
        const bytes = self.rest[0..n];
        self.rest = self.rest[n..];
        return bytes;
    }

    fn next(self: *SplitDeltaReader) error{InvalidDelta}!?Change {
        if (self.writes_left != 0) {
            self.writes_left -= 1;
            const key = try self.field();
            return .{ .write = .{ .key = key, .value = try self.field() } };
        }
        if (self.deletes_left != 0) {
            self.deletes_left -= 1;
            return .{ .delete = try self.field() };
        }
        if (self.rest.len != 0) return error.InvalidDelta;
        return null;
    }
};

/// Validate the complete delta without allocating or copying document bytes.
pub fn validateSplitDelta(data: []const u8) error{InvalidDelta}!void {
    var reader = try SplitDeltaReader.init(data);
    while (try reader.next()) |_| {}
}

/// Decode a delta from binary. Caller owns returned SplitDelta memory.
pub fn decodeSplitDeltaAlloc(alloc: Allocator, seq: u64, data: []const u8) !SplitDelta {
    var reader = try SplitDeltaReader.init(data);
    const writes = try alloc.alloc(OwnedKVPair, reader.writes_left);
    var writes_initialized: usize = 0;
    errdefer {
        for (writes[0..writes_initialized]) |w| {
            alloc.free(w.key);
            alloc.free(w.value);
        }
        alloc.free(writes);
    }
    const deletes = try alloc.alloc([]u8, reader.deletes_left);
    var deletes_initialized: usize = 0;
    errdefer {
        for (deletes[0..deletes_initialized]) |key| alloc.free(key);
        alloc.free(deletes);
    }

    while (try reader.next()) |change| switch (change) {
        .write => |kv| {
            const key = try alloc.dupe(u8, kv.key);
            errdefer alloc.free(key);
            writes[writes_initialized] = .{ .key = key, .value = try alloc.dupe(u8, kv.value) };
            writes_initialized += 1;
        },
        .delete => |key| {
            deletes[deletes_initialized] = try alloc.dupe(u8, key);
            deletes_initialized += 1;
        },
    };
    return .{ .sequence = seq, .timestamp = reader.timestamp, .writes = writes, .deletes = deletes };
}

/// Free a SplitDelta.
pub fn freeDelta(alloc: Allocator, delta: *const SplitDelta) void {
    for (delta.writes) |w| {
        alloc.free(w.key);
        alloc.free(w.value);
    }
    alloc.free(delta.writes);
    for (delta.deletes) |d| alloc.free(d);
    alloc.free(delta.deletes);
}

/// Free a slice of SplitDeltas returned from listDeltasAfter.
pub fn freeDeltas(alloc: Allocator, deltas: []SplitDelta) void {
    for (deltas) |*d| freeDelta(alloc, d);
    alloc.free(deltas);
}

// ============================================================================
// Split-state key helpers
// ============================================================================

const split_state_key = "splitstate:current";
const delta_prefix = "splitdelta:";

/// Build delta key: "splitdelta:<seq as u64 big-endian>"
fn deltaKey(buf: *[19]u8, seq: u64) []const u8 {
    @memcpy(buf[0..11], delta_prefix);
    const be = std.mem.nativeToBig(u64, seq);
    @memcpy(buf[11..19], std.mem.asBytes(&be));
    return buf[0..19];
}

/// Parse sequence number from a delta key.
fn parseDeltaSeq(key: []const u8) ?u64 {
    if (key.len != 19) return null;
    if (!std.mem.startsWith(u8, key, delta_prefix)) return null;
    return std.mem.bigToNative(u64, @as(*align(1) const u64, @ptrCast(key[11..19])).*);
}

fn isSplitMetadataKey(key: []const u8) bool {
    return std.mem.startsWith(u8, key, split_state_key) or std.mem.startsWith(u8, key, delta_prefix);
}

// ============================================================================
// ShardManager
// ============================================================================

pub const KeyOwnershipError = error{
    KeyOutOfRange,
    SplitInProgress,
};

pub fn validateRangeOwnership(byte_range: ByteRange, key: []const u8) KeyOwnershipError!void {
    if (!byte_range.contains(key)) return error.KeyOutOfRange;
}

pub fn isSplitBoundaryKey(key: []const u8) bool {
    return std.mem.eql(u8, key, split_state_key) or std.mem.eql(u8, key, @import("db/range_state.zig").range_key);
}

fn validateCopyWrite(split_state: ?SplitState, key: []const u8) KeyOwnershipError!void {
    const state = split_state orelse return;
    if ((state.local_copy != .none or state.phase == .finalizing) and isSplitBoundaryKey(key)) return error.SplitInProgress;
    // Even if a write of the ready record had an uncertain outcome,
    // the parent may not acknowledge mutations missing from the child.
    if (state.local_copy != .none and std.mem.order(u8, key, state.split_key) != .lt)
        return error.SplitInProgress;
}

pub fn validateSplitAwareOwnership(byte_range: ByteRange, split_state: ?SplitState, key: []const u8) KeyOwnershipError!void {
    try validateCopyWrite(split_state, key);
    validateRangeOwnership(byte_range, key) catch |err| switch (err) {
        error.KeyOutOfRange => {
            const state = split_state orelse return error.KeyOutOfRange;
            if (state.phase == .splitting) {
                const original_range = ByteRange{
                    .start = byte_range.start,
                    .end = state.original_range_end,
                };
                if (original_range.contains(key)) return;
            }
            return error.KeyOutOfRange;
        },
        error.SplitInProgress => return error.SplitInProgress,
    };
}

pub fn validatePrepareSplit(byte_range: ByteRange, split_state: ?SplitState, split_key: []const u8) KeyOwnershipError!void {
    if (@import("db/group_source_identity.zig").splitBoundary(split_key).len != split_key.len) return error.KeyOutOfRange;
    if (split_state) |state| {
        if (state.phase != .none) return error.SplitInProgress;
    }
    try validateRangeOwnership(byte_range, split_key);
    // Empty means -infinity at the start and +infinity at the end. It
    // cannot name a finite cut, even on an unbounded parent.
    if (std.mem.eql(u8, split_key, byte_range.start)) return error.KeyOutOfRange;
}

pub fn validateStartSplit(split_state: ?SplitState, split_key: []const u8) KeyOwnershipError!void {
    if (split_state == null) return error.SplitInProgress;
    const state = split_state.?;
    if (state.phase != .prepare or state.local_copy != .none) return error.SplitInProgress;
    if (split_key.len == 0 or !std.mem.eql(u8, state.split_key, split_key)) return error.KeyOutOfRange;
}

// An open-ended document range ends at the next physical namespace. In
// particular, collecting keys for cleanup must never materialize the replay
// log, identity directory or ownership records that sort after the last row.
fn splitRangeEndAlloc(alloc: Allocator, end: []const u8, encoded: bool) !?[]u8 {
    if (!encoded) return if (end.len == 0) null else try alloc.dupe(u8, end);
    if (end.len == 0) return internal_keys.documentRangeUpperAlloc(alloc, "");
    return internal_keys.documentRangeEndAlloc(alloc, end);
}

test "statement repair split cleanup cuts open document ranges before the replay log" {
    const alloc = std.testing.allocator;
    try std.testing.expect(try splitRangeEndAlloc(alloc, "", false) == null);
    const bound = (try splitRangeEndAlloc(alloc, "", true)).?;
    defer alloc.free(bound);
    try std.testing.expectEqualSlices(u8, &.{internal_keys.user_namespace + 1}, bound);
    const binary_end = (try splitRangeEndAlloc(alloc, "m\x00", true)).?;
    defer alloc.free(binary_end);
    const lower = try internal_keys.documentRangeLowerAlloc(alloc, "m\x00");
    defer alloc.free(lower);
    try std.testing.expectEqualSlices(u8, lower, binary_end);
}

pub fn validateFinalizeSplit(split_state: ?SplitState) KeyOwnershipError!void {
    if (split_state == null) return error.SplitInProgress;
    const state = split_state.?;
    if (state.phase != .splitting and state.phase != .finalizing) return error.SplitInProgress;
    if (state.split_key.len == 0) return error.KeyOutOfRange;
}

pub fn validateRollbackSplit(split_state: ?SplitState) KeyOwnershipError!void {
    const state = split_state orelse return error.SplitInProgress;
    if (state.phase == .finalizing or state.local_copy == .ready) return error.SplitInProgress;
}

pub const ShardManager = struct {
    alloc: Allocator,
    store: backend_erased.Store,
    owns_store: bool,
    byte_range: ByteRange,
    split_state: ?SplitState,
    delta_seq: u64,
    // Owned copies of split state strings
    owned_split_key: []u8,
    owned_orig_end: []u8,
    owned_range_start: []u8,
    owned_range_end: []u8,
    // A DB always uses encoded primary keys, including an empty retained
    // half. Standalone shard stores may still use raw keys.
    encoded_primary: bool = false,

    pub fn init(alloc: Allocator, store: anytype, byte_range: ByteRange) !ShardManager {
        var runtime_store = try initRuntimeStore(alloc, store);
        errdefer runtime_store.deinit();
        const start = try alloc.dupe(u8, byte_range.start);
        errdefer alloc.free(start);
        var mgr = ShardManager{
            .alloc = alloc,
            .store = runtime_store.store,
            .owns_store = runtime_store.owned,
            .byte_range = byte_range,
            .split_state = null,
            .delta_seq = 0,
            .owned_split_key = &.{},
            .owned_orig_end = &.{},
            .owned_range_start = start,
            .owned_range_end = try alloc.dupe(u8, byte_range.end),
        };
        errdefer {
            alloc.free(mgr.owned_range_end);
            alloc.free(mgr.owned_split_key);
            alloc.free(mgr.owned_orig_end);
        }
        mgr.byte_range.start = mgr.owned_range_start;
        mgr.byte_range.end = mgr.owned_range_end;

        // Never re-prepare a child from a pruned parent if the durable
        // decision is temporarily unreadable. Delta numbering is durable too.
        try mgr.loadSplitState();
        try mgr.loadDeltaSeq();
        return mgr;
    }

    pub fn deinit(self: *ShardManager) void {
        if (self.owned_split_key.len > 0) self.alloc.free(self.owned_split_key);
        if (self.owned_orig_end.len > 0) self.alloc.free(self.owned_orig_end);
        self.alloc.free(self.owned_range_start);
        self.alloc.free(self.owned_range_end);
        if (self.owns_store) self.store.deinit();
        self.* = undefined;
    }

    fn loadSplitState(self: *ShardManager) !void {
        const data = storeGetAlloc(self, split_state_key) catch |err| switch (err) {
            error.NotFound => return,
            else => return err,
        };
        defer self.alloc.free(data);

        const state = decodeSplitState(data) orelse return error.CorruptSplitState;
        if (state.phase == .none) return;

        self.owned_split_key = try self.alloc.dupe(u8, state.split_key);
        self.owned_orig_end = try self.alloc.dupe(u8, state.original_range_end);
        self.split_state = .{
            .phase = state.phase,
            .local_copy = state.local_copy,
            .split_key = self.owned_split_key,
            .new_shard_id = state.new_shard_id,
            .started_at = state.started_at,
            .original_range_end = self.owned_orig_end,
        };

        // If we were in splitting phase, range was already narrowed
        if (state.phase == .splitting or state.phase == .finalizing) {
            const end = try self.alloc.dupe(u8, state.split_key);
            self.alloc.free(self.owned_range_end);
            self.owned_range_end = end;
            self.byte_range.end = end;
        }
    }

    fn loadDeltaSeq(self: *ShardManager) !void {
        const all = try self.storeScanPrefix(self.alloc, delta_prefix);
        defer backend_scan.freeResults(self.alloc, all);

        var max_seq: u64 = 0;
        for (all) |kv| {
            const seq = parseDeltaSeq(kv.key) orelse continue;
            max_seq = @max(max_seq, seq);
        }
        self.delta_seq = max_seq;
    }

    fn persistSplitState(self: *ShardManager) !void {
        if (self.split_state) |*state| {
            const encoded = try encodeSplitStateAlloc(self.alloc, state);
            defer self.alloc.free(encoded);
            try storePut(self, split_state_key, encoded);
        }
    }

    fn clearSplitState(self: *ShardManager) !void {
        storeDelete(self, split_state_key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        if (self.owned_split_key.len > 0) {
            self.alloc.free(self.owned_split_key);
            self.owned_split_key = &.{};
        }
        if (self.owned_orig_end.len > 0) {
            self.alloc.free(self.owned_orig_end);
            self.owned_orig_end = &.{};
        }
        self.split_state = null;
    }

    pub fn getByteRange(self: *const ShardManager) ByteRange {
        return self.byte_range;
    }

    /// Once the child can take writes, neither the parent range nor its
    /// intent can be replaced before finalization. A failed copy still owns
    /// its original bounds but can be cancelled explicitly.
    pub fn requireUnsealedRange(self: *const ShardManager) KeyOwnershipError!void {
        if (self.split_state) |state| if (state.phase == .finalizing or state.local_copy != .none) return error.SplitInProgress;
    }

    pub fn requireSplitStateChange(self: *const ShardManager, clearing: bool) KeyOwnershipError!void {
        if (clearing and self.split_state != null) return validateRollbackSplit(self.split_state);
        try self.requireUnsealedRange();
    }

    pub fn splitWriteFenceActive(self: *const ShardManager) bool {
        const state = self.split_state orelse return false;
        return state.phase == .finalizing or state.local_copy != .none;
    }

    /// Inspect the physical effects too. Bootstrap and merge checkpoints
    /// can synthesize a range change without a single input document.
    pub fn validateSplitMetadata(self: *const ShardManager, writes: []const KVPair, deletes: []const []const u8) KeyOwnershipError!void {
        if (!self.splitWriteFenceActive()) return;
        for (writes) |write| if (isSplitBoundaryKey(write.key)) return error.SplitInProgress;
        for (deletes) |key| if (isSplitBoundaryKey(key)) return error.SplitInProgress;
    }

    pub fn setByteRange(self: *ShardManager, byte_range: ByteRange) !void {
        try self.requireUnsealedRange();
        const start = try self.alloc.dupe(u8, byte_range.start);
        errdefer self.alloc.free(start);
        const end = try self.alloc.dupe(u8, byte_range.end);
        errdefer self.alloc.free(end);

        self.replaceByteRangeOwned(start, end);
    }

    /// Replaces the in-memory range without allocation. Ownership of both
    /// buffers transfers to the shard manager.
    pub fn replaceByteRangeOwned(self: *ShardManager, start: []u8, end: []u8) void {
        self.alloc.free(self.owned_range_start);
        self.alloc.free(self.owned_range_end);
        self.owned_range_start = start;
        self.owned_range_end = end;
        self.byte_range = .{
            .start = self.owned_range_start,
            .end = self.owned_range_end,
        };
    }

    pub fn adoptOwnedByteRange(self: *ShardManager, start: []u8, end: []u8) void {
        self.alloc.free(self.owned_range_start);
        self.alloc.free(self.owned_range_end);
        self.owned_range_start = start;
        self.owned_range_end = end;
        self.byte_range = .{ .start = start, .end = end };
    }

    pub fn getSplitState(self: *const ShardManager) ?SplitState {
        return self.split_state;
    }

    pub fn setSplitState(self: *ShardManager, state: ?SplitState) !void {
        try self.requireSplitStateChange(state == null);
        // Only sealSplitRange can publish the finalizing state and both
        // authoritative range bounds in one durable mutation.
        if (state) |next| if (next.phase == .finalizing or next.local_copy != .none) return error.SplitInProgress;
        if (state == null) {
            try self.clearSplitState();
            return;
        }

        if (self.owned_split_key.len > 0) {
            self.alloc.free(self.owned_split_key);
            self.owned_split_key = &.{};
        }
        if (self.owned_orig_end.len > 0) {
            self.alloc.free(self.owned_orig_end);
            self.owned_orig_end = &.{};
        }

        self.owned_split_key = try self.alloc.dupe(u8, state.?.split_key);
        errdefer {
            self.alloc.free(self.owned_split_key);
            self.owned_split_key = &.{};
        }
        self.owned_orig_end = try self.alloc.dupe(u8, state.?.original_range_end);
        errdefer {
            self.alloc.free(self.owned_orig_end);
            self.owned_orig_end = &.{};
        }

        self.split_state = .{
            .phase = state.?.phase,
            .split_key = self.owned_split_key,
            .new_shard_id = state.?.new_shard_id,
            .started_at = state.?.started_at,
            .original_range_end = self.owned_orig_end,
        };

        if (state.?.phase == .splitting or state.?.phase == .finalizing) {
            const new_end = try self.alloc.dupe(u8, state.?.split_key);
            self.alloc.free(self.owned_range_end);
            self.owned_range_end = new_end;
            self.byte_range.end = self.owned_range_end;
        }

        try self.persistSplitState();
    }

    pub fn getDeltaSequence(self: *const ShardManager) u64 {
        return self.delta_seq;
    }

    /// Reserve the next delta key for a caller that will write the encoded
    /// delta through the same DocStore transaction as its primary mutation.
    pub fn reserveSplitDeltaKey(self: *ShardManager, key_buf: *[19]u8) ![]const u8 {
        if (self.split_state == null or self.split_state.?.phase != .splitting)
            return error.SplitInProgress;
        self.delta_seq = std.math.add(u64, self.delta_seq, 1) catch
            return error.SplitDeltaSequenceOverflow;
        return deltaKey(key_buf, self.delta_seq);
    }

    /// Phase 1: Validate split key is in range, set PREPARE phase.
    pub fn prepareSplit(self: *ShardManager, split_key: []const u8) !void {
        return self.beginPrepare(split_key, .none);
    }

    pub fn prepareLocalCopy(self: *ShardManager, split_key: []const u8) !void {
        return self.beginPrepare(split_key, .copying);
    }

    fn beginPrepare(self: *ShardManager, split_key: []const u8, local_copy: LocalCopy) !void {
        try validatePrepareSplit(self.byte_range, self.split_state, split_key);
        const key = try self.alloc.dupe(u8, split_key);
        errdefer self.alloc.free(key);
        const end = try self.alloc.dupe(u8, self.byte_range.end);
        errdefer self.alloc.free(end);
        const next: SplitState = .{
            .phase = .prepare,
            .local_copy = local_copy,
            .split_key = key,
            .new_shard_id = 0,
            .started_at = monotonicNs(),
            .original_range_end = end,
        };
        const encoded = try encodeSplitStateAlloc(self.alloc, &next);
        defer self.alloc.free(encoded);
        try storePut(self, split_state_key, encoded);
        self.owned_split_key = key;
        self.owned_orig_end = end;
        self.split_state = next;
    }

    /// Called only after syncing and closing both child stores, still under
    /// exclusive apply. No right-side mutation can slip past the copy.
    pub fn finishLocalCopy(self: *ShardManager) !void {
        var next = self.split_state orelse return error.SplitInProgress;
        if (next.local_copy != .copying) return error.SplitInProgress;
        next.local_copy = .ready;
        const encoded = try encodeSplitStateAlloc(self.alloc, &next);
        defer self.alloc.free(encoded);
        try storePut(self, split_state_key, encoded);
        self.split_state = next;
    }

    pub fn requireSealableSplit(self: *const ShardManager) KeyOwnershipError!void {
        const state = self.split_state orelse return error.SplitInProgress;
        if (state.local_copy == .ready) {
            if (state.split_key.len == 0) return error.KeyOutOfRange;
            return;
        }
        try validateFinalizeSplit(state);
    }

    /// Phase 2: Narrow range to [start, splitKey), begin tracking deltas.
    pub fn split(self: *ShardManager, new_shard_id: u64, split_key: []const u8) !void {
        try validateStartSplit(self.split_state, split_key);
        const state = &self.split_state.?;

        state.phase = .splitting;
        state.new_shard_id = new_shard_id;

        // Narrow range: end = split_key
        self.alloc.free(self.owned_range_end);
        self.owned_range_end = try self.alloc.dupe(u8, split_key);
        self.byte_range.end = self.owned_range_end;

        self.delta_seq = 0;

        try self.persistSplitState();
    }

    /// Persist the DB's point of no return before any file can be pruned.
    /// Recovery can resume finalization even when no right-side row remains.
    pub fn sealSplitRange(self: *ShardManager) !void {
        const range_state = @import("db/range_state.zig");
        try self.requireSealableSplit();
        var next = self.split_state.?;
        next.phase = .finalizing;
        next.local_copy = .none;
        const end = try self.alloc.dupe(u8, next.split_key);
        errdefer self.alloc.free(end);
        const encoded = try encodeSplitStateAlloc(self.alloc, &next);
        defer self.alloc.free(encoded);
        const bounds = try range_state.encodeRangeAlloc(self.alloc, .{ .start = self.byte_range.start, .end = end });
        defer self.alloc.free(bounds);
        try storePutBatch(self, &.{
            .{ .key = split_state_key, .value = encoded },
            .{ .key = range_state.range_key, .value = bounds },
        }, &.{});
        self.alloc.free(self.owned_range_end);
        self.owned_range_end = end;
        self.byte_range.end = end;
        self.split_state = next;
    }

    /// Phase 3: Physically reclaim the right-hand range, then clear state.
    pub fn finalizeSplit(self: *ShardManager) !void {
        try validateFinalizeSplit(self.split_state);
        const state = &self.split_state.?;

        state.phase = .finalizing;
        try self.persistSplitState();

        const internal_user_keys = try self.storeUsesInternalUserKeys();
        const physical_split_key = if (internal_user_keys)
            try internal_keys.documentRangeLowerAlloc(self.alloc, state.split_key)
        else
            try self.alloc.dupe(u8, state.split_key);
        defer self.alloc.free(physical_split_key);

        const physical_orig_end = try splitRangeEndAlloc(self.alloc, state.original_range_end, internal_user_keys);
        defer if (physical_orig_end) |bound| self.alloc.free(bound);

        const to_delete = try self.storeScanRange(
            self.alloc,
            physical_split_key,
            if (physical_orig_end) |bound| bound else "",
        );
        defer backend_scan.freeResults(self.alloc, to_delete);

        if (to_delete.len > 0) {
            var del_keys = std.ArrayListUnmanaged([]const u8).empty;
            defer del_keys.deinit(self.alloc);

            for (to_delete) |kv| {
                if (isSplitMetadataKey(kv.key)) continue;
                if (internal_user_keys and !internal_keys.isInternalUserKey(kv.key)) continue;
                try del_keys.append(self.alloc, kv.key);
            }

            const no_writes: []const KVPair = &.{};
            try storePutBatch(self, no_writes, del_keys.items);
        }

        // Clear deltas
        try self.clearDeltas();

        // Clear split state
        try self.clearSplitState();
    }

    fn storeUsesInternalUserKeys(self: *ShardManager) !bool {
        if (self.encoded_primary) return true;
        const prefix = [_]u8{internal_keys.user_namespace};
        const keys = try self.storeScanPrefix(self.alloc, prefix[0..]);
        defer backend_scan.freeResults(self.alloc, keys);
        if (keys.len == 0) return false;
        return keys[0].key.len > 0 and keys[0].key[0] == internal_keys.user_namespace;
    }

    /// Rollback: restore original range, clear state + deltas.
    pub fn rollbackSplit(self: *ShardManager) !void {
        try validateRollbackSplit(self.split_state);
        const state = &self.split_state.?;

        // Restore original range end
        const orig_end = try self.alloc.dupe(u8, state.original_range_end);
        self.alloc.free(self.owned_range_end);
        self.owned_range_end = orig_end;
        self.byte_range.end = self.owned_range_end;

        // Clear deltas
        try self.clearDeltas();

        // Clear state
        try self.clearSplitState();
    }

    /// Append a split delta (changes that happened during split).
    pub fn appendSplitDelta(self: *ShardManager, timestamp: u64, writes: []const KVPair, deletes: []const []const u8) !void {
        var key_buf: [19]u8 = undefined;
        const key = try self.reserveSplitDeltaKey(&key_buf);
        const encoded = try encodeSplitDeltaAlloc(self.alloc, timestamp, writes, deletes);
        defer self.alloc.free(encoded);
        try storePut(self, key, encoded);
    }

    /// List all deltas with sequence > after_seq. Caller owns returned memory.
    pub fn listDeltasAfter(self: *ShardManager, alloc: Allocator, after_seq: u64) ![]SplitDelta {
        const all = try self.storeScanPrefix(alloc, delta_prefix);
        defer backend_scan.freeResults(alloc, all);

        var results = std.ArrayListUnmanaged(SplitDelta).empty;
        errdefer {
            for (results.items) |*d| freeDelta(alloc, d);
            results.deinit(alloc);
        }

        for (all) |kv| {
            const seq = parseDeltaSeq(kv.key) orelse continue;
            if (seq <= after_seq) continue;
            const delta = try decodeSplitDeltaAlloc(alloc, seq, kv.value);
            try results.append(alloc, delta);
        }

        const owned = try alloc.dupe(SplitDelta, results.items);
        results.deinit(alloc);
        return owned;
    }

    /// Apply deltas to this store (for the new shard to catch up).
    pub fn applyDeltas(self: *ShardManager, deltas: []const SplitDelta) !void {
        for (deltas) |delta| {
            // Convert OwnedKVPair to KVPair for putBatch
            const writes = try self.alloc.alloc(KVPair, delta.writes.len);
            defer self.alloc.free(writes);
            for (delta.writes, 0..) |w, idx| {
                writes[idx] = .{ .key = w.key, .value = w.value };
            }

            // Convert [][]u8 to [][]const u8
            const del_list = try self.alloc.alloc([]const u8, delta.deletes.len);
            defer self.alloc.free(del_list);
            for (delta.deletes, 0..) |d, idx| {
                del_list[idx] = d;
            }

            try storePutBatch(self, writes, del_list);
        }
    }

    pub fn clearSplitDeltas(self: *ShardManager) !void {
        try self.clearDeltas();
        self.delta_seq = 0;
    }

    /// Copy all keys in [lower, upper) from this store to dest, in batches.
    pub fn streamRange(self: *ShardManager, lower: []const u8, upper: []const u8, dest: anytype) !void {
        const batch_size = 8192;
        var dest_store = try initRuntimeStore(self.alloc, dest);
        defer dest_store.deinit();
        const scanned = try self.storeScanRange(self.alloc, lower, upper);
        defer backend_scan.freeResults(self.alloc, scanned);

        var writes = std.ArrayListUnmanaged(KVPair).empty;
        defer writes.deinit(self.alloc);

        for (scanned) |entry| {
            if (isSplitMetadataKey(entry.key)) continue;

            try writes.append(self.alloc, .{
                .key = entry.key,
                .value = entry.value,
            });
            if (writes.items.len == batch_size) {
                try putWriteBatch(&dest_store.store, writes.items);
                writes.clearRetainingCapacity();
            }
        }

        if (writes.items.len > 0) try putWriteBatch(&dest_store.store, writes.items);
    }

    /// Validate that a key belongs to this shard's current range.
    pub fn validateKeyOwnership(self: *ShardManager, key: []const u8) KeyOwnershipError!void {
        try validateRangeOwnership(self.byte_range, key);
        try validateCopyWrite(self.split_state, key);
    }

    fn clearDeltas(self: *ShardManager) !void {
        const all = try self.storeScanPrefix(self.alloc, delta_prefix);
        defer backend_scan.freeResults(self.alloc, all);

        if (all.len == 0) return;

        var del_keys = try self.alloc.alloc([]const u8, all.len);
        defer self.alloc.free(del_keys);
        for (all, 0..) |kv, idx| {
            del_keys[idx] = kv.key;
        }

        const no_writes: []const KVPair = &.{};
        try storePutBatch(self, no_writes, del_keys);
    }

    fn storeScanPrefix(self: *ShardManager, alloc: Allocator, prefix: []const u8) ![]backend_scan.OwnedKVPair {
        return try backend_scan.scanPrefix(alloc, &self.store, prefix);
    }

    fn storeScanRange(self: *ShardManager, alloc: Allocator, lower: []const u8, upper: []const u8) ![]backend_scan.OwnedKVPair {
        return try backend_scan.scanRange(alloc, &self.store, lower, upper);
    }
};

const RuntimeStoreHandle = struct {
    store: backend_erased.Store,
    owned: bool,

    pub fn deinit(self: *@This()) void {
        if (self.owned) self.store.deinit();
    }
};

fn initRuntimeStore(alloc: Allocator, store: anytype) !RuntimeStoreHandle {
    const T = @TypeOf(store);
    if (T == backend_erased.Store) return .{ .store = store, .owned = true };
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

fn storeGetAlloc(self: *ShardManager, key: []const u8) ![]u8 {
    var txn = try self.store.beginRead();
    defer txn.abort();
    const raw = try txn.get(key);
    return try self.alloc.dupe(u8, raw);
}

fn storePut(self: *ShardManager, key: []const u8, value: []const u8) !void {
    var txn = try self.store.beginWrite();
    errdefer txn.abort();
    try txn.put(key, value);
    try txn.commit();
}

fn storeDelete(self: *ShardManager, key: []const u8) !void {
    var txn = try self.store.beginWrite();
    errdefer txn.abort();
    try txn.delete(key);
    try txn.commit();
}

fn storePutBatch(self: *ShardManager, writes: []const KVPair, deletes: []const []const u8) !void {
    var batch = try self.store.beginBatch();
    errdefer batch.abort();
    for (writes) |kv| try batch.put(kv.key, kv.value);
    for (deletes) |key| {
        batch.delete(key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    }
    try batch.commit();
}

fn putWriteBatch(dest: *backend_erased.Store, writes: []const KVPair) !void {
    var batch = try dest.beginBatch();
    errdefer batch.abort();
    for (writes) |kv| try batch.put(kv.key, kv.value);
    try batch.commit();
}

// ============================================================================
// Tests
// ============================================================================

var tmp_path_nonce: u64 = 0;

fn tmpPath(buf: []u8, label: []const u8) [*:0]const u8 {
    const ts = monotonicNs();
    const nonce = @atomicRmw(u64, &tmp_path_nonce, .Add, 1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "/tmp/antfly-shard-{s}-{d}-{d}\x00", .{ label, ts, nonce }) catch unreachable;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().createDirPath(io_impl.io(), std.mem.span(@as([*:0]const u8, @ptrCast(slice.ptr)))) catch {};
    return @ptrCast(slice.ptr);
}

fn monotonicNs() u64 {
    return platform_time.monotonicNs();
}

fn cleanupTmp(path: [*:0]const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

fn testStorePut(store: *backend_erased.Store, key: []const u8, value: []const u8) !void {
    var txn = try store.beginWrite();
    errdefer txn.abort();
    try txn.put(key, value);
    try txn.commit();
}

fn testStoreGetAlloc(alloc: Allocator, store: *backend_erased.Store, key: []const u8) ![]u8 {
    var txn = try store.beginRead();
    defer txn.abort();
    const raw = try txn.get(key);
    return try alloc.dupe(u8, raw);
}

test "shard split state codec preserves multi-kibibyte boundaries" {
    const split_key = try std.testing.allocator.alloc(u8, 8 * 1024);
    defer std.testing.allocator.free(split_key);
    @memset(split_key, 'm');
    const original_range_end = try std.testing.allocator.alloc(u8, 12 * 1024);
    defer std.testing.allocator.free(original_range_end);
    @memset(original_range_end, 'z');
    const state = SplitState{
        .phase = .splitting,
        .split_key = split_key,
        .new_shard_id = 42,
        .started_at = 17,
        .original_range_end = original_range_end,
    };

    const encoded = try encodeSplitStateAlloc(std.testing.allocator, &state);
    defer std.testing.allocator.free(encoded);
    const decoded = decodeSplitState(encoded) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualSlices(u8, split_key, decoded.split_key);
    try std.testing.expectEqualSlices(u8, original_range_end, decoded.original_range_end);

    var trailing = try std.testing.allocator.alloc(u8, encoded.len + 1);
    defer std.testing.allocator.free(trailing);
    @memcpy(trailing[0..encoded.len], encoded);
    trailing[encoded.len] = 0;
    try std.testing.expect(decodeSplitState(trailing) == null);
}

test "shard split basic lifecycle" {
    const alloc = std.testing.allocator;
    var pb: [256]u8 = undefined;
    const sp = tmpPath(&pb, "sl1");
    defer cleanupTmp(sp);

    var store = try DocStore.open(alloc, sp, .{});
    defer store.close();

    // Populate: keys a through f
    try store.put("a", "1");
    try store.put("b", "2");
    try store.put("c", "3");
    try store.put("d", "4");
    try store.put("e", "5");

    // Shard owns ["", "") = everything
    var mgr = try ShardManager.init(alloc, &store, .{ .start = "", .end = "" });
    defer mgr.deinit();

    // Phase 1: prepare
    try mgr.prepareSplit("c");
    try std.testing.expectEqual(SplitPhase.prepare, mgr.split_state.?.phase);

    // Phase 2: split — range narrows to ["", "c")
    try mgr.split(42, "c");
    try std.testing.expectEqual(SplitPhase.splitting, mgr.split_state.?.phase);
    try std.testing.expectEqualStrings("c", mgr.byte_range.end);

    // Keys c, d, e are now outside our range
    try std.testing.expect(!mgr.byte_range.contains("c"));
    try std.testing.expect(!mgr.byte_range.contains("d"));
    try std.testing.expect(mgr.byte_range.contains("a"));
    try std.testing.expect(mgr.byte_range.contains("b"));

    // Phase 3: finalize — deletes keys in [c, original_end)
    try mgr.finalizeSplit();
    try std.testing.expect(mgr.split_state == null);

    // Keys c, d, e should be deleted from store
    try std.testing.expectError(error.NotFound, store.get(alloc, "c"));
    try std.testing.expectError(error.NotFound, store.get(alloc, "d"));
    try std.testing.expectError(error.NotFound, store.get(alloc, "e"));

    // Keys a, b still exist
    const va = try store.get(alloc, "a");
    defer alloc.free(va);
    try std.testing.expectEqualStrings("1", va);
}

test "shard split delta validation and owned decoding accept the same records" {
    const Check = struct {
        fn invalid(data: []const u8) !void {
            try std.testing.expectError(error.InvalidDelta, validateSplitDelta(data));
            try std.testing.expectError(error.InvalidDelta, decodeSplitDeltaAlloc(std.testing.allocator, 7, data));
        }

        fn decode(a: Allocator, data: []const u8) !void {
            const delta = try decodeSplitDeltaAlloc(a, 7, data);
            defer freeDelta(a, &delta);
            try std.testing.expectEqual(@as(u64, 7), delta.sequence);
            try std.testing.expectEqual(@as(u64, 123), delta.timestamp);
            try std.testing.expectEqual(@as(usize, 2), delta.writes.len);
            try std.testing.expectEqualStrings("a", delta.writes[0].key);
            try std.testing.expectEqualStrings("xyz", delta.writes[0].value);
            try std.testing.expectEqualStrings("", delta.writes[1].key);
            try std.testing.expectEqualStrings("", delta.writes[1].value);
            try std.testing.expectEqual(@as(usize, 2), delta.deletes.len);
            try std.testing.expectEqualStrings("z", delta.deletes[0]);
            try std.testing.expectEqualStrings("", delta.deletes[1]);
        }
    };
    const a = std.testing.allocator;
    const encoded = try encodeSplitDeltaAlloc(a, 123, &.{
        .{ .key = "a", .value = "xyz" },
        .{ .key = "", .value = "" },
    }, &.{ "z", "" });
    defer a.free(encoded);
    try validateSplitDelta(encoded);
    try std.testing.checkAllAllocationFailures(a, Check.decode, .{@as([]const u8, encoded)});
    for (0..encoded.len) |end| try Check.invalid(encoded[0..end]);

    const extra = try a.alloc(u8, encoded.len + 1);
    defer a.free(extra);
    @memcpy(extra[0..encoded.len], encoded);
    extra[encoded.len] = 0;
    try Check.invalid(extra);
    // Corrupt both counts, the first write's lengths and a delete length.
    for ([_]usize{ 8, 12, 16, 21, encoded.len - 4 }) |offset| {
        const copy = extra[0..encoded.len];
        @memcpy(copy, encoded);
        std.mem.writeInt(u32, copy[offset..][0..4], std.math.maxInt(u32), .little);
        try Check.invalid(copy);
    }
}

test "shard split delta tracking" {
    const alloc = std.testing.allocator;
    var pb: [256]u8 = undefined;
    const sp = tmpPath(&pb, "sd1");
    defer cleanupTmp(sp);

    var store = try DocStore.open(alloc, sp, .{});
    defer store.close();

    try store.put("a", "1");
    try store.put("d", "4");

    var mgr = try ShardManager.init(alloc, &store, .{ .start = "", .end = "" });
    defer mgr.deinit();

    try mgr.prepareSplit("c");
    try mgr.split(99, "c");

    // Append deltas during split
    const w1 = [_]KVPair{.{ .key = "a", .value = "updated" }};
    const d1 = [_][]const u8{"d"};
    try mgr.appendSplitDelta(1_000, &w1, &d1);

    const w2 = [_]KVPair{.{ .key = "b", .value = "new" }};
    const no_del: []const []const u8 = &.{};
    try mgr.appendSplitDelta(2_000, &w2, no_del);

    // List deltas after seq 0
    const deltas = try mgr.listDeltasAfter(alloc, 0);
    defer freeDeltas(alloc, deltas);

    try std.testing.expectEqual(@as(usize, 2), deltas.len);
    try std.testing.expectEqual(@as(u64, 1), deltas[0].sequence);
    try std.testing.expectEqual(@as(u64, 2), deltas[1].sequence);
    try std.testing.expectEqual(@as(u64, 1_000), deltas[0].timestamp);
    try std.testing.expectEqual(@as(u64, 2_000), deltas[1].timestamp);
    try std.testing.expectEqual(@as(usize, 1), deltas[0].writes.len);
    try std.testing.expectEqualStrings("a", deltas[0].writes[0].key);
    try std.testing.expectEqualStrings("updated", deltas[0].writes[0].value);
    try std.testing.expectEqual(@as(usize, 1), deltas[0].deletes.len);

    // List after seq 1 should only return delta 2
    const deltas2 = try mgr.listDeltasAfter(alloc, 1);
    defer freeDeltas(alloc, deltas2);
    try std.testing.expectEqual(@as(usize, 1), deltas2.len);
    try std.testing.expectEqual(@as(u64, 2), deltas2[0].sequence);
}

test "shard split delta tracking works with memory backend store" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();

    try testStorePut(&runtime, "a", "1");
    try testStorePut(&runtime, "d", "4");

    var mgr = try ShardManager.init(alloc, &runtime, .{ .start = "", .end = "" });
    defer mgr.deinit();

    try mgr.prepareSplit("c");
    try mgr.split(99, "c");

    const w1 = [_]KVPair{.{ .key = "a", .value = "updated" }};
    const d1 = [_][]const u8{"d"};
    try mgr.appendSplitDelta(1_000, &w1, &d1);

    const deltas = try mgr.listDeltasAfter(alloc, 0);
    defer freeDeltas(alloc, deltas);

    try std.testing.expectEqual(@as(usize, 1), deltas.len);
    try std.testing.expectEqualStrings("a", deltas[0].writes[0].key);
    try std.testing.expectEqualStrings("updated", deltas[0].writes[0].value);
    try std.testing.expectEqualStrings("d", deltas[0].deletes[0]);
}

test "shard streamRange copies data" {
    const alloc = std.testing.allocator;
    var pb1: [256]u8 = undefined;
    const sp1 = tmpPath(&pb1, "sr1");
    defer cleanupTmp(sp1);
    var pb2: [256]u8 = undefined;
    const sp2 = tmpPath(&pb2, "sr2");
    defer cleanupTmp(sp2);

    var src_store = try DocStore.open(alloc, sp1, .{});
    defer src_store.close();
    var dst_store = try DocStore.open(alloc, sp2, .{});
    defer dst_store.close();

    try src_store.put("a", "1");
    try src_store.put("b", "2");
    try src_store.put("c", "3");
    try src_store.put("d", "4");
    try src_store.put("e", "5");

    var mgr = try ShardManager.init(alloc, &src_store, .{ .start = "", .end = "" });
    defer mgr.deinit();

    // Stream range [c, e) to dest
    try mgr.streamRange("c", "e", &dst_store);

    // Dest should have c, d but not a, b, e
    const vc = try dst_store.get(alloc, "c");
    defer alloc.free(vc);
    try std.testing.expectEqualStrings("3", vc);

    const vd = try dst_store.get(alloc, "d");
    defer alloc.free(vd);
    try std.testing.expectEqualStrings("4", vd);

    try std.testing.expectError(error.NotFound, dst_store.get(alloc, "a"));
    try std.testing.expectError(error.NotFound, dst_store.get(alloc, "e"));
}

test "shard streamRange copies data between lsm backend stores" {
    const alloc = std.testing.allocator;
    var src_backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 2 });
    defer src_backend.close();
    var dst_backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 2 });
    defer dst_backend.close();

    var src = try src_backend.runtimeStore(alloc, .{ .name = "docs" });
    defer src.deinit();
    var dst = try dst_backend.runtimeStore(alloc, .{ .name = "docs" });
    defer dst.deinit();

    try testStorePut(&src, "a", "1");
    try testStorePut(&src, "b", "2");
    try testStorePut(&src, "c", "3");
    try testStorePut(&src, "d", "4");
    try testStorePut(&src, "e", "5");

    var mgr = try ShardManager.init(alloc, &src, .{ .start = "", .end = "" });
    defer mgr.deinit();

    try mgr.streamRange("c", "e", &dst);

    const vc = try testStoreGetAlloc(alloc, &dst, "c");
    defer alloc.free(vc);
    try std.testing.expectEqualStrings("3", vc);

    const vd = try testStoreGetAlloc(alloc, &dst, "d");
    defer alloc.free(vd);
    try std.testing.expectEqualStrings("4", vd);

    try std.testing.expectError(error.NotFound, testStoreGetAlloc(alloc, &dst, "a"));
    try std.testing.expectError(error.NotFound, testStoreGetAlloc(alloc, &dst, "e"));
}

test "shard rollback restores range" {
    const alloc = std.testing.allocator;
    var pb: [256]u8 = undefined;
    const sp = tmpPath(&pb, "rb1");
    defer cleanupTmp(sp);

    var store = try DocStore.open(alloc, sp, .{});
    defer store.close();

    try store.put("a", "1");
    try store.put("c", "3");

    var mgr = try ShardManager.init(alloc, &store, .{ .start = "", .end = "" });
    defer mgr.deinit();

    try mgr.prepareSplit("c");
    try mgr.split(42, "c");

    // Range narrowed
    try std.testing.expectEqualStrings("c", mgr.byte_range.end);

    // Rollback
    try mgr.rollbackSplit();

    // Range restored to original
    try std.testing.expectEqualStrings("", mgr.byte_range.end);
    try std.testing.expect(mgr.split_state == null);

    // Data unchanged
    const va = try store.get(alloc, "a");
    defer alloc.free(va);
    try std.testing.expectEqualStrings("1", va);
    const vc = try store.get(alloc, "c");
    defer alloc.free(vc);
    try std.testing.expectEqualStrings("3", vc);
}

test "shard validateKeyOwnership" {
    const alloc = std.testing.allocator;
    var pb: [256]u8 = undefined;
    const sp = tmpPath(&pb, "vo1");
    defer cleanupTmp(sp);

    var store = try DocStore.open(alloc, sp, .{});
    defer store.close();

    // Shard owns [b, e)
    var mgr = try ShardManager.init(alloc, &store, .{ .start = "b", .end = "e" });
    defer mgr.deinit();

    try mgr.validateKeyOwnership("b"); // start inclusive — ok
    try mgr.validateKeyOwnership("c"); // in range — ok
    try mgr.validateKeyOwnership("d"); // in range — ok

    try std.testing.expectError(error.KeyOutOfRange, mgr.validateKeyOwnership("a")); // below
    try std.testing.expectError(error.KeyOutOfRange, mgr.validateKeyOwnership("e")); // at end (exclusive)
    try std.testing.expectError(error.KeyOutOfRange, mgr.validateKeyOwnership("f")); // above
}

test "shard finalize deletes split-off data" {
    const alloc = std.testing.allocator;
    var pb: [256]u8 = undefined;
    const sp = tmpPath(&pb, "fd1");
    defer cleanupTmp(sp);

    var store = try DocStore.open(alloc, sp, .{});
    defer store.close();

    // Dense data to ensure multi-key deletion
    for ([_][]const u8{ "aa", "ab", "ac", "ba", "bb", "ca", "cb", "da" }) |key| {
        try store.put(key, "val");
    }

    // Split at "ca": left shard keeps ["", "ca"), right gets ["ca", "")
    var mgr = try ShardManager.init(alloc, &store, .{ .start = "", .end = "" });
    defer mgr.deinit();

    try mgr.prepareSplit("ca");
    try mgr.split(1, "ca");
    try mgr.finalizeSplit();

    // Keys aa, ab, ac, ba, bb should remain
    for ([_][]const u8{ "aa", "ab", "ac", "ba", "bb" }) |key| {
        const val = try store.get(alloc, key);
        alloc.free(val);
    }

    // Keys ca, cb, da should be deleted
    for ([_][]const u8{ "ca", "cb", "da" }) |key| {
        try std.testing.expectError(error.NotFound, store.get(alloc, key));
    }
}

test "shard state persistence across restart" {
    const alloc = std.testing.allocator;
    var pb: [256]u8 = undefined;
    const sp = tmpPath(&pb, "sp1");
    defer cleanupTmp(sp);

    // Start split, close, reopen
    {
        var store = try DocStore.open(alloc, sp, .{});
        defer store.close();

        try store.put("a", "1");
        try store.put("d", "4");

        var mgr = try ShardManager.init(alloc, &store, .{ .start = "", .end = "" });
        defer mgr.deinit();

        try mgr.prepareSplit("c");
        try mgr.split(77, "c");
    }

    // Reopen — split state should be restored
    {
        var store = try DocStore.open(alloc, sp, .{});
        defer store.close();

        var mgr = try ShardManager.init(alloc, &store, .{ .start = "", .end = "" });
        defer mgr.deinit();

        // State should be restored
        try std.testing.expect(mgr.split_state != null);
        try std.testing.expectEqual(SplitPhase.splitting, mgr.split_state.?.phase);
        try std.testing.expectEqualStrings("c", mgr.split_state.?.split_key);
        try std.testing.expectEqual(@as(u64, 77), mgr.split_state.?.new_shard_id);

        // Range should be narrowed
        try std.testing.expectEqualStrings("c", mgr.byte_range.end);

        // Can finalize from restored state
        try mgr.finalizeSplit();
        try std.testing.expect(mgr.split_state == null);

        // d should be deleted (was in split-off range)
        try std.testing.expectError(error.NotFound, store.get(alloc, "d"));
    }
}
