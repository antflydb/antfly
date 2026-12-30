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
const count_trace = @import("primary_count_trace.zig");
const docstore_mod = @import("../docstore.zig");
const internal_keys = @import("../internal_keys.zig");
const types = @import("types.zig");

pub fn decode(raw: []const u8) !u64 {
    if (raw.len != 8) return error.InvalidRangeDocumentCount;
    return std.mem.readInt(u64, raw[0..8], .little);
}

pub fn load(alloc: Allocator, store: *docstore_mod.DocStore) !?u64 {
    const raw = store.get(alloc, &internal_keys.range_document_count_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    defer alloc.free(raw);
    return try decode(raw);
}

/// Read related publication counters through the same pinned store revision.
pub fn loadFromTxn(txn: *docstore_mod.DocStore.Txn) !?u64 {
    const raw = txn.get(&internal_keys.range_document_count_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try decode(raw);
}

/// Missing counters are valid for a fresh empty store. Prove emptiness with
/// one key-only seek in the caller's pinned revision, never a corpus count or
/// a second live read. Any user key leaves a missing counter unknown.
pub fn loadOrProveEmptyFromTxn(txn: *docstore_mod.DocStore.Txn) !?u64 {
    if (try loadFromTxn(txn)) |count| return count;
    var cursor = try txn.openPhysicalKeyCursorAdapter();
    defer cursor.close();
    const row = (try cursor.seekAtOrAfter(&.{internal_keys.user_namespace})) orelse return 0;
    return if (std.mem.startsWith(u8, row.key, &.{internal_keys.user_namespace})) null else 0;
}

/// Read the range-local result after appendIdentityTransitionAlloc, without
/// confusing retained namespace-wide identities with owned primary rows. This
/// is the authoritative empty/non-empty input for transactional table metadata.
pub fn afterIdentityTransition(alloc: Allocator, store: *docstore_mod.DocStore, writes: []const docstore_mod.KVPair) !u64 {
    var i = writes.len;
    while (i != 0) {
        i -= 1;
        if (std.mem.eql(u8, writes[i].key, &internal_keys.range_document_count_key))
            return try decode(writes[i].value);
    }
    return (try load(alloc, store)) orelse error.InvalidRangeDocumentCount;
}

/// A new empty store has no range counter until its first primary mutation.
/// Prove that case with a single bounded user-key probe. Any user record keeps
/// a missing counter unknown, including legacy documents without identity
/// metadata and orphaned artifacts; never count a populated corpus here.
pub fn loadOrProveEmpty(alloc: Allocator, store: *docstore_mod.DocStore) !?u64 {
    _ = alloc;
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return loadOrProveEmptyFromTxn(&txn);
}

pub fn countPrimaryDocuments(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    byte_range: types.ByteRange,
) !u64 {
    return countWithArtifacts(alloc, store, byte_range, {});
}

/// Range publication needs both source and artifact counts from one
/// snapshot. Callers without artifact counters pay only for source rows.
pub fn countWithArtifacts(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    byte_range: types.ByteRange,
    visitor: anytype,
) !u64 {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return try countPrimaryDocumentsFromTxn(alloc, store, &txn, byte_range, visitor, .range_audit);
}

fn countPrimaryDocumentsFromTxn(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    byte_range: types.ByteRange,
    visitor: anytype,
    source: count_trace.Source,
) !u64 {
    const lower = try internal_keys.documentRangeLowerAlloc(alloc, byte_range.start);
    defer alloc.free(lower);
    const upper = try internal_keys.documentRangeEndAlloc(alloc, byte_range.end);
    defer if (upper) |key| alloc.free(key);

    const CountState = struct {
        count: u64 = 0,
        artifacts: @TypeOf(visitor),

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (internal_keys.isStoredDocumentRowKey(key)) {
                state.count = std.math.add(u64, state.count, 1) catch return error.RangeDocumentCountOverflow;
            } else if (@TypeOf(visitor) != void) {
                try state.artifacts.observe(key, value);
            }
            return .@"continue";
        }
    };

    var state = CountState{ .artifacts = visitor };
    const timer = count_trace.Timer.start(source);
    const reason: count_trace.Reason = if (source == .range_audit) .audit else .missing;
    errdefer timer.scan(reason, false);
    try store.scanReadTxnWithContext(txn, lower, if (upper) |key| key else "", .{}, &state, CountState.scanEntry);
    timer.scan(reason, true);
    return state.count;
}

pub fn loadOrCount(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    byte_range: types.ByteRange,
) !u64 {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return try loadOrCountFromTxn(alloc, store, &txn, byte_range);
}

pub fn loadOrCountFromTxn(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    byte_range: types.ByteRange,
) !u64 {
    return (try loadFromTxn(txn)) orelse try countPrimaryDocumentsFromTxn(alloc, store, txn, byte_range, {}, .range_missing);
}

/// Appends the range-local cardinality transition to the caller's atomic
/// primary batch. Identity visibility is namespace-wide by design, but its
/// live-count delta is local because range ownership is validated before the
/// primary mutation is admitted.
pub fn appendIdentityTransitionAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    byte_range: types.ByteRange,
    before_live: u64,
    after_live: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
) !void {
    const persisted = try load(alloc, store);
    if (before_live == after_live and persisted != null) return;
    const current = persisted orelse try countPrimaryDocuments(alloc, store, byte_range);
    const next = if (after_live > before_live)
        std.math.add(u64, current, after_live - before_live) catch return error.RangeDocumentCountOverflow
    else blk: {
        const removed = before_live - after_live;
        if (removed > current) return error.InvalidRangeDocumentCount;
        break :blk current - removed;
    };
    const key = try alloc.dupe(u8, &internal_keys.range_document_count_key);
    errdefer alloc.free(key);
    const value = try alloc.alloc(u8, 8);
    errdefer alloc.free(value);
    std.mem.writeInt(u64, value[0..8], next, .little);
    try out.append(alloc, .{
        .key = key,
        .value = value,
    });
}
