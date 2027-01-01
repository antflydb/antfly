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
const docstore_mod = @import("../docstore.zig");
const internal_keys = @import("../internal_keys.zig");
const doc_set = @import("doc_set.zig");
const ExecutionControl = @import("../../search/execution_control.zig").ExecutionControl;
const roaring = @import("../../encoding/roaring.zig");
const namespace_contract = @import("doc_identity_namespace.zig");

pub const DocOrdinal = doc_set.DocOrdinal;

pub const Namespace = namespace_contract.Namespace;
pub const default_namespace = namespace_contract.default_namespace;

pub const NamespaceMismatchPolicy = enum {
    reject,
    use_existing,
};

pub const OrdinalState = struct {
    canonical_doc_id: u64,
    created_generation: u64,
    deleted_generation: ?u64 = null,

    pub fn isLive(self: OrdinalState) bool {
        return self.deleted_generation == null;
    }

    pub fn isVisibleAt(self: OrdinalState, generation: u64) bool {
        if (self.created_generation > generation) return false;
        if (self.deleted_generation) |deleted| return deleted > generation;
        return true;
    }

    pub fn validate(self: OrdinalState) !void {
        if (self.canonical_doc_id == 0) return error.InvalidDocIdentity;
        if (self.deleted_generation) |deleted| {
            if (deleted < self.created_generation) return error.InvalidDocIdentity;
        }
    }
};

pub const ResolvedIdentity = struct {
    ordinal: DocOrdinal,
    canonical_doc_id: u64,
    state: OrdinalState,
};

pub const Stats = struct {
    next_ordinal: DocOrdinal = 1,
    allocated_ordinals: u64 = 0,
    state_rows: u64 = 0,
    live_ordinals: u64 = 0,
    tombstone_ordinals: u64 = 0,
    visibility_chunks: u64 = 0,
    visibility_deleted_ordinals: u64 = 0,
    visibility_mask_bytes: u64 = 0,
    visibility_repair_count: u64 = 0,
    min_created_generation: u64 = 0,
    max_created_generation: u64 = 0,
    min_deleted_generation: u64 = 0,
    max_deleted_generation: u64 = 0,
    complete: bool = false,
};

pub const VisibilitySummary = struct {
    live_ordinals: u64 = 0,
    tombstone_ordinals: u64 = 0,
    max_created_generation: u64 = 0,
    min_deleted_generation: u64 = 0,
    max_deleted_generation: u64 = 0,
};

pub const visibility_chunk_size: u32 = 65536;
const visibility_manifest_version: u8 = 1;
const visibility_chunk_version: u8 = 1;
const visibility_chunk_header_len: usize = 8;
const visibility_chunk_entry_len: usize = 20;
const visibility_deleted_chunk_version: u8 = 1;
const visibility_deleted_chunk_header_len: usize = 8;
const visibility_deleted_chunk_entry_len: usize = 2;
const visibility_manifest_value = [_]u8{
    visibility_manifest_version,
    0,
    0,
    0,
    @as(u8, @intCast((visibility_chunk_size >> 24) & 0xff)),
    @as(u8, @intCast((visibility_chunk_size >> 16) & 0xff)),
    @as(u8, @intCast((visibility_chunk_size >> 8) & 0xff)),
    @as(u8, @intCast(visibility_chunk_size & 0xff)),
};

const VisibilityChunkEntry = struct {
    offset: u16,
    state: OrdinalState,

    fn lessThan(_: void, lhs: @This(), rhs: @This()) bool {
        return lhs.offset < rhs.offset;
    }
};

const VisibilityChunk = struct {
    entries: std.AutoHashMapUnmanaged(u16, OrdinalState) = .empty,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.entries.deinit(alloc);
        self.* = .{};
    }

    fn put(self: *@This(), alloc: Allocator, offset: u16, state: OrdinalState) !void {
        try self.entries.put(alloc, offset, state);
    }

    fn deletedCount(self: *const @This()) u64 {
        var count: u64 = 0;
        var it = self.entries.valueIterator();
        while (it.next()) |state| {
            if (state.deleted_generation != null) count += 1;
        }
        return count;
    }

    fn appendDeletedOrdinals(
        self: *const @This(),
        alloc: Allocator,
        out: *std.ArrayListUnmanaged(DocOrdinal),
        chunk_id: u32,
        max_entries: usize,
        overflow: *bool,
    ) !void {
        var entries = try alloc.alloc(VisibilityChunkEntry, self.entries.count());
        defer alloc.free(entries);
        var i: usize = 0;
        var it = self.entries.iterator();
        while (it.next()) |entry| : (i += 1) {
            entries[i] = .{ .offset = entry.key_ptr.*, .state = entry.value_ptr.* };
        }
        std.sort.pdq(VisibilityChunkEntry, entries, {}, VisibilityChunkEntry.lessThan);

        for (entries) |entry| {
            if (entry.state.deleted_generation == null) continue;
            if (out.items.len >= max_entries) {
                overflow.* = true;
                return;
            }
            try out.append(alloc, ordinalFromChunkOffset(chunk_id, entry.offset));
        }
    }

    fn appendNonVisibleOrdinals(
        self: *const @This(),
        alloc: Allocator,
        out: *std.ArrayListUnmanaged(DocOrdinal),
        chunk_id: u32,
        generation: ?u64,
        max_entries: usize,
        overflow: *bool,
    ) !void {
        var entries = try alloc.alloc(VisibilityChunkEntry, self.entries.count());
        defer alloc.free(entries);
        var i: usize = 0;
        var it = self.entries.iterator();
        while (it.next()) |entry| : (i += 1) {
            entries[i] = .{ .offset = entry.key_ptr.*, .state = entry.value_ptr.* };
        }
        std.sort.pdq(VisibilityChunkEntry, entries, {}, VisibilityChunkEntry.lessThan);

        for (entries) |entry| {
            const returnable = entry.state.isLive() and
                (if (generation) |at| entry.state.isVisibleAt(at) else true);
            if (returnable) continue;
            if (out.items.len >= max_entries) {
                overflow.* = true;
                return;
            }
            try out.append(alloc, ordinalFromChunkOffset(chunk_id, entry.offset));
        }
    }

    fn encodeAlloc(self: *const @This(), alloc: Allocator) ![]u8 {
        const count = self.entries.count();
        if (count > std.math.maxInt(u32)) return error.InvalidDocIdentity;

        var entries = try alloc.alloc(VisibilityChunkEntry, count);
        defer alloc.free(entries);
        var i: usize = 0;
        var it = self.entries.iterator();
        while (it.next()) |entry| : (i += 1) {
            entries[i] = .{ .offset = entry.key_ptr.*, .state = entry.value_ptr.* };
        }
        std.sort.pdq(VisibilityChunkEntry, entries, {}, VisibilityChunkEntry.lessThan);

        const len = visibility_chunk_header_len + count * visibility_chunk_entry_len;
        var out = try alloc.alloc(u8, len);
        errdefer alloc.free(out);
        out[0] = visibility_chunk_version;
        out[1] = 0;
        out[2] = 0;
        out[3] = 0;
        std.mem.writeInt(u32, out[4..8], @intCast(count), .big);
        var pos: usize = visibility_chunk_header_len;
        for (entries) |entry| {
            std.mem.writeInt(u16, out[pos..][0..2], entry.offset, .big);
            out[pos + 2] = if (entry.state.deleted_generation == null) 0 else 1;
            out[pos + 3] = 0;
            std.mem.writeInt(u64, out[pos + 4 ..][0..8], entry.state.created_generation, .big);
            std.mem.writeInt(u64, out[pos + 12 ..][0..8], entry.state.deleted_generation orelse 0, .big);
            pos += visibility_chunk_entry_len;
        }
        return out;
    }

    fn encodeDeletedOffsetsAlloc(self: *const @This(), alloc: Allocator) ![]u8 {
        const deleted_count = self.deletedCount();
        if (deleted_count > std.math.maxInt(u32)) return error.InvalidDocIdentity;

        var offsets = try alloc.alloc(u16, @intCast(deleted_count));
        defer alloc.free(offsets);
        var i: usize = 0;
        var it = self.entries.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.deleted_generation == null) continue;
            offsets[i] = entry.key_ptr.*;
            i += 1;
        }
        std.mem.sortUnstable(u16, offsets, {}, std.sort.asc(u16));

        const len = visibility_deleted_chunk_header_len + offsets.len * visibility_deleted_chunk_entry_len;
        var out = try alloc.alloc(u8, len);
        errdefer alloc.free(out);
        out[0] = visibility_deleted_chunk_version;
        out[1] = 0;
        out[2] = 0;
        out[3] = 0;
        std.mem.writeInt(u32, out[4..8], @intCast(offsets.len), .big);
        var pos: usize = visibility_deleted_chunk_header_len;
        for (offsets) |offset| {
            std.mem.writeInt(u16, out[pos..][0..2], offset, .big);
            pos += visibility_deleted_chunk_entry_len;
        }
        return out;
    }

    fn decodeAlloc(alloc: Allocator, raw: []const u8) !@This() {
        if (raw.len < visibility_chunk_header_len) return error.InvalidVisibilityChunk;
        if (raw[0] != visibility_chunk_version) return error.InvalidVisibilityChunk;
        const count = std.mem.readInt(u32, raw[4..8], .big);
        const expected_len = visibility_chunk_header_len + @as(usize, count) * visibility_chunk_entry_len;
        if (raw.len != expected_len) return error.InvalidVisibilityChunk;

        var chunk = VisibilityChunk{};
        errdefer chunk.deinit(alloc);
        var previous: ?u16 = null;
        var pos: usize = visibility_chunk_header_len;
        var i: u32 = 0;
        while (i < count) : (i += 1) {
            const offset = std.mem.readInt(u16, raw[pos..][0..2], .big);
            if (previous) |prev| {
                if (offset <= prev) return error.InvalidVisibilityChunk;
            }
            previous = offset;
            const deleted_flag = raw[pos + 2];
            const created_generation = std.mem.readInt(u64, raw[pos + 4 ..][0..8], .big);
            const deleted_raw = std.mem.readInt(u64, raw[pos + 12 ..][0..8], .big);
            const state = OrdinalState{
                .canonical_doc_id = 1,
                .created_generation = created_generation,
                .deleted_generation = switch (deleted_flag) {
                    0 => null,
                    1 => deleted_raw,
                    else => return error.InvalidVisibilityChunk,
                },
            };
            if (deleted_flag == 1 and deleted_raw == 0) return error.InvalidVisibilityChunk;
            if (state.deleted_generation) |deleted| {
                if (deleted < state.created_generation) return error.InvalidVisibilityChunk;
            }
            try chunk.entries.put(alloc, offset, state);
            pos += visibility_chunk_entry_len;
        }
        return chunk;
    }

    /// Adds live ordinals created by `generation` and returns the number of live
    /// entries, whatever their generation.
    fn addVisibleFromEncoded(raw: []const u8, chunk_id: u32, next_ordinal: DocOrdinal, generation: ?u64, out: *roaring.RoaringBitmap) !u64 {
        const stats = try encodedStats(raw);
        // encodedStats proves strict ordering. Verify the dense domain too:
        // a shifted chunk can have the right live count but hide a real hit.
        const first: u32 = if (chunk_id == 0) 1 else 0;
        const end = @min(visibility_chunk_size, next_ordinal - chunk_id * visibility_chunk_size);
        if (stats.entries != end - first or stats.entries == 0) return error.InvalidVisibilityChunk;
        const entries = raw[visibility_chunk_header_len..];
        if (std.mem.readInt(u16, entries[0..2], .big) != first or
            std.mem.readInt(u16, entries[entries.len - visibility_chunk_entry_len ..][0..2], .big) != end - 1)
            return error.InvalidVisibilityChunk;
        var pending: [256]DocOrdinal = undefined;
        var used: usize = 0;
        var pos: usize = visibility_chunk_header_len;
        while (pos < raw.len) : (pos += visibility_chunk_entry_len) {
            if (raw[pos + 2] != 0) continue;
            if (generation) |at| if (std.mem.readInt(u64, raw[pos + 4 ..][0..8], .big) > at) continue;
            pending[used] = ordinalFromChunkOffset(chunk_id, std.mem.readInt(u16, raw[pos..][0..2], .big));
            used += 1;
            if (used == pending.len) {
                try out.addSortedAscending(&pending);
                used = 0;
            }
        }
        try out.addSortedAscending(pending[0..used]);
        return stats.entries - stats.deleted;
    }

    fn encodedStats(raw: []const u8) !struct { entries: u64, deleted: u64 } {
        if (raw.len < visibility_chunk_header_len) return error.InvalidVisibilityChunk;
        if (raw[0] != visibility_chunk_version) return error.InvalidVisibilityChunk;
        const count = std.mem.readInt(u32, raw[4..8], .big);
        const expected_len = visibility_chunk_header_len + @as(usize, count) * visibility_chunk_entry_len;
        if (raw.len != expected_len) return error.InvalidVisibilityChunk;

        var deleted: u64 = 0;
        var previous: ?u16 = null;
        var pos: usize = visibility_chunk_header_len;
        var i: u32 = 0;
        while (i < count) : (i += 1) {
            const offset = std.mem.readInt(u16, raw[pos..][0..2], .big);
            if (previous) |prev| {
                if (offset <= prev) return error.InvalidVisibilityChunk;
            }
            previous = offset;
            const deleted_flag = raw[pos + 2];
            const created_generation = std.mem.readInt(u64, raw[pos + 4 ..][0..8], .big);
            const deleted_raw = std.mem.readInt(u64, raw[pos + 12 ..][0..8], .big);
            switch (deleted_flag) {
                0 => {},
                1 => {
                    if (deleted_raw == 0 or deleted_raw < created_generation) return error.InvalidVisibilityChunk;
                    deleted += 1;
                },
                else => return error.InvalidVisibilityChunk,
            }
            pos += visibility_chunk_entry_len;
        }
        return .{ .entries = count, .deleted = deleted };
    }
};

fn appendDeletedChunkOrdinalsFromEncoded(
    alloc: Allocator,
    raw: []const u8,
    out: *std.ArrayListUnmanaged(DocOrdinal),
    chunk_id: u32,
    max_entries: usize,
    overflow: *bool,
) !u64 {
    if (raw.len < visibility_deleted_chunk_header_len) return error.InvalidVisibilityDeletedChunk;
    if (raw[0] != visibility_deleted_chunk_version) return error.InvalidVisibilityDeletedChunk;
    const count = std.mem.readInt(u32, raw[4..8], .big);
    const expected_len = visibility_deleted_chunk_header_len + @as(usize, count) * visibility_deleted_chunk_entry_len;
    if (raw.len != expected_len) return error.InvalidVisibilityDeletedChunk;

    var previous: ?u16 = null;
    var pos: usize = visibility_deleted_chunk_header_len;
    var i: u32 = 0;
    while (i < count) : (i += 1) {
        const offset = std.mem.readInt(u16, raw[pos..][0..2], .big);
        if (previous) |prev| {
            if (offset <= prev) return error.InvalidVisibilityDeletedChunk;
        }
        previous = offset;
        if (out.items.len >= max_entries) {
            overflow.* = true;
            return i;
        }
        try out.append(alloc, ordinalFromChunkOffset(chunk_id, offset));
        pos += visibility_deleted_chunk_entry_len;
    }
    return count;
}

const VisibilityChunkMap = std.AutoHashMapUnmanaged(u32, VisibilityChunk);

const PendingVisibilityChunkWrite = struct {
    chunk_id: u32,
    chunk: *const VisibilityChunk,

    fn lessThan(_: void, lhs: @This(), rhs: @This()) bool {
        return lhs.chunk_id < rhs.chunk_id;
    }
};

pub const AllNewTrustedState = struct {
    next_ordinal: DocOrdinal = 1,
    visibility_summary: VisibilitySummary = .{},
    visibility_chunks: VisibilityChunkMap = .empty,
    namespace_written: bool = false,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        var it = self.visibility_chunks.valueIterator();
        while (it.next()) |chunk| chunk.deinit(alloc);
        self.visibility_chunks.deinit(alloc);
        self.* = .{};
    }
};

pub fn canonicalDocId(table_id: u64, shard_id: u64, doc_id: []const u8) u64 {
    return canonicalDocIdForNamespace(.{ .table_id = table_id, .shard_id = shard_id }, doc_id);
}

pub fn canonicalDocIdForNamespace(namespace: Namespace, doc_id: []const u8) u64 {
    var h = std.hash.XxHash64.init(0);
    var buf: [24]u8 = undefined;
    std.mem.writeInt(u64, buf[0..8], namespace.table_id, .little);
    std.mem.writeInt(u64, buf[8..16], namespace.shard_id, .little);
    std.mem.writeInt(u64, buf[16..24], namespace.range_id, .little);
    h.update(&buf);
    h.update(doc_id);
    const value = h.final();
    return if (value == 0) 1 else value;
}

pub fn loadNamespaceTxn(txn: anytype) !?Namespace {
    const mutable_txn = txn;
    const raw = mutable_txn.get(internal_keys.identity_namespace_key[0..]) catch |err| {
        if (err == error.NotFound) return null;
        return err;
    };
    // A point-read backend may reuse borrowed value storage on the next get.
    const namespace = try decodeNamespace(raw);
    try requireLiveDirectoryTxn(mutable_txn);
    return namespace;
}

/// Missing or unsupported directory metadata must fail closed, never produce
/// an apparently empty primary population. New owners publish this marker in
/// the same transaction as their namespace and directory mutations.
pub fn requireLiveDirectoryTxn(txn: anytype) !void {
    const raw = txn.get(&internal_keys.identity_live_directory_manifest_key) catch |err| {
        if (err == error.NotFound) return error.InvalidDocIdentity;
        return err;
    };
    if (!std.mem.eql(u8, raw, internal_keys.identity_live_directory_manifest_value)) return error.InvalidDocIdentity;
}

pub fn writeNamespaceTxn(txn: anytype, namespace: Namespace) !void {
    var encoded: [24]u8 = undefined;
    encodeNamespace(&encoded, namespace);
    try txn.put(&internal_keys.identity_namespace_key, &encoded);
    try txn.put(&internal_keys.identity_live_directory_manifest_key, internal_keys.identity_live_directory_manifest_value);
}

pub fn loadNamespaceFromStore(store: *docstore_mod.DocStore) !?Namespace {
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    return try loadNamespaceTxn(&txn);
}

pub fn loadOrInitNamespace(
    store: *docstore_mod.DocStore,
    configured_namespace: ?Namespace,
    persist_if_missing: bool,
) !Namespace {
    return try loadOrInitNamespaceWithPolicy(store, configured_namespace, persist_if_missing, .reject);
}

pub fn loadOrInitNamespaceWithPolicy(
    store: *docstore_mod.DocStore,
    configured_namespace: ?Namespace,
    persist_if_missing: bool,
    mismatch_policy: NamespaceMismatchPolicy,
) !Namespace {
    if (try loadNamespaceFromStore(store)) |stored| {
        if (configured_namespace) |configured| {
            if (!stored.eql(configured)) switch (mismatch_policy) {
                .reject => return error.IdentityNamespaceMismatch,
                .use_existing => return stored,
            };
        }
        return stored;
    }

    const namespace = configured_namespace orelse default_namespace;
    if (persist_if_missing) try writeNamespaceToStore(store, namespace);
    return namespace;
}

pub fn writeNamespaceToStore(store: *docstore_mod.DocStore, namespace: Namespace) !void {
    var txn = try store.beginWriteTxn();
    errdefer txn.abort();
    try writeNamespaceTxn(&txn, namespace);
    try txn.commit();
}

/// Compatibility for historical identity images predating ALD1, used by
/// restore and by writable owner open. The caller exclusively owns the store:
/// an unpublished restore destination, or an owner that has not yet admitted
/// reads or writes. Restore callers must still validate the complete image
/// before publication. Normal database reads remain fail closed.
pub fn upgradeImportedLiveDirectoryAlloc(alloc: Allocator, store: *docstore_mod.DocStore, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    try cancellation.check();
    var read = try store.beginReadTxn();
    defer read.abort();
    const raw_namespace = read.get(&internal_keys.identity_namespace_key) catch |err| switch (err) {
        error.NotFound => return,
        else => return err,
    };
    const namespace = try decodeNamespace(raw_namespace);
    if (read.get(&internal_keys.identity_live_directory_manifest_key)) |marker| {
        if (!std.mem.eql(u8, marker, internal_keys.identity_live_directory_manifest_value)) return error.InvalidDocIdentity;
        return;
    } else |err| if (err != error.NotFound) return err;

    const Rebuild = struct {
        alloc: Allocator,
        store: *docstore_mod.DocStore,
        read: *docstore_mod.DocStore.Txn,
        namespace: Namespace,
        cancellation: @import("antfly_cancellation").CancellationToken,
        writes: std.ArrayListUnmanaged(docstore_mod.KVPair) = .empty,
        bytes: usize = 0,

        fn clear(self: *@This()) void {
            for (self.writes.items) |pair| {
                self.alloc.free(@constCast(pair.key));
                self.alloc.free(@constCast(pair.value));
            }
            self.writes.clearRetainingCapacity();
            self.bytes = 0;
        }
        fn flush(self: *@This()) !void {
            if (self.writes.items.len == 0) return;
            try self.store.putBatch(self.writes.items, &.{});
            self.clear();
        }
        fn visit(raw: ?*anyopaque, key: []const u8, value: []const u8) !docstore_mod.DocStore.ScanAction {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try self.cancellation.check();
            const ordinal = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_to_doc_kind) orelse return error.InvalidDocIdentity;
            // Cursor bytes and point-read bytes may share backend scratch.
            const id = try self.alloc.dupe(u8, value);
            defer self.alloc.free(id);
            const state = (try lookupStateTxn(self.read, ordinal)) orelse return error.InvalidDocIdentity;
            try state.validate();
            if (ordinal == 0 or state.canonical_doc_id != canonicalDocIdForNamespace(self.namespace, id)) return error.InvalidDocIdentity;
            if (state.isLive()) {
                try appendLiveDocOrdinalWrite(self.alloc, &self.writes, id, ordinal);
                self.bytes += self.writes.items[self.writes.items.len - 1].key.len + 4;
                if (self.writes.items.len >= 256 or self.bytes >= 512 * 1024) try self.flush();
            }
            return .@"continue";
        }
    };
    var rebuild: Rebuild = .{ .alloc = alloc, .store = store, .read = &read, .namespace = namespace, .cancellation = cancellation };
    defer {
        rebuild.clear();
        rebuild.writes.deinit(alloc);
    }
    std.log.info("building live identity directory for an identity image without ALD1", .{});
    const lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_to_doc_kind };
    const upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_to_doc_kind + 1 };
    try store.scanReadTxnWithContext(&read, &lower, &upper, .{}, &rebuild, Rebuild.visit);
    try rebuild.flush();
    try cancellation.check();
    // Publish admission only after all bounded batches have completed.
    try store.put(&internal_keys.identity_live_directory_manifest_key, internal_keys.identity_live_directory_manifest_value);
}

pub fn reassignNamespaceAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    namespace: Namespace,
) !void {
    return reassignNamespaceWithMetadataAlloc(alloc, store, namespace, &.{});
}

pub const NamespaceMetadataUpdate = struct { key: []const u8, value: []const u8 };

/// Identity-bound owner metadata must move in the same transaction as the
/// namespace and canonical mappings, including across crash/reopen.
pub fn reassignNamespaceWithMetadataAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    namespace: Namespace,
    metadata: []const NamespaceMetadataUpdate,
) !void {
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        try @import("artifact_reconcile_intent.zig").requireAbsent(&read);
    }
    const validation = try validateStoreIdentityAlloc(alloc, store);
    if (validation.canonical_complete and metadata.len == 0 and try canReuseValidatedNamespace(store, namespace)) return;

    var ordinal_rows = OrdinalDocRows{};
    defer ordinal_rows.deinit(alloc);
    try collectOrdinalDocRowsAlloc(alloc, store, &ordinal_rows);

    // commit consumes the transaction. Post-commit validation must never
    // unwind through abort on that retired transaction.
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try @import("artifact_reconcile_intent.zig").requireAbsent(&txn);
        if (try loadNamespaceTxn(&txn)) |previous| {
            if (!previous.eql(namespace)) try @import("artifact_inventory.zig").invalidateOrdered(&txn);
        } else try @import("artifact_inventory.zig").invalidateOrdered(&txn);
        try writeNamespaceTxn(&txn, namespace);

        for (ordinal_rows.items.items) |row| {
            var state = (try lookupStateTxn(&txn, row.ordinal)) orelse return error.InvalidDocIdentity;
            try deleteCanonicalOrdinalMappingTxn(&txn, state.canonical_doc_id);
            state.canonical_doc_id = canonicalDocIdForNamespace(namespace, row.doc_id);
            try writeOrdinalStateTxn(alloc, &txn, row.ordinal, state);
            try writeCanonicalOrdinalMappingTxn(&txn, state.canonical_doc_id, row.ordinal);
        }

        for (metadata) |update| try txn.put(update.key, update.value);
        try txn.commit();
    }
    try validateStoreAlloc(alloc, store);
}

/// Check the remaining reuse conditions after validating every canonical
/// mapping. The caller must exclude writes between validation and this check.
pub fn canReuseValidatedNamespace(store: *docstore_mod.DocStore, namespace: Namespace) !bool {
    var read = try store.beginReadTxn();
    defer read.abort();
    try @import("artifact_reconcile_intent.zig").requireAbsent(&read);
    var encoded: [24]u8 = undefined;
    encodeNamespace(&encoded, namespace);
    const current = read.get(&internal_keys.identity_namespace_key) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    return std.mem.eql(u8, current, &encoded);
}

/// Canonical durable namespace bytes, shared by identity initialization and
/// the atomic schema/constraint activation bootstrap transaction.
pub fn encodeNamespace(buf: []u8, namespace: Namespace) void {
    std.debug.assert(buf.len == 24);
    std.mem.writeInt(u64, buf[0..8], namespace.table_id, .big);
    std.mem.writeInt(u64, buf[8..16], namespace.shard_id, .big);
    std.mem.writeInt(u64, buf[16..24], namespace.range_id, .big);
}

fn decodeNamespace(raw: []const u8) !Namespace {
    if (raw.len != 16 and raw.len != 24) return error.InvalidDocIdentityNamespace;
    return .{
        .table_id = std.mem.readInt(u64, raw[0..8], .big),
        .shard_id = std.mem.readInt(u64, raw[8..16], .big),
        .range_id = if (raw.len == 24) std.mem.readInt(u64, raw[16..24], .big) else 0,
    };
}

fn encodeVisibilitySummary(summary: VisibilitySummary) [40]u8 {
    var buf: [40]u8 = undefined;
    std.mem.writeInt(u64, buf[0..8], summary.live_ordinals, .big);
    std.mem.writeInt(u64, buf[8..16], summary.tombstone_ordinals, .big);
    std.mem.writeInt(u64, buf[16..24], summary.max_created_generation, .big);
    std.mem.writeInt(u64, buf[24..32], summary.min_deleted_generation, .big);
    std.mem.writeInt(u64, buf[32..40], summary.max_deleted_generation, .big);
    return buf;
}

fn decodeVisibilitySummary(raw: []const u8) !VisibilitySummary {
    if (raw.len != 40) return error.InvalidDocIdentity;
    return .{
        .live_ordinals = std.mem.readInt(u64, raw[0..8], .big),
        .tombstone_ordinals = std.mem.readInt(u64, raw[8..16], .big),
        .max_created_generation = std.mem.readInt(u64, raw[16..24], .big),
        .min_deleted_generation = std.mem.readInt(u64, raw[24..32], .big),
        .max_deleted_generation = std.mem.readInt(u64, raw[32..40], .big),
    };
}

pub fn readVisibilitySummaryTxn(txn: anytype) !?VisibilitySummary {
    const mutable_txn = txn;
    const raw = mutable_txn.get(internal_keys.identity_visibility_summary_key[0..]) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try decodeVisibilitySummary(raw);
}

/// Only a proven pristine owner can supply a zero summary before its first
/// write. Use the caller's read transaction because that first write can
/// commit after this statement has acquired its reader.
pub fn readOrProvePristineVisibilitySummaryTxn(txn: *docstore_mod.DocStore.Txn) !?VisibilitySummary {
    return (try readVisibilityProofTxn(txn)).summary;
}

/// Only a successful absent-summary proof also certifies that the pinned
/// store has no user keys or identity mappings. A persisted zero count
/// alone does not exclude residual mappings after a split.
pub const VisibilityProof = struct {
    summary: ?VisibilitySummary = null,
    pristine: bool = false,
};

pub fn readVisibilityProofTxn(txn: *docstore_mod.DocStore.Txn) !VisibilityProof {
    if (try readVisibilitySummaryTxn(txn)) |stored| return .{ .summary = stored };
    const empty = (try pristineVisibilitySummaryTxn(txn)) orelse return .{};
    return .{ .summary = empty, .pristine = true };
}

/// Schema/source lifecycle admission may persist the namespace before the
/// first row. Namespace presence alone therefore cannot distinguish an old
/// uncounted store from a pristine owner. Prove the latter with two bounded
/// prefix probes and the ordinal head, once, when its summary is absent.
/// Existing rows or identities keep an unknown summary unknown; never invent
/// zero coverage for an upgrade/corrupt populated root.
fn initialVisibilitySummaryTxn(store: *docstore_mod.DocStore) !?VisibilitySummary {
    // The mutation fast path uses a point-probe transaction, which deliberately
    // does not support cursors. Open a transient snapshot only for this rare
    // missing-summary proof; callers retain the mutation/apply fence.
    var txn = try store.beginReadTxnWithBlockCacheAdmission(.transient);
    defer txn.abort();
    return try pristineVisibilitySummaryTxn(&txn);
}

fn pristineVisibilitySummaryTxn(txn: *docstore_mod.DocStore.Txn) !?VisibilitySummary {
    if (try readNextOrdinalTxn(txn) != 1) return null;
    // Never load primary bodies or artifact payloads to prove emptiness.
    var cursor = try txn.openPhysicalKeyCursorAdapter();
    defer cursor.close();
    if (try cursor.seekAtOrAfter(&.{internal_keys.user_namespace})) |entry|
        if (internal_keys.isInternalUserKey(entry.key)) return null;
    if (try cursor.seekAtOrAfter(&.{internal_keys.identity_namespace})) |entry|
        if (entry.key.len > 0 and entry.key[0] == internal_keys.identity_namespace and
            (entry.key.len < 2 or entry.key[1] != 0xff)) return null;
    return VisibilitySummary{};
}

/// Bootstrap a fresh owner before importing non-primary artifacts. Once those
/// artifacts exist, the generic missing-summary proof correctly cannot infer
/// an empty corpus. The caller commits this proof with its owner scope and
/// range counter; aborting that transaction exposes no partial bootstrap.
pub fn initializePristineVisibilitySummaryTxn(txn: *docstore_mod.DocStore.Txn, namespace: Namespace) !?VisibilitySummary {
    const stored_namespace = try loadNamespaceTxn(txn);
    if (stored_namespace) |stored| if (!stored.eql(namespace)) return error.IdentityNamespaceMismatch;
    const empty = (try pristineVisibilitySummaryTxn(txn)) orelse return null;
    if (try readVisibilitySummaryTxn(txn)) |existing| {
        if (!std.meta.eql(empty, existing)) return null;
    } else {
        try writeVisibilitySummaryTxn(txn, empty);
    }
    if (stored_namespace == null) {
        try writeNamespaceTxn(txn, namespace);
    }
    return empty;
}

pub fn lookupOrdinalTxn(alloc: Allocator, txn: anytype, doc_id: []const u8) !?DocOrdinal {
    const mutable_txn = txn;
    const key_len = try std.math.add(usize, 2, internal_keys.encodedComponentLen(doc_id));
    var inline_key: [256]u8 = undefined;
    const key = if (key_len <= inline_key.len) inline_key[0..key_len] else try alloc.alloc(u8, key_len);
    defer if (key_len > inline_key.len) alloc.free(key);
    key[0] = internal_keys.identity_namespace;
    key[1] = internal_keys.identity_doc_to_ordinal_kind;
    _ = internal_keys.encodeComponent(key[2..], doc_id);

    const raw = mutable_txn.get(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (raw.len != @sizeOf(u32)) return error.InvalidDocIdentity;
    return std.mem.readInt(u32, raw[0..4], .big);
}

pub fn lookupLiveOrdinalTxn(alloc: Allocator, txn: anytype, doc_id: []const u8) !?DocOrdinal {
    const key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(alloc, doc_id);
    defer alloc.free(key);
    const value = txn.get(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (value.len != 4) return error.InvalidDocIdentity;
    const ordinal = std.mem.readInt(u32, value[0..4], .big);
    if (ordinal == 0) return error.InvalidDocIdentity;
    return ordinal;
}

pub fn lookupOrdinalsTxnAlloc(alloc: Allocator, txn: anytype, doc_ids: []const []const u8) ![]?DocOrdinal {
    return lookupOrdinalDirectory(alloc, txn, doc_ids, false);
}

/// Preserve the same visibility and corruption checks as lookupLiveOrdinalTxn.
/// Lite holds borrowed values to transaction end, so release the page fork
/// as soon as its ordinals have been copied.
pub fn lookupLiveOrdinalPage(alloc: Allocator, txn: anytype, doc_ids: []const []const u8) ![]?DocOrdinal {
    var page = try txn.forkRead();
    defer page.abort();
    return lookupOrdinalDirectory(alloc, &page, doc_ids, true);
}

/// A scan's identity directory is a namespace of the pinned primary.
/// Reuse its block read scope across pages. Ordinals are copied before
/// releasing borrowed values and block pins, including the final page.
/// Keep scope scratch independent of the caller's per-page arena.
pub const LiveOrdinalPages = struct {
    txn: *docstore_mod.DocStore.Txn,
    alloc: Allocator,
    scope: ?@import("../backend_erased.zig").ReadScope = null,
    ordered: ?docstore_mod.DocStore.Txn.CursorAdapter = null,
    unsupported: bool = false,
    matched: bool = false,
    opened: usize = 0,
    seeks: usize = 0,

    // The cursor borrows its bounds across caller arena resets.
    const prefix = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_live_doc_to_ordinal_kind };
    const upper = [_]u8{ prefix[0], prefix[1] + 1 };

    pub fn close(self: *@This()) void {
        if (self.ordered) |*cursor| cursor.close();
        self.ordered = null;
        self.matched = false;
        if (self.scope) |*scope| scope.close();
        self.scope = null;
    }

    fn matchesLiveKey(key: []const u8, id: []const u8) bool {
        if (key.len < prefix.len + 2 or !std.mem.startsWith(u8, key, &prefix) or !std.mem.endsWith(u8, key, "\x00\x00")) return false;
        return internal_keys.encodedBodyEquals(key[prefix.len .. key.len - 2], id);
    }

    /// Primary rows and live identities share the same escaped ID order.
    /// Walk both on the same native read. Holes, range handoffs and filtered
    /// pages can break adjacency. Compare the entire key and reseek on
    /// mismatch to bound work even across large gaps in the directory.
    pub fn lookupOrdered(self: *@This(), page_alloc: Allocator, ids: []const []const u8) ![]?DocOrdinal {
        if (ids.len == 0) return &.{};
        if (self.unsupported) return self.lookup(page_alloc, ids);
        if (self.ordered == null) {
            self.ordered = self.txn.openForwardPrefixCursor(&prefix) catch |err| switch (err) {
                error.Unsupported => {
                    self.unsupported = true;
                    return self.lookup(page_alloc, ids);
                },
                else => return err,
            };
            self.ordered.?.setUpperBound(&upper);
            self.ordered.?.boundPersistedRunBlockResidency();
            self.opened += 1;
        }
        errdefer self.close();
        const cursor = &self.ordered.?;
        const ordinals = try page_alloc.alloc(?DocOrdinal, ids.len);
        errdefer page_alloc.free(ordinals);
        var keys = @import("lookup_key_scratch.zig").Scratch.init(page_alloc, ids.len);
        defer keys.deinit();
        for (ids, ordinals) |id, *out| {
            if (self.matched) {
                if (try cursor.next()) |adjacent| {
                    if (matchesLiveKey(adjacent.key, id)) {
                        out.* = try decodeDirectoryOrdinal(adjacent.value, true);
                        continue;
                    }
                }
            }
            // Only construct a lookup key for the first row or a gap.
            const key = try keys.ordinalKey(id, true);
            self.seeks += 1;
            const row = try cursor.seekAtOrAfter(key);
            self.matched = row != null and std.mem.eql(u8, row.?.key, key);
            out.* = if (self.matched) try decodeDirectoryOrdinal(row.?.value, true) else null;
        }
        return ordinals;
    }

    pub fn lookup(self: *@This(), page_alloc: Allocator, ids: []const []const u8) ![]?DocOrdinal {
        if (self.scope == null) {
            self.scope = self.txn.openReadScope(self.alloc) catch |err| switch (err) {
                // Retain the original pinned-page behavior for adapters
                // without a block scope or a scoped cursor.
                error.Unsupported => return lookupLiveOrdinalPage(page_alloc, self.txn, ids),
                else => return err,
            };
            self.opened += 1;
        }
        errdefer self.close();
        const ordinals = try lookupOrdinalDirectory(page_alloc, &self.scope.?, ids, true);
        errdefer page_alloc.free(ordinals);
        self.scope.?.reset() catch |err| switch (err) {
            error.ReadScopeResetUnsupported => self.close(),
            else => return err,
        };
        return ordinals;
    }
};

fn decodeDirectoryOrdinal(raw: []const u8, comptime live: bool) !DocOrdinal {
    if (raw.len != @sizeOf(u32)) return error.InvalidDocIdentity;
    const ordinal = std.mem.readInt(u32, raw[0..4], .big);
    if (live and ordinal == 0) return error.InvalidDocIdentity;
    return ordinal;
}

fn lookupOrdinalDirectory(alloc: Allocator, txn: anytype, doc_ids: []const []const u8, comptime live: bool) ![]?DocOrdinal {
    const mutable_txn = txn;
    var ordinals = try alloc.alloc(?DocOrdinal, doc_ids.len);
    errdefer alloc.free(ordinals);
    @memset(ordinals, null);
    if (doc_ids.len == 0) return ordinals;

    const PendingOrdinalLookup = struct {
        source_index: usize,
        key: []const u8,

        fn lessThan(_: void, lhs: @This(), rhs: @This()) bool {
            return std.mem.lessThan(u8, lhs.key, rhs.key);
        }
    };

    var keys = @import("lookup_key_scratch.zig").Scratch.init(alloc, doc_ids.len);
    defer keys.deinit();
    var descriptor_buffer_storage: [4096]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var descriptor_buffer: std.heap.BufferFirstAllocator = .init(&descriptor_buffer_storage, alloc);
    const descriptor_alloc = descriptor_buffer.allocator();
    var pending = try descriptor_alloc.alloc(PendingOrdinalLookup, doc_ids.len);
    defer descriptor_alloc.free(pending);
    for (doc_ids, 0..) |doc_id, i| {
        pending[i] = .{
            .source_index = i,
            .key = try keys.ordinalKey(doc_id, live),
        };
    }
    std.sort.pdq(PendingOrdinalLookup, pending, {}, PendingOrdinalLookup.lessThan);

    var reads = try @import("document_read_scratch.zig").Scratch.init(descriptor_alloc, pending.len);
    defer reads.deinit();
    const read_keys = reads.keys;
    const read_values = reads.values;
    for (pending, 0..) |item, i| {
        read_keys[i] = item.key;
    }

    try mutable_txn.getManySorted(read_keys, read_values);
    for (pending, 0..) |item, i| {
        const raw = read_values[i] orelse continue;
        ordinals[item.source_index] = try decodeDirectoryOrdinal(raw, live);
    }
    return ordinals;
}

pub fn lookupDocIdTxn(alloc: Allocator, txn: anytype, ordinal: DocOrdinal) !?[]u8 {
    const mutable_txn = txn;
    const key = internal_keys.identityOrdinalToDocKey(ordinal);
    const raw = mutable_txn.get(key[0..]) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try alloc.dupe(u8, raw);
}

pub fn lookupStateTxn(txn: anytype, ordinal: DocOrdinal) !?OrdinalState {
    const mutable_txn = txn;
    const key = internal_keys.identityOrdinalStateKey(ordinal);
    const raw = mutable_txn.get(key[0..]) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try decodeOrdinalState(raw);
}

pub fn lookupCanonicalOrdinalTxn(txn: anytype, canonical_doc_id: u64) !?DocOrdinal {
    const mutable_txn = txn;
    const key = internal_keys.identityCanonicalToOrdinalKey(canonical_doc_id);
    const raw = mutable_txn.get(key[0..]) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (raw.len != @sizeOf(u32)) return error.InvalidDocIdentity;
    return std.mem.readInt(u32, raw[0..4], .big);
}

pub fn ensureOrdinalTxn(
    alloc: Allocator,
    txn: anytype,
    table_id: u64,
    shard_id: u64,
    generation: u64,
    doc_id: []const u8,
) !ResolvedIdentity {
    return try ensureOrdinalForNamespaceTxn(alloc, txn, .{ .table_id = table_id, .shard_id = shard_id }, generation, doc_id);
}

pub fn ensureOrdinalForNamespaceTxn(
    alloc: Allocator,
    txn: anytype,
    namespace: Namespace,
    generation: u64,
    doc_id: []const u8,
) !ResolvedIdentity {
    const mutable_txn = txn;
    if (try lookupOrdinalTxn(alloc, mutable_txn, doc_id)) |ordinal| {
        const existing_state = try lookupStateTxn(mutable_txn, ordinal);
        var state = existing_state orelse OrdinalState{
            .canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id),
            .created_generation = generation,
        };
        if (existing_state == null or state.deleted_generation != null) {
            if (try readVisibilitySummaryTxn(mutable_txn)) |summary_before| {
                var summary = summary_before;
                if (state.deleted_generation != null) {
                    noteSummaryResurrect(&summary, generation);
                } else {
                    noteSummaryLiveCreate(&summary, generation);
                }
                try writeVisibilitySummaryTxn(mutable_txn, summary);
            }
            state.created_generation = generation;
            state.deleted_generation = null;
            try writeOrdinalStateTxn(alloc, mutable_txn, ordinal, state);
            var chunk = (try readVisibilityChunkTxn(alloc, mutable_txn, visibilityChunkId(ordinal))) orelse VisibilityChunk{};
            defer chunk.deinit(alloc);
            try chunk.put(alloc, visibilityChunkOffset(ordinal), state);
            try writeVisibilityChunkTxn(alloc, mutable_txn, visibilityChunkId(ordinal), &chunk);
        }
        try ensureCanonicalOrdinalMappingTxn(mutable_txn, state.canonical_doc_id, ordinal);
        if (try lookupLiveOrdinalTxn(alloc, mutable_txn, doc_id)) |live_ordinal| {
            if (live_ordinal != ordinal) return error.InvalidDocIdentity;
        } else {
            const live_key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(alloc, doc_id);
            defer alloc.free(live_key);
            var ordinal_value: [4]u8 = undefined;
            std.mem.writeInt(u32, &ordinal_value, ordinal, .big);
            try mutable_txn.put(live_key, &ordinal_value);
        }
        return .{
            .ordinal = ordinal,
            .canonical_doc_id = state.canonical_doc_id,
            .state = state,
        };
    }

    const canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id);
    if (try lookupCanonicalOrdinalTxn(mutable_txn, canonical_doc_id)) |_| return error.InvalidDocIdentity;

    const ordinal = try reserveOrdinalTxn(mutable_txn);
    const state = OrdinalState{
        .canonical_doc_id = canonical_doc_id,
        .created_generation = generation,
    };
    try writeDocOrdinalMappingTxn(alloc, mutable_txn, doc_id, ordinal);
    try writeOrdinalDocMappingTxn(mutable_txn, ordinal, doc_id);
    try writeOrdinalStateTxn(alloc, mutable_txn, ordinal, state);
    try writeCanonicalOrdinalMappingTxn(mutable_txn, state.canonical_doc_id, ordinal);
    var chunk = (try readVisibilityChunkTxn(alloc, mutable_txn, visibilityChunkId(ordinal))) orelse VisibilityChunk{};
    defer chunk.deinit(alloc);
    try chunk.put(alloc, visibilityChunkOffset(ordinal), state);
    try writeVisibilityChunkTxn(alloc, mutable_txn, visibilityChunkId(ordinal), &chunk);
    if (try readVisibilitySummaryTxn(mutable_txn)) |summary_before| {
        var summary = summary_before;
        noteSummaryLiveCreate(&summary, generation);
        try writeVisibilitySummaryTxn(mutable_txn, summary);
    }
    return .{
        .ordinal = ordinal,
        .canonical_doc_id = state.canonical_doc_id,
        .state = state,
    };
}

pub fn markDeletedTxn(alloc: Allocator, txn: anytype, generation: u64, doc_id: []const u8) !void {
    const mutable_txn = txn;
    const ordinal = (try lookupOrdinalTxn(alloc, mutable_txn, doc_id)) orelse return;
    var state = (try lookupStateTxn(mutable_txn, ordinal)) orelse return;
    if (state.deleted_generation == null) {
        if (try readVisibilitySummaryTxn(mutable_txn)) |summary_before| {
            var summary = summary_before;
            noteSummaryDelete(&summary, generation);
            try writeVisibilitySummaryTxn(mutable_txn, summary);
        }
        state.deleted_generation = generation;
        try writeOrdinalStateTxn(alloc, mutable_txn, ordinal, state);
        var chunk = (try readVisibilityChunkTxn(alloc, mutable_txn, visibilityChunkId(ordinal))) orelse VisibilityChunk{};
        defer chunk.deinit(alloc);
        try chunk.put(alloc, visibilityChunkOffset(ordinal), state);
        try writeVisibilityChunkTxn(alloc, mutable_txn, visibilityChunkId(ordinal), &chunk);
    }
}

pub fn resolvedDocSetForIdsTxn(alloc: Allocator, txn: anytype, doc_ids: []const []const u8) !doc_set.ResolvedDocSet {
    return try resolvedDocSetForIdsAtGenerationTxn(alloc, txn, doc_ids, null);
}

pub fn resolvedDocSetForIdsAtGenerationTxn(
    alloc: Allocator,
    txn: anytype,
    doc_ids: []const []const u8,
    generation: ?u64,
) !doc_set.ResolvedDocSet {
    return resolvedDocSetForIdsAtGenerationWithPolicyTxn(alloc, txn, doc_ids, generation, .{});
}

pub fn resolvedDocSetForIdsAtGenerationWithPolicyTxn(
    alloc: Allocator,
    txn: anytype,
    doc_ids: []const []const u8,
    generation: ?u64,
    policy: doc_set.BitmapPolicy,
) !doc_set.ResolvedDocSet {
    const mutable_txn = txn;
    var ordinals = std.ArrayListUnmanaged(DocOrdinal).empty;
    defer ordinals.deinit(alloc);
    var fallback_doc_ids = std.ArrayListUnmanaged([]const u8).empty;
    defer fallback_doc_ids.deinit(alloc);
    var missing_ordinal_coverage = false;

    for (doc_ids) |doc_id| {
        const mapped = try lookupOrdinalTxn(alloc, mutable_txn, doc_id) orelse try lookupLiveOrdinalTxn(alloc, mutable_txn, doc_id);
        if (mapped) |ordinal| {
            const state = try lookupStateTxn(mutable_txn, ordinal);
            if (state) |ordinal_state| {
                const visible = if (generation) |at| ordinal_state.isVisibleAt(at) else ordinal_state.isLive();
                if (!visible) continue;
                try ordinals.append(alloc, ordinal);
                try fallback_doc_ids.append(alloc, doc_id);
            } else {
                missing_ordinal_coverage = true;
                try fallback_doc_ids.append(alloc, doc_id);
            }
        } else {
            missing_ordinal_coverage = true;
            try fallback_doc_ids.append(alloc, doc_id);
        }
    }

    if (missing_ordinal_coverage) {
        return try doc_set.cloneDocKeysAlloc(alloc, fallback_doc_ids.items);
    }
    if (ordinals.items.len == 0) return .none;
    return try doc_set.fromOrdinalsWithPolicyAlloc(alloc, ordinals.items, policy);
}

pub fn fastStatsFromStore(store: *docstore_mod.DocStore) !Stats {
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    return try fastStatsFromTxn(&txn);
}

/// Same as `fastStatsFromStore`, reading through an already-open probe/read
/// transaction instead of opening (and aborting) its own. perf/lwa-write-
/// overhead: lets a mutation's own prep phase share one transaction across
/// this and its other read-only checks instead of paying a separate overlay
/// pin/unpin for each.
pub fn fastStatsFromTxn(txn: anytype) !Stats {
    const next = try readNextOrdinalTxn(txn);
    var stats = Stats{
        .next_ordinal = next,
        .allocated_ordinals = if (next > 0) next - 1 else 0,
    };
    if (try readVisibilitySummaryTxn(txn)) |summary| {
        stats.live_ordinals = summary.live_ordinals;
        stats.tombstone_ordinals = summary.tombstone_ordinals;
        stats.max_created_generation = summary.max_created_generation;
        stats.min_deleted_generation = summary.min_deleted_generation;
        stats.max_deleted_generation = summary.max_deleted_generation;
    }
    return stats;
}

/// Returns the maintained live/tombstone cardinality without scanning identity
/// rows. A null result identifies a store whose identity summary has not been
/// initialized and lets callers choose an explicit bounded fallback.
pub fn visibilitySummaryFromStore(store: *docstore_mod.DocStore) !?VisibilitySummary {
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    return try readVisibilitySummaryTxn(&txn);
}

pub fn allVisibleFromSummaryFast(store: *docstore_mod.DocStore, generation: ?u64) !?bool {
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    const summary = (try readVisibilitySummaryTxn(&txn)) orelse return null;
    return allVisibleFromSummary(summary, generation);
}

pub fn allVisibleFromSummary(summary: VisibilitySummary, generation: ?u64) bool {
    if (summary.tombstone_ordinals != 0) return false;
    if (generation) |at| {
        if (summary.max_created_generation > at) return false;
    }
    return true;
}

pub fn latestGenerationFromSummary(summary: VisibilitySummary) u64 {
    return @max(summary.max_created_generation, summary.max_deleted_generation);
}

/// Returns the latest identity mutation visible in the caller's transaction.
/// Snapshot-sensitive derived readers use this to prove that their data and
/// identity visibility were observed atomically rather than racing a write
/// between separate read transactions.
pub fn latestGenerationFromTxn(txn: anytype) !?u64 {
    const summary = (try readVisibilitySummaryTxn(txn)) orelse return null;
    return latestGenerationFromSummary(summary);
}

pub fn latestGenerationFromSummaryFast(store: *docstore_mod.DocStore) !?u64 {
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    const summary = (try readVisibilitySummaryTxn(&txn)) orelse return null;
    return latestGenerationFromSummary(summary);
}

fn visibilityChunkId(ordinal: DocOrdinal) u32 {
    return ordinal / visibility_chunk_size;
}

fn visibilityChunkOffset(ordinal: DocOrdinal) u16 {
    return @intCast(ordinal % visibility_chunk_size);
}

fn ordinalFromChunkOffset(chunk_id: u32, offset: u16) DocOrdinal {
    return chunk_id * visibility_chunk_size + @as(u32, offset);
}

fn readVisibilityChunkTxn(alloc: Allocator, txn: anytype, chunk_id: u32) !?VisibilityChunk {
    const mutable_txn = txn;
    const key = internal_keys.identityVisibilityChunkKey(chunk_id);
    const raw = mutable_txn.get(key[0..]) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try VisibilityChunk.decodeAlloc(alloc, raw);
}

fn readVisibilityManifestTxn(txn: anytype) !bool {
    const mutable_txn = txn;
    const raw = mutable_txn.get(internal_keys.identity_visibility_manifest_key[0..]) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    if (raw.len != visibility_manifest_value.len) return error.InvalidVisibilityManifest;
    if (!std.mem.eql(u8, raw, visibility_manifest_value[0..])) return error.InvalidVisibilityManifest;
    return true;
}

fn writeVisibilityChunkTxn(alloc: Allocator, txn: anytype, chunk_id: u32, chunk: *const VisibilityChunk) !void {
    const mutable_txn = txn;
    try mutable_txn.put(internal_keys.identity_visibility_manifest_key[0..], visibility_manifest_value[0..]);

    const key = internal_keys.identityVisibilityChunkKey(chunk_id);
    const encoded = try chunk.encodeAlloc(alloc);
    defer alloc.free(encoded);
    try mutable_txn.put(key[0..], encoded);

    const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(chunk_id);
    if (chunk.deletedCount() == 0) {
        mutable_txn.delete(deleted_key[0..]) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    } else {
        const deleted_encoded = try chunk.encodeDeletedOffsetsAlloc(alloc);
        defer alloc.free(deleted_encoded);
        try mutable_txn.put(deleted_key[0..], deleted_encoded);
    }
}

fn appendVisibilityManifestWrite(alloc: Allocator, writes: *std.ArrayListUnmanaged(docstore_mod.KVPair)) !void {
    try writes.append(alloc, .{
        .key = try alloc.dupe(u8, internal_keys.identity_visibility_manifest_key[0..]),
        .value = try alloc.dupe(u8, visibility_manifest_value[0..]),
    });
}

fn appendVisibilityChunkWrite(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    deletes: ?*std.ArrayListUnmanaged([]u8),
    chunk_id: u32,
    chunk: *const VisibilityChunk,
) !void {
    // Each block ends at transfer: later failures must not free values which
    // already belong to the caller's partial output list.
    {
        const key = internal_keys.identityVisibilityChunkKey(chunk_id);
        const encoded = try chunk.encodeAlloc(alloc);
        errdefer alloc.free(encoded);
        const owned_key = try alloc.dupe(u8, &key);
        errdefer alloc.free(owned_key);
        try writes.append(alloc, .{ .key = owned_key, .value = encoded });
    }
    const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(chunk_id);
    if (chunk.deletedCount() == 0) {
        if (deletes) |delete_keys| {
            const owned_key = try alloc.dupe(u8, &deleted_key);
            errdefer alloc.free(owned_key);
            try delete_keys.append(alloc, owned_key);
        }
        return;
    }
    const encoded = try chunk.encodeDeletedOffsetsAlloc(alloc);
    errdefer alloc.free(encoded);
    const owned_key = try alloc.dupe(u8, &deleted_key);
    errdefer alloc.free(owned_key);
    try writes.append(alloc, .{ .key = owned_key, .value = encoded });
}

fn ensurePendingVisibilityChunkAlloc(
    alloc: Allocator,
    txn: anytype,
    chunks: *VisibilityChunkMap,
    chunk_id: u32,
) !*VisibilityChunk {
    const gop = try chunks.getOrPut(alloc, chunk_id);
    if (!gop.found_existing) {
        // A failed read must not leave the slot undefined: the map's
        // cleanup deinits every value.
        gop.value_ptr.* = (readVisibilityChunkTxn(alloc, txn, chunk_id) catch |err| {
            chunks.removeByPtr(gop.key_ptr);
            return err;
        }) orelse .{};
    }
    return gop.value_ptr;
}

fn updatePendingVisibilityChunkAlloc(
    alloc: Allocator,
    txn: anytype,
    chunks: *VisibilityChunkMap,
    ordinal: DocOrdinal,
    state: OrdinalState,
) !void {
    const chunk_id = visibilityChunkId(ordinal);
    const chunk = try ensurePendingVisibilityChunkAlloc(alloc, txn, chunks, chunk_id);
    try chunk.put(alloc, visibilityChunkOffset(ordinal), state);
}

fn updateOwnedVisibilityChunkAlloc(
    alloc: Allocator,
    chunks: *VisibilityChunkMap,
    ordinal: DocOrdinal,
    state: OrdinalState,
) !u32 {
    const chunk_id = visibilityChunkId(ordinal);
    const gop = try chunks.getOrPut(alloc, chunk_id);
    if (!gop.found_existing) gop.value_ptr.* = .{};
    try gop.value_ptr.put(alloc, visibilityChunkOffset(ordinal), state);
    return chunk_id;
}

fn appendPendingVisibilityChunkWritesAlloc(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    deletes: ?*std.ArrayListUnmanaged([]u8),
    chunks: *const VisibilityChunkMap,
) !void {
    if (chunks.count() == 0) return;
    try appendVisibilityManifestWrite(alloc, writes);
    var entries = try alloc.alloc(PendingVisibilityChunkWrite, chunks.count());
    defer alloc.free(entries);
    var i: usize = 0;
    var it = chunks.iterator();
    while (it.next()) |entry| : (i += 1) {
        entries[i] = .{ .chunk_id = entry.key_ptr.*, .chunk = entry.value_ptr };
    }
    std.sort.pdq(PendingVisibilityChunkWrite, entries, {}, PendingVisibilityChunkWrite.lessThan);
    for (entries) |entry| try appendVisibilityChunkWrite(alloc, writes, deletes, entry.chunk_id, entry.chunk);
}

fn appendDirtyOwnedVisibilityChunkWritesAlloc(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    deletes: ?*std.ArrayListUnmanaged([]u8),
    chunks: *const VisibilityChunkMap,
    dirty_chunk_ids: *const std.AutoHashMapUnmanaged(u32, void),
) !void {
    if (dirty_chunk_ids.count() == 0) return;
    try appendVisibilityManifestWrite(alloc, writes);
    var entries = try alloc.alloc(PendingVisibilityChunkWrite, dirty_chunk_ids.count());
    defer alloc.free(entries);
    var i: usize = 0;
    var it = dirty_chunk_ids.keyIterator();
    while (it.next()) |chunk_id| : (i += 1) {
        entries[i] = .{ .chunk_id = chunk_id.*, .chunk = chunks.getPtr(chunk_id.*) orelse return error.InvalidDocIdentity };
    }
    std.sort.pdq(PendingVisibilityChunkWrite, entries, {}, PendingVisibilityChunkWrite.lessThan);
    for (entries) |entry| try appendVisibilityChunkWrite(alloc, writes, deletes, entry.chunk_id, entry.chunk);
}

fn pruneCompletedOwnedVisibilityChunks(alloc: Allocator, chunks: *VisibilityChunkMap, next_ordinal: DocOrdinal) void {
    const open_chunk_id = visibilityChunkId(next_ordinal);
    var stale = std.ArrayListUnmanaged(u32).empty;
    defer stale.deinit(alloc);
    var it = chunks.iterator();
    while (it.next()) |entry| {
        if (entry.key_ptr.* < open_chunk_id) stale.append(alloc, entry.key_ptr.*) catch return;
    }
    for (stale.items) |chunk_id| {
        if (chunks.fetchRemove(chunk_id)) |removed| {
            var chunk = removed.value;
            chunk.deinit(alloc);
        }
    }
}

fn deinitVisibilityChunkMap(alloc: Allocator, chunks: *VisibilityChunkMap) void {
    var it = chunks.valueIterator();
    while (it.next()) |chunk| chunk.deinit(alloc);
    chunks.deinit(alloc);
    chunks.* = .empty;
}

/// Ordinal assignments in an uncommitted primary write. Keys borrow the
/// directory values until inline projection preparation has finished. Existing
/// documents without a new assignment still use the committed directory.
pub const PendingOrdinals = std.StringHashMapUnmanaged(DocOrdinal);

pub fn pendingOrdinalsAlloc(alloc: Allocator, writes: []const docstore_mod.KVPair) !PendingOrdinals {
    var by_id: PendingOrdinals = .empty;
    errdefer by_id.deinit(alloc);
    for (writes) |write| {
        const ordinal = internal_keys.parseIdentityOrdinalKey(write.key, internal_keys.identity_ordinal_to_doc_kind) orelse continue;
        if (ordinal == 0) return error.InvalidDocIdentity;
        const slot = try by_id.getOrPut(alloc, write.value);
        if (slot.found_existing and slot.value_ptr.* != ordinal) return error.InvalidDocIdentity;
        slot.value_ptr.* = ordinal;
    }
    return by_id;
}

pub fn visibilitySummaryFromWrites(writes: []const docstore_mod.KVPair) !?VisibilitySummary {
    var idx = writes.len;
    while (idx > 0) {
        idx -= 1;
        const write = writes[idx];
        if (!std.mem.eql(u8, write.key, internal_keys.identity_visibility_summary_key[0..])) continue;
        return try decodeVisibilitySummary(write.value);
    }
    return null;
}

pub fn fullStatsFromStore(store: *docstore_mod.DocStore) !Stats {
    var stats = try fastStatsFromStore(store);
    stats.state_rows = 0;
    stats.live_ordinals = 0;
    stats.tombstone_ordinals = 0;
    stats.min_created_generation = 0;
    stats.max_created_generation = 0;
    stats.min_deleted_generation = 0;
    stats.max_deleted_generation = 0;
    const State = struct {
        stats: *Stats,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            _ = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_state_kind) orelse return .@"continue";
            const ordinal_state = decodeOrdinalState(value) catch return .@"continue";
            state.stats.state_rows += 1;
            if (state.stats.min_created_generation == 0 or ordinal_state.created_generation < state.stats.min_created_generation) {
                state.stats.min_created_generation = ordinal_state.created_generation;
            }
            state.stats.max_created_generation = @max(state.stats.max_created_generation, ordinal_state.created_generation);
            if (ordinal_state.isLive()) {
                state.stats.live_ordinals += 1;
            } else {
                state.stats.tombstone_ordinals += 1;
                if (ordinal_state.deleted_generation) |deleted_generation| {
                    if (state.stats.min_deleted_generation == 0 or deleted_generation < state.stats.min_deleted_generation) {
                        state.stats.min_deleted_generation = deleted_generation;
                    }
                    state.stats.max_deleted_generation = @max(state.stats.max_deleted_generation, deleted_generation);
                }
            }
            return .@"continue";
        }
    };

    const lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_state_kind };
    const upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_state_kind + 1 };
    var state = State{ .stats = &stats };
    try store.scanWithContext(lower[0..], upper[0..], .{}, &state, State.scanEntry);

    const ChunkScan = struct {
        stats: *Stats,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const scan: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            _ = internal_keys.parseIdentityVisibilityChunkKey(key) orelse return .@"continue";
            scan.stats.visibility_chunks += 1;
            scan.stats.visibility_mask_bytes += value.len;
            const chunk_stats = VisibilityChunk.encodedStats(value) catch {
                scan.stats.visibility_repair_count += 1;
                return .@"continue";
            };
            scan.stats.visibility_deleted_ordinals += chunk_stats.deleted;
            return .@"continue";
        }
    };

    const chunk_lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_chunk_kind };
    const chunk_upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_chunk_kind + 1 };
    var chunk_scan = ChunkScan{ .stats = &stats };
    try store.scanWithContext(chunk_lower[0..], chunk_upper[0..], .{}, &chunk_scan, ChunkScan.scanEntry);
    stats.complete = true;
    return stats;
}

pub fn validateStoreAlloc(alloc: Allocator, store: *docstore_mod.DocStore) !void {
    _ = try validateStoreIdentityAlloc(alloc, store);
}

const IdentityValidation = struct {
    generation: u64 = 0,
    canonical_complete: bool = false,
    state_rows: u64 = 0,
    live_ordinals: u64 = 0,
};

fn validateStoreIdentityAlloc(alloc: Allocator, store: *docstore_mod.DocStore) !IdentityValidation {
    const namespace = (try loadNamespaceFromStore(store)) orelse {
        if (try hasIdentityRows(store)) return error.InvalidDocIdentity;
        return .{};
    };

    var txn = try store.beginProbeTxn();
    defer txn.abort();
    const Scan = struct {
        alloc: Allocator,
        txn: *docstore_mod.DocStore.Txn,
        namespace: Namespace,
        next_ordinal: DocOrdinal,
        result: IdentityValidation = .{ .canonical_complete = true },

        fn checkOrdinal(self: *@This(), ordinal: DocOrdinal) !void {
            if (ordinal == 0 or ordinal >= self.next_ordinal) return error.InvalidDocIdentity;
        }

        fn visitDoc(raw: ?*anyopaque, key: []const u8, value: []const u8) !docstore_mod.DocStore.ScanAction {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (value.len != 4) return error.InvalidDocIdentity;
            const ordinal = std.mem.readInt(u32, value[0..4], .big);
            try self.checkOrdinal(ordinal);
            const id = try parseIdentityDocToOrdinalKeyAlloc(self.alloc, key);
            defer self.alloc.free(id);
            const reverse = (try lookupDocIdTxn(self.alloc, self.txn, ordinal)) orelse return error.InvalidDocIdentity;
            defer self.alloc.free(reverse);
            if (!std.mem.eql(u8, reverse, id)) return error.InvalidDocIdentity;
            const state = try validateStateForDocTxn(self.alloc, self.txn, self.namespace, ordinal, id);
            if (try lookupCanonicalOrdinalTxn(self.txn, state.canonical_doc_id)) |mapped| {
                if (mapped != ordinal) return error.InvalidDocIdentity;
            } else self.result.canonical_complete = false;
            return .@"continue";
        }

        fn visitOrdinal(raw: ?*anyopaque, key: []const u8, id: []const u8) !docstore_mod.DocStore.ScanAction {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const ordinal = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_to_doc_kind) orelse return error.InvalidDocIdentity;
            try self.checkOrdinal(ordinal);
            if (try lookupOrdinalTxn(self.alloc, self.txn, id) != ordinal) return error.InvalidDocIdentity;
            return .@"continue";
        }

        fn visitCanonical(raw: ?*anyopaque, key: []const u8, value: []const u8) !docstore_mod.DocStore.ScanAction {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const canonical = internal_keys.parseIdentityCanonicalKey(key) orelse return error.InvalidDocIdentity;
            if (value.len != 4) return error.InvalidDocIdentity;
            const ordinal = std.mem.readInt(u32, value[0..4], .big);
            try self.checkOrdinal(ordinal);
            const state = (try lookupStateTxn(self.txn, ordinal)) orelse return error.InvalidDocIdentity;
            if (state.canonical_doc_id != canonical) return error.InvalidDocIdentity;
            return .@"continue";
        }

        fn visitState(raw: ?*anyopaque, key: []const u8, value: []const u8) !docstore_mod.DocStore.ScanAction {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const ordinal = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_state_kind) orelse return error.InvalidDocIdentity;
            try self.checkOrdinal(ordinal);
            const state = try decodeOrdinalState(value);
            const id = (try lookupDocIdTxn(self.alloc, self.txn, ordinal)) orelse return error.InvalidDocIdentity;
            defer self.alloc.free(id);
            if (try lookupOrdinalTxn(self.alloc, self.txn, id) != ordinal) return error.InvalidDocIdentity;
            self.result.generation = @max(self.result.generation, state.created_generation, state.deleted_generation orelse 0);
            self.result.state_rows += 1;
            if (state.isLive()) self.result.live_ordinals += 1;
            return .@"continue";
        }
    };

    var scan: Scan = .{ .alloc = alloc, .txn = &txn, .namespace = namespace, .next_ordinal = try readNextOrdinalTxn(&txn) };
    // The forward scan validates each state and its exact reverse mapping.
    // The other scans independently reject stray entries outside those pairs.
    inline for (.{
        .{ internal_keys.identity_doc_to_ordinal_kind, Scan.visitDoc },
        .{ internal_keys.identity_ordinal_to_doc_kind, Scan.visitOrdinal },
        .{ internal_keys.identity_canonical_to_ordinal_kind, Scan.visitCanonical },
        .{ internal_keys.identity_ordinal_state_kind, Scan.visitState },
    }) |entry| {
        const lower = [_]u8{ internal_keys.identity_namespace, entry[0] };
        const upper = [_]u8{ internal_keys.identity_namespace, entry[0] + 1 };
        try store.scanWithContext(&lower, &upper, .{}, &scan, entry[1]);
    }

    try validateVisibilityChunksAlloc(alloc, store, &txn, scan.result.state_rows);
    try validateLiveDirectoryAlloc(alloc, store, &txn);
    return scan.result;
}

/// Validate that every authoritative base row has one live identity and that
/// the identity catalog has no extra live rows. Unlike validateStoreAlloc(),
/// this binds identity metadata to primary data and is therefore appropriate
/// for admitting a complete portable DB image rather than an identity-only
/// repair batch.
pub fn validatePrimaryDocumentCoverageAlloc(alloc: Allocator, store: *docstore_mod.DocStore) !void {
    _ = try validatePrimaryDocumentCanonicalCoverageAlloc(alloc, store);
}

/// A valid image can have legacy gaps in its reverse canonical mappings.
/// Return whether those mappings are complete as part of the same scan.
pub fn validatePrimaryDocumentCanonicalCoverageAlloc(alloc: Allocator, store: *docstore_mod.DocStore) !bool {
    return (try validatePrimaryDocumentCoverageAndGenerationAlloc(alloc, store, null)).canonical_complete;
}

pub const CoverageAndGeneration = struct {
    generation: u64,
    canonical_complete: bool,
    live_documents: u64,
};

/// Borrow non-primary entries for the duration of the existing coverage
/// scan. An import can rebuild derived metadata without a second table pass.
pub const ArtifactObserver = struct {
    context: *anyopaque,
    visit: *const fn (*anyopaque, []const u8, []const u8) anyerror!void,
};

/// Return the latest creation or deletion observed in the validated ordinal
/// states. The optional summary can be absent on older portable images.
pub fn validatePrimaryDocumentCoverageAndGenerationAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    observer: ?ArtifactObserver,
) !CoverageAndGeneration {
    const validation = try validateStoreIdentityAlloc(alloc, store);

    var txn = try store.beginProbeTxn();
    defer txn.abort();
    // The cardinality comes from verified states. Still check the encoding
    // of any persisted summary before publishing a complete image.
    _ = try readVisibilitySummaryTxn(&txn);
    var read = try store.beginReadTxn();
    defer read.abort();
    var cursor = try read.openCursor();
    defer cursor.close();
    // Identity depends only on keys, but admission must still detect an
    // unreadable payload. Logical resolvers retain their full read path.
    if (observer == null) cursor.setVerifiedKeys();
    var scratch = std.ArrayListUnmanaged(u8).empty;
    defer scratch.deinit(alloc);
    const lower = [_]u8{internal_keys.user_namespace};
    const upper = [_]u8{internal_keys.user_namespace + 1};
    cursor.setUpperBound(&upper);
    var live_documents: u64 = 0;
    var current = try cursor.seekAtOrAfter(&lower);
    while (current) |row| : (current = try cursor.next()) {
        if (std.mem.order(u8, row.key, &upper) != .lt) break;
        const doc_id = (try internal_keys.decodeStoredDocumentRowKeyScratch(&scratch, alloc, row.key)) orelse {
            if (observer) |sink| try sink.visit(sink.context, row.key, row.value);
            continue;
        };
        const ordinal = (try lookupOrdinalTxn(alloc, &txn, doc_id)) orelse return error.InvalidDocIdentity;
        const state = (try lookupStateTxn(&txn, ordinal)) orelse return error.InvalidDocIdentity;
        if (!state.isLive()) return error.InvalidDocIdentity;
        live_documents = std.math.add(u64, live_documents, 1) catch return error.InvalidDocIdentity;
    }
    if (live_documents != validation.live_ordinals) return error.InvalidDocIdentity;
    return .{
        .generation = validation.generation,
        .canonical_complete = validation.canonical_complete,
        .live_documents = live_documents,
    };
}

fn validateLiveDirectoryAlloc(alloc: Allocator, store: *docstore_mod.DocStore, txn: *docstore_mod.DocStore.Txn) !void {
    const Scan = struct {
        alloc: Allocator,
        txn: *docstore_mod.DocStore.Txn,
        fn visit(raw: ?*anyopaque, key: []const u8, value: []const u8) !docstore_mod.DocStore.ScanAction {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const term = internal_keys.findComponentTerminator(key, 2) orelse return error.InvalidDocIdentity;
            if (term + 2 != key.len or value.len != 4) return error.InvalidDocIdentity;
            const id = try internal_keys.decodeBodyAlloc(self.alloc, key[2..term]);
            defer self.alloc.free(id);
            const ordinal = std.mem.readInt(u32, value[0..4], .big);
            if (ordinal == 0 or try lookupOrdinalTxn(self.alloc, self.txn, id) != ordinal) return error.InvalidDocIdentity;
            const state = (try lookupStateTxn(self.txn, ordinal)) orelse return error.InvalidDocIdentity;
            if (!state.isLive()) return error.InvalidDocIdentity;
            return .@"continue";
        }
    };
    var scan = Scan{ .alloc = alloc, .txn = txn };
    const lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_live_doc_to_ordinal_kind };
    const upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_live_doc_to_ordinal_kind + 1 };
    try store.scanWithContext(&lower, &upper, .{}, &scan, Scan.visit);
}

fn validateVisibilityChunksAlloc(alloc: Allocator, store: *docstore_mod.DocStore, txn: *docstore_mod.DocStore.Txn, state_rows: u64) !void {
    const manifest_exists = try readVisibilityManifestTxn(txn);
    const Scan = struct {
        alloc: Allocator,
        txn: *docstore_mod.DocStore.Txn,
        saw_chunk: bool = false,
        covered_states: u64 = 0,

        fn visitChunk(ctx: ?*anyopaque, key: []const u8, value: []const u8) !docstore_mod.DocStore.ScanAction {
            const scan: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            const chunk_id = internal_keys.parseIdentityVisibilityChunkKey(key) orelse return .@"continue";
            if (chunk_id > visibilityChunkId(std.math.maxInt(DocOrdinal))) return error.InvalidDocIdentity;
            scan.saw_chunk = true;
            var chunk = try VisibilityChunk.decodeAlloc(scan.alloc, value);
            defer chunk.deinit(scan.alloc);

            const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(chunk_id);
            const raw_deleted = scan.txn.get(deleted_key[0..]) catch |err| switch (err) {
                error.NotFound => if (chunk.deletedCount() == 0) null else return error.InvalidDocIdentity,
                else => return err,
            };
            if (raw_deleted) |deleted| {
                if (chunk.deletedCount() == 0) return error.InvalidDocIdentity;
                const expected_deleted = try chunk.encodeDeletedOffsetsAlloc(scan.alloc);
                defer scan.alloc.free(expected_deleted);
                if (!std.mem.eql(u8, deleted, expected_deleted)) return error.InvalidDocIdentity;
            }

            var it = chunk.entries.iterator();
            while (it.next()) |entry| {
                const ordinal = ordinalFromChunkOffset(chunk_id, entry.key_ptr.*);
                const state = (try lookupStateTxn(scan.txn, ordinal)) orelse return error.InvalidDocIdentity;
                if (state.created_generation != entry.value_ptr.created_generation) return error.InvalidDocIdentity;
                if (state.deleted_generation != entry.value_ptr.deleted_generation) return error.InvalidDocIdentity;
                scan.covered_states += 1;
            }
            return .@"continue";
        }

        fn visitDeleted(ctx: ?*anyopaque, key: []const u8, _: []const u8) !docstore_mod.DocStore.ScanAction {
            const scan: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            const chunk_id = internal_keys.parseIdentityVisibilityDeletedChunkKey(key) orelse return .@"continue";
            const chunk_key = internal_keys.identityVisibilityChunkKey(chunk_id);
            // visitChunk already compared each attached deleted projection
            // with its canonical encoding. Check for unattached projections.
            _ = scan.txn.get(&chunk_key) catch |err| switch (err) {
                error.NotFound => return error.InvalidDocIdentity,
                else => return err,
            };
            return .@"continue";
        }
    };

    var scan: Scan = .{ .alloc = alloc, .txn = txn };
    const chunk_lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_chunk_kind };
    const chunk_upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_chunk_kind + 1 };
    try store.scanWithContext(&chunk_lower, &chunk_upper, .{}, &scan, Scan.visitChunk);
    if (!manifest_exists and !scan.saw_chunk) return;
    // Chunk IDs represent disjoint ordinal ranges and decoding rejects
    // repeated offsets. Every entry names an existing state, so matching
    // cardinalities proves that no state is missing from visibility.
    if (scan.covered_states != state_rows) return error.InvalidDocIdentity;

    const deleted_lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_deleted_chunk_kind };
    const deleted_upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_deleted_chunk_kind + 1 };
    try store.scanWithContext(&deleted_lower, &deleted_upper, .{}, &scan, Scan.visitDeleted);
}

pub fn liveDocSetFromStoreAlloc(alloc: Allocator, store: *docstore_mod.DocStore) !doc_set.ResolvedDocSet {
    return try visibleDocSetFromStoreAlloc(alloc, store, null);
}

/// Resolves a document-key prefix through the canonical document identity
/// mapping. The encoded range scan is proportional to the matching keyspace,
/// and the second pass removes identities that are not visible at the requested
/// generation. Callers can therefore project the resulting ordinals into any
/// physical index without applying a raw document prefix to artifact member
/// keys.
pub fn visibleDocSetForPrefixFromStoreAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    prefix: []const u8,
    generation: ?u64,
) !doc_set.ResolvedDocSet {
    if (prefix.len == 0) return try visibleDocSetFromStoreAlloc(alloc, store, generation);

    const lower_len = 2 + internal_keys.encodedBodyLen(prefix);
    const lower = try alloc.alloc(u8, lower_len);
    defer alloc.free(lower);
    lower[0] = internal_keys.identity_namespace;
    lower[1] = internal_keys.identity_doc_to_ordinal_kind;
    _ = internal_keys.encodeBody(lower[2..], prefix);
    const upper = (try internal_keys.nextPrefixAlloc(alloc, lower)) orelse return error.InvalidDocIdentity;
    defer alloc.free(upper);

    const State = struct {
        alloc: Allocator,
        ordinals: std.ArrayListUnmanaged(DocOrdinal) = .empty,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (key.len < 4 or
                key[0] != internal_keys.identity_namespace or
                key[1] != internal_keys.identity_doc_to_ordinal_kind or
                internal_keys.findComponentTerminator(key, 2) != key.len - 2 or
                value.len != @sizeOf(DocOrdinal))
            {
                return error.InvalidDocIdentity;
            }
            try state.ordinals.append(state.alloc, std.mem.readInt(DocOrdinal, value[0..4], .big));
            return .@"continue";
        }
    };

    var state = State{ .alloc = alloc };
    defer state.ordinals.deinit(alloc);
    try store.scanWithContext(lower, upper, .{}, &state, State.scanEntry);

    if ((try allVisibleFromSummaryFast(store, generation)) orelse false) {
        return try doc_set.fromOrdinalsAlloc(alloc, state.ordinals.items);
    }
    if (state.ordinals.items.len > doc_set.small_set_threshold) {
        var candidates = try doc_set.fromOrdinalsAlloc(alloc, state.ordinals.items);
        defer candidates.deinit(alloc);
        if (try nonVisibleDocSetFromStoreAlloc(alloc, store, generation, default_max_nonvisible_doc_set_entries)) |resolved_nonvisible| {
            var nonvisible = resolved_nonvisible;
            defer nonvisible.deinit(alloc);
            if (try doc_set.differenceAlloc(alloc, &candidates, &nonvisible)) |visible| return visible;
        }
    }
    return try visibleFilteredOrdinalsFromStoreAlloc(alloc, store, state.ordinals.items, generation);
}

pub fn visibleDocSetFromStoreAlloc(alloc: Allocator, store: *docstore_mod.DocStore, generation: ?u64) !doc_set.ResolvedDocSet {
    const State = struct {
        alloc: Allocator,
        generation: ?u64,
        ordinals: std.ArrayListUnmanaged(DocOrdinal) = .empty,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            const ordinal = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_state_kind) orelse return .@"continue";
            const ordinal_state = decodeOrdinalState(value) catch return .@"continue";
            const visible = if (state.generation) |at| ordinal_state.isVisibleAt(at) else ordinal_state.isLive();
            if (!visible) return .@"continue";
            try state.ordinals.append(state.alloc, ordinal);
            return .@"continue";
        }
    };

    const lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_state_kind };
    const upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_state_kind + 1 };
    var state = State{ .alloc = alloc, .generation = generation };
    defer state.ordinals.deinit(alloc);
    try store.scanWithContext(lower[0..], upper[0..], .{}, &state, State.scanEntry);
    return try doc_set.fromOrdinalsAlloc(alloc, state.ordinals.items);
}

pub fn livePrimaryDocSetIfCompleteFromStoreAlloc(alloc: Allocator, store: *docstore_mod.DocStore) !?doc_set.ResolvedDocSet {
    return try visiblePrimaryDocSetIfCompleteFromStoreAlloc(alloc, store, null);
}

pub fn visiblePrimaryDocSetIfCompleteFromStoreAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    generation: ?u64,
) !?doc_set.ResolvedDocSet {
    return visiblePrimaryDocSetIfCompleteFromStoreAllocControlled(alloc, store, generation, .{});
}

pub fn visiblePrimaryDocSetIfCompleteFromStoreAllocControlled(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    generation: ?u64,
    control: ExecutionControl,
) !?doc_set.ResolvedDocSet {
    try control.check();
    // Three bulk range scans joined through hash maps instead of two LSM point
    // lookups per document. Intermediate state lives in one arena.
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const StatesScan = struct {
        arena: Allocator,
        control: ExecutionControl,
        scanned: usize = 0,
        states: std.AutoHashMapUnmanaged(DocOrdinal, OrdinalState) = .empty,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (state.scanned % 256 == 0) try state.control.check();
            state.scanned += 1;
            const ordinal = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_state_kind) orelse return .@"continue";
            const ordinal_state = decodeOrdinalState(value) catch return .@"continue";
            try state.states.put(state.arena, ordinal, ordinal_state);
            return .@"continue";
        }
    };
    const state_lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_state_kind };
    const state_upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_state_kind + 1 };
    var states_scan = StatesScan{ .arena = arena, .control = control };
    try store.scanWithContext(state_lower[0..], state_upper[0..], .{}, &states_scan, StatesScan.scanEntry);

    const OrdinalsScan = struct {
        arena: Allocator,
        control: ExecutionControl,
        scanned: usize = 0,
        ordinals_by_doc: std.StringHashMapUnmanaged(DocOrdinal) = .empty,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (state.scanned % 256 == 0) try state.control.check();
            state.scanned += 1;
            if (value.len != @sizeOf(u32)) return error.InvalidDocIdentity;
            const ordinal = std.mem.readInt(u32, value[0..4], .big);
            const doc_id = try parseIdentityDocToOrdinalKeyAlloc(state.arena, key);
            try state.ordinals_by_doc.put(state.arena, doc_id, ordinal);
            return .@"continue";
        }
    };
    const doc_lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_doc_to_ordinal_kind };
    const doc_upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_doc_to_ordinal_kind + 1 };
    var ordinals_scan = OrdinalsScan{ .arena = arena, .control = control };
    try store.scanWithContext(doc_lower[0..], doc_upper[0..], .{}, &ordinals_scan, OrdinalsScan.scanEntry);

    // Drive off the primary documents so the result keeps the original
    // contract: only currently stored docs are included, and a stored doc with
    // missing identity rows or one not visible at the requested generation
    // makes the whole derivation inconclusive (null).
    const PrimaryScan = struct {
        arena: Allocator,
        control: ExecutionControl,
        scanned: usize = 0,
        ordinals_by_doc: *const std.StringHashMapUnmanaged(DocOrdinal),
        states: *const std.AutoHashMapUnmanaged(DocOrdinal, OrdinalState),
        generation: ?u64,
        ordinals: roaring.RoaringBitmap,
        inconclusive: bool = false,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            _ = value;
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            if (state.scanned % 256 == 0) try state.control.check();
            state.scanned += 1;
            const doc_id = (try internal_keys.decodeStoredDocumentRowKeyAlloc(state.arena, key)) orelse return .@"continue";
            const ordinal = state.ordinals_by_doc.get(doc_id) orelse {
                state.inconclusive = true;
                return .stop;
            };
            const ordinal_state = state.states.get(ordinal) orelse {
                state.inconclusive = true;
                return .stop;
            };
            const visible = if (state.generation) |at| ordinal_state.isVisibleAt(at) else ordinal_state.isLive();
            if (!visible) {
                state.inconclusive = true;
                return .stop;
            }
            try state.ordinals.add(ordinal);
            return .@"continue";
        }
    };
    const lower = [_]u8{internal_keys.user_namespace};
    const upper = [_]u8{internal_keys.user_namespace + 1};
    var primary_scan = PrimaryScan{
        .arena = arena,
        .control = control,
        .ordinals = roaring.RoaringBitmap.init(alloc),
        .ordinals_by_doc = &ordinals_scan.ordinals_by_doc,
        .states = &states_scan.states,
        .generation = generation,
    };
    errdefer primary_scan.ordinals.deinit();
    try store.scanWithContext(lower[0..], upper[0..], .{}, &primary_scan, PrimaryScan.scanEntry);
    try control.check();
    if (primary_scan.inconclusive) {
        primary_scan.ordinals.deinit();
        return null;
    }
    return .{ .ordinal_bitmap = primary_scan.ordinals };
}

pub const default_max_nonvisible_doc_set_entries: usize = 65536;

fn scanOutsideMapping(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    bounds: docstore_mod.ByteRange,
    ctx: *anyopaque,
    comptime visit: anytype,
) !void {
    const kind = internal_keys.identity_doc_to_ordinal_kind;
    if (bounds.start.len != 0) {
        const start = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, bounds.start);
        defer alloc.free(start);
        try store.scanReadTxnWithContext(txn, &.{ internal_keys.identity_namespace, kind }, start, .{}, ctx, visit);
    }
    if (bounds.end.len != 0) {
        const end = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, bounds.end);
        defer alloc.free(end);
        try store.scanReadTxnWithContext(txn, end, &.{ internal_keys.identity_namespace, kind + 1 }, .{}, ctx, visit);
    }
}

/// Whole-store materializations cannot subtract contributions from rows
/// awaiting split cleanup. Probe each exterior mapping interval once, on
/// the same root used for both the cells and any exact fallback.
pub fn hasOutsideRangeFromTxn(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    bounds: docstore_mod.ByteRange,
    control: ExecutionControl,
) !bool {
    const Probe = struct {
        fn visit(raw: ?*anyopaque, _: []const u8, _: []const u8) !docstore_mod.DocStore.ScanAction {
            const found: *bool = @ptrCast(@alignCast(raw.?));
            found.* = true;
            return .stop;
        }
    };
    try control.check();
    var found = false;
    try scanOutsideMapping(alloc, store, txn, bounds, &found, Probe.visit);
    try control.check();
    return found;
}

/// A split can leave live copies on the old owner until cleanup. Seek only
/// the two parts of the ordered identity mapping outside the pinned range.
/// The ordinal domain applies before statistics, score selection and paging.
pub fn outsideRangeFromTxnAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    bounds: docstore_mod.ByteRange,
    control: ExecutionControl,
) !doc_set.ResolvedDocSet {
    if (bounds.start.len == 0 and bounds.end.len == 0) return .none;
    try control.check();
    const Scan = struct {
        control: ExecutionControl,
        ordinals: roaring.RoaringBitmap,
        fn visit(raw: ?*anyopaque, key: []const u8, value: []const u8) !docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(raw.?));
            try state.control.check();
            if (key.len < 4 or internal_keys.findComponentTerminator(key, 2) != key.len - 2 or value.len != @sizeOf(DocOrdinal))
                return error.InvalidDocIdentity;
            try state.ordinals.add(std.mem.readInt(DocOrdinal, value[0..4], .big));
            return .@"continue";
        }
    };
    var scan = Scan{ .control = control, .ordinals = roaring.RoaringBitmap.init(alloc) };
    errdefer scan.ordinals.deinit();
    try scanOutsideMapping(alloc, store, txn, bounds, &scan, Scan.visit);
    try control.check();
    if (scan.ordinals.cardinality() == 0) {
        scan.ordinals.deinit();
        return .none;
    }
    return .{ .ordinal_bitmap = scan.ordinals };
}

/// Complement of the broad visible-doc derivation: ordinals for docs that a
/// query must not return — every deleted doc (query results must resolve to
/// currently stored docs, matching the include path that drives off primary
/// rows), plus docs created after the read generation. A single tombstone in
/// a large table would otherwise force every query through a full-table
/// include filter; representing the same constraint as a small exclude set
/// keeps that cost proportional to the number of invisible docs. Returns null
/// when the set would exceed `max_entries` so callers can fall back to the
/// include-set representation. An ordinal without a state row is simply not
/// excluded, which matches the include path's "no filtering" fallback for
/// incomplete identity coverage.
pub fn nonVisibleDocSetFromStoreAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    generation: ?u64,
    max_entries: usize,
) !?doc_set.ResolvedDocSet {
    var txn = try store.beginReadTxn();
    defer txn.abort();

    return nonVisibleDocSetFromTxnAlloc(alloc, store, &txn, generation, max_entries, .{});
}

pub fn nonVisibleDocSetFromTxnAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    generation: ?u64,
    max_entries: usize,
    control: ExecutionControl,
) !?doc_set.ResolvedDocSet {
    try control.check();
    if (try readVisibilitySummaryTxn(txn)) |summary| {
        // A request generation at or beyond the latest identity mutation has
        // current-state visibility semantics. Use the compact deleted-ordinal
        // side index just like an unpinned current read; older generations
        // still require visibility chunks to account for later creates.
        const current_state_read = generation == null or
            generation.? >= latestGenerationFromSummary(summary);
        if (current_state_read) {
            if (summary.tombstone_ordinals == 0) return .none;
            if (try currentNonVisibleDocSetFromDeletedChunksAlloc(alloc, store, txn, summary, max_entries, control)) |current| {
                return current;
            }
        }
    }

    return try nonVisibleDocSetFromVisibilityChunksAlloc(alloc, store, txn, generation, max_entries, control);
}

/// Membership is only meaningful for a resolved, nonzero ordinal in this
/// identity namespace. Never project the deleted list alone to text doc nums.
pub const SparseTextVisibility = struct {
    next_ordinal: DocOrdinal,
    deleted: doc_set.ResolvedDocSet,

    pub fn contains(self: *const @This(), ordinal: DocOrdinal) bool {
        return ordinal != 0 and ordinal < self.next_ordinal and !self.deleted.containsOrdinal(ordinal);
    }
};

/// Read the domain and its exceptions from one transaction. Dense allocation
/// starts at one and retains deleted ordinals. Historical or incomplete
/// catalogs need the ordinary per-candidate / primary visibility checks.
pub fn sparseTextVisibilityAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    generation: ?u64,
    control: ExecutionControl,
) !?SparseTextVisibility {
    try control.check();
    var txn = try store.beginReadTxn();
    defer txn.abort();
    const summary = (try readVisibilitySummaryTxn(&txn)) orelse return null;
    if (generation) |at| if (at < latestGenerationFromSummary(summary)) return null;
    // Bound the setup cost even for a query with very few posting hits.
    const max_deletes = 1024;
    if (summary.tombstone_ordinals == 0 or summary.tombstone_ordinals > max_deletes) return null;
    const next = try readNextOrdinalTxn(&txn);
    if (summary.live_ordinals +| summary.tombstone_ordinals != next - 1) return null;
    var deleted = (try currentNonVisibleDocSetFromDeletedChunksAlloc(alloc, store, &txn, summary, max_deletes, control)) orelse return null;
    errdefer deleted.deinit(alloc);
    try control.check();
    if (deleted != .ordinals or deleted.ordinals.len != summary.tombstone_ordinals or
        deleted.ordinals[0] == 0 or deleted.ordinals[deleted.ordinals.len - 1] >= next)
    {
        deleted.deinit(alloc);
        return null;
    }
    return .{ .next_ordinal = next, .deleted = deleted };
}

fn currentNonVisibleDocSetFromDeletedChunksAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    summary: VisibilitySummary,
    max_entries: usize,
    control: ExecutionControl,
) !?doc_set.ResolvedDocSet {
    var ordinals = std.ArrayListUnmanaged(DocOrdinal).empty;
    defer ordinals.deinit(alloc);

    const Scan = struct {
        alloc: Allocator,
        max_entries: usize,
        ordinals: *std.ArrayListUnmanaged(DocOrdinal),
        control: ExecutionControl,
        deleted_count: u64 = 0,
        overflow: bool = false,
        invalid: bool = false,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const scan: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            try scan.control.check();
            const chunk_id = internal_keys.parseIdentityVisibilityDeletedChunkKey(key) orelse return .@"continue";
            if (chunk_id > visibilityChunkId(std.math.maxInt(DocOrdinal))) {
                scan.invalid = true;
                return .stop;
            }
            const appended = appendDeletedChunkOrdinalsFromEncoded(
                scan.alloc,
                value,
                scan.ordinals,
                chunk_id,
                scan.max_entries,
                &scan.overflow,
            ) catch {
                scan.invalid = true;
                return .stop;
            };
            scan.deleted_count += appended;
            if (scan.overflow) return .stop;
            return .@"continue";
        }
    };

    const lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_deleted_chunk_kind };
    const upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_visibility_deleted_chunk_kind + 1 };
    var scan = Scan{ .control = control, .alloc = alloc, .max_entries = max_entries, .ordinals = &ordinals };
    try store.scanReadTxnWithContext(txn, lower[0..], upper[0..], .{}, &scan, Scan.scanEntry);
    if (scan.invalid) return null;
    if (scan.overflow) return null;
    if (scan.deleted_count != summary.tombstone_ordinals) return null;
    return try doc_set.fromOrdinalsAlloc(alloc, ordinals.items);
}

fn nonVisibleDocSetFromVisibilityChunksAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: anytype,
    generation: ?u64,
    max_entries: usize,
    control: ExecutionControl,
) !?doc_set.ResolvedDocSet {
    try control.check();
    const mutable_txn = txn;

    const next_ordinal = try readNextOrdinalTxn(mutable_txn);
    if (next_ordinal <= 1) return .none;

    const last_ordinal = next_ordinal - 1;
    const last_chunk_id = visibilityChunkId(last_ordinal);
    var ordinals = std.ArrayListUnmanaged(DocOrdinal).empty;
    defer ordinals.deinit(alloc);

    var chunk_id: u32 = 0;
    while (chunk_id <= last_chunk_id) : (chunk_id += 1) {
        try control.check();
        var chunk = (readVisibilityChunkTxn(alloc, mutable_txn, chunk_id) catch |err| switch (err) {
            error.InvalidVisibilityChunk => null,
            else => return err,
        }) orelse try rebuildVisibilityChunkFromIdentityStatesAlloc(alloc, store, mutable_txn, chunk_id);
        defer chunk.deinit(alloc);
        var overflow = false;
        if (generation == null) {
            try chunk.appendDeletedOrdinals(alloc, &ordinals, chunk_id, max_entries, &overflow);
        } else {
            try chunk.appendNonVisibleOrdinals(alloc, &ordinals, chunk_id, generation, max_entries, &overflow);
        }
        if (overflow) return null;
    }
    return try doc_set.fromOrdinalsAlloc(alloc, ordinals.items);
}

/// Live ordinals at `generation`, read from the visibility chunks instead of the
/// identity and document rows. Like the primary scan, it omits documents deleted
/// after `generation`. Returns null unless the chunks account for every live
/// ordinal in the summary, because a gap would hide documents.
pub fn visibleDocSetFromVisibilityChunksAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    generation: ?u64,
    control: ExecutionControl,
) !?doc_set.ResolvedDocSet {
    try control.check();
    var txn = try store.beginReadTxn();
    defer txn.abort();
    const summary = (try readVisibilitySummaryTxn(&txn)) orelse return null;
    const next_ordinal = try readNextOrdinalTxn(&txn);
    if (summary.live_ordinals +| summary.tombstone_ordinals != next_ordinal - 1) return null;

    var visible = roaring.RoaringBitmap.init(alloc);
    errdefer visible.deinit();
    var live: u64 = 0;
    if (next_ordinal > 1) for (0..visibilityChunkId(next_ordinal - 1) + 1) |chunk| {
        try control.check();
        const chunk_id: u32 = @intCast(chunk);
        const key = internal_keys.identityVisibilityChunkKey(chunk_id);
        const raw = txn.get(key[0..]) catch |err| switch (err) {
            error.NotFound => {
                visible.deinit();
                return null;
            },
            else => return err,
        };
        live += VisibilityChunk.addVisibleFromEncoded(raw, chunk_id, next_ordinal, generation, &visible) catch |err| switch (err) {
            error.InvalidVisibilityChunk => {
                visible.deinit();
                return null;
            },
            else => return err,
        };
    };
    try control.check();
    if (live != summary.live_ordinals) {
        visible.deinit();
        return null;
    }
    return .{ .ordinal_bitmap = visible };
}

fn rebuildVisibilityChunkFromIdentityStatesAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    txn: *docstore_mod.DocStore.Txn,
    chunk_id: u32,
) !VisibilityChunk {
    const Rebuild = struct {
        alloc: Allocator,
        chunk_id: u32,
        chunk: VisibilityChunk = .{},

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            const ordinal = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_state_kind) orelse return .@"continue";
            if (visibilityChunkId(ordinal) != state.chunk_id) return .@"continue";
            const ordinal_state = try decodeOrdinalState(value);
            try state.chunk.put(state.alloc, visibilityChunkOffset(ordinal), ordinal_state);
            return .@"continue";
        }
    };

    const first_ordinal = chunk_id * visibility_chunk_size;
    const next_chunk_first_ordinal = first_ordinal +| visibility_chunk_size;
    const lower = internal_keys.identityOrdinalStateKey(first_ordinal);
    const upper = if (next_chunk_first_ordinal > first_ordinal)
        internal_keys.identityOrdinalStateKey(next_chunk_first_ordinal)
    else
        [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_state_kind + 1, 0, 0, 0, 0 };
    var rebuild = Rebuild{ .alloc = alloc, .chunk_id = chunk_id };
    errdefer rebuild.chunk.deinit(alloc);
    try store.scanReadTxnWithContext(txn, lower[0..], upper[0..], .{}, &rebuild, Rebuild.scanEntry);
    return rebuild.chunk;
}

const OrdinalDocRow = struct {
    ordinal: DocOrdinal,
    doc_id: []u8,
};

const OrdinalDocRows = struct {
    items: std.ArrayListUnmanaged(OrdinalDocRow) = .empty,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        for (self.items.items) |row| alloc.free(row.doc_id);
        self.items.deinit(alloc);
        self.* = .{};
    }
};

fn hasIdentityRows(store: *docstore_mod.DocStore) !bool {
    const State = struct {
        found: bool = false,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            _ = key;
            _ = value;
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            state.found = true;
            return .stop;
        }
    };

    const lower = [_]u8{internal_keys.identity_namespace};
    const upper = [_]u8{internal_keys.identity_namespace + 1};
    var state = State{};
    try store.scanWithContext(lower[0..], upper[0..], .{}, &state, State.scanEntry);
    return state.found;
}

pub fn findMedianDocIdAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    lower_raw: []const u8,
    upper_raw: []const u8,
) ![]u8 {
    const State = struct {
        alloc: Allocator,
        lower_raw: []const u8,
        upper_raw: []const u8,
        count: usize = 0,
        target: ?usize = null,
        seen: usize = 0,
        result: ?[]u8 = null,

        fn inRange(self: *@This(), doc_id: []const u8) bool {
            if (self.lower_raw.len > 0 and std.mem.order(u8, doc_id, self.lower_raw) == .lt) return false;
            if (self.upper_raw.len > 0 and std.mem.order(u8, doc_id, self.upper_raw) != .lt) return false;
            return true;
        }

        fn countEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            _ = value;
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            const doc_id = try parseIdentityDocToOrdinalKeyAlloc(state.alloc, key);
            defer state.alloc.free(doc_id);
            if (state.inRange(doc_id)) state.count += 1;
            return .@"continue";
        }

        fn selectEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            _ = value;
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            const doc_id = try parseIdentityDocToOrdinalKeyAlloc(state.alloc, key);
            errdefer state.alloc.free(doc_id);
            if (!state.inRange(doc_id)) {
                state.alloc.free(doc_id);
                return .@"continue";
            }
            if (state.seen == (state.target orelse return error.InvalidDocIdentity)) {
                state.result = doc_id;
                return .stop;
            }
            state.seen += 1;
            state.alloc.free(doc_id);
            return .@"continue";
        }
    };

    const lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_doc_to_ordinal_kind };
    const upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_doc_to_ordinal_kind + 1 };
    var state = State{ .alloc = alloc, .lower_raw = lower_raw, .upper_raw = upper_raw };
    try store.scanWithContext(lower[0..], upper[0..], .{}, &state, State.countEntry);
    if (state.count == 0) return error.NotFound;
    state.target = state.count / 2;
    try store.scanWithContext(lower[0..], upper[0..], .{}, &state, State.selectEntry);
    return state.result orelse error.NotFound;
}

fn collectOrdinalDocRowsAlloc(alloc: Allocator, store: *docstore_mod.DocStore, rows: *OrdinalDocRows) !void {
    const State = struct {
        alloc: Allocator,
        rows: *OrdinalDocRows,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            const ordinal = internal_keys.parseIdentityOrdinalKey(key, internal_keys.identity_ordinal_to_doc_kind) orelse return error.InvalidDocIdentity;
            try state.rows.items.append(state.alloc, .{
                .ordinal = ordinal,
                .doc_id = try state.alloc.dupe(u8, value),
            });
            return .@"continue";
        }
    };

    const lower = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_to_doc_kind };
    const upper = [_]u8{ internal_keys.identity_namespace, internal_keys.identity_ordinal_to_doc_kind + 1 };
    var state = State{ .alloc = alloc, .rows = rows };
    try store.scanWithContext(lower[0..], upper[0..], .{}, &state, State.scanEntry);
}

fn parseIdentityDocToOrdinalKeyAlloc(alloc: Allocator, key: []const u8) ![]u8 {
    if (key.len < 4) return error.InvalidDocIdentity;
    if (key[0] != internal_keys.identity_namespace or key[1] != internal_keys.identity_doc_to_ordinal_kind) return error.InvalidDocIdentity;
    const terminator = internal_keys.findComponentTerminator(key, 2) orelse return error.InvalidDocIdentity;
    if (terminator + 2 != key.len) return error.InvalidDocIdentity;
    return try internal_keys.decodeBodyAlloc(alloc, key[2..terminator]);
}

fn validateStateForDocTxn(alloc: Allocator, txn: anytype, namespace: Namespace, ordinal: DocOrdinal, doc_id: []const u8) !OrdinalState {
    const state = (try lookupStateTxn(txn, ordinal)) orelse return error.InvalidDocIdentity;
    try state.validate();
    const expected = canonicalDocIdForNamespace(namespace, doc_id);
    if (state.canonical_doc_id != expected) return error.InvalidDocIdentity;
    const live_ordinal = try lookupLiveOrdinalTxn(alloc, txn, doc_id);
    if (state.isLive()) {
        if (live_ordinal != ordinal) return error.InvalidDocIdentity;
    } else if (live_ordinal != null) return error.InvalidDocIdentity;
    return state;
}

pub fn liveFilteredDocSetFromStoreAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    set: *const doc_set.ResolvedDocSet,
) !doc_set.ResolvedDocSet {
    return try visibleFilteredDocSetFromStoreAlloc(alloc, store, set, null);
}

pub fn visibleFilteredDocSetFromStoreAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    set: *const doc_set.ResolvedDocSet,
    generation: ?u64,
) !doc_set.ResolvedDocSet {
    return switch (set.*) {
        .all => (try visiblePrimaryDocSetIfCompleteFromStoreAlloc(alloc, store, generation)) orelse .all,
        .none => .none,
        .doc_keys => |keys| blk: {
            var txn = try store.beginProbeTxn();
            defer txn.abort();
            break :blk try resolvedDocSetForIdsAtGenerationTxn(alloc, &txn, keys, generation);
        },
        .ordinals => |ordinals| try visibleFilteredOrdinalsFromStoreAlloc(alloc, store, ordinals, generation),
        .ordinal_bitmap => |*bitmap| blk: {
            var ordinals = std.ArrayListUnmanaged(DocOrdinal).empty;
            defer ordinals.deinit(alloc);
            var iter = bitmap.iterator();
            while (iter.next()) |ordinal| try ordinals.append(alloc, ordinal);
            break :blk try visibleFilteredOrdinalsFromStoreAlloc(alloc, store, ordinals.items, generation);
        },
    };
}

fn visibleFilteredOrdinalsFromStoreAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    ordinals: []const DocOrdinal,
    generation: ?u64,
) !doc_set.ResolvedDocSet {
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    var live = std.ArrayListUnmanaged(DocOrdinal).empty;
    defer live.deinit(alloc);
    for (ordinals) |ordinal| {
        const state = (try lookupStateTxn(&txn, ordinal)) orelse continue;
        const visible = if (generation) |at| state.isVisibleAt(at) else state.isLive();
        if (!visible) continue;
        try live.append(alloc, ordinal);
    }
    return try doc_set.fromOrdinalsAlloc(alloc, live.items);
}

pub fn appendBatchIdentityMetadataAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    table_id: u64,
    shard_id: u64,
    generation: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    doc_upserts: []const []const u8,
    doc_deletes: []const []const u8,
    metadata_deletes: ?*std.ArrayListUnmanaged([]u8),
) !void {
    return try appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        store,
        .{ .table_id = table_id, .shard_id = shard_id },
        generation,
        out,
        doc_upserts,
        doc_deletes,
        metadata_deletes,
    );
}

pub fn appendBatchIdentityMetadataForNamespaceAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    namespace: Namespace,
    generation: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    doc_upserts: []const []const u8,
    doc_deletes: []const []const u8,
    metadata_deletes: ?*std.ArrayListUnmanaged([]u8),
) !void {
    return try appendBatchIdentityMetadataForNamespaceWithDeletesAlloc(
        alloc,
        store,
        namespace,
        generation,
        out,
        metadata_deletes,
        doc_upserts,
        doc_deletes,
    );
}

pub fn appendBatchIdentityMetadataForNamespaceWithDeletesAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    namespace: Namespace,
    generation: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    metadata_deletes: ?*std.ArrayListUnmanaged([]u8),
    doc_upserts: []const []const u8,
    doc_deletes: []const []const u8,
) !void {
    if (doc_deletes.len != 0 and metadata_deletes == null) return error.IdentityDeletesRequireOutput;
    if (doc_upserts.len == 0 and doc_deletes.len == 0) return;

    if (try appendBatchIdentityMetadataBatchedFastPath(
        alloc,
        store,
        namespace,
        generation,
        out,
        metadata_deletes,
        doc_upserts,
        doc_deletes,
    )) return;

    var txn = try store.beginProbeTxn();
    defer txn.abort();

    const missing_namespace = blk: {
        if (try loadNamespaceTxn(&txn)) |stored_namespace| {
            if (!stored_namespace.eql(namespace)) return error.IdentityNamespaceMismatch;
            break :blk false;
        }
        try appendNamespaceWrite(alloc, out, namespace);
        break :blk true;
    };

    var visibility_summary = (try readVisibilitySummaryTxn(&txn)) orelse if (missing_namespace) VisibilitySummary{} else try initialVisibilitySummaryTxn(store);
    var visibility_summary_dirty = visibility_summary != null and missing_namespace;

    var seen_upserts = std.StringHashMapUnmanaged(void).empty;
    defer seen_upserts.deinit(alloc);
    var allocated_ordinals = std.StringHashMapUnmanaged(DocOrdinal).empty;
    defer allocated_ordinals.deinit(alloc);
    var upsert_states = std.AutoHashMapUnmanaged(DocOrdinal, OrdinalState).empty;
    defer upsert_states.deinit(alloc);
    var visibility_chunks = VisibilityChunkMap.empty;
    defer deinitVisibilityChunkMap(alloc, &visibility_chunks);

    var final_deletes = std.StringHashMapUnmanaged(void).empty;
    defer final_deletes.deinit(alloc);
    for (doc_deletes) |doc_id| try final_deletes.put(alloc, doc_id, {});

    var next_ordinal = try readNextOrdinalTxn(&txn);
    var reserved_new_ordinal = false;
    for (doc_upserts) |doc_id| {
        if (seen_upserts.contains(doc_id)) continue;
        try seen_upserts.put(alloc, doc_id, {});

        if (try lookupOrdinalTxn(alloc, &txn, doc_id)) |ordinal| {
            const existing_state = try lookupStateTxn(&txn, ordinal);
            var state = existing_state orelse OrdinalState{
                .canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id),
                .created_generation = generation,
            };
            if (existing_state == null or state.deleted_generation != null) {
                if (visibility_summary) |*summary| {
                    if (state.deleted_generation != null) {
                        noteSummaryResurrect(summary, generation);
                    } else {
                        noteSummaryLiveCreate(summary, generation);
                    }
                    visibility_summary_dirty = true;
                }
                state.created_generation = generation;
                state.deleted_generation = null;
                try appendOrdinalStateWrite(alloc, out, ordinal, state);
                try updatePendingVisibilityChunkAlloc(alloc, &txn, &visibility_chunks, ordinal, state);
            }
            if (try lookupCanonicalOrdinalTxn(&txn, state.canonical_doc_id)) |mapped| {
                if (mapped != ordinal) return error.InvalidDocIdentity;
            } else {
                try appendCanonicalOrdinalWrite(alloc, out, state.canonical_doc_id, ordinal);
            }
            if (try lookupLiveOrdinalTxn(alloc, &txn, doc_id)) |live_ordinal| {
                if (live_ordinal != ordinal) return error.InvalidDocIdentity;
            } else if (!final_deletes.contains(doc_id)) try appendLiveDocOrdinalWrite(alloc, out, doc_id, ordinal);
            try upsert_states.put(alloc, ordinal, state);
            continue;
        }

        const canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id);
        if (try lookupCanonicalOrdinalTxn(&txn, canonical_doc_id)) |_| return error.InvalidDocIdentity;

        const ordinal = try reserveOrdinalLocal(&next_ordinal);
        reserved_new_ordinal = true;
        try allocated_ordinals.put(alloc, doc_id, ordinal);
        const state = OrdinalState{
            .canonical_doc_id = canonical_doc_id,
            .created_generation = generation,
        };
        if (visibility_summary) |*summary| {
            noteSummaryLiveCreate(summary, generation);
            visibility_summary_dirty = true;
        }
        try appendIdentityWritesForDoc(alloc, out, doc_id, ordinal, state, !final_deletes.contains(doc_id));
        try updatePendingVisibilityChunkAlloc(alloc, &txn, &visibility_chunks, ordinal, state);
        try upsert_states.put(alloc, ordinal, state);
    }

    var seen_deletes = std.StringHashMapUnmanaged(void).empty;
    defer seen_deletes.deinit(alloc);
    for (doc_deletes) |doc_id| {
        if (seen_deletes.contains(doc_id)) continue;
        try seen_deletes.put(alloc, doc_id, {});

        const ordinal = allocated_ordinals.get(doc_id) orelse (try lookupOrdinalTxn(alloc, &txn, doc_id) orelse continue);
        var state = upsert_states.get(ordinal) orelse if (try lookupStateTxn(&txn, ordinal)) |existing| existing else OrdinalState{
            .canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id),
            .created_generation = generation,
        };
        {
            const live_key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(alloc, doc_id);
            errdefer alloc.free(live_key);
            try metadata_deletes.?.append(alloc, live_key);
        }
        if (state.deleted_generation == null) {
            if (visibility_summary) |*summary| {
                noteSummaryDelete(summary, generation);
                visibility_summary_dirty = true;
            }
            state.deleted_generation = generation;
            try appendOrdinalStateWrite(alloc, out, ordinal, state);
            try updatePendingVisibilityChunkAlloc(alloc, &txn, &visibility_chunks, ordinal, state);
        }
    }

    if (reserved_new_ordinal) {
        try appendNextOrdinalWrite(alloc, out, next_ordinal);
    }
    try appendPendingVisibilityChunkWritesAlloc(alloc, out, metadata_deletes, &visibility_chunks);
    if (visibility_summary_dirty) {
        try appendVisibilitySummaryWrite(alloc, out, visibility_summary.?);
    }
}

pub fn loadAllNewTrustedStateForNamespace(store: *docstore_mod.DocStore, namespace: Namespace) !?AllNewTrustedState {
    var txn = try store.beginProbeTxn();
    defer txn.abort();

    const namespace_written = if (try loadNamespaceTxn(&txn)) |stored_namespace| blk: {
        if (!stored_namespace.eql(namespace)) return error.IdentityNamespaceMismatch;
        break :blk true;
    } else false;

    const next_ordinal = try readNextOrdinalTxn(&txn);
    if (next_ordinal != 1) return null;
    const summary = (try readVisibilitySummaryTxn(&txn)) orelse VisibilitySummary{};
    if (summary.live_ordinals != 0 or summary.tombstone_ordinals != 0) return null;
    return .{
        .next_ordinal = next_ordinal,
        .visibility_summary = summary,
        .namespace_written = namespace_written,
    };
}

pub fn appendBatchIdentityMetadataAllNewTrustedForNamespaceAlloc(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    namespace: Namespace,
    generation: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    doc_upserts: []const []const u8,
) !bool {
    if (doc_upserts.len == 0) return true;

    const identity_write_capacity = try std.math.add(usize, try std.math.mul(usize, doc_upserts.len, 5), 2);
    try out.ensureUnusedCapacity(alloc, identity_write_capacity);

    var txn = try store.beginProbeTxn();
    defer txn.abort();

    const missing_namespace = if (try loadNamespaceTxn(&txn)) |stored_namespace| blk: {
        if (!stored_namespace.eql(namespace)) return error.IdentityNamespaceMismatch;
        break :blk false;
    } else true;

    var seen_doc_ids = std.StringHashMapUnmanaged(void).empty;
    defer seen_doc_ids.deinit(alloc);
    var seen_canonical_ids = std.AutoHashMapUnmanaged(u64, void).empty;
    defer seen_canonical_ids.deinit(alloc);
    for (doc_upserts) |doc_id| {
        if (seen_doc_ids.contains(doc_id)) return false;
        try seen_doc_ids.put(alloc, doc_id, {});

        const canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id);
        if (seen_canonical_ids.contains(canonical_doc_id)) return false;
        try seen_canonical_ids.put(alloc, canonical_doc_id, {});
    }

    var visibility_summary = (try readVisibilitySummaryTxn(&txn)) orelse if (missing_namespace) VisibilitySummary{} else try initialVisibilitySummaryTxn(store);
    if (missing_namespace) try appendNamespaceWrite(alloc, out, namespace);

    var next_ordinal = try readNextOrdinalTxn(&txn);
    const available_ordinals: usize = std.math.maxInt(DocOrdinal) - next_ordinal;
    if (doc_upserts.len > available_ordinals) return error.DocOrdinalExhausted;
    var visibility_chunks = VisibilityChunkMap.empty;
    defer deinitVisibilityChunkMap(alloc, &visibility_chunks);

    for (doc_upserts) |doc_id| {
        const ordinal = try reserveOrdinalLocal(&next_ordinal);
        const state = OrdinalState{
            .canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id),
            .created_generation = generation,
        };
        if (visibility_summary) |*summary| noteSummaryLiveCreate(summary, generation);
        try appendIdentityWritesForDoc(alloc, out, doc_id, ordinal, state, true);
        try updatePendingVisibilityChunkAlloc(alloc, &txn, &visibility_chunks, ordinal, state);
    }
    try appendNextOrdinalWrite(alloc, out, next_ordinal);
    try appendPendingVisibilityChunkWritesAlloc(alloc, out, null, &visibility_chunks);
    if (visibility_summary) |summary| try appendVisibilitySummaryWrite(alloc, out, summary);
    return true;
}

pub fn appendBatchIdentityMetadataAllNewTrustedStateForNamespaceAlloc(
    alloc: Allocator,
    namespace: Namespace,
    generation: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    doc_upserts: []const []const u8,
    state: *AllNewTrustedState,
) !bool {
    return try appendBatchIdentityMetadataAllNewTrustedStateWithVisibilityDeletesForNamespaceAlloc(
        alloc,
        namespace,
        generation,
        out,
        null,
        doc_upserts,
        state,
    );
}

pub fn appendBatchIdentityMetadataAllNewTrustedStateWithVisibilityDeletesForNamespaceAlloc(
    alloc: Allocator,
    namespace: Namespace,
    generation: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    visibility_deletes: ?*std.ArrayListUnmanaged([]u8),
    doc_upserts: []const []const u8,
    state: *AllNewTrustedState,
) !bool {
    if (doc_upserts.len == 0) return true;

    const identity_write_capacity = try std.math.add(usize, try std.math.mul(usize, doc_upserts.len, 5), 2);
    try out.ensureUnusedCapacity(alloc, identity_write_capacity);

    var seen_doc_ids = std.StringHashMapUnmanaged(void).empty;
    defer seen_doc_ids.deinit(alloc);
    var seen_canonical_ids = std.AutoHashMapUnmanaged(u64, void).empty;
    defer seen_canonical_ids.deinit(alloc);
    for (doc_upserts) |doc_id| {
        if (seen_doc_ids.contains(doc_id)) return false;
        try seen_doc_ids.put(alloc, doc_id, {});

        const canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id);
        if (seen_canonical_ids.contains(canonical_doc_id)) return false;
        try seen_canonical_ids.put(alloc, canonical_doc_id, {});
    }

    var next_ordinal = state.next_ordinal;
    const available_ordinals: usize = std.math.maxInt(DocOrdinal) - next_ordinal;
    if (doc_upserts.len > available_ordinals) return error.DocOrdinalExhausted;

    var visibility_summary = state.visibility_summary;
    if (!state.namespace_written) try appendNamespaceWrite(alloc, out, namespace);
    var dirty_visibility_chunks = std.AutoHashMapUnmanaged(u32, void).empty;
    defer dirty_visibility_chunks.deinit(alloc);

    for (doc_upserts) |doc_id| {
        const ordinal = try reserveOrdinalLocal(&next_ordinal);
        const doc_state = OrdinalState{
            .canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id),
            .created_generation = generation,
        };
        noteSummaryLiveCreate(&visibility_summary, generation);
        try appendIdentityWritesForDoc(alloc, out, doc_id, ordinal, doc_state, true);
        const chunk_id = try updateOwnedVisibilityChunkAlloc(alloc, &state.visibility_chunks, ordinal, doc_state);
        try dirty_visibility_chunks.put(alloc, chunk_id, {});
    }
    try appendNextOrdinalWrite(alloc, out, next_ordinal);
    try appendDirtyOwnedVisibilityChunkWritesAlloc(alloc, out, visibility_deletes, &state.visibility_chunks, &dirty_visibility_chunks);
    try appendVisibilitySummaryWrite(alloc, out, visibility_summary);
    pruneCompletedOwnedVisibilityChunks(alloc, &state.visibility_chunks, next_ordinal);

    state.next_ordinal = next_ordinal;
    state.visibility_summary = visibility_summary;
    state.namespace_written = true;
    return true;
}

const IdentityLookup = struct {
    key: []u8,
};

fn identityLookupLessThan(_: void, lhs: IdentityLookup, rhs: IdentityLookup) bool {
    return std.mem.lessThan(u8, lhs.key, rhs.key);
}

fn appendBatchIdentityMetadataBatchedFastPath(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    namespace: Namespace,
    generation: u64,
    out: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    visibility_deletes: ?*std.ArrayListUnmanaged([]u8),
    doc_upserts: []const []const u8,
    doc_deletes: []const []const u8,
) !bool {
    if (doc_upserts.len == 0 or doc_deletes.len != 0) return false;
    const identity_write_capacity = try std.math.add(usize, try std.math.mul(usize, doc_upserts.len, 5), 2);
    try out.ensureUnusedCapacity(alloc, identity_write_capacity);

    var txn = try store.beginProbeTxn();
    defer txn.abort();

    const missing_namespace = if (try loadNamespaceTxn(&txn)) |stored_namespace| blk: {
        if (!stored_namespace.eql(namespace)) return error.IdentityNamespaceMismatch;
        break :blk false;
    } else true;

    var doc_lookups = try alloc.alloc(IdentityLookup, doc_upserts.len);
    var doc_lookups_initialized: usize = 0;
    defer {
        for (doc_lookups[0..doc_lookups_initialized]) |lookup| alloc.free(lookup.key);
        alloc.free(doc_lookups);
    }
    for (doc_upserts, 0..) |doc_id, i| {
        doc_lookups[i] = .{
            .key = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, doc_id),
        };
        doc_lookups_initialized += 1;
    }
    std.sort.pdq(IdentityLookup, doc_lookups, {}, identityLookupLessThan);
    if (identityLookupsContainDuplicateKeys(doc_lookups)) return false;
    if (!missing_namespace) switch (try classifyIdentityUpserts(alloc, &txn, doc_lookups)) {
        .all_new => {},
        .unchanged => return true,
        .needs_mutation => return false,
    };

    var canonical_lookups = try alloc.alloc(IdentityLookup, doc_upserts.len);
    var canonical_lookups_initialized: usize = 0;
    defer {
        for (canonical_lookups[0..canonical_lookups_initialized]) |lookup| alloc.free(lookup.key);
        alloc.free(canonical_lookups);
    }
    for (doc_upserts, 0..) |doc_id, i| {
        const canonical_key = internal_keys.identityCanonicalToOrdinalKey(canonicalDocIdForNamespace(namespace, doc_id));
        canonical_lookups[i] = .{
            .key = try alloc.dupe(u8, canonical_key[0..]),
        };
        canonical_lookups_initialized += 1;
    }
    std.sort.pdq(IdentityLookup, canonical_lookups, {}, identityLookupLessThan);
    if (identityLookupsContainDuplicateKeys(canonical_lookups)) return false;
    if (!missing_namespace and try anyIdentityLookupExists(alloc, &txn, canonical_lookups)) return false;

    var visibility_summary = (try readVisibilitySummaryTxn(&txn)) orelse if (missing_namespace) VisibilitySummary{} else try initialVisibilitySummaryTxn(store);
    if (missing_namespace) try appendNamespaceWrite(alloc, out, namespace);
    var next_ordinal = try readNextOrdinalTxn(&txn);
    const available_ordinals: usize = std.math.maxInt(DocOrdinal) - next_ordinal;
    if (doc_upserts.len > available_ordinals) return error.DocOrdinalExhausted;
    var visibility_chunks = VisibilityChunkMap.empty;
    defer deinitVisibilityChunkMap(alloc, &visibility_chunks);
    for (doc_upserts) |doc_id| {
        const ordinal = try reserveOrdinalLocal(&next_ordinal);
        const state = OrdinalState{
            .canonical_doc_id = canonicalDocIdForNamespace(namespace, doc_id),
            .created_generation = generation,
        };
        if (visibility_summary) |*summary| noteSummaryLiveCreate(summary, generation);
        try appendIdentityWritesForDoc(alloc, out, doc_id, ordinal, state, true);
        try updatePendingVisibilityChunkAlloc(alloc, &txn, &visibility_chunks, ordinal, state);
    }
    try appendNextOrdinalWrite(alloc, out, next_ordinal);
    try appendPendingVisibilityChunkWritesAlloc(alloc, out, visibility_deletes, &visibility_chunks);
    if (visibility_summary) |summary| try appendVisibilitySummaryWrite(alloc, out, summary);
    return true;
}

/// Ordinary document overwrites do not mutate identity. Prove that in four
/// sorted reads on one snapshot instead of per-document point probes.
/// Missing/deleted states and incomplete mappings retain the general repair
/// path; a conflicting canonical mapping remains a hard correctness error.
fn classifyIdentityUpserts(alloc: Allocator, txn: anytype, lookups: []const IdentityLookup) !enum { all_new, unchanged, needs_mutation } {
    const keys = try alloc.alloc([]const u8, lookups.len);
    defer alloc.free(keys);
    const values = try alloc.alloc(?[]const u8, lookups.len);
    defer alloc.free(values);
    for (lookups, keys) |lookup, *key| key.* = lookup.key;
    try txn.getManySorted(keys, values);
    var existing: usize = 0;
    for (values) |value| if (value != null) {
        existing += 1;
    };
    if (existing == 0) return .all_new;
    if (existing != lookups.len) return .needs_mutation;

    const live_keys = try alloc.alloc([]u8, lookups.len);
    var initialized: usize = 0;
    defer {
        for (live_keys[0..initialized]) |key| alloc.free(key);
        alloc.free(live_keys);
    }
    const ordinals = try alloc.alloc(DocOrdinal, lookups.len);
    defer alloc.free(ordinals);
    for (lookups, values, live_keys, ordinals, keys) |lookup, value, *live_key, *ordinal, *key| {
        const raw = value.?;
        if (raw.len != 4) return error.InvalidDocIdentity;
        ordinal.* = std.mem.readInt(u32, raw[0..4], .big);
        live_key.* = try alloc.dupe(u8, lookup.key);
        initialized += 1;
        live_key.*[1] = internal_keys.identity_live_doc_to_ordinal_kind;
        key.* = live_key.*;
    }
    try txn.getManySorted(keys, values);
    for (ordinals, values) |ordinal, value| {
        const raw = value orelse return .needs_mutation;
        if (raw.len != 4 or std.mem.readInt(u32, raw[0..4], .big) != ordinal) return error.InvalidDocIdentity;
    }

    const Probe = struct {
        key: [10]u8 = @splat(0),
        ordinal: DocOrdinal,

        fn lessThan(_: void, lhs: @This(), rhs: @This()) bool {
            return std.mem.lessThan(u8, &lhs.key, &rhs.key);
        }
    };
    const probes = try alloc.alloc(Probe, lookups.len);
    defer alloc.free(probes);
    for (values, probes) |value, *probe| {
        const raw = value.?;
        if (raw.len != @sizeOf(u32)) return error.InvalidDocIdentity;
        probe.* = .{ .ordinal = std.mem.readInt(u32, raw[0..4], .big) };
        const state_key = internal_keys.identityOrdinalStateKey(probe.ordinal);
        @memcpy(probe.key[0..state_key.len], &state_key);
    }
    std.sort.pdq(Probe, probes, {}, Probe.lessThan);
    for (probes, keys) |*probe, *key| key.* = probe.key[0..6];
    try txn.getManySorted(keys, values);
    for (probes, values) |*probe, value| {
        const state = try decodeOrdinalState(value orelse return .needs_mutation);
        if (!state.isLive()) return .needs_mutation;
        probe.key = internal_keys.identityCanonicalToOrdinalKey(state.canonical_doc_id);
    }
    std.sort.pdq(Probe, probes, {}, Probe.lessThan);
    for (probes, keys) |*probe, *key| key.* = &probe.key;
    try txn.getManySorted(keys, values);
    for (probes, values) |probe, value| {
        const raw = value orelse return .needs_mutation;
        if (raw.len != @sizeOf(u32) or std.mem.readInt(u32, raw[0..4], .big) != probe.ordinal)
            return error.InvalidDocIdentity;
    }
    return .unchanged;
}

test "identity unchanged batch proves live state and canonical mappings with four sorted reads" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &writes);
    try appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, default_namespace, 10, &writes, &.{ "doc:z", "doc:a", "doc:m" }, &.{}, null);
    try store.putBatchWithReplay(null, writes.items, &.{}, null);

    var lookups: [3]IdentityLookup = undefined;
    var initialized: usize = 0;
    defer for (lookups[0..initialized]) |lookup| alloc.free(lookup.key);
    for ([_][]const u8{ "doc:a", "doc:m", "doc:z" }, &lookups) |doc_id, *lookup| {
        lookup.* = .{ .key = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, doc_id) };
        initialized += 1;
    }
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const Counter = struct {
            inner: *@TypeOf(txn),
            calls: usize = 0,
            pub fn getManySorted(self: *@This(), keys: []const []const u8, values: []?[]const u8) !void {
                self.calls += 1;
                for (keys[1..], keys[0 .. keys.len - 1]) |key, previous|
                    try std.testing.expect(!std.mem.lessThan(u8, key, previous));
                try self.inner.getManySorted(keys, values);
            }
        };
        var counter = Counter{ .inner = &txn };
        try std.testing.expectEqual(.unchanged, try classifyIdentityUpserts(alloc, &counter, &lookups));
        try std.testing.expectEqual(@as(usize, 4), counter.calls);
    }
    var unchanged = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &unchanged);
    try appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, default_namespace, 20, &unchanged, &.{ "doc:m", "doc:z", "doc:a" }, &.{}, null);
    try std.testing.expectEqual(@as(usize, 0), unchanged.items.len);

    const canonical = canonicalDocIdForNamespace(default_namespace, "doc:a");
    const canonical_key = internal_keys.identityCanonicalToOrdinalKey(canonical);
    // Missing mappings must be repaired rather than certifying a no-op.
    try store.putBatchWithReplay(null, &.{}, &.{&canonical_key}, null);
    try appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, default_namespace, 21, &unchanged, &.{ "doc:m", "doc:z", "doc:a" }, &.{}, null);
    try std.testing.expectEqual(@as(usize, 1), unchanged.items.len);
    try std.testing.expectEqualSlices(u8, &canonical_key, unchanged.items[0].key);
    try store.putBatchWithReplay(null, unchanged.items, &.{}, null);
    // Existing but conflicting mappings remain an error, not a fast-path miss.
    const wrong = [_]u8{ 0, 0, 0, 99 };
    try store.putBatchWithReplay(null, &.{.{ .key = &canonical_key, .value = &wrong }}, &.{}, null);
    try std.testing.expectError(error.InvalidDocIdentity, appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, default_namespace, 22, &unchanged, &.{ "doc:m", "doc:z", "doc:a" }, &.{}, null));
}

test "restore staging pristine identity bootstrap is atomic and fail closed" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const namespace: Namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 };
    try writeNamespaceToStore(&store, namespace);
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.IdentityNamespaceMismatch, initializePristineVisibilitySummaryTxn(&txn, .{ .table_id = 10, .shard_id = 8, .range_id = 9 }));
        try std.testing.expect(try initializePristineVisibilitySummaryTxn(&txn, namespace) != null);
    }
    try std.testing.expect(try visibilitySummaryFromStore(&store) == null);
    const artifact = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "vector");
    defer alloc.free(artifact);
    const nonzero = encodeVisibilitySummary(.{ .live_ordinals = 1 });
    const rejected = [_]docstore_mod.KVPair{
        .{ .key = artifact, .value = "opaque-artifact" },
        .{ .key = &.{internal_keys.identity_namespace}, .value = "malformed-identity-prefix" },
        .{ .key = &internal_keys.identity_visibility_summary_key, .value = &nonzero },
    };
    for (rejected) |record| {
        try store.putBatch(&.{record}, &.{});
        {
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            try std.testing.expect(try initializePristineVisibilitySummaryTxn(&txn, namespace) == null);
        }
        const unchanged = try store.get(alloc, record.key);
        defer alloc.free(unchanged);
        try std.testing.expectEqualSlices(u8, record.value, unchanged);
        try store.putBatch(&.{}, &.{record.key});
        try std.testing.expect(try visibilitySummaryFromStore(&store) == null);
    }
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expect(try initializePristineVisibilitySummaryTxn(&txn, namespace) != null);
        try txn.commit();
    }
    try std.testing.expectEqual(@as(u64, 0), (try visibilitySummaryFromStore(&store)).?.live_ordinals);
    try store.putBatch(&.{.{ .key = artifact, .value = "opaque-artifact" }}, &.{});
    var txn = try store.beginWriteTxn();
    defer txn.abort();
    // A preexisting zero summary cannot authorize a non-pristine root either.
    try std.testing.expect(try initializePristineVisibilitySummaryTxn(&txn, namespace) == null);
}

test "relational index system namespace preinitialization seeds first visibility summary only with bounded empty proof" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const namespace: Namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 };
    try writeNamespaceToStore(&store, namespace);
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expect(try readVisibilitySummaryTxn(&read) == null);
        try std.testing.expect(try initialVisibilitySummaryTxn(&store) != null);
    }
    const old_key = try internal_keys.documentKeyAlloc(alloc, "uncounted-old-row");
    defer alloc.free(old_key);
    try store.putBatch(&.{.{ .key = old_key, .value = "{}" }}, &.{});
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        // Never turn a missing legacy/corrupt summary into a zero-data proof.
        try std.testing.expect(try initialVisibilitySummaryTxn(&store) == null);
    }
    try store.putBatch(&.{}, &.{old_key});
    var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &writes);
    try appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, namespace, 10, &writes, &.{ "a", "b" }, &.{}, null);
    const summary = (try visibilitySummaryFromWrites(writes.items)).?;
    try std.testing.expectEqual(@as(u64, 2), summary.live_ordinals);
    try store.putBatch(writes.items, &.{});
    try std.testing.expectEqual(@as(u64, 2), (try visibilitySummaryFromStore(&store)).?.live_ordinals);
}

fn identityLookupsContainDuplicateKeys(lookups: []const IdentityLookup) bool {
    if (lookups.len <= 1) return false;
    var previous = lookups[0].key;
    for (lookups[1..]) |lookup| {
        if (std.mem.eql(u8, previous, lookup.key)) return true;
        previous = lookup.key;
    }
    return false;
}

fn anyIdentityLookupExists(alloc: Allocator, txn: anytype, lookups: []const IdentityLookup) !bool {
    if (lookups.len == 0) return false;
    var keys = try alloc.alloc([]const u8, lookups.len);
    defer alloc.free(keys);
    const values = try alloc.alloc(?[]const u8, lookups.len);
    defer alloc.free(values);
    for (lookups, 0..) |lookup, i| keys[i] = lookup.key;
    try txn.getManySorted(keys, values);
    for (values) |maybe_value| {
        if (maybe_value != null) return true;
    }
    return false;
}

fn readNextOrdinalTxn(txn: anytype) !DocOrdinal {
    const mutable_txn = txn;
    const raw = mutable_txn.get(internal_keys.identity_next_ordinal_key[0..]) catch |err| switch (err) {
        error.NotFound => return 1,
        else => return err,
    };
    if (raw.len != @sizeOf(u32)) return error.InvalidDocIdentity;
    const next = std.mem.readInt(u32, raw[0..4], .big);
    if (next == 0) return error.DocOrdinalExhausted;
    return next;
}

fn reserveOrdinalTxn(txn: anytype) !DocOrdinal {
    const mutable_txn = txn;
    var next = try readNextOrdinalTxn(mutable_txn);
    const ordinal = try reserveOrdinalLocal(&next);
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, next, .big);
    try mutable_txn.put(internal_keys.identity_next_ordinal_key[0..], &buf);
    return ordinal;
}

fn reserveOrdinalLocal(next: *DocOrdinal) !DocOrdinal {
    const ordinal = next.*;
    if (ordinal == 0 or ordinal == std.math.maxInt(DocOrdinal)) return error.DocOrdinalExhausted;
    next.* = ordinal + 1;
    return ordinal;
}

fn writeDocOrdinalMappingTxn(alloc: Allocator, txn: anytype, doc_id: []const u8, ordinal: DocOrdinal) !void {
    const mutable_txn = txn;
    const key = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, doc_id);
    defer alloc.free(key);
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, ordinal, .big);
    try mutable_txn.put(key, &buf);
}

fn writeOrdinalDocMappingTxn(txn: anytype, ordinal: DocOrdinal, doc_id: []const u8) !void {
    const mutable_txn = txn;
    const key = internal_keys.identityOrdinalToDocKey(ordinal);
    try mutable_txn.put(key[0..], doc_id);
}

fn writeOrdinalStateTxn(alloc: Allocator, txn: anytype, ordinal: DocOrdinal, state: OrdinalState) !void {
    const mutable_txn = txn;
    const key = internal_keys.identityOrdinalStateKey(ordinal);
    const encoded = try encodeOrdinalState(state);
    try mutable_txn.put(key[0..], encoded[0..]);
    const doc_id = (try lookupDocIdTxn(alloc, mutable_txn, ordinal)) orelse return error.InvalidDocIdentity;
    defer alloc.free(doc_id);
    const live_key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(alloc, doc_id);
    defer alloc.free(live_key);
    if (state.isLive()) {
        var value: [4]u8 = undefined;
        std.mem.writeInt(u32, &value, ordinal, .big);
        try mutable_txn.put(live_key, &value);
    } else {
        mutable_txn.delete(live_key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    }
}

fn writeCanonicalOrdinalMappingTxn(txn: anytype, canonical_doc_id: u64, ordinal: DocOrdinal) !void {
    const mutable_txn = txn;
    const key = internal_keys.identityCanonicalToOrdinalKey(canonical_doc_id);
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, ordinal, .big);
    try mutable_txn.put(key[0..], &buf);
}

fn deleteCanonicalOrdinalMappingTxn(txn: anytype, canonical_doc_id: u64) !void {
    const mutable_txn = txn;
    const key = internal_keys.identityCanonicalToOrdinalKey(canonical_doc_id);
    mutable_txn.delete(key[0..]) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
}

fn ensureCanonicalOrdinalMappingTxn(txn: anytype, canonical_doc_id: u64, ordinal: DocOrdinal) !void {
    if (try lookupCanonicalOrdinalTxn(txn, canonical_doc_id)) |mapped| {
        if (mapped != ordinal) return error.InvalidDocIdentity;
        return;
    }
    try writeCanonicalOrdinalMappingTxn(txn, canonical_doc_id, ordinal);
}

fn appendLiveDocOrdinalWrite(alloc: Allocator, writes: *std.ArrayListUnmanaged(docstore_mod.KVPair), doc_id: []const u8, ordinal: DocOrdinal) !void {
    const key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(alloc, doc_id);
    errdefer alloc.free(key);
    const value = try alloc.alloc(u8, 4);
    errdefer alloc.free(value);
    std.mem.writeInt(u32, value[0..4], ordinal, .big);
    try writes.append(alloc, .{ .key = key, .value = value });
}

pub fn freeIdentityDeleteKeys(alloc: Allocator, deletes: *std.ArrayListUnmanaged([]u8)) void {
    for (deletes.items) |key| alloc.free(key);
    deletes.deinit(alloc);
}

fn appendIdentityWritesForDoc(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    doc_id: []const u8,
    ordinal: DocOrdinal,
    state: OrdinalState,
    live: bool,
) !void {
    const doc_to_ordinal = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, doc_id);
    var ordinal_buf = try alloc.alloc(u8, @sizeOf(u32));
    std.mem.writeInt(u32, ordinal_buf[0..4], ordinal, .big);
    try writes.append(alloc, .{ .key = doc_to_ordinal, .value = ordinal_buf });

    const ordinal_to_doc_key = internal_keys.identityOrdinalToDocKey(ordinal);
    try writes.append(alloc, .{
        .key = try alloc.dupe(u8, ordinal_to_doc_key[0..]),
        .value = try alloc.dupe(u8, doc_id),
    });

    if (live) try appendLiveDocOrdinalWrite(alloc, writes, doc_id, ordinal);
    try appendOrdinalStateWrite(alloc, writes, ordinal, state);
    try appendCanonicalOrdinalWrite(alloc, writes, state.canonical_doc_id, ordinal);
}

fn noteSummaryLiveCreate(summary: *VisibilitySummary, generation: u64) void {
    summary.live_ordinals += 1;
    summary.max_created_generation = @max(summary.max_created_generation, generation);
}

fn noteSummaryResurrect(summary: *VisibilitySummary, generation: u64) void {
    noteSummaryLiveCreate(summary, generation);
    if (summary.tombstone_ordinals > 0) summary.tombstone_ordinals -= 1;
}

fn noteSummaryDelete(summary: *VisibilitySummary, generation: u64) void {
    if (summary.live_ordinals > 0) summary.live_ordinals -= 1;
    summary.tombstone_ordinals += 1;
    if (summary.min_deleted_generation == 0 or generation < summary.min_deleted_generation) {
        summary.min_deleted_generation = generation;
    }
    summary.max_deleted_generation = @max(summary.max_deleted_generation, generation);
}

fn appendOrdinalStateWrite(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    ordinal: DocOrdinal,
    state: OrdinalState,
) !void {
    const state_key = internal_keys.identityOrdinalStateKey(ordinal);
    const encoded_state = try encodeOrdinalState(state);
    try writes.append(alloc, .{
        .key = try alloc.dupe(u8, state_key[0..]),
        .value = try alloc.dupe(u8, encoded_state[0..]),
    });
}

fn appendCanonicalOrdinalWrite(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    canonical_doc_id: u64,
    ordinal: DocOrdinal,
) !void {
    const canonical_key = internal_keys.identityCanonicalToOrdinalKey(canonical_doc_id);
    var value = try alloc.alloc(u8, @sizeOf(u32));
    std.mem.writeInt(u32, value[0..4], ordinal, .big);
    try writes.append(alloc, .{
        .key = try alloc.dupe(u8, canonical_key[0..]),
        .value = value,
    });
}

fn appendVisibilitySummaryWrite(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    summary: VisibilitySummary,
) !void {
    const encoded_summary = encodeVisibilitySummary(summary);
    try writes.append(alloc, .{
        .key = try alloc.dupe(u8, internal_keys.identity_visibility_summary_key[0..]),
        .value = try alloc.dupe(u8, encoded_summary[0..]),
    });
}

fn writeVisibilitySummaryTxn(txn: anytype, summary: VisibilitySummary) !void {
    const mutable_txn = txn;
    const encoded_summary = encodeVisibilitySummary(summary);
    try mutable_txn.put(internal_keys.identity_visibility_summary_key[0..], encoded_summary[0..]);
}

fn appendNextOrdinalWrite(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    next_ordinal: DocOrdinal,
) !void {
    var value = try alloc.alloc(u8, @sizeOf(u32));
    std.mem.writeInt(u32, value[0..4], next_ordinal, .big);
    try writes.append(alloc, .{
        .key = try alloc.dupe(u8, internal_keys.identity_next_ordinal_key[0..]),
        .value = value,
    });
}

fn appendNamespaceWrite(
    alloc: Allocator,
    writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    namespace: Namespace,
) !void {
    {
        const key = try alloc.dupe(u8, &internal_keys.identity_namespace_key);
        errdefer alloc.free(key);
        const value = try alloc.alloc(u8, 24);
        errdefer alloc.free(value);
        encodeNamespace(value, namespace);
        try writes.append(alloc, .{ .key = key, .value = value });
    }
    const key = try alloc.dupe(u8, &internal_keys.identity_live_directory_manifest_key);
    errdefer alloc.free(key);
    const value = try alloc.dupe(u8, internal_keys.identity_live_directory_manifest_value);
    errdefer alloc.free(value);
    try writes.append(alloc, .{ .key = key, .value = value });
}

fn encodeOrdinalState(state: OrdinalState) ![25]u8 {
    // Transactional and batched writes must obey the same rules as readers.
    try state.validate();
    var out: [25]u8 = undefined;
    std.mem.writeInt(u64, out[0..8], state.canonical_doc_id, .big);
    std.mem.writeInt(u64, out[8..16], state.created_generation, .big);
    if (state.deleted_generation) |deleted| {
        out[16] = 1;
        std.mem.writeInt(u64, out[17..25], deleted, .big);
    } else {
        out[16] = 0;
        @memset(out[17..25], 0);
    }
    return out;
}

pub fn decodeOrdinalState(raw: []const u8) !OrdinalState {
    if (raw.len != 25) return error.InvalidDocIdentity;
    const state = OrdinalState{
        .canonical_doc_id = std.mem.readInt(u64, raw[0..8], .big),
        .created_generation = std.mem.readInt(u64, raw[8..16], .big),
        .deleted_generation = switch (raw[16]) {
            0 => null,
            1 => std.mem.readInt(u64, raw[17..25], .big),
            else => return error.InvalidDocIdentity,
        },
    };
    try state.validate();
    return state;
}

test "canonical doc id is deterministic and nonzero" {
    const a = canonicalDocId(1, 2, "doc:a");
    try std.testing.expect(a != 0);
    try std.testing.expectEqual(a, canonicalDocId(1, 2, "doc:a"));
    try std.testing.expect(a != canonicalDocId(1, 2, "doc:b"));
    try std.testing.expectEqual(a, canonicalDocIdForNamespace(.{ .table_id = 1, .shard_id = 2 }, "doc:a"));
    try std.testing.expect(a != canonicalDocIdForNamespace(.{ .table_id = 1, .shard_id = 2, .range_id = 3 }, "doc:a"));
}

test "identity namespace persists and rejects explicit mismatches" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const configured = Namespace{ .table_id = 7, .shard_id = 11, .range_id = 13 };
    const initialized = try loadOrInitNamespace(&store, configured, true);
    try std.testing.expect(initialized.eql(configured));

    const loaded = (try loadNamespaceFromStore(&store)).?;
    try std.testing.expect(loaded.eql(configured));

    const implicit = try loadOrInitNamespace(&store, null, false);
    try std.testing.expect(implicit.eql(configured));

    const mismatch = loadOrInitNamespace(&store, .{ .table_id = 7, .shard_id = 11, .range_id = 14 }, false);
    try std.testing.expectError(error.IdentityNamespaceMismatch, mismatch);
}

test "identity namespace reassignment rewrites canonical states" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const old_namespace = Namespace{ .table_id = 7, .shard_id = 71, .range_id = 701 };
    var identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer {
        for (identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        identity_writes.deinit(alloc);
    }
    var live_deletes_identity_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_identity_writes);
    try appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &store,
        old_namespace,
        10,
        &identity_writes,
        &.{ "doc:a", "doc:b" },
        &.{"doc:b"},
        &live_deletes_identity_writes,
    );
    try store.putBatchWithReplay(null, identity_writes.items, live_deletes_identity_writes.items, null);
    try validateStoreAlloc(alloc, &store);

    const canonical_a = canonicalDocIdForNamespace(old_namespace, "doc:a");
    {
        var pinned = try store.beginProbeTxn();
        defer pinned.abort();
        const snapshot = backend.state;
        try reassignNamespaceAlloc(alloc, &store, old_namespace);
        try std.testing.expectEqual(snapshot, backend.state);
        try std.testing.expect(try lookupCanonicalOrdinalTxn(&pinned, canonical_a) != null);
    }
    {
        var write = try store.beginWriteTxn();
        errdefer write.abort();
        try deleteCanonicalOrdinalMappingTxn(&write, canonical_a);
        try write.commit();
    }
    try reassignNamespaceAlloc(alloc, &store, old_namespace);
    {
        var read = try store.beginProbeTxn();
        defer read.abort();
        const ordinal = (try lookupOrdinalTxn(alloc, &read, "doc:a")).?;
        try std.testing.expectEqual(@as(?DocOrdinal, ordinal), try lookupCanonicalOrdinalTxn(&read, canonical_a));
    }

    const new_namespace = Namespace{ .table_id = 7, .shard_id = 72, .range_id = 702 };
    try reassignNamespaceAlloc(alloc, &store, new_namespace);
    const loaded = (try loadNamespaceFromStore(&store)).?;
    try std.testing.expect(loaded.eql(new_namespace));

    var txn = try store.beginProbeTxn();
    defer txn.abort();
    const ordinal_a = (try lookupOrdinalTxn(alloc, &txn, "doc:a")).?;
    const state_a = (try lookupStateTxn(&txn, ordinal_a)).?;
    try std.testing.expectEqual(canonicalDocIdForNamespace(new_namespace, "doc:a"), state_a.canonical_doc_id);
    try std.testing.expectEqual(ordinal_a, (try lookupCanonicalOrdinalTxn(&txn, state_a.canonical_doc_id)).?);
    try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupCanonicalOrdinalTxn(&txn, canonicalDocIdForNamespace(old_namespace, "doc:a")));
    try std.testing.expectEqual(@as(u64, 10), state_a.created_generation);
    try std.testing.expectEqual(@as(?u64, null), state_a.deleted_generation);

    const ordinal_b = (try lookupOrdinalTxn(alloc, &txn, "doc:b")).?;
    const state_b = (try lookupStateTxn(&txn, ordinal_b)).?;
    try std.testing.expectEqual(canonicalDocIdForNamespace(new_namespace, "doc:b"), state_b.canonical_doc_id);
    try std.testing.expectEqual(ordinal_b, (try lookupCanonicalOrdinalTxn(&txn, state_b.canonical_doc_id)).?);
    try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupCanonicalOrdinalTxn(&txn, canonicalDocIdForNamespace(old_namespace, "doc:b")));
    try std.testing.expectEqual(@as(u64, 10), state_b.created_generation);
    try std.testing.expectEqual(@as(u64, 10), state_b.deleted_generation.?);
    try std.testing.expect(state_b.canonical_doc_id != canonicalDocIdForNamespace(old_namespace, "doc:b"));
}

test "identity namespace reassignment preserves snapshot generations and rejects stale writers" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const old_namespace = Namespace{ .table_id = 17, .shard_id = 171, .range_id = 1701 };
    var initial_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &initial_writes);
    try appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &store,
        old_namespace,
        10,
        &initial_writes,
        &.{ "doc:a", "doc:b" },
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, initial_writes.items, &.{}, null);

    var delete_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &delete_writes);
    var live_deletes_delete_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_delete_writes);
    try appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &store,
        old_namespace,
        11,
        &delete_writes,
        &.{},
        &.{"doc:b"},
        &live_deletes_delete_writes,
    );
    try store.putBatchWithReplay(null, delete_writes.items, live_deletes_delete_writes.items, null);

    var before_reassign_txn = try store.beginProbeTxn();
    const ordinal_a = (try lookupOrdinalTxn(alloc, &before_reassign_txn, "doc:a")).?;
    const ordinal_b = (try lookupOrdinalTxn(alloc, &before_reassign_txn, "doc:b")).?;
    before_reassign_txn.abort();

    const new_namespace = Namespace{ .table_id = 17, .shard_id = 172, .range_id = 1702 };
    try reassignNamespaceAlloc(alloc, &store, new_namespace);
    try std.testing.expect((try (loadNamespaceFromStore(&store))).?.eql(new_namespace));
    try std.testing.expectError(error.IdentityNamespaceMismatch, loadOrInitNamespaceWithPolicy(&store, old_namespace, false, .reject));
    try std.testing.expect((try loadOrInitNamespaceWithPolicy(&store, old_namespace, false, .use_existing)).eql(new_namespace));

    var visible_at_10 = try visibleDocSetFromStoreAlloc(alloc, &store, 10);
    defer visible_at_10.deinit(alloc);
    try std.testing.expect(visible_at_10.containsOrdinal(ordinal_a));
    try std.testing.expect(visible_at_10.containsOrdinal(ordinal_b));

    var visible_at_11 = try visibleDocSetFromStoreAlloc(alloc, &store, 11);
    defer visible_at_11.deinit(alloc);
    try std.testing.expect(visible_at_11.containsOrdinal(ordinal_a));
    try std.testing.expect(!visible_at_11.containsOrdinal(ordinal_b));

    var verify_txn = try store.beginProbeTxn();
    defer verify_txn.abort();
    var resolved_snapshot = try resolvedDocSetForIdsAtGenerationTxn(alloc, &verify_txn, &.{ "doc:a", "doc:b" }, 10);
    defer resolved_snapshot.deinit(alloc);
    try std.testing.expect(resolved_snapshot.containsOrdinal(ordinal_a));
    try std.testing.expect(resolved_snapshot.containsOrdinal(ordinal_b));
    var resolved_current = try resolvedDocSetForIdsTxn(alloc, &verify_txn, &.{ "doc:a", "doc:b" });
    defer resolved_current.deinit(alloc);
    try std.testing.expect(resolved_current.containsOrdinal(ordinal_a));
    try std.testing.expect(!resolved_current.containsOrdinal(ordinal_b));

    const state_a = (try lookupStateTxn(&verify_txn, ordinal_a)).?;
    const state_b = (try lookupStateTxn(&verify_txn, ordinal_b)).?;
    try std.testing.expectEqual(canonicalDocIdForNamespace(new_namespace, "doc:a"), state_a.canonical_doc_id);
    try std.testing.expectEqual(canonicalDocIdForNamespace(new_namespace, "doc:b"), state_b.canonical_doc_id);
    try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupCanonicalOrdinalTxn(&verify_txn, canonicalDocIdForNamespace(old_namespace, "doc:a")));
    try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupCanonicalOrdinalTxn(&verify_txn, canonicalDocIdForNamespace(old_namespace, "doc:b")));

    var stale_writer_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &stale_writer_writes);
    try std.testing.expectError(error.IdentityNamespaceMismatch, appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &store,
        old_namespace,
        12,
        &stale_writer_writes,
        &.{"doc:c"},
        &.{},
        null,
    ));
    try std.testing.expectEqual(@as(usize, 0), stale_writer_writes.items.len);
}

test "identity validation accepts missing canonical rows but rejects conflicts" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const namespace = Namespace{ .table_id = 8, .shard_id = 81, .range_id = 801 };
    var identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer {
        for (identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        identity_writes.deinit(alloc);
    }
    try appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &store,
        namespace,
        20,
        &identity_writes,
        &.{ "doc:a", "doc:b" },
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, identity_writes.items, &.{}, null);
    try validateStoreAlloc(alloc, &store);

    var probe = try store.beginProbeTxn();
    const ordinal_a = (try lookupOrdinalTxn(alloc, &probe, "doc:a")).?;
    const ordinal_b = (try lookupOrdinalTxn(alloc, &probe, "doc:b")).?;
    const canonical_a = (try lookupStateTxn(&probe, ordinal_a)).?.canonical_doc_id;
    const canonical_b = (try lookupStateTxn(&probe, ordinal_b)).?.canonical_doc_id;
    probe.abort();

    var stray_canonical: u64 = 1;
    while (stray_canonical == canonical_a or stray_canonical == canonical_b) stray_canonical += 1;
    {
        var stray_txn = try store.beginWriteTxn();
        errdefer stray_txn.abort();
        try writeCanonicalOrdinalMappingTxn(&stray_txn, stray_canonical, ordinal_a);
        try stray_txn.commit();
    }
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));

    var delete_txn = try store.beginWriteTxn();
    errdefer delete_txn.abort();
    try deleteCanonicalOrdinalMappingTxn(&delete_txn, stray_canonical);
    try deleteCanonicalOrdinalMappingTxn(&delete_txn, canonical_a);
    try delete_txn.commit();
    try validateStoreAlloc(alloc, &store);

    var corrupt_txn = try store.beginWriteTxn();
    errdefer corrupt_txn.abort();
    try writeCanonicalOrdinalMappingTxn(&corrupt_txn, canonical_a, ordinal_b);
    try corrupt_txn.commit();
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
}

test "identity allocation rejects canonical row conflicts before reserving ordinal" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const namespace = Namespace{ .table_id = 9, .shard_id = 91, .range_id = 901 };
    try writeNamespaceToStore(&store, namespace);
    const canonical_doc_id = canonicalDocIdForNamespace(namespace, "doc:a");
    var corrupt_txn = try store.beginWriteTxn();
    errdefer corrupt_txn.abort();
    try writeCanonicalOrdinalMappingTxn(&corrupt_txn, canonical_doc_id, 77);
    try corrupt_txn.commit();

    var txn = try store.beginWriteTxn();
    defer txn.abort();
    try std.testing.expectError(error.InvalidDocIdentity, ensureOrdinalForNamespaceTxn(alloc, &txn, namespace, 30, "doc:a"));
    try std.testing.expectEqual(@as(DocOrdinal, 1), try readNextOrdinalTxn(&txn));

    var identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer {
        for (identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        identity_writes.deinit(alloc);
    }
    try std.testing.expectError(error.InvalidDocIdentity, appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &store,
        namespace,
        30,
        &identity_writes,
        &.{"doc:a"},
        &.{},
        null,
    ));
    try std.testing.expectEqual(@as(usize, 0), identity_writes.items.len);
}

test "ordinal state round trip" {
    const state = OrdinalState{
        .canonical_doc_id = 11,
        .created_generation = 22,
        .deleted_generation = 33,
    };
    const encoded = try encodeOrdinalState(state);
    const decoded = try decodeOrdinalState(&encoded);
    try std.testing.expectEqual(state.canonical_doc_id, decoded.canonical_doc_id);
    try std.testing.expectEqual(state.created_generation, decoded.created_generation);
    try std.testing.expectEqual(state.deleted_generation.?, decoded.deleted_generation.?);
    try std.testing.expect(state.isVisibleAt(22));
    try std.testing.expect(!state.isVisibleAt(33));
    try std.testing.expect(!state.isVisibleAt(34));

    const future_state = OrdinalState{
        .canonical_doc_id = 44,
        .created_generation = 50,
    };
    try std.testing.expect(!future_state.isVisibleAt(49));
    try std.testing.expect(future_state.isVisibleAt(50));

    const invalid = OrdinalState{
        .canonical_doc_id = 44,
        .created_generation = 50,
        .deleted_generation = 49,
    };
    try std.testing.expectError(error.InvalidDocIdentity, invalid.validate());
}

test "batch identity metadata persists ordinal mappings and delete generations" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var first_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &first_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        10,
        &first_writes,
        &.{ "doc:a", "doc\x00b" },
        &.{},
        null,
    );
    const first_summary = (try visibilitySummaryFromWrites(first_writes.items)).?;
    try std.testing.expect(allVisibleFromSummary(first_summary, 10));
    try std.testing.expect(!allVisibleFromSummary(first_summary, 9));
    try store.putBatchWithReplay(null, first_writes.items, &.{}, null);

    try std.testing.expectEqual(@as(?bool, true), try allVisibleFromSummaryFast(&store, null));
    try std.testing.expectEqual(@as(?bool, true), try allVisibleFromSummaryFast(&store, 10));
    try std.testing.expectEqual(@as(?bool, false), try allVisibleFromSummaryFast(&store, 9));

    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(?DocOrdinal, 1), try lookupOrdinalTxn(alloc, &txn, "doc:a"));
        try std.testing.expectEqual(@as(?DocOrdinal, 2), try lookupOrdinalTxn(alloc, &txn, "doc\x00b"));
        try std.testing.expectEqual(@as(DocOrdinal, 3), try readNextOrdinalTxn(&txn));
    }

    var second_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &second_writes);
    var live_deletes_second_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_second_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        11,
        &second_writes,
        &.{"doc:a"},
        &.{"doc\x00b"},
        &live_deletes_second_writes,
    );
    const second_summary = (try visibilitySummaryFromWrites(second_writes.items)).?;
    try std.testing.expect(!allVisibleFromSummary(second_summary, null));
    try store.putBatchWithReplay(null, second_writes.items, live_deletes_second_writes.items, null);

    try std.testing.expectEqual(@as(?bool, false), try allVisibleFromSummaryFast(&store, null));

    var verify_txn = try store.beginProbeTxn();
    defer verify_txn.abort();
    try std.testing.expectEqual(@as(?DocOrdinal, 1), try lookupOrdinalTxn(alloc, &verify_txn, "doc:a"));
    try std.testing.expectEqual(@as(DocOrdinal, 3), try readNextOrdinalTxn(&verify_txn));
    const state = (try lookupStateTxn(&verify_txn, 2)).?;
    try std.testing.expectEqual(@as(u64, 10), state.created_generation);
    try std.testing.expectEqual(@as(u64, 11), state.deleted_generation.?);

    const stats = try fullStatsFromStore(&store);
    try std.testing.expect(stats.complete);
    try std.testing.expectEqual(@as(u64, 2), stats.state_rows);
    try std.testing.expectEqual(@as(u64, 10), stats.min_created_generation);
    try std.testing.expectEqual(@as(u64, 10), stats.max_created_generation);
    try std.testing.expectEqual(@as(u64, 11), stats.min_deleted_generation);
    try std.testing.expectEqual(@as(u64, 11), stats.max_deleted_generation);

    var live = try liveDocSetFromStoreAlloc(alloc, &store);
    defer live.deinit(alloc);
    try std.testing.expect(live.containsOrdinal(1));
    try std.testing.expect(!live.containsOrdinal(2));

    var live_resolved = try resolvedDocSetForIdsTxn(alloc, &verify_txn, &.{ "doc:a", "doc\x00b" });
    defer live_resolved.deinit(alloc);
    try std.testing.expect(live_resolved.containsOrdinal(1));
    try std.testing.expect(!live_resolved.containsOrdinal(2));

    var stale_set = try doc_set.fromOrdinalsAlloc(alloc, &.{ 1, 2, 999 });
    defer stale_set.deinit(alloc);
    var live_filtered = try liveFilteredDocSetFromStoreAlloc(alloc, &store, &stale_set);
    defer live_filtered.deinit(alloc);
    try std.testing.expect(live_filtered.containsOrdinal(1));
    try std.testing.expect(!live_filtered.containsOrdinal(2));
    try std.testing.expect(!live_filtered.containsOrdinal(999));

    var visible_at_create = try visibleFilteredDocSetFromStoreAlloc(alloc, &store, &stale_set, 10);
    defer visible_at_create.deinit(alloc);
    try std.testing.expect(visible_at_create.containsOrdinal(1));
    try std.testing.expect(visible_at_create.containsOrdinal(2));
    try std.testing.expect(!visible_at_create.containsOrdinal(999));

    var visible_at_delete = try visibleFilteredDocSetFromStoreAlloc(alloc, &store, &stale_set, 11);
    defer visible_at_delete.deinit(alloc);
    try std.testing.expect(visible_at_delete.containsOrdinal(1));
    try std.testing.expect(!visible_at_delete.containsOrdinal(2));

    var deleted_resolved = try resolvedDocSetForIdsTxn(alloc, &verify_txn, &.{"doc\x00b"});
    defer deleted_resolved.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 0), deleted_resolved.estimatedCardinality());

    var snapshot_resolved = try resolvedDocSetForIdsAtGenerationTxn(alloc, &verify_txn, &.{ "doc:a", "doc\x00b" }, 10);
    defer snapshot_resolved.deinit(alloc);
    try std.testing.expect(snapshot_resolved.containsOrdinal(1));
    try std.testing.expect(snapshot_resolved.containsOrdinal(2));

    var mixed_fallback = try resolvedDocSetForIdsTxn(alloc, &verify_txn, &.{ "doc:a", "doc:missing", "doc\x00b" });
    defer mixed_fallback.deinit(alloc);
    switch (mixed_fallback) {
        .doc_keys => |keys| {
            try std.testing.expectEqual(@as(usize, 2), keys.len);
            try std.testing.expectEqualStrings("doc:a", keys[0]);
            try std.testing.expectEqualStrings("doc:missing", keys[1]);
        },
        else => return error.TestUnexpectedResult,
    }
}

test "batch identity metadata delete observes buffered resurrection state" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var first_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &first_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        10,
        &first_writes,
        &.{"doc:a"},
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, first_writes.items, &.{}, null);

    var delete_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &delete_writes);
    var live_deletes_delete_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_delete_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        20,
        &delete_writes,
        &.{},
        &.{"doc:a"},
        &live_deletes_delete_writes,
    );
    try store.putBatchWithReplay(null, delete_writes.items, live_deletes_delete_writes.items, null);

    {
        var resurrect_txn = try store.beginWriteTxn();
        errdefer resurrect_txn.abort();
        const resolved = try ensureOrdinalTxn(alloc, &resurrect_txn, 0, 0, 25, "doc:a");
        try std.testing.expectEqual(@as(DocOrdinal, 1), resolved.ordinal);
        try resurrect_txn.commit();
    }
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const state = (try lookupStateTxn(&txn, 1)).?;
        try std.testing.expectEqual(@as(u64, 25), state.created_generation);
        try std.testing.expectEqual(@as(?u64, null), state.deleted_generation);
    }

    var second_delete_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &second_delete_writes);
    var live_deletes_second_delete_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_second_delete_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        26,
        &second_delete_writes,
        &.{},
        &.{"doc:a"},
        &live_deletes_second_delete_writes,
    );
    try store.putBatchWithReplay(null, second_delete_writes.items, live_deletes_second_delete_writes.items, null);

    var resurrect_delete_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &resurrect_delete_writes);
    var live_deletes_resurrect_delete_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_resurrect_delete_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        30,
        &resurrect_delete_writes,
        &.{"doc:a"},
        &.{"doc:a"},
        &live_deletes_resurrect_delete_writes,
    );
    try store.putBatchWithReplay(null, resurrect_delete_writes.items, live_deletes_resurrect_delete_writes.items, null);
    try validateStoreAlloc(alloc, &store);

    var txn = try store.beginProbeTxn();
    defer txn.abort();
    try std.testing.expectEqual(@as(?DocOrdinal, 1), try lookupOrdinalTxn(alloc, &txn, "doc:a"));
    const state = (try lookupStateTxn(&txn, 1)).?;
    try std.testing.expectEqual(@as(u64, 30), state.created_generation);
    try std.testing.expectEqual(@as(u64, 30), state.deleted_generation.?);

    var live = try resolvedDocSetForIdsTxn(alloc, &txn, &.{"doc:a"});
    defer live.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 0), live.estimatedCardinality());
}

test "batch identity metadata fails closed at ordinal capacity" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const last_allocatable: DocOrdinal = std.math.maxInt(DocOrdinal) - 1;
    var seed_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &seed_writes);
    try appendNextOrdinalWrite(alloc, &seed_writes, last_allocatable);
    try store.putBatchWithReplay(null, seed_writes.items, &.{}, null);

    var too_many_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &too_many_writes);
    try std.testing.expectError(error.DocOrdinalExhausted, appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        20,
        &too_many_writes,
        &.{ "doc:last", "doc:overflow" },
        &.{},
        null,
    ));
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupOrdinalTxn(alloc, &txn, "doc:last"));
        try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupOrdinalTxn(alloc, &txn, "doc:overflow"));
        try std.testing.expectEqual(last_allocatable, try readNextOrdinalTxn(&txn));
    }

    var final_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &final_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        21,
        &final_writes,
        &.{"doc:last"},
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, final_writes.items, &.{}, null);

    var exhausted_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &exhausted_writes);
    try std.testing.expectError(error.DocOrdinalExhausted, appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        22,
        &exhausted_writes,
        &.{"doc:overflow"},
        &.{},
        null,
    ));

    var verify_txn = try store.beginProbeTxn();
    defer verify_txn.abort();
    try std.testing.expectEqual(@as(?DocOrdinal, last_allocatable), try lookupOrdinalTxn(alloc, &verify_txn, "doc:last"));
    try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupOrdinalTxn(alloc, &verify_txn, "doc:overflow"));
    try std.testing.expectEqual(std.math.maxInt(DocOrdinal), try readNextOrdinalTxn(&verify_txn));

    const stats = try fastStatsFromStore(&store);
    try std.testing.expectEqual(std.math.maxInt(DocOrdinal), stats.next_ordinal);
}

test "near-u32 ordinal pressure preserves sparse high ordinal state through reassignment" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const last_allocatable: DocOrdinal = std.math.maxInt(DocOrdinal) - 1;
    const namespace = Namespace{ .table_id = 29, .shard_id = 291, .range_id = 2901 };
    var seed_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &seed_writes);
    try appendNamespaceWrite(alloc, &seed_writes, namespace);
    try appendNextOrdinalWrite(alloc, &seed_writes, last_allocatable);
    try store.putBatchWithReplay(null, seed_writes.items, &.{}, null);

    var final_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &final_writes);
    try appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &store,
        namespace,
        100,
        &final_writes,
        &.{"doc:last"},
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, final_writes.items, &.{}, null);

    const moved_namespace = Namespace{ .table_id = 29, .shard_id = 292, .range_id = 2902 };
    try reassignNamespaceAlloc(alloc, &store, moved_namespace);
    try validateStoreAlloc(alloc, &store);

    const stats = try fastStatsFromStore(&store);
    try std.testing.expectEqual(std.math.maxInt(DocOrdinal), stats.next_ordinal);
    try std.testing.expectEqual(@as(u64, last_allocatable), stats.allocated_ordinals);

    var txn = try store.beginProbeTxn();
    defer txn.abort();
    try std.testing.expectEqual(@as(?DocOrdinal, last_allocatable), try lookupOrdinalTxn(alloc, &txn, "doc:last"));
    const state = (try lookupStateTxn(&txn, last_allocatable)).?;
    try std.testing.expectEqual(canonicalDocIdForNamespace(moved_namespace, "doc:last"), state.canonical_doc_id);
    try std.testing.expectEqual(@as(?DocOrdinal, last_allocatable), try lookupCanonicalOrdinalTxn(&txn, state.canonical_doc_id));
    try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupCanonicalOrdinalTxn(&txn, canonicalDocIdForNamespace(namespace, "doc:last")));

    var live = try liveDocSetFromStoreAlloc(alloc, &store);
    defer live.deinit(alloc);
    try std.testing.expect(live.containsOrdinal(last_allocatable));
}

test "validate store rejects invalid ordinal generation history" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        10,
        &writes,
        &.{"doc:a"},
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, writes.items, &.{}, null);

    var bad = OrdinalState{
        .canonical_doc_id = canonicalDocId(0, 0, "doc:a"),
        .created_generation = 10,
        .deleted_generation = 9,
    };
    try std.testing.expectError(error.InvalidDocIdentity, encodeOrdinalState(bad));
    // Corrupt an otherwise well-formed tombstone on disk.
    bad.deleted_generation = 10;
    var invalid_state = try encodeOrdinalState(bad);
    std.mem.writeInt(u64, invalid_state[17..25], 9, .big);
    const state_key = internal_keys.identityOrdinalStateKey(1);
    try store.putBatchWithReplay(null, &.{.{
        .key = state_key[0..],
        .value = invalid_state[0..],
    }}, &.{}, null);

    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
}

test "live primary doc set requires complete live primary coverage" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var initial_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &initial_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        10,
        &initial_writes,
        &.{"doc:a"},
        &.{},
        null,
    );
    try appendPrimaryDocWrite(alloc, &initial_writes, "doc:a");
    try appendPrimaryDocWrite(alloc, &initial_writes, "doc:b");
    try store.putBatchWithReplay(null, initial_writes.items, &.{}, null);

    try std.testing.expectEqual(@as(?doc_set.ResolvedDocSet, null), try livePrimaryDocSetIfCompleteFromStoreAlloc(alloc, &store));

    var repair_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &repair_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        11,
        &repair_writes,
        &.{"doc:b"},
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, repair_writes.items, &.{}, null);

    var live = (try livePrimaryDocSetIfCompleteFromStoreAlloc(alloc, &store)) orelse return error.TestUnexpectedResult;
    defer live.deinit(alloc);
    try std.testing.expect(live.containsOrdinal(1));
    try std.testing.expect(live.containsOrdinal(2));

    var visible_at_11 = (try visiblePrimaryDocSetIfCompleteFromStoreAlloc(alloc, &store, 11)) orelse return error.TestUnexpectedResult;
    defer visible_at_11.deinit(alloc);
    try std.testing.expect(visible_at_11.containsOrdinal(1));
    try std.testing.expect(visible_at_11.containsOrdinal(2));

    var tombstone_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &tombstone_writes);
    var live_deletes_tombstone_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_tombstone_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        12,
        &tombstone_writes,
        &.{},
        &.{"doc:b"},
        &live_deletes_tombstone_writes,
    );
    try store.putBatchWithReplay(null, tombstone_writes.items, live_deletes_tombstone_writes.items, null);

    try std.testing.expectEqual(@as(?doc_set.ResolvedDocSet, null), try livePrimaryDocSetIfCompleteFromStoreAlloc(alloc, &store));
    try std.testing.expectEqual(@as(?doc_set.ResolvedDocSet, null), try visiblePrimaryDocSetIfCompleteFromStoreAlloc(alloc, &store, 12));

    var visible_before_tombstone = (try visiblePrimaryDocSetIfCompleteFromStoreAlloc(alloc, &store, 11)) orelse return error.TestUnexpectedResult;
    defer visible_before_tombstone.deinit(alloc);
    try std.testing.expect(visible_before_tombstone.containsOrdinal(1));
    try std.testing.expect(visible_before_tombstone.containsOrdinal(2));
}

test "document identity prefix resolution preserves byte prefixes and generation visibility" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var initial_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &initial_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        10,
        &initial_writes,
        &.{ "tenant:a", "tenant:a\x00child", "tenant:b" },
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, initial_writes.items, &.{}, null);

    var tenant_a_at_10 = try visibleDocSetForPrefixFromStoreAlloc(alloc, &store, "tenant:a", 10);
    defer tenant_a_at_10.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 2), tenant_a_at_10.estimatedCardinality());
    try std.testing.expect(tenant_a_at_10.containsOrdinal(1));
    try std.testing.expect(tenant_a_at_10.containsOrdinal(2));

    var binary_prefix = try visibleDocSetForPrefixFromStoreAlloc(alloc, &store, "tenant:a\x00", 10);
    defer binary_prefix.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 1), binary_prefix.estimatedCardinality());
    try std.testing.expect(binary_prefix.containsOrdinal(2));

    var tombstone_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &tombstone_writes);
    var live_deletes_tombstone_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_tombstone_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        11,
        &tombstone_writes,
        &.{},
        &.{"tenant:a"},
        &live_deletes_tombstone_writes,
    );
    try store.putBatchWithReplay(null, tombstone_writes.items, live_deletes_tombstone_writes.items, null);

    var tenant_a_at_11 = try visibleDocSetForPrefixFromStoreAlloc(alloc, &store, "tenant:a", 11);
    defer tenant_a_at_11.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 1), tenant_a_at_11.estimatedCardinality());
    try std.testing.expect(tenant_a_at_11.containsOrdinal(2));

    var historical = try visibleDocSetForPrefixFromStoreAlloc(alloc, &store, "tenant:a", 10);
    defer historical.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 2), historical.estimatedCardinality());
}

test "non-visible doc set complements visibility per generation" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var initial_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &initial_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        10,
        &initial_writes,
        &.{ "doc:a", "doc:b" },
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, initial_writes.items, &.{}, null);

    const initial_stats = try fullStatsFromStore(&store);
    try std.testing.expectEqual(@as(u64, 1), initial_stats.visibility_chunks);
    try std.testing.expectEqual(@as(u64, 0), initial_stats.visibility_deleted_ordinals);
    try std.testing.expect(initial_stats.visibility_mask_bytes > 0);
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(0);
        try std.testing.expectError(error.NotFound, txn.get(deleted_key[0..]));
    }

    // Everything live: the current-read complement is empty from the summary
    // without needing to load the durable chunk.
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        const chunk_key = internal_keys.identityVisibilityChunkKey(0);
        try txn.delete(chunk_key[0..]);
        try txn.commit();
    }
    var current_none_without_chunk = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, null, 16)) orelse return error.TestUnexpectedResult;
    defer current_none_without_chunk.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 0), current_none_without_chunk.estimatedCardinality());

    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        var chunk = try rebuildVisibilityChunkFromIdentityStatesAlloc(alloc, &store, &txn, 0);
        defer chunk.deinit(alloc);
        try writeVisibilityChunkTxn(alloc, &txn, 0, &chunk);
        try txn.commit();
    }

    // Everything live at a generation: the complement is empty.
    var none_excluded = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, 10, 16)) orelse return error.TestUnexpectedResult;
    defer none_excluded.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 0), none_excluded.estimatedCardinality());

    var tombstone_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &tombstone_writes);
    var live_deletes_tombstone_writes = std.ArrayListUnmanaged([]u8).empty;
    defer freeIdentityDeleteKeys(alloc, &live_deletes_tombstone_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        12,
        &tombstone_writes,
        &.{},
        &.{"doc:b"},
        &live_deletes_tombstone_writes,
    );
    try store.putBatchWithReplay(null, tombstone_writes.items, live_deletes_tombstone_writes.items, null);

    var later_create_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &later_create_writes);
    try appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        13,
        &later_create_writes,
        &.{"doc:c"},
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, later_create_writes.items, &.{}, null);

    const after_mutation_stats = try fullStatsFromStore(&store);
    try std.testing.expectEqual(@as(u64, 1), after_mutation_stats.visibility_chunks);
    try std.testing.expectEqual(@as(u64, 1), after_mutation_stats.visibility_deleted_ordinals);

    try std.testing.expect(try sparseTextVisibilityAlloc(alloc, &store, 12, .{}) == null);
    try std.testing.expectError(error.Timeout, sparseTextVisibilityAlloc(alloc, &store, 13, .{ .deadline_ns = 0 }));
    var sparse = (try sparseTextVisibilityAlloc(alloc, &store, 13, .{})).?;
    defer sparse.deleted.deinit(alloc);
    try std.testing.expect(!sparse.contains(0) and sparse.contains(1) and !sparse.contains(2));
    try std.testing.expect(sparse.contains(3) and !sparse.contains(4));

    // At generation 12 the tombstoned ordinal and a later-created ordinal are
    // the complement.
    var excluded_at_12 = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, 12, 16)) orelse return error.TestUnexpectedResult;
    defer excluded_at_12.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 2), excluded_at_12.estimatedCardinality());
    try std.testing.expect(!excluded_at_12.containsOrdinal(1));
    try std.testing.expect(excluded_at_12.containsOrdinal(2));
    try std.testing.expect(excluded_at_12.containsOrdinal(3));

    // Deleted docs are excluded even at a read generation before the delete:
    // query results must resolve to currently stored docs, matching the
    // include-set path that drives off primary rows.
    var excluded_at_11 = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, 11, 16)) orelse return error.TestUnexpectedResult;
    defer excluded_at_11.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 2), excluded_at_11.estimatedCardinality());
    try std.testing.expect(excluded_at_11.containsOrdinal(2));
    try std.testing.expect(excluded_at_11.containsOrdinal(3));

    // Live semantics (no generation) exclude the tombstone but not the
    // later-created live doc.
    var excluded_live = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, null, 16)) orelse return error.TestUnexpectedResult;
    defer excluded_live.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 1), excluded_live.estimatedCardinality());
    try std.testing.expect(excluded_live.containsOrdinal(2));
    try std.testing.expect(!excluded_live.containsOrdinal(3));

    // A pinned read at the latest generation has the same current-state
    // complement. Remove both fallback sources for the tombstoned ordinal so
    // only the compact deleted side index can produce it. Deleting merely the
    // visibility chunk is insufficient: the fallback can reconstruct that
    // chunk from ordinal-state rows.
    const tombstone_state = blk: {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        break :blk (try lookupStateTxn(&txn, 2)) orelse return error.TestUnexpectedResult;
    };
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        const chunk_key = internal_keys.identityVisibilityChunkKey(0);
        try txn.delete(chunk_key[0..]);
        const state_key = internal_keys.identityOrdinalStateKey(2);
        try txn.delete(state_key[0..]);
        try txn.commit();
    }
    var excluded_at_latest = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, 13, 16)) orelse return error.TestUnexpectedResult;
    defer excluded_at_latest.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 1), excluded_at_latest.estimatedCardinality());
    try std.testing.expect(excluded_at_latest.containsOrdinal(2));
    try std.testing.expect(!excluded_at_latest.containsOrdinal(3));

    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try writeOrdinalStateTxn(alloc, &txn, 2, tombstone_state);
        var chunk = try rebuildVisibilityChunkFromIdentityStatesAlloc(alloc, &store, &txn, 0);
        defer chunk.deinit(alloc);
        try writeVisibilityChunkTxn(alloc, &txn, 0, &chunk);
        try txn.commit();
    }

    // The current-read side index is required for validation. Query-time falls
    // back to the authoritative chunk when the summary says the side index is
    // incomplete, but validation rejects the inconsistency.
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(0);
        try txn.delete(deleted_key[0..]);
        try txn.commit();
    }
    try std.testing.expect(try sparseTextVisibilityAlloc(alloc, &store, 13, .{}) == null);
    var deleted_side_repaired_live = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, null, 16)) orelse return error.TestUnexpectedResult;
    defer deleted_side_repaired_live.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 1), deleted_side_repaired_live.estimatedCardinality());
    try std.testing.expect(deleted_side_repaired_live.containsOrdinal(2));
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));

    // Missing chunk records repair by scanning the affected ordinal range, not
    // the whole identity table.
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        const chunk_key = internal_keys.identityVisibilityChunkKey(0);
        try txn.delete(chunk_key[0..]);
        try txn.commit();
    }
    var repaired_excluded_at_12 = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, 12, 16)) orelse return error.TestUnexpectedResult;
    defer repaired_excluded_at_12.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 2), repaired_excluded_at_12.estimatedCardinality());
    try std.testing.expect(repaired_excluded_at_12.containsOrdinal(2));
    try std.testing.expect(repaired_excluded_at_12.containsOrdinal(3));

    // A zero budget overflows and asks the caller to fall back.
    try std.testing.expectEqual(
        @as(?doc_set.ResolvedDocSet, null),
        try nonVisibleDocSetFromStoreAlloc(alloc, &store, 12, 0),
    );
}

test "visible doc set from chunks matches the primary scan and rejects gaps" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const Step = struct { generation: u64, upserts: []const []const u8 = &.{}, deletes: []const []const u8 = &.{} };
    for ([_]Step{
        .{ .generation = 10, .upserts = &.{ "doc:a", "doc:b", "doc:c" } },
        .{ .generation = 12, .deletes = &.{ "doc:b", "doc:c" } },
        .{ .generation = 13, .upserts = &.{"doc:d"} },
        .{ .generation = 14, .upserts = &.{"doc:c"} },
    }) |step| {
        var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
        defer freeIdentityWrites(alloc, &writes);
        var deletes = std.ArrayListUnmanaged([]u8).empty;
        defer freeIdentityDeleteKeys(alloc, &deletes);
        try appendBatchIdentityMetadataAlloc(alloc, &store, 0, 0, step.generation, &writes, step.upserts, step.deletes, &deletes);
        try store.putBatchWithReplay(null, writes.items, deletes.items, null);
    }

    var txn = try store.beginWriteTxn();
    var open = true;
    defer if (open) txn.abort();
    const ordinal_a = (try lookupOrdinalTxn(alloc, &txn, "doc:a")).?;
    const ordinal_b = (try lookupOrdinalTxn(alloc, &txn, "doc:b")).?;
    const ordinal_c = (try lookupOrdinalTxn(alloc, &txn, "doc:c")).?;
    const ordinal_d = (try lookupOrdinalTxn(alloc, &txn, "doc:d")).?;
    for ([_][]const u8{ "doc:a", "doc:c", "doc:d" }) |doc_id| {
        const key = try internal_keys.documentKeyAlloc(alloc, doc_id);
        defer alloc.free(key);
        try txn.put(key, "{}");
    }
    try txn.commit();
    open = false;

    for ([_]?u64{ null, 14, 13, 11, 9 }) |generation| {
        var from_chunks = (try visibleDocSetFromVisibilityChunksAlloc(alloc, &store, generation, .{})).?;
        defer from_chunks.deinit(alloc);
        const at = generation orelse std.math.maxInt(u64);
        try std.testing.expectEqual(at >= 10, from_chunks.containsOrdinal(ordinal_a));
        // Deleted after generation 11, and still omitted there.
        try std.testing.expect(!from_chunks.containsOrdinal(ordinal_b));
        try std.testing.expectEqual(at >= 14, from_chunks.containsOrdinal(ordinal_c));
        try std.testing.expectEqual(at >= 13, from_chunks.containsOrdinal(ordinal_d));

        var complement = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, generation, 16)).?;
        defer complement.deinit(alloc);
        for ([_]DocOrdinal{ ordinal_a, ordinal_b, ordinal_c, ordinal_d }) |ordinal|
            try std.testing.expect(from_chunks.containsOrdinal(ordinal) != complement.containsOrdinal(ordinal));

        // The primary scan is inconclusive when a stored document is newer.
        if (try visiblePrimaryDocSetIfCompleteFromStoreAlloc(alloc, &store, generation)) |scanned| {
            var owned = scanned;
            defer owned.deinit(alloc);
            for ([_]DocOrdinal{ ordinal_a, ordinal_b, ordinal_c, ordinal_d }) |ordinal|
                try std.testing.expectEqual(owned.containsOrdinal(ordinal), from_chunks.containsOrdinal(ordinal));
        } else try std.testing.expect(at < 14);
    }

    try std.testing.expectError(error.Timeout, visibleDocSetFromVisibilityChunksAlloc(alloc, &store, null, .{ .deadline_ns = 0 }));
    // Preserve the exact live/tombstone counts while shifting the final
    // ordinal out of the allocated domain. Membership must fall back.
    {
        var damage = try store.beginWriteTxn();
        errdefer damage.abort();
        var shifted = (try readVisibilityChunkTxn(alloc, &damage, 0)).?;
        defer shifted.deinit(alloc);
        const last = shifted.entries.fetchRemove(visibilityChunkOffset(ordinal_d)).?;
        try shifted.put(alloc, visibilityChunkOffset(ordinal_d + 1), last.value);
        try writeVisibilityChunkTxn(alloc, &damage, 0, &shifted);
        try damage.commit();
    }
    try std.testing.expect((try visibleDocSetFromVisibilityChunksAlloc(alloc, &store, null, .{})) == null);

    // A write after a lost chunk recreates it with only its own entry.
    {
        var damage = try store.beginWriteTxn();
        errdefer damage.abort();
        var partial = VisibilityChunk{};
        defer partial.deinit(alloc);
        try partial.put(alloc, visibilityChunkOffset(ordinal_a), .{ .canonical_doc_id = 1, .created_generation = 10 });
        try writeVisibilityChunkTxn(alloc, &damage, 0, &partial);
        try damage.commit();
    }
    try std.testing.expect((try visibleDocSetFromVisibilityChunksAlloc(alloc, &store, null, .{})) == null);
    {
        var damage = try store.beginWriteTxn();
        errdefer damage.abort();
        const key = internal_keys.identityVisibilityChunkKey(0);
        try damage.put(key[0..], "bad");
        try damage.commit();
    }
    try std.testing.expect((try visibleDocSetFromVisibilityChunksAlloc(alloc, &store, null, .{})) == null);
    {
        var damage = try store.beginWriteTxn();
        errdefer damage.abort();
        const key = internal_keys.identityVisibilityChunkKey(0);
        try damage.delete(key[0..]);
        try damage.commit();
    }
    try std.testing.expect((try visibleDocSetFromVisibilityChunksAlloc(alloc, &store, null, .{})) == null);
}

test "visibility deleted side index removes stale live chunks" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    {
        var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
        defer freeIdentityWrites(alloc, &writes);
        var visibility_deletes = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (visibility_deletes.items) |key| alloc.free(key);
            visibility_deletes.deinit(alloc);
        }
        try appendBatchIdentityMetadataForNamespaceWithDeletesAlloc(
            alloc,
            &store,
            default_namespace,
            10,
            &writes,
            &visibility_deletes,
            &.{"doc:a"},
            &.{},
        );
        try store.putBatchWithReplay(null, writes.items, visibility_deletes.items, null);
    }
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(0);
        try std.testing.expectError(error.NotFound, txn.get(deleted_key[0..]));
    }

    {
        var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
        defer freeIdentityWrites(alloc, &writes);
        var visibility_deletes = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (visibility_deletes.items) |key| alloc.free(key);
            visibility_deletes.deinit(alloc);
        }
        try appendBatchIdentityMetadataForNamespaceWithDeletesAlloc(
            alloc,
            &store,
            default_namespace,
            12,
            &writes,
            &visibility_deletes,
            &.{},
            &.{"doc:a"},
        );
        try store.putBatchWithReplay(null, writes.items, visibility_deletes.items, null);
    }
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(0);
        _ = try txn.get(deleted_key[0..]);
    }

    {
        var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
        defer freeIdentityWrites(alloc, &writes);
        var visibility_deletes = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (visibility_deletes.items) |key| alloc.free(key);
            visibility_deletes.deinit(alloc);
        }
        try appendBatchIdentityMetadataForNamespaceWithDeletesAlloc(
            alloc,
            &store,
            default_namespace,
            14,
            &writes,
            &visibility_deletes,
            &.{"doc:a"},
            &.{},
        );
        try store.putBatchWithReplay(null, writes.items, visibility_deletes.items, null);
    }
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const deleted_key = internal_keys.identityVisibilityDeletedChunkKey(0);
        try std.testing.expectError(error.NotFound, txn.get(deleted_key[0..]));
    }
    var current_live = (try nonVisibleDocSetFromStoreAlloc(alloc, &store, null, 16)) orelse return error.TestUnexpectedResult;
    defer current_live.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 0), current_live.estimatedCardinality());
    try validateStoreAlloc(alloc, &store);

    const chunk_key = internal_keys.identityVisibilityChunkKey(0);
    const saved_chunk = try store.get(alloc, &chunk_key);
    defer alloc.free(saved_chunk);
    const empty: VisibilityChunk = .{};
    const empty_chunk = try empty.encodeAlloc(alloc);
    defer alloc.free(empty_chunk);
    try store.put(&chunk_key, empty_chunk);
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
    try store.put(&chunk_key, saved_chunk);

    const oversized_chunk_key = internal_keys.identityVisibilityChunkKey(visibilityChunkId(std.math.maxInt(DocOrdinal)) + 1);
    try store.put(&oversized_chunk_key, saved_chunk);
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
    try store.delete(&oversized_chunk_key);

    const orphaned_deleted_key = internal_keys.identityVisibilityDeletedChunkKey(1);
    const empty_deleted = try empty.encodeDeletedOffsetsAlloc(alloc);
    defer alloc.free(empty_deleted);
    try store.put(&orphaned_deleted_key, empty_deleted);
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
    try store.delete(&orphaned_deleted_key);
    try validateStoreAlloc(alloc, &store);
}

test "complete identity validation keeps a bounded heap across visibility chunks" {
    const alloc = std.testing.allocator;
    const mem_backend = @import("../mem_backend.zig");
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();

    for (0..256) |chunk| {
        {
            var seed = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
            defer freeIdentityWrites(alloc, &seed);
            const start: DocOrdinal = @intCast(chunk * visibility_chunk_size + 1);
            try appendNextOrdinalWrite(alloc, &seed, start);
            try store.putBatchWithReplay(null, seed.items, &.{}, null);
        }
        var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
        defer freeIdentityWrites(alloc, &writes);
        var id_buf: [16]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buf, "doc:{d}", .{chunk});
        try appendPrimaryDocWrite(alloc, &writes, id);
        try appendBatchIdentityMetadataAlloc(alloc, &store, 0, 0, 20, &writes, &.{id}, &.{}, null);
        try store.putBatchWithReplay(null, writes.items, &.{}, null);
    }

    var bounded = @import("../test_allocator.zig").BoundedAllocator.init(alloc, 2048);
    defer std.testing.expectEqual(@as(usize, 0), bounded.deinit()) catch unreachable;
    try std.testing.expect(try validatePrimaryDocumentCanonicalCoverageAlloc(bounded.allocator(), &store));
}

test "trusted all-new visibility state keeps only open dirty chunks" {
    const alloc = std.testing.allocator;
    var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &writes);

    var state = AllNewTrustedState{
        .next_ordinal = visibility_chunk_size - 1,
        .namespace_written = true,
    };
    defer state.deinit(alloc);

    try std.testing.expect(try appendBatchIdentityMetadataAllNewTrustedStateForNamespaceAlloc(
        alloc,
        default_namespace,
        10,
        &writes,
        &.{ "doc:last-in-chunk", "doc:first-in-next" },
        &state,
    ));
    try std.testing.expectEqual(visibility_chunk_size + 1, state.next_ordinal);
    try std.testing.expectEqual(@as(usize, 1), state.visibility_chunks.count());
    try std.testing.expect(!state.visibility_chunks.contains(0));
    try std.testing.expect(state.visibility_chunks.contains(1));
}

fn appendPrimaryDocWrite(alloc: Allocator, writes: *std.ArrayListUnmanaged(docstore_mod.KVPair), doc_id: []const u8) !void {
    const key = try internal_keys.documentKeyAlloc(alloc, doc_id);
    var key_owned = true;
    errdefer if (key_owned) alloc.free(key);
    const value = try alloc.dupe(u8, "{}");
    var value_owned = true;
    errdefer if (value_owned) alloc.free(value);
    try writes.append(alloc, .{ .key = key, .value = value });
    key_owned = false;
    value_owned = false;
}

fn freeIdentityWrites(alloc: Allocator, writes: *std.ArrayListUnmanaged(docstore_mod.KVPair)) void {
    for (writes.items) |item| {
        alloc.free(@constCast(item.key));
        alloc.free(@constCast(item.value));
    }
    writes.deinit(alloc);
}

const OrdinalBatchFixtureTxn = struct {
    keys: []const []const u8,
    values: []const [4]u8,
    pub fn getManySorted(self: *@This(), read_keys: []const []const u8, outputs: []?[]const u8) !void {
        for (read_keys, outputs, 0..) |key, *output, i| {
            if (i > 0) try std.testing.expect(std.mem.order(u8, read_keys[i - 1], key) != .gt);
            var found = false;
            for (self.keys, self.values) |expected, *value| {
                if (std.mem.eql(u8, expected, key)) {
                    output.* = if (std.mem.readInt(u32, value, .big) == 8) null else value;
                    found = true;
                    break;
                }
            }
            try std.testing.expect(found);
        }
    }
};

fn ordinalBatchLookupFailureSweep(alloc: Allocator, txn: *OrdinalBatchFixtureTxn, ids: []const []const u8) !void {
    const ordinals = try lookupOrdinalsTxnAlloc(alloc, txn, ids);
    defer alloc.free(ordinals);
    for (ordinals, 0..) |ordinal, i| {
        const id = (ids.len - 1 - i) % 31;
        try std.testing.expectEqual(if (id == 7) @as(?DocOrdinal, null) else @as(?DocOrdinal, @intCast(id + 1)), ordinal);
    }
}

test "ordinal batch lookup pools escaped keys and releases partial construction on every failure" {
    const alloc = std.testing.allocator;
    const count = 160;
    var names: [count][512]u8 = undefined;
    var ids: [count][]const u8 = undefined;
    var keys: [count][]const u8 = undefined;
    var values: [count][4]u8 = undefined;
    var initialized: usize = 0;
    defer for (keys[0..initialized]) |key| alloc.free(key);
    for (&names, &ids, &keys, &values, 0..) |*name, *id, *key, *value, i| {
        @memset(name, 'x');
        const number = (count - 1 - i) % 31;
        _ = try std.fmt.bufPrint(name[0..8], "{d:0>8}", .{number});
        name[20] = 0;
        id.* = name;
        key.* = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, id.*);
        initialized += 1;
        std.mem.writeInt(u32, value, @intCast(number + 1), .big);
    }
    var txn: OrdinalBatchFixtureTxn = .{ .keys = &keys, .values = &values };
    try std.testing.checkAllAllocationFailures(alloc, ordinalBatchLookupFailureSweep, .{ &txn, @as([]const []const u8, &ids) });
}

test "ordinal batch lookup rejects malformed values and propagates read failure without leaks" {
    const Txn = struct {
        fail: bool = false,
        pub fn getManySorted(self: *@This(), _: []const []const u8, values: []?[]const u8) !void {
            if (self.fail) return error.InjectedReadFailure;
            @memset(values, "bad");
        }
    };
    var txn: Txn = .{};
    try std.testing.expectError(error.InvalidDocIdentity, lookupOrdinalsTxnAlloc(std.testing.allocator, &txn, &.{"a"}));
    txn.fail = true;
    try std.testing.expectError(error.InjectedReadFailure, lookupOrdinalsTxnAlloc(std.testing.allocator, &txn, &.{"a"}));
    const empty = try lookupOrdinalsTxnAlloc(std.testing.allocator, &txn, &.{});
    defer std.testing.allocator.free(empty);
    try std.testing.expectEqual(@as(usize, 0), empty.len);
}

test "ordinal batch lookup scalar uses inline escaped keys and falls back for long IDs" {
    const Txn = struct {
        expected: []const u8,
        raw: []const u8 = &.{ 0, 0, 0, 7 },
        missing: bool = false,
        fn get(self: *@This(), key: []const u8) ![]const u8 {
            try std.testing.expectEqualSlices(u8, self.expected, key);
            if (self.missing) return error.NotFound;
            return self.raw;
        }
    };
    const alloc = std.testing.allocator;
    const short = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, "a\x00b");
    defer alloc.free(short);
    var txn: Txn = .{ .expected = short };
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try std.testing.expectEqual(@as(?DocOrdinal, 7), try lookupOrdinalTxn(failing.allocator(), &txn, "a\x00b"));
    txn.missing = true;
    try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupOrdinalTxn(failing.allocator(), &txn, "a\x00b"));
    txn.missing = false;
    txn.raw = "bad";
    try std.testing.expectError(error.InvalidDocIdentity, lookupOrdinalTxn(failing.allocator(), &txn, "a\x00b"));
    const long = @as([512]u8, @splat(0));
    const expected = try internal_keys.identityDocToOrdinalKeyAlloc(alloc, &long);
    defer alloc.free(expected);
    txn = .{ .expected = expected };
    try std.testing.expectError(error.OutOfMemory, lookupOrdinalTxn(failing.allocator(), &txn, &long));
    try std.testing.expectEqual(@as(?DocOrdinal, 7), try lookupOrdinalTxn(alloc, &txn, &long));
}

test "identity live directory validates repairs and aborts atomically (#1095)" {
    const mem_backend = @import("../mem_backend.zig");
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const namespace = Namespace{ .table_id = 7, .shard_id = 8, .range_id = 9 };
    try writeNamespaceToStore(&store, namespace);
    const live_key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(alloc, "a\x00b");
    defer alloc.free(live_key);
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        _ = try ensureOrdinalForNamespaceTxn(alloc, &txn, namespace, 10, "a\x00b");
        try std.testing.expect(try lookupLiveOrdinalTxn(alloc, &txn, "a\x00b") != null);
    }
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupLiveOrdinalTxn(alloc, &txn, "a\x00b"));
        try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupOrdinalTxn(alloc, &txn, "a\x00b"));
    }
    var ordinal: DocOrdinal = undefined;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        ordinal = (try ensureOrdinalForNamespaceTxn(alloc, &txn, namespace, 10, "a\x00b")).ordinal;
        try txn.commit();
    }
    try validateStoreAlloc(alloc, &store);
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try markDeletedTxn(alloc, &txn, 20, "a\x00b");
        try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupLiveOrdinalTxn(alloc, &txn, "a\x00b"));
    }
    try validateStoreAlloc(alloc, &store);
    try store.putBatch(&.{}, &.{live_key});
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
    var repair_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &repair_writes);
    try appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, namespace, 20, &repair_writes, &.{"a\x00b"}, &.{}, null);
    try store.putBatch(repair_writes.items, &.{});
    try validateStoreAlloc(alloc, &store);
    // A dangling directory row or wrong ordinal must not authorize a query.
    const extra_key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(alloc, "orphan");
    defer alloc.free(extra_key);
    var ordinal_bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &ordinal_bytes, ordinal, .big);
    try store.putBatch(&.{.{ .key = extra_key, .value = &ordinal_bytes }}, &.{});
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
    try store.putBatch(&.{}, &.{extra_key});
    std.mem.writeInt(u32, &ordinal_bytes, ordinal + 1, .big);
    try store.putBatch(&.{.{ .key = live_key, .value = &ordinal_bytes }}, &.{});
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
    var conflicting_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(alloc, &conflicting_writes);
    try std.testing.expectError(error.InvalidDocIdentity, appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, namespace, 20, &conflicting_writes, &.{"a\x00b"}, &.{}, null));
    std.mem.writeInt(u32, &ordinal_bytes, ordinal, .big);
    try store.putBatch(&.{.{ .key = live_key, .value = &ordinal_bytes }}, &.{});
    try validateStoreAlloc(alloc, &store);
    try store.putBatch(&.{}, &.{&internal_keys.identity_live_directory_manifest_key});
    try std.testing.expectError(error.InvalidDocIdentity, loadNamespaceFromStore(&store));
    try std.testing.expectError(error.InvalidDocIdentity, validateStoreAlloc(alloc, &store));
    try store.putBatch(&.{}, &.{live_key});
    try upgradeImportedLiveDirectoryAlloc(alloc, &store, .none);
    try validateStoreAlloc(alloc, &store);
    // An explicitly unsupported marker must never be treated as legacy data.
    try store.put(&internal_keys.identity_live_directory_manifest_key, "unsupported");
    try std.testing.expectError(error.InvalidDocIdentity, upgradeImportedLiveDirectoryAlloc(alloc, &store, .none));
}

test "identity live directory metadata releases allocation failures (#1095)" {
    const Check = struct {
        fn run(alloc: Allocator) !void {
            var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
            defer freeIdentityWrites(alloc, &writes);
            try appendNamespaceWrite(alloc, &writes, default_namespace);
            try appendLiveDocOrdinalWrite(alloc, &writes, "a\x00b", 1);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "namespace loading decodes borrowed bytes before checking the live directory" {
    const expected: Namespace = .{ .table_id = 11, .shard_id = 22, .range_id = 33 };
    const Probe = struct {
        scratch: [@max(24, internal_keys.identity_live_directory_manifest_value.len)]u8 = undefined,
        fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (std.mem.eql(u8, key, &internal_keys.identity_namespace_key)) {
                encodeNamespace(self.scratch[0..24], expected);
                return self.scratch[0..24];
            }
            if (std.mem.eql(u8, key, &internal_keys.identity_live_directory_manifest_key)) {
                const value = internal_keys.identity_live_directory_manifest_value;
                @memcpy(self.scratch[0..value.len], value);
                return self.scratch[0..value.len];
            }
            return error.NotFound;
        }
    };
    var probe: Probe = .{};
    try std.testing.expectEqualDeep(expected, (try loadNamespaceTxn(&probe)).?);
}

test "legacy imported live directory preserves tombstones and releases allocation failures" {
    const Check = struct {
        fn run(alloc: Allocator) !void {
            const backing = std.testing.allocator;
            var backend = @import("../mem_backend.zig").Backend.init(backing, .{});
            defer backend.close();
            var store = try docstore_mod.DocStore.openRuntime(backing, try backend.runtimeStore(backing, .{}));
            defer store.close();
            try writeNamespaceToStore(&store, default_namespace);
            {
                var txn = try store.beginWriteTxn();
                errdefer txn.abort();
                _ = try ensureOrdinalForNamespaceTxn(backing, &txn, default_namespace, 10, "live\x00id");
                _ = try ensureOrdinalForNamespaceTxn(backing, &txn, default_namespace, 10, "deleted");
                try markDeletedTxn(backing, &txn, 20, "deleted");
                try txn.commit();
            }
            const live_key = try internal_keys.identityLiveDocToOrdinalKeyAlloc(backing, "live\x00id");
            defer backing.free(live_key);
            try store.putBatch(&.{}, &.{ live_key, &internal_keys.identity_live_directory_manifest_key });
            try upgradeImportedLiveDirectoryAlloc(alloc, &store, .none);
            try validateStoreAlloc(backing, &store);
            var read = try store.beginProbeTxn();
            defer read.abort();
            try std.testing.expect(try lookupLiveOrdinalTxn(backing, &read, "live\x00id") != null);
            try std.testing.expectEqual(@as(?DocOrdinal, null), try lookupLiveOrdinalTxn(backing, &read, "deleted"));
            const deleted = (try lookupOrdinalTxn(backing, &read, "deleted")).?;
            try std.testing.expectEqual(@as(?u64, 20), (try lookupStateTxn(&read, deleted)).?.deleted_generation);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "namespace reassignment validation failure leaves the committed transaction retired" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();
    try writeNamespaceToStore(&store, default_namespace);
    const replacement: Namespace = .{ .table_id = 11, .shard_id = 22, .range_id = 33 };

    // Force validation to fail after commit, rather than while the write
    // transaction still owns its backend resources.
    try std.testing.expectError(error.InvalidDocIdentity, reassignNamespaceWithMetadataAlloc(
        alloc,
        &store,
        replacement,
        &.{.{ .key = &internal_keys.identity_live_directory_manifest_key, .value = "unsupported" }},
    ));
    {
        var probe = try store.beginProbeTxn();
        defer probe.abort();
        try std.testing.expectEqualDeep(replacement, try decodeNamespace(try probe.get(&internal_keys.identity_namespace_key)));
    }
    // A fresh transaction can repair the marker and validate the committed
    // namespace; error unwinding must not abort the already consumed write.
    try writeNamespaceToStore(&store, replacement);
    try validateStoreAlloc(alloc, &store);
}

test "namespace reassignment initializes an empty owner's live directory atomically" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try std.testing.expectEqual(@as(?Namespace, null), try loadNamespaceFromStore(&store));
    const replacement: Namespace = .{ .table_id = 11, .shard_id = 22, .range_id = 33 };
    try reassignNamespaceAlloc(alloc, &store, replacement);
    try std.testing.expectEqualDeep(replacement, (try loadNamespaceFromStore(&store)).?);
    try validateStoreAlloc(alloc, &store);
}

test "identity namespace reassignment upgrades the legacy header at the same identity" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const namespace: Namespace = .{ .table_id = 11, .shard_id = 22 };
    var encoded: [24]u8 = undefined;
    encodeNamespace(&encoded, namespace);
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        // Install the modern directory marker before introducing the legacy
        // header. Ordinary metadata writes inspect the current namespace.
        try txn.put(&internal_keys.identity_live_directory_manifest_key, internal_keys.identity_live_directory_manifest_value);
        try txn.put(&internal_keys.identity_namespace_key, encoded[0..16]);
        try txn.commit();
    }
    try std.testing.expectEqualDeep(namespace, (try loadNamespaceFromStore(&store)).?);
    try reassignNamespaceAlloc(alloc, &store, namespace);
    var probe = try store.beginProbeTxn();
    defer probe.abort();
    try std.testing.expectEqualSlices(u8, &encoded, try probe.get(&internal_keys.identity_namespace_key));
}

test "controlled live primary scans cancel within each phase and recover without leaks" {
    const mem_backend = @import("../mem_backend.zig");
    var checked_allocator = try @import("antfly_platform").allocator.CheckedTestAllocator.init();
    defer checked_allocator.deinit();
    const a = checked_allocator.allocator();
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const docs = try arena.allocator().alloc([]const u8, 1024);
    for (docs, 0..) |*doc, i| doc.* = try std.fmt.allocPrint(arena.allocator(), "doc:{d}", .{i});
    var writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer freeIdentityWrites(a, &writes);
    try appendBatchIdentityMetadataAlloc(a, &store, 0, 0, 10, &writes, docs, &.{}, null);
    for (docs) |doc| try appendPrimaryDocWrite(a, &writes, doc);
    try store.putBatchWithReplay(null, writes.items, &.{}, null);
    const Cancel = struct {
        remaining: usize,
        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.remaining == 0) return error.Canceled;
            self.remaining -= 1;
        }
    };
    // Entry + four checks per 1024-row scan: interrupt states, doc mapping,
    // then primary rows after partial output allocation respectively.
    for ([_]usize{ 2, 6, 10 }) |budget| {
        var cancel: Cancel = .{ .remaining = budget };
        try std.testing.expectError(error.Canceled, visiblePrimaryDocSetIfCompleteFromStoreAllocControlled(a, &store, 10, .{
            .cancellation = .{ .ptr = &cancel, .check_fn = Cancel.check },
        }));
        try std.testing.expectEqual(@as(usize, 0), cancel.remaining);
    }
    try std.testing.expectError(error.Timeout, visiblePrimaryDocSetIfCompleteFromStoreAllocControlled(a, &store, 10, .{ .deadline_ns = 0 }));
    var result = (try visiblePrimaryDocSetIfCompleteFromStoreAllocControlled(a, &store, 10, .{})).?;
    defer result.deinit(a);
    try std.testing.expectEqual(@as(?usize, docs.len), result.estimatedCardinality());
}

test "visibility chunk writes transfer allocated bytes once" {
    const Fixture = struct {
        fn run(a: Allocator, deleted: bool) !void {
            var chunk: VisibilityChunk = .{};
            defer chunk.deinit(a);
            try chunk.put(a, 1, .{ .canonical_doc_id = 1, .created_generation = 1, .deleted_generation = if (deleted) 2 else null });
            var writes: std.ArrayListUnmanaged(docstore_mod.KVPair) = .empty;
            defer freeIdentityWrites(a, &writes);
            var deletes: std.ArrayListUnmanaged([]u8) = .empty;
            defer {
                for (deletes.items) |key| a.free(key);
                deletes.deinit(a);
            }
            try appendVisibilityChunkWrite(a, &writes, &deletes, 0, &chunk);
            try std.testing.expectEqual(@as(usize, if (deleted) 2 else 1), writes.items.len);
            try std.testing.expectEqual(@as(usize, if (deleted) 0 else 1), deletes.items.len);
        }
    };
    for ([_]bool{ false, true }) |deleted| try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{deleted});
}
