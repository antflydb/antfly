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

//! Local document materialization and owned result collection. Callers retain
//! storage/catalog fences; these functions borrow stores and managers only.
const std = @import("std");
const Allocator = std.mem.Allocator;
const types = @import("types.zig");
const mapper = @import("document_mapper.zig");
const docstore_mod = @import("../docstore.zig");
const derived_types = @import("derived/derived_types.zig");
const index_manager_mod = @import("catalog/index_manager.zig");
const internal_keys = @import("../internal_keys.zig");
const relational_store = @import("relational/rows/store.zig");
const doc_identity = @import("doc_identity.zig");
const lookup_key_scratch = @import("lookup_key_scratch.zig");
const document_read_scratch = @import("document_read_scratch.zig");
fn monotonicTimeNs() u64 {
    return @import("antfly_platform").time.monotonicNs();
}
pub const OwnedBatchWrites = struct {
    alloc: Allocator,
    items: []types.BatchWrite = &.{},
    missing_required: usize = 0,

    pub fn deinit(self: *@This()) void {
        for (self.items) |item| self.alloc.free(@constCast(item.value));
        if (self.items.len > 0) self.alloc.free(self.items);
        self.* = undefined;
    }
};

pub const CollectDocumentWritesProfile = struct {
    scan_ns: u64 = 0,
    sort_ns: u64 = 0,
    read_ns: u64 = 0,
    materialize_ns: u64 = 0,
    input_documents: usize = 0,
    pending_documents: usize = 0,
    output_writes: usize = 0,
    missing_required: usize = 0,
    inline_hits: usize = 0,
    store_hits: usize = 0,
};

pub const CollectTextDocumentWritesOptions = struct {
    publication_context: ?index_manager_mod.TextPublicationContext = null,
    /// Only positioned, key-only replay can split without renumbering.
    /// Stop after crossing this many retained unit bytes (one large unit
    /// always makes progress). Ordinary rows keep their original batching.
    unit_page_bytes: ?usize = null,
    prefer_inline_when_store_tip_matches_sequence: ?u64 = null,
    relational_base_rows: bool = false,
};

pub const CollectDocumentWritesOptions = struct {
    prefer_inline_when_store_tip_matches_sequence: ?u64 = null,
    prefer_available_inline_values: bool = false,
    skip_doc_keys: ?*const std.StringHashMapUnmanaged(void) = null,
    relational_base_rows: bool = false,
};

pub const CollectedTextDocumentWrites = struct {
    alloc: Allocator,
    consumed: usize = 0,
    docs: std.ArrayListUnmanaged(mapper.MapperDoc) = .empty,
    owned_values: std.ArrayListUnmanaged([]u8) = .empty,
    // Exact-size batch ownership for ordinary store-backed JSON. Slices in
    // docs remain stable after the read transaction and this result move.
    document_bytes: []u8 = &.{},
    materialized_documents: std.ArrayListUnmanaged(index_manager_mod.IndexManager.MaterializedStoredDocument) = .empty,
    missing_required: usize = 0,

    pub fn deinit(self: *@This()) void {
        for (self.materialized_documents.items) |*doc| doc.deinit(self.alloc);
        self.materialized_documents.deinit(self.alloc);
        for (self.owned_values.items) |value| self.alloc.free(value);
        self.owned_values.deinit(self.alloc);
        self.alloc.free(self.document_bytes);
        self.docs.deinit(self.alloc);
        self.* = undefined;
    }
};

pub fn collectDocumentWrites(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    documents: []const derived_types.DerivedDocument,
    byte_range: types.ByteRange,
) !OwnedBatchWrites {
    return try collectDocumentWritesProfiled(alloc, store, null, documents, byte_range, .{}, null);
}

pub fn availableDocumentValueCount(pending: anytype, values: []const ?[]const u8, has_inline: bool) usize {
    var count: usize = 0;
    for (values) |value| count += @intFromBool(value != null);
    if (has_inline) {
        for (pending, values) |item, value| {
            count += @intFromBool(value == null and item.inline_value != null);
        }
    }
    return count;
}

pub fn collectDocumentWritesProfiled(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    index_manager: ?*index_manager_mod.IndexManager,
    documents: []const derived_types.DerivedDocument,
    byte_range: types.ByteRange,
    opts: CollectDocumentWritesOptions,
    profile: ?*CollectDocumentWritesProfile,
) !OwnedBatchWrites {
    const PendingDocumentWrite = struct {
        doc_key: []const u8,
        store_key: []const u8,
        inline_value: ?[]const u8,
    };

    var lookup_keys = lookup_key_scratch.Scratch.init(alloc, documents.len);
    defer lookup_keys.deinit();
    // Temporary descriptors cannot escape the synchronous read/apply below.
    var descriptor_buffer_storage: [4096]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var descriptor_buffer: std.heap.BufferFirstAllocator = .init(&descriptor_buffer_storage, alloc);
    const descriptor_alloc = descriptor_buffer.allocator();
    var pending = std.ArrayListUnmanaged(PendingDocumentWrite).empty;
    defer {
        pending.deinit(descriptor_alloc);
    }
    // A bounded small batch fits entirely on the stack. Reserve once so
    // append does not repeatedly enter the capacity-growth path. Larger
    // batches keep lazy growth proportional to the selected documents.
    if (documents.len <= 64) {
        comptime std.debug.assert(64 * @sizeOf(PendingDocumentWrite) <= 4096);
        try pending.ensureTotalCapacityPrecise(descriptor_alloc, documents.len);
    }

    var has_pending_inline = false;
    var writes = std.ArrayListUnmanaged(types.BatchWrite).empty;
    errdefer {
        for (writes.items) |item| alloc.free(@constCast(item.value));
        writes.deinit(alloc);
    }

    var txn = try store.beginProbeTxn();
    defer txn.abort();
    var missing_required: usize = 0;
    const trust_inline = opts.prefer_available_inline_values or
        if (opts.prefer_inline_when_store_tip_matches_sequence) |sequence|
            store.nextReplaySequence(sequence + 1) == sequence + 1
        else
            false;

    if (profile) |p| p.input_documents = documents.len;
    const scan_start_ns = if (profile != null) monotonicTimeNs() else 0;
    for (documents) |doc| {
        if (doc.action != .upsert) continue;
        if (!replayDocumentKeyInRange(byte_range, doc.key)) continue;
        if (opts.skip_doc_keys) |skip_doc_keys| {
            if (skip_doc_keys.contains(doc.key)) continue;
        }
        if (trust_inline and doc.cleaned_value != null) {
            const owned_value = try alloc.dupe(u8, doc.cleaned_value.?);
            writes.append(alloc, .{
                .key = doc.key,
                .value = owned_value,
            }) catch |err| {
                alloc.free(owned_value);
                return err;
            };
            if (profile) |p| p.inline_hits += 1;
            continue;
        }
        try pending.append(descriptor_alloc, .{
            .doc_key = doc.key,
            .store_key = try lookup_keys.key(doc.key, opts.relational_base_rows),
            .inline_value = doc.cleaned_value,
        });
        has_pending_inline = has_pending_inline or doc.cleaned_value != null;
    }
    if (profile) |p| {
        p.scan_ns = monotonicTimeNs() - scan_start_ns;
        p.pending_documents = pending.items.len;
        p.output_writes = writes.items.len;
    }

    if (pending.items.len == 0) {
        return .{
            .alloc = alloc,
            .items = try writes.toOwnedSlice(alloc),
        };
    }

    const SortContext = struct {};
    const sort_start_ns = if (profile != null) monotonicTimeNs() else 0;
    std.mem.sort(PendingDocumentWrite, pending.items, SortContext{}, struct {
        fn lessThan(_: SortContext, lhs: PendingDocumentWrite, rhs: PendingDocumentWrite) bool {
            return std.mem.order(u8, lhs.store_key, rhs.store_key) == .lt;
        }
    }.lessThan);
    if (profile) |p| p.sort_ns = monotonicTimeNs() - sort_start_ns;

    var read_scratch = try document_read_scratch.Scratch.init(descriptor_alloc, pending.items.len);
    defer read_scratch.deinit();
    const read_keys = read_scratch.keys;
    const read_values = read_scratch.values;

    for (pending.items, 0..) |item, i| {
        read_keys[i] = item.store_key;
    }
    const read_start_ns = if (profile != null) monotonicTimeNs() else 0;
    try txn.getManySorted(read_keys, read_values);
    var members = @import("artifact_chunk_generation.zig").MemberReader.init(alloc);
    defer members.deinit();
    for (read_keys, read_values) |key, *value| value.* = try members.override(&txn, key, value.*);
    if (profile) |p| p.read_ns = monotonicTimeNs() - read_start_ns;

    const available_values = availableDocumentValueCount(pending.items, read_values, has_pending_inline);
    try writes.ensureTotalCapacityPrecise(alloc, try std.math.add(usize, writes.items.len, available_values));

    const materialize_start_ns = if (profile != null) monotonicTimeNs() else 0;
    for (pending.items, 0..) |item, i| {
        if (read_values[i] == null and try replayDocumentIsDurablyDeleted(alloc, &txn, item.doc_key)) continue;
        const value = if (read_values[i]) |store_value| blk: {
            if (profile) |p| p.store_hits += 1;
            break :blk store_value;
        } else if (item.inline_value) |inline_value| blk: {
            if (profile) |p| p.inline_hits += 1;
            break :blk inline_value;
        } else {
            missing_required += 1;
            continue;
        };
        const owned_value = if (read_values[i] != null)
            if (index_manager) |manager|
                try manager.materializeStoredValueAlloc(alloc, item.store_key, value)
            else
                try relational_store.materializeStoredValueAlloc(alloc, item.store_key, value)
        else
            try alloc.dupe(u8, value);
        writes.append(alloc, .{
            .key = item.doc_key,
            .value = owned_value,
        }) catch |err| {
            alloc.free(owned_value);
            return err;
        };
    }
    if (profile) |p| {
        p.materialize_ns = monotonicTimeNs() - materialize_start_ns;
        p.output_writes = writes.items.len;
        p.missing_required = missing_required;
    }

    return .{
        .alloc = alloc,
        .items = try writes.toOwnedSlice(alloc),
        .missing_required = missing_required,
    };
}

pub fn ordinaryTextDocument(doc_key: []const u8, store_key: []const u8) bool {
    return !internal_keys.isInternalUserKey(doc_key) and !internal_keys.isRelationalRowKey(store_key);
}

pub fn collectTextDocumentWritesForIndex(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    index_manager: *index_manager_mod.IndexManager,
    documents: []const derived_types.DerivedDocument,
    index_name: []const u8,
    chunk_backed: bool,
    byte_range: types.ByteRange,
    opts: CollectTextDocumentWritesOptions,
) !CollectedTextDocumentWrites {
    const PendingTextWrite = struct {
        doc_key: []const u8,
        store_key: []const u8,
        inline_value: ?[]const u8,
    };

    var lookup_keys = lookup_key_scratch.Scratch.init(alloc, documents.len);
    defer lookup_keys.deinit();
    // Temporary descriptors cannot escape the synchronous read/apply below.
    var descriptor_buffer_storage: [4096]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var descriptor_buffer: std.heap.BufferFirstAllocator = .init(&descriptor_buffer_storage, alloc);
    const descriptor_alloc = descriptor_buffer.allocator();
    var pending = std.ArrayListUnmanaged(PendingTextWrite).empty;
    defer {
        pending.deinit(descriptor_alloc);
    }
    // A bounded small batch fits entirely on the stack. Reserve once so
    // append does not repeatedly enter the capacity-growth path. Larger
    // batches keep lazy growth proportional to the selected documents.
    if (documents.len <= 64) {
        comptime std.debug.assert(64 * @sizeOf(PendingTextWrite) <= 4096);
        try pending.ensureTotalCapacityPrecise(descriptor_alloc, documents.len);
    }

    var has_pending_inline = false;
    var txn: docstore_mod.DocStore.Txn = undefined;
    var opened = false;
    defer if (opened) txn.abort();
    var units: UnitCursor = .{};
    defer units.close();
    var result = CollectedTextDocumentWrites{ .alloc = alloc, .consumed = documents.len };
    errdefer result.deinit();
    var schema_views = index_manager_mod.IndexManager.SchemaViewSet.init(index_manager);
    defer schema_views.deinit();

    const trust_inline = if (opts.prefer_inline_when_store_tip_matches_sequence) |sequence|
        store.nextReplaySequence(sequence + 1) == sequence + 1
    else
        false;
    const active_schema_version = index_manager.activeSchemaVersion();
    const active_write_plan_generation = index_manager.writePlanGeneration();

    for (documents, 0..) |doc, offset| {
        if (doc.action != .upsert) continue;
        if (!replayDocumentKeyInRange(byte_range, doc.key)) continue;
        if (!documentTargetsTextIndex(doc, index_name, chunk_backed)) continue;
        const unit = internal_keys.isDocumentUnitArtifactRecordKey(doc.key);
        if (unit and !chunk_backed) continue;
        if (trust_inline and doc.cleaned_value != null) {
            const projected = try textualAssetFullTextProjectionAlloc(
                alloc,
                index_manager,
                doc.key,
                doc.cleaned_value.?,
            );
            if (projected) |value| result.owned_values.append(alloc, value) catch |err| {
                alloc.free(value);
                return err;
            };
            try result.docs.append(alloc, .{
                .key = doc.key,
                .value = projected orelse doc.cleaned_value.?,
            });
            continue;
        }
        if (trust_inline and doc.prepared_text_root != null and
            active_schema_version != null and
            active_schema_version.? == doc.prepared_schema_version and
            active_write_plan_generation == doc.prepared_write_plan_generation)
        {
            try result.docs.append(alloc, .{
                .key = doc.key,
                .value = "",
                .source_bytes = doc.prepared_text_source_bytes,
                .root = doc.prepared_text_root,
            });
            continue;
        }
        if (unit) {
            // Head, name index and payload must come from one snapshot.
            // Consume in journal order, before sorting other keys for I/O.
            if (!opened) {
                txn = try store.beginReadTxnWithBlockCacheAdmission(.transient);
                opened = true;
            }
            if (try units.collect(alloc, &txn, index_manager, index_name, opts, doc.key, &result)) {
                if (opts.unit_page_bytes) |limit| if (units.bytes >= limit or units.count >= 1024) {
                    result.consumed = offset + 1;
                    break;
                };
                continue;
            }
        }
        try pending.append(descriptor_alloc, .{
            .doc_key = doc.key,
            .store_key = try lookup_keys.key(doc.key, opts.relational_base_rows),
            .inline_value = doc.cleaned_value,
        });
        has_pending_inline = has_pending_inline or doc.cleaned_value != null;
    }

    if (pending.items.len == 0) return result;
    units.close();
    const has_units = opened;
    if (!opened) {
        txn = try store.beginProbeTxn();
        opened = true;
    }
    const SortContext = struct {};
    std.mem.sort(PendingTextWrite, pending.items, SortContext{}, struct {
        fn lessThan(_: SortContext, lhs: PendingTextWrite, rhs: PendingTextWrite) bool {
            return std.mem.order(u8, lhs.store_key, rhs.store_key) == .lt;
        }
    }.lessThan);

    var read_scratch = try document_read_scratch.Scratch.init(descriptor_alloc, pending.items.len);
    defer read_scratch.deinit();
    const read_keys = read_scratch.keys;
    const read_values = read_scratch.values;

    for (pending.items, 0..) |item, i| {
        read_keys[i] = item.store_key;
    }
    try txn.getManySorted(read_keys, read_values);
    var members = @import("artifact_chunk_generation.zig").MemberReader.init(alloc);
    defer members.deinit();
    for (read_keys, read_values) |key, *value| {
        if (!has_units or !internal_keys.isDocumentUnitArtifactRecordKey(key)) value.* = try members.override(&txn, key, value.*);
    }

    const available_values = availableDocumentValueCount(pending.items, read_values, has_pending_inline);
    try result.docs.ensureTotalCapacityPrecise(alloc, try std.math.add(usize, result.docs.items.len, available_values));

    // Read-transaction bytes cannot escape. Homogeneous ordinary batches
    // share one exact-size slab. Mixed/internal batches keep lazy per-value
    // ownership: the slab saved allocations there but regressed smp timings.
    const document_bytes_len: ?usize = sizing: {
        var bytes: usize = 0;
        for (pending.items, read_values) |item, visible| {
            if (!ordinaryTextDocument(item.doc_key, item.store_key)) break :sizing null;
            if (visible) |value| bytes = try std.math.add(usize, bytes, value.len);
        }
        break :sizing bytes;
    };
    if (document_bytes_len) |bytes| {
        if (bytes != 0) result.document_bytes = try alloc.alloc(u8, bytes);
    } else if (pending.items.len >= 16 and pending.items.len <= 256) {
        // Preserve the existing bounded reservation for public relational
        // rows. Sorted mixed/internal batches normally exit on the first key.
        const ordinary_rows = count: {
            var rows: usize = 0;
            for (pending.items, read_values) |candidate, visible| {
                if (internal_keys.isInternalUserKey(candidate.doc_key)) break :count 0;
                if (visible != null) rows += 1;
            }
            break :count rows;
        };
        if (ordinary_rows >= 16)
            try result.materialized_documents.ensureTotalCapacityPrecise(alloc, ordinary_rows);
    }
    var document_bytes_offset: usize = 0;

    for (pending.items, 0..) |item, i| {
        if (read_values[i] == null and try replayDocumentIsDurablyDeleted(alloc, &txn, item.doc_key)) continue;
        const value = read_values[i] orelse item.inline_value orelse {
            result.missing_required += 1;
            continue;
        };
        const projected = try textualAssetFullTextProjectionAlloc(
            alloc,
            index_manager,
            item.doc_key,
            value,
        );
        if (projected) |owned| {
            result.owned_values.append(alloc, owned) catch |err| {
                alloc.free(owned);
                return err;
            };
            try result.docs.append(alloc, .{ .key = item.doc_key, .value = owned });
            continue;
        }

        // An inline replay fallback is already a JSON API representation. Only
        // store-backed relational rows carry AROW bytes and require ordinal-
        // native materialization through the pinned schema-view set.
        if (read_values[i] == null) {
            try result.docs.append(alloc, .{ .key = item.doc_key, .value = value });
            continue;
        }

        if (document_bytes_len != null) {
            const owned = result.document_bytes[document_bytes_offset..][0..value.len];
            @memcpy(owned, value);
            document_bytes_offset += value.len;
            try result.docs.append(alloc, .{ .key = item.doc_key, .value = owned, .source_bytes = owned.len });
            continue;
        }

        var materialized = try index_manager.materializeStoredDocumentWithSchemaViewsAlloc(
            alloc,
            item.store_key,
            value,
            &schema_views,
        );
        result.materialized_documents.append(alloc, materialized) catch |err| {
            materialized.deinit(alloc);
            return err;
        };
        const stable = &result.materialized_documents.items[result.materialized_documents.items.len - 1];
        result.docs.append(alloc, .{
            .key = item.doc_key,
            .value = stable.value,
            .source_bytes = stable.retainedBytes(),
            .root = stable.root,
            .root_arena = stable.root_arena,
        }) catch |err| {
            var removed = result.materialized_documents.pop().?;
            removed.deinit(alloc);
            return err;
        };
    }

    return result;
}

/// A journal lane spans multiple producers. Resolve each consecutive
/// directory once and skip non-consumers without loading their pages.
const UnitCursor = struct {
    prefix: []const u8 = "",
    reader: ?@import("artifact_extraction_generation.zig").UnitReader = null,
    physical: ?PhysicalMembership = null,
    bytes: usize = 0,
    count: usize = 0,

    fn close(self: *@This()) void {
        if (self.reader) |*reader| reader.deinit();
        if (self.physical) |*physical| physical.arena.deinit();
        self.physical = null;
        self.reader = null;
        self.prefix = "";
    }

    fn select(self: *@This(), alloc: Allocator, txn: *docstore_mod.DocStore.Txn, manager: *index_manager_mod.IndexManager, index_name: []const u8, context: ?index_manager_mod.TextPublicationContext, key: []const u8) !void {
        self.close();
        var ref = (try @import("artifact_ids.zig").decodeArtifactRefAlloc(alloc, key)) orelse return error.InvalidInternalUserKey;
        defer ref.deinit(alloc);
        self.prefix = key[0..internal_keys.documentUnitIdOffset(ref.document_id, "asset", ref.name)];
        if (context) |snapshot| {
            manager.catalog_mutex.lockShared();
            defer manager.catalog_mutex.unlockShared();
            if (!try manager.textPublicationContextConsumesKeyAssumeCatalogLocked(index_name, snapshot, key)) return;
        }
        self.reader = try @import("artifact_extraction_generation.zig").UnitReader.open(alloc, txn, ref.document_id, ref.name);
        const reader = &self.reader.?;
        switch (try reader.bindPublished(ref.document_id, ref.name)) {
            .current => {},
            .retired => {
                // A primary deletion retires the public manifest before GC.
                reader.deinit();
                self.reader = null;
            },
            .seed => {
                // The old head can hide physical rows outside the new
                // inventory. Filter those even when a point read succeeds.
                self.physical = try PhysicalMembership.open(reader.scratch.child_allocator, try reader.nextPage(), self.prefix, key);
                if (self.physical.?.names == null) return error.InvalidDocumentExtractionState;
            },
        }
    }

    fn collect(self: *@This(), alloc: Allocator, txn: *docstore_mod.DocStore.Txn, manager: *index_manager_mod.IndexManager, index_name: []const u8, opts: CollectTextDocumentWritesOptions, key: []const u8, result: *CollectedTextDocumentWrites) !bool {
        if (self.prefix.len == 0 or !std.mem.startsWith(u8, key, self.prefix))
            try self.select(alloc, txn, manager, index_name, opts.publication_context, key);
        const reader = if (self.reader) |*r| r else return true;
        // Preserve the sorted multi-get and inline fallback for legacy
        // materialized batches. Positioned replay also bounds physical
        // units if a new synchronous seed has replaced a selected head.
        if (self.physical) |physical| {
            if (physical.retired(key)) return true;
        } else if (reader.selected == null and opts.unit_page_bytes == null) return false;
        const page = try reader.nextPage();
        const encoded = key[self.prefix.len .. key.len - 2];
        const id = (try internal_keys.decodeBodyView(encoded)) orelse try internal_keys.decodeBodyAlloc(page.alloc, encoded);
        const raw = (try page.get(key, id)) orelse {
            // An absent name in an immutable directory is a retirement.
            // A missing payload for a present name fails inside get().
            if (reader.selected == null) {
                if (self.physical == null) self.physical = try PhysicalMembership.open(reader.scratch.child_allocator, page, self.prefix, key);
                if (!self.physical.?.retired(key)) result.missing_required += 1;
            }
            return true;
        };
        try result.owned_values.ensureUnusedCapacity(alloc, 1);
        const value = try alloc.dupe(u8, raw);
        result.owned_values.appendAssumeCapacity(value);
        try result.docs.append(alloc, .{ .key = key, .value = value, .source_bytes = value.len });
        self.bytes +|= raw.len;
        self.count += 1;
        return true;
    }
};

/// An earlier journal window may see a newer physical seed before it
/// reaches the replacement's deletes. On a miss or when a prior head
/// still hides physical rows, authenticate that directory once in the
/// same snapshot and retain just its member names.
/// A missing member payload or an incomplete publication must still wait.
const PhysicalMembership = struct {
    const Names = std.StringHashMapUnmanaged(void);
    arena: std.heap.ArenaAllocator,
    names: ?Names,

    fn open(alloc: Allocator, page: @import("artifact_extraction_generation.zig").UnitReader.Page, prefix: []const u8, key: []const u8) !@This() {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const names = load(arena.allocator(), page, prefix, key) catch |err| switch (err) {
            error.NotFound, error.InvalidDocumentExtractionState, error.InvalidDocumentExtractionManifest => null,
            else => return err,
        };
        return .{ .arena = arena, .names = names };
    }

    fn retired(self: *const @This(), key: []const u8) bool {
        return !(self.names orelse return false).contains(key);
    }

    fn load(owned: Allocator, page: @import("artifact_extraction_generation.zig").UnitReader.Page, prefix: []const u8, key: []const u8) !?Names {
        const completion = @import("enrichment/document_extraction_completion.zig");
        const navigation = @import("../hierarchy_navigation.zig");
        const a = page.alloc;
        const ref = (try @import("artifact_ids.zig").decodeArtifactRefAlloc(a, key)) orelse return error.InvalidInternalUserKey;
        const doc = ref.document_id;
        if (try doc_identity.lookupOrdinalTxn(a, page.scope, doc)) |ordinal| {
            if (try doc_identity.lookupStateTxn(page.scope, ordinal)) |state| if (!state.isLive()) return Names.empty;
        }
        const manifest = try completion.parseHeader(a, try page.scope.get(prefix[0 .. prefix.len - 1]));
        defer manifest.deinit();
        const h = &manifest.value;
        if (h.generation == 0 or h.mergeState() != .complete or !std.mem.eql(u8, h._parent_doc_key, doc) or
            !std.mem.eql(u8, h._artifact_name, ref.name) or h.source_fingerprint.len == 0) return null;
        const raw = try page.scope.get(try internal_keys.assetStateKeyAlloc(a, doc, ref.name));
        const state = std.json.parseFromSliceLeaky(struct {
            fingerprint: []const u8,
            unit_descriptors: []const @import("execution_resources.zig").DocumentExtractionUnitDescriptor,
        }, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        const count = std.math.cast(u32, h.unit_count) orelse return null;
        if (count != state.unit_descriptors.len or !std.mem.eql(u8, h.source_fingerprint, state.fingerprint)) return null;
        const summary = try page.scope.get(try internal_keys.documentUnitNavigationSummaryKeyAlloc(a, doc, ref.name));
        const digest = try navigation.artifactDigestAlloc(a, state.unit_descriptors);
        if (!try navigation.summaryMatches(a, summary, h.generation, digest, navigation.blockCount(count), count)) return null;

        var names: Names = .empty;
        try names.ensureTotalCapacity(owned, count);
        for (state.unit_descriptors) |unit| {
            try @import("execution_resources.zig").DocumentExtractionPreviousState.checkUnitKey(prefix, unit.key, unit.key);
            names.putAssumeCapacity(try owned.dupe(u8, unit.key), {});
        }
        if (names.count() != count) return null;
        return names;
    }
};

pub fn replayDocumentKeyInRange(byte_range: types.ByteRange, key: []const u8) bool {
    return internal_keys.isInternalUserKey(key) or byte_range.contains(key);
}

pub fn replayDocumentIsDurablyDeleted(alloc: Allocator, txn: anytype, doc_key: []const u8) !bool {
    // Derived documents can be chunk/unit keys. Their liveness belongs to
    // the primary parent, not to an identity named by the encoded artifact.
    const parent = try internal_keys.decodeDocumentComponentAlloc(alloc, doc_key);
    defer if (parent) |key| alloc.free(key);
    const source = parent orelse doc_key;
    if (try doc_identity.lookupOrdinalTxn(alloc, txn, source)) |ordinal| {
        if (try doc_identity.lookupStateTxn(txn, ordinal)) |state| {
            if (!state.isLive()) return true;
        }
    }
    if (internal_keys.isDocumentUnitArtifactRecordKey(doc_key)) {
        var input = try @import("artifact_extraction_generation.zig").captureInput(alloc, txn, doc_key);
        defer input.deinit();
        return input.head_value != null and input.value == null;
    }
    // A newer immutable chunk head certifies absence beyond its cardinality.
    // Missing rows INSIDE the head still fail as corruption; an absent head
    // alone is never evidence that an unresolved producer input was retired.
    if (internal_keys.isChunkArtifactRecordKey(internal_keys.mediaWindowParent(doc_key))) {
        var input = try @import("artifact_chunk_generation.zig").captureInput(alloc, txn, doc_key);
        defer input.deinit();
        return input.head_value != null and input.value == null;
    }
    return false;
}

pub fn textualAssetFullTextProjectionAlloc(
    alloc: Allocator,
    index_manager: *index_manager_mod.IndexManager,
    key: []const u8,
    raw: []const u8,
) !?[]u8 {
    const name_body = internal_keys.assetArtifactNameBody(key) orelse return null;
    var name_buffer_storage: [256]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var name_buffer: std.heap.BufferFirstAllocator = .init(&name_buffer_storage, alloc);
    const name_alloc = name_buffer.allocator();
    var name_scratch = std.ArrayListUnmanaged(u8).empty;
    defer name_scratch.deinit(name_alloc);
    const name = (try internal_keys.decodeBodyView(name_body)) orelse blk: {
        // Reserve once so short escaped names fit the bounded stack buffer.
        // Longer names fall back to the caller's accounted allocator.
        try name_scratch.ensureTotalCapacityPrecise(name_alloc, name_body.len);
        break :blk try internal_keys.decodeBodyIntoList(&name_scratch, name_alloc, name_body);
    };
    const enrichment = index_manager.getEnrichment(.asset, name) orelse return null;
    // The lookup borrows its name only for the call; release spill storage
    // before allocating the projected value.
    name_scratch.clearAndFree(name_alloc);
    if (assetContentTypeIsJson(enrichment.content_type)) return null;

    const field = if (enrichment.source_field.len > 0) enrichment.source_field else "text";
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    try appendJsonString(alloc, &out, field);
    try out.append(alloc, ':');
    try appendJsonString(alloc, &out, raw);
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn documentTargetsTextIndex(doc: derived_types.DerivedDocument, index_name: []const u8, is_chunk_index: bool) bool {
    for (doc.targets) |target| {
        if (target.kind != .full_text) continue;
        if (std.mem.eql(u8, target.index_name, index_name)) return true;
        if (!is_chunk_index and std.mem.eql(u8, target.index_name, "*")) return true;
    }
    return false;
}

pub fn assetContentTypeIsJson(content_type: []const u8) bool {
    const media_type = std.mem.trim(u8, if (std.mem.indexOfScalar(u8, content_type, ';')) |semi| content_type[0..semi] else content_type, &std.ascii.whitespace);
    return std.mem.eql(u8, media_type, "application/json") or std.mem.endsWith(u8, media_type, "+json");
}

pub fn appendJsonString(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    // Transfer the existing output buffer to the writer and restore ownership
    // on every exit, including a partially written string after allocation failure.
    var writer = std.Io.Writer.Allocating.fromArrayList(alloc, out);
    defer out.* = writer.toArrayList();
    writer.writer.print("{f}", .{std.json.fmt(value, .{})}) catch return error.OutOfMemory;
}

fn documentCollectorFailureSweep(alloc: Allocator, store: *docstore_mod.DocStore, documents: []const derived_types.DerivedDocument, inline_values: bool) !void {
    var writes = try collectDocumentWritesProfiled(alloc, store, null, documents, .{ .start = "", .end = "" }, .{ .prefer_available_inline_values = inline_values }, null);
    defer writes.deinit();
    try std.testing.expectEqual(documents.len, writes.items.len);
    for (writes.items) |write| try std.testing.expectEqualStrings("{\"title\":\"value\"}", write.value);
}

test "document collectors release owned values and pooled read scratch on allocation failures" {
    const alloc = std.testing.allocator;
    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var names: [80][96]u8 = undefined;
    var docs: [80]derived_types.DerivedDocument = undefined;
    for (&names, &docs, 0..) |*name, *doc, i| {
        @memset(name, 'x');
        _ = try std.fmt.bufPrint(name[0..8], "{d:0>8}", .{i});
        doc.* = .{ .key = name, .action = .upsert, .cleaned_value = "{\"title\":\"value\"}" };
    }
    const stored_key = try replayDocumentStoreKeyAlloc(alloc, docs[0].key, false);
    defer alloc.free(stored_key);
    try store.putBatch(&.{.{ .key = stored_key, .value = docs[0].cleaned_value.? }}, &.{});
    for ([_]bool{ false, true }) |inline_values|
        try std.testing.checkAllAllocationFailures(alloc, documentCollectorFailureSweep, .{ &store, @as([]const derived_types.DerivedDocument, &docs), inline_values });
}

pub fn replayDocumentStoreKeyAlloc(alloc: Allocator, key: []const u8, relational_base_rows: bool) ![]u8 {
    return if (internal_keys.isInternalUserKey(key))
        try alloc.dupe(u8, key)
    else if (relational_base_rows)
        try relational_store.keyAlloc(alloc, key)
    else
        try internal_keys.documentKeyAlloc(alloc, key);
}

const mem_backend_mod = @import("../mem_backend.zig");
