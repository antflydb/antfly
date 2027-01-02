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

//! Cross-shard entity upsert for the promoter (see zig/RESOLUTION.md).
//!
//! The promoter runs on the source shard but canonical entities live in a
//! dedicated entity table, usually on another shard. It writes them through the
//! `db_mod.EntitySink` seam; `DistributedEntitySink` implements that seam over
//! the api layer's routing-aware `TableWriteSource`, which routes each write to
//! whichever group owns the entity key (local commit or remote raft proposal).
//!
//! The upsert is an idempotent merge `DocumentTransform`: it sets the entity
//! type, unions the surface form into `aliases`, and sets the canonical name
//! (`upsert` so the document is created if absent). Replaying the same promotion
//! is a no-op; two mentions resolving to one entity union their aliases instead
//! of clobbering. This is the decoupled, fail-closed phase-1 placement from
//! RESOLUTION.md (the entity write is independent of the source-shard edges).

const std = @import("std");
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const table_reads = @import("antfly_local_sources").api_table_read_source;
const table_writes = @import("antfly_local_sources").api_table_write_source;
const distributed_txn = @import("distributed_txn.zig");

const EntitySink = db_mod.EntitySink;

const PromotionTableBatch = struct {
    transforms: std.ArrayListUnmanaged(db_mod.types.DocumentTransform) = .empty,
    writes: std.ArrayListUnmanaged(db_mod.types.TransactionWrite) = .empty,
    deletes: std.ArrayListUnmanaged([]const u8) = .empty,
    predicates: std.ArrayListUnmanaged(db_mod.types.TransactionVersionPredicate) = .empty,
};

fn promotionTableBatch(
    a: std.mem.Allocator,
    tables: *std.StringArrayHashMapUnmanaged(PromotionTableBatch),
    physical: []const u8,
) !*PromotionTableBatch {
    const entry = try tables.getOrPut(a, physical);
    if (!entry.found_existing) entry.value_ptr.* = .{};
    return entry.value_ptr;
}

fn promotionDocumentIdentityAlloc(a: std.mem.Allocator, physical: []const u8, key: []const u8) ![]u8 {
    return std.fmt.allocPrint(a, "{s}\x00{s}", .{ physical, key });
}

fn parsePromotionDocument(a: std.mem.Allocator, raw: []const u8) !std.json.Value {
    const value = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch return error.InvalidEntityPromotionDocument;
    if (value != .object) return error.InvalidEntityPromotionDocument;
    return value;
}

fn normalizePromotionAliases(a: std.mem.Allocator, value: *std.json.Value) !void {
    switch (value.*) {
        .string => |alias| {
            var aliases = std.json.Array.init(a);
            try aliases.append(.{ .string = alias });
            value.* = .{ .array = aliases };
        },
        .array => |aliases| for (aliases.items) |alias| {
            if (alias != .string) return error.InvalidEntityPromotionDocument;
        },
        else => return error.InvalidEntityPromotionDocument,
    }
}

/// Keep the destination's curated values, fill missing fields from the old
/// document, and union aliases contributed by either document or this work.
fn mergePromotionDocument(a: std.mem.Allocator, destination: *std.json.Value, source: std.json.Value) !void {
    if (destination.* != .object or source != .object) return error.InvalidEntityPromotionDocument;
    var fields = source.object.iterator();
    while (fields.next()) |field| {
        const name = field.key_ptr.*;
        var incoming = field.value_ptr.*;
        if (std.mem.eql(u8, name, "aliases") or std.mem.eql(u8, name, "labels")) {
            try normalizePromotionAliases(a, &incoming);
            if (destination.object.getPtr(name)) |existing| {
                try normalizePromotionAliases(a, existing);
                for (incoming.array.items) |alias| {
                    var present = false;
                    for (existing.array.items) |current| {
                        if (std.mem.eql(u8, current.string, alias.string)) {
                            present = true;
                            break;
                        }
                    }
                    if (!present) try existing.array.append(.{ .string = alias.string });
                }
            } else {
                try destination.object.put(a, name, incoming);
            }
            continue;
        }
        if (destination.object.getPtr(name)) |existing| {
            if (existing.* == .object and incoming == .object) {
                try mergePromotionDocument(a, existing, incoming);
            }
        } else {
            try destination.object.put(a, name, incoming);
        }
    }
}

const alias_curation = @import("antfly_local_sources").storage_db_entity_alias_curation;

const PromotionMove = struct {
    physical: []const u8,
    key: []const u8,
    document: std.json.Value,
    version: u64,
    digest: ?[32]u8,
};

/// Adapts the routing-aware `TableWriteSource` to the promoter's `EntitySink`.
/// Holds only borrowed handles, so it must not outlive the write source.
pub const DistributedEntitySink = struct {
    pub const OwnedCommit = struct {
        ptr: *anyopaque,
        commit: *const fn (*anyopaque, std.mem.Allocator, EntitySink.PromotionSource, []const distributed_txn.TableCommitRequest, db_mod.types.SyncLevel) anyerror!?distributed_txn.CommitOutcome,
    };

    writes: table_writes.TableWriteSource,
    reads: ?table_reads.TableReadSource = null,
    io: ?std.Io = null,
    catalog_binding: ?@import("antfly_local_sources").system_catalog_domain.BindingSource = null,
    /// Sync level for entity upserts. `write` (durable, not full-index) keeps
    /// promotion latency low; the entity shard indexes asynchronously.
    sync_level: db_mod.types.SyncLevel = .write,
    /// Require the source's atomic batch contract. First-party sources collapse
    /// a single participant to one fenced shard batch and use 2PC only when
    /// operations span groups. Unsupported sources fail closed instead of
    /// silently weakening document-level promotion atomicity.
    atomic_batch_required: bool = false,
    owned_commit: ?OwnedCommit = null,

    pub fn entitySink(self: *DistributedEntitySink) EntitySink {
        return .{ .ptr = self, .vtable = if (self.owned_commit != null) &owned_vtable else &vtable };
    }

    const vtable = EntitySink.VTable{ .upsert = upsertFn, .upsert_batch = upsertBatchFn, .supports_curation = supportsCuration };
    const owned_vtable = EntitySink.VTable{
        .upsert = upsertFn,
        .upsert_batch = upsertBatchFn,
        .supports_curation = supportsCuration,
        .upsert_owned_batch = upsertOwnedBatchFn,
    };

    fn supportsCuration(ptr: *anyopaque) anyerror!bool {
        const self: *DistributedEntitySink = @ptrCast(@alignCast(ptr));
        return self.atomic_batch_required and self.reads != null;
    }

    /// Promote all of a document's entities atomically. With
    /// `atomic_batch_required`
    /// set, a single entity shard uses one fenced Raft batch and multiple shards
    /// use 2PC, so a document never lands a partial set of its entities;
    /// otherwise it falls back to independent per-entity upserts.
    fn upsertBatchFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        entries: []const db_mod.EntityUpsert,
    ) anyerror!void {
        const self: *DistributedEntitySink = @ptrCast(@alignCast(ptr));
        return self.publishBatch(allocator, entries, null);
    }

    fn upsertOwnedBatchFn(ptr: *anyopaque, allocator: std.mem.Allocator, entries: []const db_mod.EntityUpsert, source: EntitySink.PromotionSource) !void {
        const self: *DistributedEntitySink = @ptrCast(@alignCast(ptr));
        return self.publishBatch(allocator, entries, source);
    }

    fn publishBatch(self: *DistributedEntitySink, allocator: std.mem.Allocator, entries: []const db_mod.EntityUpsert, owned_source: ?EntitySink.PromotionSource) !void {
        if (entries.len == 0) return;
        const cancellation: db_mod.types.CancellationToken = if (owned_source) |source| source.cancellation else .none;
        try cancellation.check();
        if (!self.atomic_batch_required) {
            if (owned_source != null) return error.EntityPromotionAtomicCommitUnavailable;
            for (entries) |e| {
                if (!e.delete) {
                    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, e.doc_json, .{});
                    defer parsed.deinit();
                    if (parsed.value == .object and parsed.value.object.contains(alias_curation.control_field)) return error.EntityCurationUnavailable;
                }
                if (e.storage_table != null) return error.EntityPromotionAtomicCommitUnavailable;
            }
            for (entries) |e| {
                try upsertFn(self, allocator, e.table, e.key, e.doc_json);
            }
            return;
        }

        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const a = arena.allocator();

        // Preserve the resolution work unit's immutable destination through
        // deferred promotion. Older artifacts bind all missing destinations in
        // one metadata read; pinned artifacts never resolve a logical name again.
        // Resolve unpinned logical names once, then group by physical table.
        // A re-key can redirect an old key in its original physical table and
        // upsert the survivor in a new one in the same atomic batch.
        var unpinned = std.StringArrayHashMapUnmanaged([]const u8).empty;
        for (entries) |e| {
            if (e.storage_table == null) try unpinned.put(a, e.table, e.table);
        }
        if (unpinned.count() > 0 and self.catalog_binding != null) {
            const physical = try self.catalog_binding.?.bind(a, unpinned.keys());
            if (physical.len != unpinned.count()) return error.InvalidCatalogRecord;
            for (unpinned.values(), physical) |*destination, target| destination.* = target;
        }
        var tables = std.StringArrayHashMapUnmanaged(PromotionTableBatch).empty;
        var moves = std.StringArrayHashMapUnmanaged(PromotionMove).empty;
        var seen_old = std.StringHashMapUnmanaged([]const u8).empty;
        for (entries, 0..) |e, i| {
            if (!e.delete) continue;
            const survivor = if (i + 1 < entries.len) entries[i + 1] else return error.InvalidEntityPromotionMove;
            if (survivor.delete or !std.mem.eql(u8, e.table, survivor.table) or !std.mem.eql(u8, e.key, survivor.key))
                return error.InvalidEntityPromotionMove;
            const old_physical = e.storage_table orelse return error.InvalidEntityPromotionMove;
            const new_physical = survivor.storage_table orelse return error.InvalidEntityPromotionMove;
            if (std.mem.eql(u8, old_physical, new_physical)) return error.InvalidEntityPromotionMove;
            const reads = self.reads orelse return error.EntityPromotionReadUnavailable;
            const target_id = try promotionDocumentIdentityAlloc(a, new_physical, e.key);
            const move = try moves.getOrPut(a, target_id);
            if (!move.found_existing) {
                var current = try reads.lookup(a, new_physical, e.key, .{ .include_primary_digest = true, .cancellation = cancellation }, .read_index);
                defer if (current) |*row| row.deinit(a);
                move.value_ptr.* = .{
                    .physical = new_physical,
                    .key = e.key,
                    .document = if (current) |row| try parsePromotionDocument(a, row.json) else .{ .object = .empty },
                    .version = if (current) |row| row.version else 0,
                    .digest = if (current) |row| row.expected_content_digest else null,
                };
            }
            const old_id = try promotionDocumentIdentityAlloc(a, old_physical, e.key);
            if (seen_old.get(old_id)) |prior_target| {
                if (!std.mem.eql(u8, prior_target, target_id)) return error.EntityPromotionConflict;
                continue;
            }
            try seen_old.put(a, old_id, target_id);
            var old = try reads.lookup(a, old_physical, e.key, .{ .include_primary_digest = true, .cancellation = cancellation }, .read_index);
            defer if (old) |*row| row.deinit(a);
            if (old) |row| {
                var source = try parsePromotionDocument(a, row.json);
                // Redirects on the retired physical copy do not describe the
                // destination. Preserve the destination's own curation.
                _ = source.object.swapRemove("merged_into");
                _ = source.object.swapRemove("merged_into_table");
                try mergePromotionDocument(a, &move.value_ptr.document, source);
            }
            // Fence the observed absence too. Another promotion can recreate
            // this old copy between the read and commit; the batch must then
            // conflict and retry rather than advance state with a stranded row.
            const batch = try promotionTableBatch(a, &tables, old_physical);
            try batch.deletes.append(a, e.key);
            try batch.predicates.append(a, .{
                .key = e.key,
                .expected_version = if (old) |row| row.version else 0,
                .expected_content_digest = if (old) |row| row.expected_content_digest else null,
            });
        }
        // Read each controlled destination once, with bounded parallelism.
        // Slots own their allocations so asynchronous tasks never share the
        // operation arena; all predicates still commit in one atomic batch.
        const Read = struct {
            id: []const u8,
            physical: []const u8,
            key: []const u8,
            row: ?table_reads.LookupResponse = null,
            failure: ?anyerror = null,
            fn run(slot: *@This(), reads: table_reads.TableReadSource, cancel: db_mod.types.CancellationToken) void {
                slot.row = reads.lookup(std.heap.smp_allocator, slot.physical, slot.key, .{ .include_primary_digest = true, .cancellation = cancel }, .read_index) catch |err| {
                    slot.failure = err;
                    return;
                };
            }
        };
        var jobs: std.ArrayListUnmanaged(Read) = .empty;
        var pending_reads: std.StringHashMapUnmanaged(void) = .empty;
        for (entries) |e| {
            if (e.delete) continue;
            const document = try parsePromotionDocument(a, e.doc_json);
            if (try alias_curation.control(a, document) == null) continue;
            if (self.reads == null) return error.EntityCurationUnavailable;
            const physical = e.storage_table orelse unpinned.get(e.table).?;
            const id = try promotionDocumentIdentityAlloc(a, physical, e.key);
            if (moves.contains(id)) continue;
            const unique = try pending_reads.getOrPut(a, id);
            if (unique.found_existing) continue;
            try jobs.append(a, .{ .id = id, .physical = physical, .key = e.key });
        }
        defer for (jobs.items) |*job| if (job.row) |*row| row.deinit(std.heap.smp_allocator);
        var start: usize = 0;
        while (start < jobs.items.len) {
            try cancellation.check();
            const batch = jobs.items[start..@min(jobs.items.len, start + 16)];
            if (self.io) |io| {
                var tasks: std.Io.Group = .init;
                for (batch) |*job| tasks.async(io, Read.run, .{ job, self.reads.?, cancellation });
                tasks.await(io) catch return error.Canceled;
            } else for (batch) |*job| Read.run(job, self.reads.?, cancellation);
            for (batch) |job| if (job.failure) |err| return err;
            start += batch.len;
        }
        for (jobs.items) |job| try moves.put(a, job.id, .{
            .physical = job.physical,
            .key = job.key,
            .document = if (job.row) |row| try parsePromotionDocument(a, row.json) else .{ .object = .empty },
            .version = if (job.row) |row| row.version else 0,
            .digest = if (job.row) |row| row.expected_content_digest else null,
        });

        for (entries) |e| {
            if (e.delete) continue;
            const physical = e.storage_table orelse unpinned.get(e.table).?;
            if (moves.count() != 0) {
                const id = try promotionDocumentIdentityAlloc(a, physical, e.key);
                if (moves.getPtr(id)) |move| {
                    if (e.skip_if_missing and move.version == 0 and move.document.object.count() == 0) continue;
                    const current = if (move.version == 0 and move.document.object.count() == 0) null else try std.json.Stringify.valueAlloc(a, move.document, .{});
                    move.document = try parsePromotionDocument(a, try alias_curation.merge(a, current, e.doc_json, e.key));
                    continue;
                }
            }
            const ops = try buildMergeOps(a, e.doc_json);
            if (ops.len != 0) {
                const batch = try promotionTableBatch(a, &tables, physical);
                try batch.transforms.append(a, .{ .key = e.key, .operations = ops, .upsert = true });
            }
        }
        for (moves.values()) |*move| {
            if (move.version == 0 and move.document.object.count() == 0) continue;
            const batch = try promotionTableBatch(a, &tables, move.physical);
            try batch.writes.append(a, .{ .key = move.key, .value = try std.json.Stringify.valueAlloc(a, move.document, .{}) });
            try batch.predicates.append(a, .{ .key = move.key, .expected_version = move.version, .expected_content_digest = move.digest });
        }
        if (tables.count() == 0) return;
        var reqs = std.ArrayListUnmanaged(distributed_txn.TableCommitRequest).empty;
        for (tables.keys(), tables.values()) |physical, batch| {
            if (batch.transforms.items.len == 0 and batch.writes.items.len == 0 and batch.deletes.items.len == 0) continue;
            try reqs.append(a, .{
                .table_name = physical,
                // The hosted promotion joins a fenced source predicate to
                // ordinary document writes in one statement transaction.
                .source_producer = if (owned_source != null) .ordinary else .unlabelled,
                .transforms = batch.transforms.items,
                .writes = batch.writes.items,
                .deletes = batch.deletes.items,
                .predicates = batch.predicates.items,
            });
        }
        if (reqs.items.len == 0) return;

        // Promotion is a stateless, idempotent batch. Use the batch commit
        // contract so first-party sources can safely retry topology races and
        // collapse a single-shard promotion to one fenced Raft batch. The
        // implementation still uses 2PC when the entities span groups, so the
        // document-level atomicity contract is unchanged.
        const outcome = if (owned_source) |authority| scoped: {
            const commit = self.owned_commit orelse return error.EntityPromotionAtomicCommitUnavailable;
            try cancellation.check();
            break :scoped try commit.commit(commit.ptr, allocator, authority, reqs.items, self.sync_level);
        } else try self.writes.commitBatch(allocator, reqs.items, self.sync_level);
        if (outcome) |result| {
            switch (result) {
                .committed => return,
                .conflict => return error.EntityPromotionConflict,
            }
        }
        // Atomic mode is an explicit correctness contract. A custom or rolling
        // source that cannot honor it must leave promotion unapplied so the
        // catch-up worker can retry after capability convergence.
        return error.EntityPromotionAtomicCommitUnavailable;
    }

    fn upsertFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        table: []const u8,
        key: []const u8,
        doc_json: []const u8,
    ) anyerror!void {
        const self: *DistributedEntitySink = @ptrCast(@alignCast(ptr));

        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const physical = if (self.catalog_binding) |binding| try binding.bindOne(a, table) else table;

        const ops = try buildMergeOps(a, doc_json);
        if (ops.len == 0) return;
        const transform = db_mod.types.DocumentTransform{ .key = key, .operations = ops, .upsert = true };

        if (self.atomic_batch_required) {
            // Commit the merge through the atomic batch path. A null outcome
            // means the write source has no atomic commit callback, so fail
            // closed without publishing a weaker independent write.
            const outcome = try self.writes.commitBatch(allocator, &.{.{ .table_name = physical, .transforms = &.{transform} }}, self.sync_level);
            if (outcome) |result| {
                switch (result) {
                    .committed => return,
                    // The idempotent merge carries no version predicate, so a
                    // conflict means a genuine topology/intent clash; surface it
                    // so the promoter retries on the next catch-up.
                    .conflict => return error.EntityPromotionConflict,
                }
            }
            return error.EntityPromotionAtomicCommitUnavailable;
        }

        return self.batchUpsert(allocator, physical, transform);
    }

    fn batchUpsert(self: *DistributedEntitySink, allocator: std.mem.Allocator, table: []const u8, transform: db_mod.types.DocumentTransform) anyerror!void {
        const req = db_mod.types.BatchRequest{
            .transforms = &.{transform},
            .sync_level = self.sync_level,
        };
        // null means the table is unknown to this node's routing (e.g. not yet
        // created). Keep the promotion sequence unapplied so replay retries once
        // metadata/routing catches up.
        _ = (try self.writes.batch(allocator, table, req)) orelse return error.EntityPromotionUnavailable;
    }
};

/// Build the merge operations from a canonical entity document
/// (`{entity_type, canonical_name, aliases:[...]}`): seed scalar fields only on
/// insert and `add_to_set` each alias so replay does not clobber curated entity
/// fields while concurrent promotions still union aliases.
fn buildMergeOps(a: std.mem.Allocator, doc_json: []const u8) ![]db_mod.types.TransformOp {
    var parsed = std.json.parseFromSlice(std.json.Value, a, doc_json, .{}) catch return &.{};
    defer parsed.deinit();
    if (parsed.value != .object) return &.{};
    const obj = parsed.value.object;

    var ops = std.ArrayListUnmanaged(db_mod.types.TransformOp).empty;

    try alias_curation.appendObservedLabels(a, &ops, obj);
    if (obj.get("entity_type")) |v| {
        if (v == .string) try ops.append(a, .{ .op = .set_on_insert, .path = "entity_type", .value_json = try jsonStringAlloc(a, v.string) });
    }
    if (obj.get("canonical_name")) |v| {
        if (v == .string) try ops.append(a, .{ .op = .set_on_insert, .path = "canonical_name", .value_json = try jsonStringAlloc(a, v.string) });
    }
    if (obj.get("aliases")) |v| {
        if (v == .array) {
            for (v.array.items) |item| {
                if (item == .string) try ops.append(a, .{ .op = .add_to_set, .path = "aliases", .value_json = try jsonStringAlloc(a, item.string) });
            }
        }
    }
    // Absence of a redirect in a live promotion is not an instruction to
    // remove a curator's redirect. The sink can be replayed after its remote
    // commit succeeds but before the source persists its promotion state.
    // Only an explicit re-key tombstone owns a redirect update; it also clears
    // an earlier cross-table qualifier when redirecting within the same table.
    if (obj.get("merged_into")) |v| {
        if (v == .string) {
            try ops.append(a, .{ .op = .set, .path = "merged_into", .value_json = try jsonStringAlloc(a, v.string) });
            if (obj.get("merged_into_table")) |table| {
                if (table == .string) {
                    try ops.append(a, .{ .op = .set, .path = "merged_into_table", .value_json = try jsonStringAlloc(a, table.string) });
                } else {
                    try ops.append(a, .{ .op = .unset, .path = "merged_into_table" });
                }
            } else {
                try ops.append(a, .{ .op = .unset, .path = "merged_into_table" });
            }
        }
    }
    return try ops.toOwnedSlice(a);
}

/// JSON-encode `s` as a quoted string value (the `value_json` a transform op
/// expects), reusing std's escaping.
fn jsonStringAlloc(a: std.mem.Allocator, s: []const u8) ![]u8 {
    return try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(s, .{})});
}

const testing = std.testing;

/// Fake routing-aware write source: records the batch requests it receives for
/// a single table so the sink's transform construction can be asserted without
/// a cluster.
const FakeTableWriteSource = struct {
    alloc: std.mem.Allocator,
    table: []const u8,
    other_table: ?[]const u8 = null,
    table_names: std.ArrayListUnmanaged([]u8) = .empty,
    keys: std.ArrayListUnmanaged([]u8) = .empty,
    deletes: std.ArrayListUnmanaged([]u8) = .empty,
    write_keys: std.ArrayListUnmanaged([]u8) = .empty,
    write_docs: std.ArrayListUnmanaged([]u8) = .empty,
    predicate_versions: std.ArrayListUnmanaged(u64) = .empty,
    transforms_json: std.ArrayListUnmanaged([]u8) = .empty,
    /// Set so the source advertises the transaction vtable method.
    support_transactions: bool = false,
    /// Set so the source advertises the optimized stateless batch commit.
    support_commit_batch: bool = false,
    commit_calls: usize = 0,
    commit_batch_calls: usize = 0,

    pub fn deinit(self: *FakeTableWriteSource) void {
        for (self.table_names.items) |name| self.alloc.free(name);
        for (self.keys.items) |k| self.alloc.free(k);
        for (self.deletes.items) |key| self.alloc.free(key);
        for (self.write_keys.items) |key| self.alloc.free(key);
        for (self.write_docs.items) |doc| self.alloc.free(doc);
        for (self.transforms_json.items) |t| self.alloc.free(t);
        self.keys.deinit(self.alloc);
        self.deletes.deinit(self.alloc);
        self.write_keys.deinit(self.alloc);
        self.write_docs.deinit(self.alloc);
        self.predicate_versions.deinit(self.alloc);
        self.table_names.deinit(self.alloc);
        self.transforms_json.deinit(self.alloc);
    }

    fn source(self: *FakeTableWriteSource) table_writes.TableWriteSource {
        return .{ .ptr = self, .vtable = if (self.support_commit_batch)
            &batch_commit_vtable
        else if (self.support_transactions)
            &txn_vtable
        else
            &vtable };
    }

    const vtable = table_writes.TableWriteSource.VTable{ .batch = batch };
    const txn_vtable = table_writes.TableWriteSource.VTable{ .batch = batch, .commit_transaction = commitTransaction };
    const batch_commit_vtable = table_writes.TableWriteSource.VTable{
        .batch = batch,
        .commit_transaction = commitTransaction,
        .commit_batch = commitBatch,
    };

    pub fn commitTransaction(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        tables: []const distributed_txn.TableCommitRequest,
        sync_level: db_mod.types.SyncLevel,
    ) anyerror!?distributed_txn.CommitOutcome {
        _ = sync_level;
        const self: *FakeTableWriteSource = @ptrCast(@alignCast(ptr));
        self.commit_calls += 1;
        for (tables) |t| {
            if (!self.serves(t.table_name)) return null;
            try self.table_names.append(self.alloc, try self.alloc.dupe(u8, t.table_name));
            try recordTransforms(self, alloc, t.transforms);
            for (t.deletes) |key| try self.deletes.append(self.alloc, try self.alloc.dupe(u8, key));
            for (t.writes) |write| {
                try self.write_keys.append(self.alloc, try self.alloc.dupe(u8, write.key));
                try self.write_docs.append(self.alloc, try self.alloc.dupe(u8, write.value));
            }
            for (t.predicates) |predicate| try self.predicate_versions.append(self.alloc, predicate.expected_version);
        }
        return .{ .committed = .{ .participant_count = tables.len } };
    }

    fn commitBatch(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        tables: []const distributed_txn.TableCommitRequest,
        sync_level: db_mod.types.SyncLevel,
    ) anyerror!?distributed_txn.CommitOutcome {
        _ = sync_level;
        const self: *FakeTableWriteSource = @ptrCast(@alignCast(ptr));
        self.commit_batch_calls += 1;
        for (tables) |t| {
            if (!self.serves(t.table_name)) return null;
            try self.table_names.append(self.alloc, try self.alloc.dupe(u8, t.table_name));
            try recordTransforms(self, alloc, t.transforms);
            for (t.deletes) |key| try self.deletes.append(self.alloc, try self.alloc.dupe(u8, key));
            for (t.writes) |write| {
                try self.write_keys.append(self.alloc, try self.alloc.dupe(u8, write.key));
                try self.write_docs.append(self.alloc, try self.alloc.dupe(u8, write.value));
            }
            for (t.predicates) |predicate| try self.predicate_versions.append(self.alloc, predicate.expected_version);
        }
        return .{ .committed = .{ .participant_count = tables.len } };
    }

    fn serves(self: *const FakeTableWriteSource, name: []const u8) bool {
        return std.mem.eql(u8, name, self.table) or
            (self.other_table != null and std.mem.eql(u8, name, self.other_table.?));
    }

    fn recordTransforms(self: *FakeTableWriteSource, alloc: std.mem.Allocator, transforms: []const db_mod.types.DocumentTransform) anyerror!void {
        _ = alloc;
        for (transforms) |t| {
            try self.keys.append(self.alloc, try self.alloc.dupe(u8, t.key));
            var buf = std.ArrayListUnmanaged(u8).empty;
            defer buf.deinit(self.alloc);
            for (t.operations) |op| {
                try buf.appendSlice(self.alloc, @tagName(op.op));
                try buf.append(self.alloc, ' ');
                try buf.appendSlice(self.alloc, op.path);
                try buf.append(self.alloc, '=');
                try buf.appendSlice(self.alloc, op.value_json orelse "");
                try buf.append(self.alloc, ';');
            }
            try self.transforms_json.append(self.alloc, try self.alloc.dupe(u8, buf.items));
        }
    }

    fn batch(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: db_mod.types.BatchRequest,
    ) anyerror!?void {
        _ = alloc;
        const self: *FakeTableWriteSource = @ptrCast(@alignCast(ptr));
        if (!std.mem.eql(u8, table_name, self.table)) return null;
        for (req.transforms) |t| {
            try self.keys.append(self.alloc, try self.alloc.dupe(u8, t.key));
            // Flatten the ops into a debug string for assertions.
            var buf = std.ArrayListUnmanaged(u8).empty;
            defer buf.deinit(self.alloc);
            for (t.operations) |op| {
                try buf.appendSlice(self.alloc, @tagName(op.op));
                try buf.append(self.alloc, ' ');
                try buf.appendSlice(self.alloc, op.path);
                try buf.append(self.alloc, '=');
                try buf.appendSlice(self.alloc, op.value_json orelse "");
                try buf.append(self.alloc, ';');
            }
            try self.transforms_json.append(self.alloc, try self.alloc.dupe(u8, buf.items));
        }
    }
};

test "DistributedEntitySink upserts a merge transform per entity" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "entities" };
    defer fake.deinit();

    var sink_impl = DistributedEntitySink{ .writes = fake.source() };
    const sink = sink_impl.entitySink();

    try sink.upsert(alloc, "entities", "person/ada_lovelace",
        \\{"entity_type":"person","canonical_name":"Ada Lovelace","aliases":["Ada Lovelace"]}
    );

    try testing.expectEqual(@as(usize, 1), fake.keys.items.len);
    try testing.expectEqualStrings("person/ada_lovelace", fake.keys.items[0]);
    const ops = fake.transforms_json.items[0];
    // Seeds scalar fields only when creating the entity and unions the alias.
    try testing.expect(std.mem.indexOf(u8, ops, "add_to_set labels=\"person\"") != null);
    try testing.expect(std.mem.indexOf(u8, ops, "set_on_insert entity_type=\"person\"") != null);
    try testing.expect(std.mem.indexOf(u8, ops, "set_on_insert canonical_name=\"Ada Lovelace\"") != null);
    try testing.expect(std.mem.indexOf(u8, ops, "add_to_set aliases=\"Ada Lovelace\"") != null);
    // Live promotions leave destination redirect authority untouched.
    try testing.expect(std.mem.indexOf(u8, ops, "merged_into") == null);
}

test "DistributedEntitySink live replay preserves curator redirects and alias union" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const operations = try buildMergeOps(arena.allocator(),
        \\{"entity_type":"person","canonical_name":"Ada","aliases":["Ada","Countess"]}
    );
    const transform: db_mod.types.DocumentTransform = .{ .key = "person/ada", .operations = operations, .upsert = true };
    const resolve = @import("antfly_local_sources").storage_db_transform.resolveDocumentTransform;
    const curated =
        \\{"entity_type":"person","canonical_name":"Curated Ada","aliases":["Ada"],"merged_into":"person/curated","merged_into_table":"curated_people","curator_note":true}
    ;
    const first = (try resolve(alloc, curated, transform)).?;
    defer alloc.free(first);
    const replay = (try resolve(alloc, first, transform)).?;
    defer alloc.free(replay);
    try testing.expectEqualStrings(first, replay);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, replay, .{});
    defer parsed.deinit();
    const object = parsed.value.object;
    try testing.expect(object.get("merged_into") != null);
    try testing.expectEqualStrings("person/curated", object.get("merged_into").?.string);
    try testing.expectEqualStrings("curated_people", object.get("merged_into_table").?.string);
    try testing.expectEqualStrings("Curated Ada", object.get("canonical_name").?.string);
    try testing.expect(object.get("curator_note").?.bool);
    try testing.expectEqual(@as(usize, 2), object.get("aliases").?.array.items.len);
}

test "DistributedEntitySink overwrites the redirect for a merged tombstone" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "events" };
    defer fake.deinit();

    var sink_impl = DistributedEntitySink{ .writes = fake.source() };
    const sink = sink_impl.entitySink();

    // The promoter's re-key tombstone: merged_into must SET (overwrite the
    // live document), never seed-on-insert, or the redirect is dropped on
    // the very document it exists to retire.
    try sink.upsert(alloc, "events", "event/provisional",
        \\{"entity_type":"event","canonical_name":"Ada spoke.","merged_into":"event/canonical"}
    );
    const ops = fake.transforms_json.items[0];
    try testing.expect(std.mem.indexOf(u8, ops, "set merged_into=\"event/canonical\"") != null);
    try testing.expect(std.mem.indexOf(u8, ops, "unset merged_into=;") == null);
}

test "DistributedEntitySink records a cross-table redirect" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "people" };
    defer fake.deinit();
    var sink_impl = DistributedEntitySink{ .writes = fake.source() };
    try sink_impl.entitySink().upsert(alloc, "people", "person/ada",
        \\{"entity_type":"person","merged_into":"person/ada","merged_into_table":"curated"}
    );
    const ops = fake.transforms_json.items[0];
    try testing.expect(std.mem.indexOf(u8, ops, "set merged_into_table=\"curated\"") != null);
}

test "DistributedEntitySink fails closed on an unknown table" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "entities" };
    defer fake.deinit();
    var sink_impl = DistributedEntitySink{ .writes = fake.source() };
    const sink = sink_impl.entitySink();

    // Routed to a table this source does not serve -> keep promotion unapplied so
    // replay can retry after metadata/routing catches up.
    try testing.expectError(error.EntityPromotionUnavailable, sink.upsert(alloc, "other", "person/x",
        \\{"entity_type":"person","canonical_name":"X","aliases":["X"]}
    ));
    try testing.expectEqual(@as(usize, 0), fake.keys.items.len);
}

test "DistributedEntitySink merge ops preserve curated canonical fields" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();

    const ops = try buildMergeOps(a,
        \\{"entity_type":"person","canonical_name":"Ada Lovelace","aliases":["Ada Lovelace"]}
    );
    const transform = db_mod.types.DocumentTransform{
        .key = "person/ada_lovelace",
        .operations = ops,
        .upsert = true,
    };
    const resolved = try db_mod.transform.resolveDocumentTransform(
        alloc,
        "{\"entity_type\":\"human\",\"canonical_name\":\"Countess of Lovelace\",\"aliases\":[\"A. A. L.\"]}",
        transform,
    );
    defer alloc.free(resolved.?);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, resolved.?, .{});
    defer parsed.deinit();
    try testing.expectEqualStrings("human", parsed.value.object.get("entity_type").?.string);
    try testing.expectEqualStrings("Countess of Lovelace", parsed.value.object.get("canonical_name").?.string);
    try testing.expectEqual(@as(usize, 2), parsed.value.object.get("aliases").?.array.items.len);
}

test "DistributedEntitySink skips a malformed document" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "entities" };
    defer fake.deinit();
    var sink_impl = DistributedEntitySink{ .writes = fake.source() };
    const sink = sink_impl.entitySink();

    try sink.upsert(alloc, "entities", "person/x", "not json");
    try testing.expectEqual(@as(usize, 0), fake.keys.items.len);
}

test "DistributedEntitySink atomic promotion batch prefers stateless batch commit" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{
        .alloc = alloc,
        .table = "entities",
        .support_transactions = true,
        .support_commit_batch = true,
    };
    defer fake.deinit();

    var sink_impl = DistributedEntitySink{ .writes = fake.source(), .atomic_batch_required = true };
    const sink = sink_impl.entitySink();

    try sink.upsertBatch(alloc, &.{
        .{
            .table = "entities",
            .key = "person/ada_lovelace",
            .doc_json = "{\"entity_type\":\"person\",\"canonical_name\":\"Ada Lovelace\",\"aliases\":[\"Ada Lovelace\"]}",
        },
        .{
            .table = "entities",
            .key = "org/antfly",
            .doc_json = "{\"entity_type\":\"org\",\"canonical_name\":\"Antfly\",\"aliases\":[\"Antfly\"]}",
        },
    });

    // Routed through the stateless batch contract rather than forcing 2PC.
    try testing.expectEqual(@as(usize, 0), fake.commit_calls);
    try testing.expectEqual(@as(usize, 1), fake.commit_batch_calls);
    try testing.expectEqual(@as(usize, 2), fake.keys.items.len);
    try testing.expectEqualStrings("person/ada_lovelace", fake.keys.items[0]);
    try testing.expectEqualStrings("org/antfly", fake.keys.items[1]);
    try testing.expect(std.mem.indexOf(u8, fake.transforms_json.items[0], "add_to_set aliases=\"Ada Lovelace\"") != null);
}

test "DistributedEntitySink keeps a rejected scoped promotion out of ordinary commit" {
    const Capture = struct {
        called: bool = false,

        fn commit(ptr: *anyopaque, _: std.mem.Allocator, source: EntitySink.PromotionSource, tables: []const distributed_txn.TableCommitRequest, _: db_mod.types.SyncLevel) !?distributed_txn.CommitOutcome {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.called = true;
            try testing.expectEqual(@as(u64, 7), source.group);
            try testing.expectEqualStrings("document", source.key);
            try testing.expectEqual(@as(EntitySink.WorkToken, @splat(8)), source.work);
            try testing.expectEqual(@as(usize, 1), tables.len);
            try testing.expectEqualStrings("entities", tables[0].table_name);
            try testing.expect(tables[0].source_producer == .ordinary);
            return error.ShardWorkChanged;
        }
    };

    var capture: Capture = .{};
    var ordinary: FakeTableWriteSource = .{ .alloc = testing.allocator, .table = "entities", .support_commit_batch = true };
    defer ordinary.deinit();
    var distributed: DistributedEntitySink = .{
        .writes = ordinary.source(),
        .atomic_batch_required = true,
        .owned_commit = .{ .ptr = &capture, .commit = Capture.commit },
    };
    const sink = distributed.entitySink();
    try testing.expectError(error.ShardWorkChanged, sink.upsertOwnedBatch(testing.allocator, &.{.{
        .table = "entities",
        .key = "person/ada",
        .doc_json = "{\"canonical_name\":\"Ada\"}",
    }}, .{ .group = 7, .table = "documents", .key = "document", .work = @splat(8) }));
    try testing.expect(capture.called);
    try testing.expectEqual(@as(usize, 0), ordinary.commit_batch_calls);
}

test "DistributedEntitySink commits a re-key across pinned physical tables atomically" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{
        .alloc = alloc,
        .table = "table:old",
        .other_table = "table:new",
        .support_commit_batch = true,
    };
    defer fake.deinit();
    var sink_impl = DistributedEntitySink{ .writes = fake.source(), .atomic_batch_required = true };
    const sink = sink_impl.entitySink();

    try sink.upsertBatch(alloc, &.{
        .{
            .table = "events",
            .storage_table = "table:old",
            .key = "event/provisional",
            .doc_json = "{\"entity_type\":\"event\",\"merged_into\":\"event/canonical\"}",
        },
        .{
            .table = "events",
            .storage_table = "table:new",
            .key = "event/canonical",
            .doc_json = "{\"entity_type\":\"event\",\"canonical_name\":\"Ada spoke.\"}",
        },
    });

    try testing.expectEqual(@as(usize, 1), fake.commit_batch_calls);
    try testing.expectEqual(@as(usize, 2), fake.table_names.items.len);
    try testing.expectEqualStrings("table:old", fake.table_names.items[0]);
    try testing.expectEqualStrings("table:new", fake.table_names.items[1]);
    try testing.expectEqualStrings("event/provisional", fake.keys.items[0]);
    try testing.expectEqualStrings("event/canonical", fake.keys.items[1]);
}

test "DistributedEntitySink deletes an old pinned copy while moving a key" {
    const alloc = testing.allocator;
    const FakeReads = struct {
        old_reads: usize = 0,
        new_reads: usize = 0,
        old_exists: bool = true,
        scalar_aliases: bool = false,
        invalid_aliases: bool = false,
        retire_on_read: ?*std.atomic.Value(bool) = null,

        fn lookup(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, key: []const u8, opts: db_mod.types.LookupOptions, consistency: @import("../raft/read_gate.zig").ReadConsistency) anyerror!?table_reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try testing.expectEqualStrings("person/ada", key);
            try testing.expect(opts.include_primary_digest);
            try testing.expectEqual(@as(@TypeOf(consistency), .read_index), consistency);
            if (self.retire_on_read) |paused| {
                paused.store(true, .release);
                try opts.cancellation.?.check();
                return error.PromotionReadIgnoredRetirement;
            }
            if (std.mem.eql(u8, table, "table:old")) {
                self.old_reads += 1;
                if (!self.old_exists) return null;
                if (self.scalar_aliases) return .{ .json = try a.dupe(u8, "{\"aliases\":\"A. Lovelace\",\"curator_note\":true}"), .version = 7 };
                return .{ .json = try a.dupe(u8, "{\"canonical_name\":\"Curated Ada\",\"aliases\":[\"A. Lovelace\"],\"curator_note\":{\"reviewed\":true},\"merged_into\":\"person/other\"}"), .version = 7 };
            }
            try testing.expectEqualStrings("table:new", table);
            self.new_reads += 1;
            if (self.invalid_aliases) return .{ .json = try a.dupe(u8, "{\"aliases\":42}"), .version = 3 };
            if (self.scalar_aliases) return .{ .json = try a.dupe(u8, "{\"aliases\":\"Countess Ada\",\"new_note\":true}"), .version = 3 };
            return .{ .json = try a.dupe(u8, "{\"canonical_name\":\"New Ada\",\"aliases\":[\"Countess Ada\"],\"new_note\":true,\"merged_into\":\"person/curated\",\"merged_into_table\":\"other_people\"}"), .version = 3 };
        }

        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions, _: @import("../raft/read_gate.zig").ReadConsistency) anyerror!?table_reads.ScanResponse {
            return error.UnexpectedPromotionScan;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.SearchRequest, _: @import("../raft/read_gate.zig").ReadConsistency) anyerror!?@import("antfly_local_sources").api_query_response.QueryResponse {
            return error.UnexpectedPromotionQuery;
        }

        const vtable: table_reads.TableReadSource.VTable = .{ .lookup = lookup, .scan = scan, .query = query };
        fn source(self: *@This()) table_reads.TableReadSource {
            return .{ .ptr = self, .vtable = &vtable };
        }
    };
    var reads: FakeReads = .{};
    var fake = FakeTableWriteSource{
        .alloc = alloc,
        .table = "table:old",
        .other_table = "table:new",
        .support_commit_batch = true,
    };
    defer fake.deinit();
    var sink_impl = DistributedEntitySink{ .writes = fake.source(), .reads = reads.source(), .atomic_batch_required = true };
    try sink_impl.entitySink().upsertBatch(alloc, &.{
        .{ .table = "entities", .storage_table = "table:old", .key = "person/ada", .delete = true },
        .{ .table = "entities", .storage_table = "table:new", .key = "person/ada", .doc_json = "{\"canonical_name\":\"Ada\",\"aliases\":[\"Ada\"]}" },
        .{ .table = "entities", .storage_table = "table:old", .key = "person/ada", .delete = true },
        .{ .table = "entities", .storage_table = "table:new", .key = "person/ada", .doc_json = "{\"canonical_name\":\"Ada\",\"aliases\":[\"Ada Byron\"]}" },
    });
    try testing.expectEqual(@as(usize, 1), fake.commit_batch_calls);
    try testing.expectEqual(@as(usize, 2), fake.table_names.items.len);
    try testing.expectEqualStrings("table:old", fake.table_names.items[0]);
    try testing.expectEqualStrings("table:new", fake.table_names.items[1]);
    try testing.expectEqualStrings("person/ada", fake.deletes.items[0]);
    try testing.expectEqual(@as(usize, 1), reads.old_reads);
    try testing.expectEqual(@as(usize, 1), reads.new_reads);
    try testing.expectEqual(@as(usize, 1), fake.write_keys.items.len);
    try testing.expectEqualStrings("person/ada", fake.write_keys.items[0]);
    try @import("antfly-json").testing.expectSubsetJsonText(
        alloc,
        "{\"canonical_name\":\"New Ada\",\"aliases\":[\"Countess Ada\",\"A. Lovelace\",\"Ada\",\"Ada Byron\"],\"curator_note\":{\"reviewed\":true},\"new_note\":true}",
        fake.write_docs.items[0],
    );
    var moved = try std.json.parseFromSlice(std.json.Value, alloc, fake.write_docs.items[0], .{});
    defer moved.deinit();
    try testing.expectEqualStrings("person/curated", moved.value.object.get("merged_into").?.string);
    try testing.expectEqualStrings("other_people", moved.value.object.get("merged_into_table").?.string);
    try testing.expectEqualSlices(u64, &.{ 7, 3 }, fake.predicate_versions.items);

    var missing_reads = FakeReads{ .old_exists = false };
    var missing_fake = FakeTableWriteSource{
        .alloc = alloc,
        .table = "table:old",
        .other_table = "table:new",
        .support_commit_batch = true,
    };
    defer missing_fake.deinit();
    var missing_sink = DistributedEntitySink{ .writes = missing_fake.source(), .reads = missing_reads.source(), .atomic_batch_required = true };
    try missing_sink.entitySink().upsertBatch(alloc, &.{
        .{ .table = "entities", .storage_table = "table:old", .key = "person/ada", .delete = true },
        .{ .table = "entities", .storage_table = "table:new", .key = "person/ada", .doc_json = "{\"canonical_name\":\"Ada\"}" },
    });
    try testing.expectEqual(@as(usize, 1), missing_reads.old_reads);
    try testing.expectEqual(@as(usize, 1), missing_fake.deletes.items.len);
    try testing.expectEqualStrings("person/ada", missing_fake.deletes.items[0]);
    try testing.expectEqualSlices(u64, &.{ 0, 3 }, missing_fake.predicate_versions.items);

    var scalar_reads = FakeReads{ .scalar_aliases = true };
    var scalar_fake = FakeTableWriteSource{ .alloc = alloc, .table = "table:old", .other_table = "table:new", .support_commit_batch = true };
    defer scalar_fake.deinit();
    var scalar_sink = DistributedEntitySink{ .writes = scalar_fake.source(), .reads = scalar_reads.source(), .atomic_batch_required = true };
    const move_entries: []const db_mod.EntityUpsert = &.{
        .{ .table = "entities", .storage_table = "table:old", .key = "person/ada", .delete = true },
        .{ .table = "entities", .storage_table = "table:new", .key = "person/ada", .doc_json = "{\"aliases\":[\"Ada\"]}" },
    };
    try scalar_sink.entitySink().upsertBatch(alloc, move_entries);
    try @import("antfly-json").testing.expectSubsetJsonText(
        alloc,
        "{\"aliases\":[\"Countess Ada\",\"A. Lovelace\",\"Ada\"],\"curator_note\":true,\"new_note\":true}",
        scalar_fake.write_docs.items[0],
    );

    var invalid_reads = FakeReads{ .invalid_aliases = true };
    var invalid_fake = FakeTableWriteSource{ .alloc = alloc, .table = "table:old", .other_table = "table:new", .support_commit_batch = true };
    defer invalid_fake.deinit();
    var invalid_sink = DistributedEntitySink{ .writes = invalid_fake.source(), .reads = invalid_reads.source(), .atomic_batch_required = true };
    try testing.expectError(error.InvalidEntityPromotionDocument, invalid_sink.entitySink().upsertBatch(alloc, move_entries));
    try testing.expectEqual(@as(usize, 0), invalid_fake.commit_batch_calls);

    var paused: std.atomic.Value(bool) = .init(false);
    invalid_reads.retire_on_read = &paused;
    const source: EntitySink.PromotionSource = .{ .key = "doc", .group = 7, .table = "docs", .work = @splat(1), .cancellation = .fromAtomic(&paused) };
    try testing.expectError(error.Canceled, invalid_sink.publishBatch(alloc, move_entries, source));
    try testing.expect(paused.load(.acquire));
    try testing.expectEqual(@as(usize, 0), invalid_fake.commit_batch_calls);
}

test "DistributedEntitySink batch commit remains compatible with transaction-only sources" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "entities", .support_transactions = true };
    defer fake.deinit();

    var sink_impl = DistributedEntitySink{ .writes = fake.source(), .atomic_batch_required = true };
    const sink = sink_impl.entitySink();

    try sink.upsert(alloc, "entities", "person/ada_lovelace",
        \\{"entity_type":"person","canonical_name":"Ada Lovelace","aliases":["Ada Lovelace"]}
    );

    // TableWriteSource.commitBatch falls back to the transaction callback for
    // older/custom sources that have not implemented the optimized contract.
    try testing.expectEqual(@as(usize, 1), fake.commit_calls);
    try testing.expectEqual(@as(usize, 0), fake.commit_batch_calls);
    try testing.expectEqual(@as(usize, 1), fake.keys.items.len);
}

test "DistributedEntitySink atomic mode fails closed when unsupported" {
    const alloc = testing.allocator;
    // support_transactions = false -> the source has no commit_transaction vtable.
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "entities" };
    defer fake.deinit();

    var sink_impl = DistributedEntitySink{ .writes = fake.source(), .atomic_batch_required = true };
    const sink = sink_impl.entitySink();

    try testing.expectError(error.EntityPromotionAtomicCommitUnavailable, sink.upsert(alloc, "entities", "person/ada_lovelace",
        \\{"entity_type":"person","canonical_name":"Ada Lovelace","aliases":["Ada Lovelace"]}
    ));
    try testing.expectError(error.EntityPromotionAtomicCommitUnavailable, sink.upsertBatch(alloc, &.{.{
        .table = "entities",
        .key = "org/antfly",
        .doc_json = "{\"entity_type\":\"org\",\"canonical_name\":\"Antfly\",\"aliases\":[\"Antfly\"]}",
    }}));

    // No callback means no partial write; catch-up can retry after convergence.
    try testing.expectEqual(@as(usize, 0), fake.commit_calls);
    try testing.expectEqual(@as(usize, 0), fake.keys.items.len);
}

test "DistributedEntitySink system catalog pinned promotion never rebinds a replacement" {
    const alloc = testing.allocator;
    const Binding = struct {
        fn bind(_: *anyopaque, _: std.mem.Allocator, _: []const []const u8) anyerror![][]u8 {
            return error.TestUnexpectedCatalogRead;
        }
    };
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "table:old", .support_commit_batch = true };
    defer fake.deinit();
    var adapter = DistributedEntitySink{ .writes = fake.source(), .atomic_batch_required = true, .catalog_binding = .{ .ptr = &fake, .bind_fn = Binding.bind } };
    const entries = [_]db_mod.EntityUpsert{.{ .table = "entities", .storage_table = "table:old", .key = "person/ada", .doc_json = "{\"canonical_name\":\"Ada\"}" }};
    try adapter.entitySink().upsertBatch(alloc, &entries);
    try testing.expectEqual(@as(usize, 1), fake.commit_batch_calls);
    fake.table = "table:replacement";
    if (adapter.entitySink().upsertBatch(alloc, &entries)) |_| return error.TestUnexpectedResult else |_| {}
    try testing.expectEqual(@as(usize, 1), fake.keys.items.len);
}

test "DistributedEntitySink system catalog fallback rejects a mixed pinned batch before writing" {
    const alloc = testing.allocator;
    var fake = FakeTableWriteSource{ .alloc = alloc, .table = "entities" };
    defer fake.deinit();
    var adapter = DistributedEntitySink{ .writes = fake.source() };
    const entries = [_]db_mod.EntityUpsert{
        .{ .table = "entities", .key = "one", .doc_json = "{\"canonical_name\":\"One\"}" },
        .{ .table = "entities", .storage_table = "table:old", .key = "two", .doc_json = "{\"canonical_name\":\"Two\"}" },
    };
    try testing.expectError(error.EntityPromotionAtomicCommitUnavailable, adapter.entitySink().upsertBatch(alloc, &entries));
    try testing.expectEqual(@as(usize, 0), fake.keys.items.len);
}
