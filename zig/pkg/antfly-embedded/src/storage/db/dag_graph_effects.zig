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

//! Convert final visible graph-record changes into authority replacements.
//! Callers must resolve source precedence and validate the physical write set
//! before using this adapter.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const authority = @import("../../graph/dag_authority.zig");
const validation = @import("../../graph/dag_validation.zig");
const edges = @import("graph_edge_types.zig");
const keys = @import("../internal_keys.zig");
const A = std.mem.Allocator;
const Replacement = authority.Contributions.Replacement;

/// Result strings and arrays belong to the caller's preparation arena.
pub fn collect(
    alloc: A,
    index: []const u8,
    edge_type: []const u8,
    writes: []const edges.GraphEdgeWrite,
    deletes: []const edges.GraphEdgeDelete,
) ![]const Replacement {
    var result: std.ArrayList(Replacement) = .empty;
    errdefer {
        for (result.items) |replacement| alloc.free(replacement.targets);
        result.deinit(alloc);
    }
    for (writes) |edge| {
        if (!matches(edge, index, edge_type)) continue;
        try result.ensureUnusedCapacity(alloc, 1);
        const targets = try alloc.alloc([]const u8, 1);
        targets[0] = edge.target;
        result.appendAssumeCapacity(.{ .owner = owner(edge), .source = edge.source, .targets = targets });
    }
    for (deletes) |edge| {
        if (!matches(edge, index, edge_type)) continue;
        try result.append(alloc, .{ .owner = owner(edge), .source = edge.source, .targets = &.{} });
    }
    stable_sort.sort(Replacement, result.items, {}, lessThan);
    for (result.items, 0..) |replacement, i| {
        if (i != 0 and !lessThan({}, result.items[i - 1], replacement)) return error.InvalidDagMutation;
    }
    return result.toOwnedSlice(alloc);
}

const activation = @import("dag_activation_contract.zig");

/// A field mapping contributes independently of physical edge artifacts.
const FieldOwner = struct {
    domain: authority.Digest,
    authority_namespace: [24]u8,
    field: []const u8,
    index: []const u8 = "",
    edge_type: []const u8 = "",
    generation: u64 = 0,
};

pub const FieldEffects = enum { legacy_projection, canonical };
pub const FieldPreimages = std.StringHashMapUnmanaged(?[]const u8);

fn fieldOwner(source: []const u8) authority.Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/dag/field-owner/v1");
    hash.update(source);
    return hash.finalResult();
}

fn fieldDocument(a: A, txn: anytype, key: []const u8, raw: []const u8) !std.json.Value {
    const json = if (keys.isRelationalRowKey(key)) blk: {
        const store = @import("relational/rows/store.zig");
        const schema = (try @import("../schema.zig").loadSchemaVersionTxn(txn, a, try store.rowSchemaVersion(raw))) orelse return error.GraphConstraintNotReady;
        break :blk try store.decodeValueForSchemaAlloc(a, raw, schema);
    } else raw;
    return std.json.parseFromSliceLeaky(std.json.Value, a, json, .{ .allocate = .alloc_always, .parse_numbers = false });
}

fn fieldReplacement(a: A, source: []const u8, root: ?std.json.Value, field: []const u8, budget: *validation.Budget) !Replacement {
    var result: Replacement = .{ .owner = fieldOwner(source), .source = source, .targets = &.{} };
    const doc = root orelse return result;
    if (doc != .object) return result;
    const value = doc.object.get(field) orelse return result;
    if (value == .null) return result;
    const items = switch (value) {
        .string => (&value)[0..1],
        .array => value.array.items,
        else => return error.InvalidGraphEdges,
    };
    try budget.consume(.edges, items.len);
    const targets = try a.alloc([]const u8, items.len);
    for (items, targets) |item, *target| {
        if (item != .string) return error.InvalidGraphEdges;
        try budget.consume(.bytes, item.string.len);
        target.* = item.string;
    }
    @import("../sort_strings.zig").sort(targets);
    var count: usize = 0;
    for (targets) |target| {
        if (count != 0 and std.mem.eql(u8, targets[count - 1], target)) continue;
        targets[count] = target;
        count += 1;
    }
    result.targets = targets[0..count];
    return result;
}

const field_plan_key = "\x00\x00__metadata__:dag-field-plan/v1";

/// Materialize the small projection needed by row writers at the ordered
/// catalog cut. Adding unrelated indexes does not increase per-row work.
pub fn stageFieldPlan(a: A, txn: anytype, namespace: [24]u8, indexes_bytes: []const u8) !void {
    const binding = @import("artifact_publication.zig").LocalDagBinding;
    if (!try binding.hasFieldBindings(txn)) return;
    if (indexes_bytes.len == 0) {
        try txn.put(field_plan_key, "[]");
        return;
    }
    const fields = try readFieldDeclarations(a, txn, namespace, indexes_bytes);
    const encoded = try std.json.Stringify.valueAlloc(a, fields, .{ .emit_strings_as_arrays = true });
    if (encoded.len > activation.max_source_page_bytes) return error.GraphConstraintCapacity;
    try txn.put(field_plan_key, encoded);
}

fn readFieldDeclarations(a: A, txn: anytype, namespace: [24]u8, indexes_bytes: []const u8) ![]const FieldOwner {
    var fields: std.ArrayList(FieldOwner) = .empty;
    var indexes = try @import("artifact_catalog_view.zig").Iterator.init(indexes_bytes);
    while (try indexes.next()) |index| {
        if (index.kind != 3) continue;
        const bound = (try @import("artifact_publication.zig").LocalDagBinding.readForProducer(a, txn, namespace, index.name, index.generation)) orelse continue;
        defer bound.deinit();
        for (bound.value.fields orelse &.{}) |field| {
            if (fields.items.len >= 64) return error.GraphConstraintCapacity;
            try fields.append(a, .{ .domain = try authority.domain(bound.value.table_identity, index.generation, index.name, field.edge_type), .authority_namespace = bound.value.authorityKey(namespace), .field = try a.dupe(u8, field.field_name), .index = try a.dupe(u8, index.name), .edge_type = try a.dupe(u8, field.edge_type), .generation = index.generation });
        }
    }
    return fields.toOwnedSlice(a);
}

/// Derive the field portion of the same final image on source prepare and
/// commit. Catalog bindings and row afterimages share the writer snapshot.
pub fn withFieldChanges(a: A, txn: anytype, namespace: [24]u8, documents: *const FieldPreimages, physical: []BoundReplacement, mode: FieldEffects, budget: *validation.Budget) ![]BoundReplacement {
    if (documents.count() == 0) return physical;
    const raw_plan = txn.get(field_plan_key) catch |err| if (err == error.NotFound) return error.GraphConstraintNotReady else return err;
    try budget.consume(.bytes, raw_plan.len);
    var fields = try record_reader.parseFromSliceLeaky([]const FieldOwner, a, raw_plan, .{ .allocate = .alloc_always });
    // Older field plans recorded only the domain. Recover the tuple identity
    // from the ordered catalog, which uses the same cut on every replica.
    if (mode == .canonical) for (fields) |field| if (field.generation == 0) {
        const ordered = (try @import("artifact_inventory.zig").load(a, txn)) orelse return error.GraphConstraintNotReady;
        const restored = try readFieldDeclarations(a, txn, namespace, ordered.value.command.catalogs.indexes);
        if (fields.len != restored.len) return error.GraphConstraintNotReady;
        for (fields, restored) |prior, current| {
            if (!std.mem.eql(u8, &prior.domain, &current.domain) or !std.mem.eql(u8, &prior.authority_namespace, &current.authority_namespace) or !std.mem.eql(u8, prior.field, current.field)) return error.GraphConstraintNotReady;
        }
        fields = restored;
        break;
    };
    if (fields.len == 0) return physical;
    for (fields) |field| if (!std.mem.eql(u8, field.authority_namespace[0..8], namespace[0..8])) return error.GraphConstraintOwnerChanged;
    var result: std.ArrayList(BoundReplacement) = .empty;
    const mirrors = try a.alloc(bool, physical.len);
    @memset(mirrors, false);
    var iter = documents.keyIterator();
    while (iter.next()) |key| {
        try budget.consume(.requests, 2);
        const source = (try keys.decodeStoredDocumentRowKeyAlloc(a, key.*)) orelse return error.InvalidDagMutation;
        // A row can change physical encoding. Resolve the alternate spelling
        // from the same afterimage so an old-key delete cannot clear it.
        const alternate = if (keys.isRelationalRowKey(key.*)) try keys.documentKeyAlloc(a, source) else try keys.relationalRowKeyAlloc(a, source);
        if (documents.contains(alternate) and keys.isRelationalRowKey(key.*)) continue;
        var stored_key = key.*;
        const raw: ?[]const u8 = txn.get(stored_key) catch |err| blk: {
            if (err != error.NotFound) return err;
            stored_key = alternate;
            break :blk txn.get(alternate) catch |other| if (other == error.NotFound) null else return other;
        };
        const root = if (raw) |row| root: {
            try budget.consume(.bytes, row.len);
            break :root try fieldDocument(a, txn, stored_key, if (keys.isRelationalRowKey(stored_key)) try a.dupe(u8, row) else row);
        } else null;
        var before_key = key.*;
        const previous = documents.get(key.*).? orelse old: {
            before_key = alternate;
            break :old documents.get(alternate) orelse null;
        };
        const before = if (mode == .canonical and previous != null) try fieldDocument(a, txn, before_key, previous.?) else null;
        for (fields) |field| {
            try budget.consume(.requests, 1);
            const next = try fieldReplacement(a, source, root, field.field, budget);
            try result.append(a, .{ .domain = field.domain, .authority_namespace = field.authority_namespace, .replacement = next });
            if (mode == .legacy_projection) continue;
            const prior = try fieldReplacement(a, source, before, field.field, budget);
            // A field's default physical tuple is a projection of the same
            // relationship. A replica may install that projection after the
            // source vote. While the field asserts it, the row owner suffices.
            for (next.targets) |target| {
                try budget.checkpoint();
                const tuple = fieldTuple(field, source, target);
                if (findPhysical(physical, tuple)) |index| mirrors[index] = true;
            }
            var at: usize = 0;
            for (prior.targets) |target| {
                try budget.checkpoint();
                while (at < next.targets.len and std.mem.order(u8, next.targets[at], target) == .lt) at += 1;
                if (at < next.targets.len and std.mem.eql(u8, next.targets[at], target)) continue;
                var tuple = fieldTuple(field, source, target);
                // An explicitly changed tuple already carries the final
                // producer-precedence result. Otherwise check its afterimage:
                // a surviving independent artifact still enforces the edge.
                if (findPhysical(physical, tuple) != null) continue;
                try budget.consume(.requests, 1);
                const edge_key = try keys.graphEdgeArtifactKeyAlloc(a, source, field.index, field.edge_type, target);
                try budget.consume(.bytes, edge_key.len);
                const value = txn.get(edge_key) catch |err| if (err == error.NotFound) null else return err;
                if (try artifactGeneration(value) == field.generation) tuple.replacement.targets = try a.dupe([]const u8, &.{target});
                try result.append(a, tuple);
            }
        }
    }
    for (physical, mirrors) |change, mirror| if (!mirror) try result.append(a, change);
    stable_sort.sort(BoundReplacement, result.items, {}, BoundReplacement.before);
    return result.toOwnedSlice(a);
}

fn fieldTuple(field: FieldOwner, source: []const u8, target: []const u8) BoundReplacement {
    const edge: edges.GraphEdgeWrite = .{ .source = source, .target = target, .index_name = field.index, .edge_type = field.edge_type };
    return .{ .domain = field.domain, .authority_namespace = field.authority_namespace, .replacement = .{ .owner = owner(edge), .source = source, .targets = &.{} } };
}

fn findPhysical(sorted: []const BoundReplacement, tuple: BoundReplacement) ?usize {
    return std.sort.binarySearch(BoundReplacement, sorted, tuple, struct {
        fn compare(needle: BoundReplacement, element: BoundReplacement) std.math.Order {
            if (BoundReplacement.before({}, needle, element)) return .lt;
            if (BoundReplacement.before({}, element, needle)) return .gt;
            return .eq;
        }
    }.compare);
}

/// Read accepted physical graph artifacts from a single fenced root. The
/// caller supplies the currently admitted catalog generation and owns the arena.
/// The cursor advances over skipped rows as well as matching relationships.
pub fn scanAccepted(alloc: A, txn: anytype, request: activation.ScanRequest, start: []const u8, end: []const u8) !activation.ScanPage {
    if (request.index_name.len == 0 or request.edge_type.len == 0 or request.generation == 0)
        return error.InvalidDagMutation;
    const current = (try authority.SourceFence.read(txn)) orelse return error.GraphConstraintNotReady;
    if (!std.meta.eql(current, request.fence)) return error.GraphConstraintAttemptConflict;

    // Read the generation from the same snapshot as the source fence.
    try @import("artifact_inventory.zig").requireScanGeneration(alloc, txn, request.namespace, request.index_name, request.generation);

    const Clock = struct {
        fn now(_: *anyopaque) u64 {
            return 0;
        }
    };
    var clock_context: u8 = 0;
    var field_budget: validation.Budget = .{ .clock = .{ .context = &clock_context, .now = Clock.now }, .limits = .{ .bytes = activation.max_source_page_bytes } };
    const lower = try keys.documentRangeLowerAlloc(alloc, start);
    const upper = if (end.len != 0)
        try keys.documentRangeLowerAlloc(alloc, end)
    else
        (try keys.documentRangeUpperAlloc(alloc, "")) orelse return error.InvalidDagAuthority;
    if (request.after) |after| {
        if (std.mem.order(u8, after, lower) == .lt or std.mem.order(u8, after, upper) != .lt)
            return error.InvalidDagMutation;
    }

    const max_rows = 256;
    const max_bytes = activation.max_source_page_bytes;
    var cursor = try txn.openPhysicalCursorAdapter();
    defer cursor.close();
    cursor.setUpperBound(upper);
    var entry = try cursor.seekAtOrAfter(request.after orelse lower);
    if (entry) |row| {
        if (request.after) |after| if (std.mem.eql(u8, after, row.key)) {
            entry = try cursor.next();
        };
    }

    var result: std.ArrayList(Replacement) = .empty;
    var next: ?[]const u8 = null;
    var visited: usize = 0;
    var bytes: usize = 0;
    while (entry) |row| : (entry = try cursor.next()) {
        if (std.mem.order(u8, row.key, upper) != .lt) {
            entry = null;
            break;
        }
        const field_row = request.field_name != null and keys.isStoredDocumentRowKey(row.key);
        const extent = row.key.len +| (if (field_row or keys.isGraphEdgeArtifactKey(row.key)) row.value.len else 0);
        if (visited == max_rows or (visited != 0 and extent > max_bytes - bytes)) break;
        if (extent > max_bytes) return error.GraphConstraintCapacity;
        visited += 1;
        bytes += extent;
        if (next) |previous| alloc.free(previous);
        next = try alloc.dupe(u8, row.key);
        if (field_row) {
            const source = (try keys.decodeStoredDocumentRowKeyAlloc(alloc, next.?)) orelse return error.InvalidDagMutation;
            const stored = if (keys.isRelationalRowKey(next.?)) try alloc.dupe(u8, row.value) else row.value;
            const doc = try fieldDocument(alloc, txn, next.?, stored);
            const field = try fieldReplacement(alloc, source, doc, request.field_name.?, &field_budget);
            if (field.targets.len != 0) try result.append(alloc, field);
            continue;
        }
        if (try artifactReplacement(alloc, request.index_name, request.edge_type, request.generation, row.key, row.value, true)) |replacement|
            try result.append(alloc, replacement);
    }
    stable_sort.sort(Replacement, result.items, {}, lessThan);
    return .{ .next = next, .exhausted = entry == null, .replacements = try result.toOwnedSlice(alloc) };
}

/// Translate a canonical physical relationship afterimage or retirement
/// preimage using the same identity as logical producer writes. The caller
/// supplies the fenced catalog generation and an allocator for the result.
pub fn artifactReplacement(
    alloc: A,
    index_name: []const u8,
    edge_type: []const u8,
    generation: u64,
    key: []const u8,
    value: []const u8,
    present: bool,
) !?Replacement {
    if (!keys.matchesGraphEdgeIndexName(key, index_name)) return null;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const parsed = (try keys.parseGraphEdgeArtifactKeyAlloc(scratch.allocator(), key)) orelse return error.InvalidDagAuthority;
    if (!std.mem.eql(u8, parsed.edge_type, edge_type)) return null;
    const codec = @import("enrichment/artifact_codec.zig");
    const record = try codec.decodeGraphEdgeBorrowed(value);
    if (record.generation == 0 or codec.isPortableUnboundGraphEdge(value)) return error.GraphConstraintNotReady;
    if (record.generation != generation) return null;
    return try relationshipReplacement(alloc, .{
        .index_name = parsed.index_name,
        .edge_type = parsed.edge_type,
        .source = parsed.source_node orelse parsed.doc_key,
        .target = parsed.target_doc_key,
        .owner = parsed.doc_key,
        .edge_id = parsed.edge_id,
    }, present);
}

fn relationshipReplacement(alloc: A, identity: edges.GraphEdgeWrite, present: bool) !Replacement {
    const source = try alloc.dupe(u8, identity.source);
    errdefer alloc.free(source);
    if (!present) return .{ .owner = owner(identity), .source = source, .targets = &.{} };
    const targets = try alloc.alloc([]const u8, 1);
    errdefer alloc.free(targets);
    targets[0] = try alloc.dupe(u8, identity.target);
    return .{ .owner = owner(identity), .source = source, .targets = targets };
}

pub const ArtifactChange = struct {
    key: []const u8,
    before: ?u64,
    after: ?u64,
};

pub fn artifactGeneration(value: ?[]const u8) !?u64 {
    const raw = value orelse return null;
    const codec = @import("enrichment/artifact_codec.zig");
    const generation = (try codec.decodeGraphEdgeBorrowed(raw)).generation;
    if (generation == 0 or codec.isPortableUnboundGraphEdge(raw)) return error.GraphConstraintNotReady;
    return generation;
}

pub const BoundReplacement = struct {
    domain: authority.Digest,
    replacement: Replacement,
    /// Catalog binding observed while collecting the physical effects.
    authority_namespace: ?[24]u8 = null,

    fn before(_: void, left: @This(), right: @This()) bool {
        return switch (std.mem.order(u8, &left.domain, &right.domain)) {
            .lt => true,
            .gt => false,
            .eq => lessThan({}, left.replacement, right.replacement),
        };
    }
};

/// Normalize a writer's exact before/after images into ordered domain
/// replacements. The scratch arena owns the result and decoded bindings.
pub fn collectBoundArtifactChanges(alloc: A, txn: anytype, namespace: [24]u8, changes: []const ArtifactChange, budget: *validation.Budget) ![]BoundReplacement {
    const Binding = @import("artifact_publication.zig").LocalDagBinding;
    const Domain = struct { id: authority.Digest, namespace: [24]u8 };
    const Domains = std.StringHashMapUnmanaged(Domain);
    const Generations = std.AutoHashMapUnmanaged(u64, Domains);
    var catalog_bindings: std.StringHashMapUnmanaged(Generations) = .empty;
    var entries: std.ArrayList(BoundReplacement) = .empty;
    for (changes) |change| {
        if (change.before == change.after) continue;
        const parsed = (try keys.parseGraphEdgeArtifactKeyAlloc(alloc, change.key)) orelse return error.InvalidDagAuthority;
        inline for (.{ false, true }) |present| {
            if (if (present) change.after else change.before) |generation| {
                const index = try catalog_bindings.getOrPut(alloc, parsed.index_name);
                if (!index.found_existing) index.value_ptr.* = .empty;
                const cached = try index.value_ptr.getOrPut(alloc, generation);
                if (!cached.found_existing) {
                    try budget.consume(.requests, 1);
                    // The writer scratch arena owns the parsed configuration.
                    cached.value_ptr.* = .empty;
                    if (try Binding.readForProducer(alloc, txn, namespace, parsed.index_name, generation)) |binding| {
                        try cached.value_ptr.ensureTotalCapacity(alloc, @intCast(binding.value.edge_types.len));
                        for (binding.value.edge_types) |edge_type| {
                            const id = try authority.domain(binding.value.table_identity, generation, parsed.index_name, edge_type);
                            cached.value_ptr.putAssumeCapacityNoClobber(edge_type, .{ .id = id, .namespace = binding.value.authorityKey(namespace) });
                        }
                    }
                }
                if (cached.value_ptr.get(parsed.edge_type)) |domain| {
                    const replacement = try relationshipReplacement(alloc, .{
                        .index_name = parsed.index_name,
                        .edge_type = parsed.edge_type,
                        .source = parsed.source_node orelse parsed.doc_key,
                        .target = parsed.target_doc_key,
                        .owner = parsed.doc_key,
                        .edge_id = parsed.edge_id,
                    }, present);
                    try entries.append(alloc, .{ .domain = domain.id, .replacement = replacement, .authority_namespace = domain.namespace });
                }
            }
        }
    }
    stable_sort.sort(BoundReplacement, entries.items, {}, BoundReplacement.before);
    return entries.toOwnedSlice(alloc);
}

/// Bind the complete normalized source effect set to its physical root. This
/// is computed before consulting the authority so a source with no local
/// ledger can produce the same evidence as a co-located source.
pub fn sourceChangesDigest(namespace: [24]u8, entries: []const BoundReplacement) !authority.Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/dag-source-effects/v1");
    hash.update(&namespace);
    var previous: ?BoundReplacement = null;
    for (entries) |entry| {
        if (previous) |prior| if (!BoundReplacement.before({}, prior, entry)) return error.InvalidDagMutation;
        previous = entry;
        hash.update(&entry.domain);
        const digest = authority.Contributions.candidate(@splat(0), &.{entry.replacement});
        hash.update(&digest);
    }
    return hash.finalResult();
}

pub const PreparedSource = struct {
    transaction: authority.TransactionId,
    namespace: [24]u8,
    digest: authority.Digest,
    changes: []const BoundReplacement,
    field_effects: FieldEffects = .canonical,

    pub fn init(transaction: authority.TransactionId, namespace: [24]u8, changes: []const BoundReplacement) !PreparedSource {
        return .{ .transaction = transaction, .namespace = namespace, .changes = changes, .digest = try preparedSourceDigest(transaction, namespace, changes) };
    }
    pub const storage_prefix = "\x00\x00__txn_dag_source__:";

    fn storageKey(transaction: authority.TransactionId) [storage_prefix.len + 16]u8 {
        return storage_prefix.* ++ transaction;
    }

    /// Stage with the source participant's intent locks and prepare record.
    /// A retry can reuse the original packet, but cannot replace its effects.
    pub fn stage(self: PreparedSource, alloc: A, txn: anytype) !void {
        try authority.SourceFence.requireWritable(txn);
        const namespace = try txn.get(&keys.identity_namespace_key);
        if (!std.mem.eql(u8, namespace, &self.namespace)) return error.GraphConstraintOwnerChanged;
        const key = storageKey(self.transaction);
        const packet = try self.encode(alloc);
        defer alloc.free(packet);
        if (txn.get(&key)) |stored| {
            if (std.mem.eql(u8, stored, packet)) return;
            if (self.hasAuthorityBindings() and std.mem.startsWith(u8, stored, bound_magic)) {
                var prior = self;
                prior.field_effects = .legacy_projection;
                const previous = try prior.encode(alloc);
                defer alloc.free(previous);
                if (std.mem.eql(u8, stored, previous)) return;
            }
            if (self.hasAuthorityBindings() and std.mem.startsWith(u8, stored, legacy_magic)) {
                const legacy = try self.encodeVersion(alloc, false, try self.encodedSizeVersion(false));
                defer alloc.free(legacy);
                if (std.mem.eql(u8, stored, legacy)) return;
            }
            return error.GraphConstraintAttemptConflict;
        } else |err| if (err != error.NotFound) return err;
        try txn.put(&key, packet);
    }

    pub fn requireUnprepared(txn: anytype, transaction: authority.TransactionId) !void {
        if (txn.get(&storageKey(transaction))) |_| {
            return error.GraphConstraintAttemptConflict;
        } else |err| if (err != error.NotFound) return err;
    }

    pub const Image = struct {
        transaction: authority.TransactionId,
        namespace: [24]u8,
        digest: authority.Digest,
        authority_binding_digest: ?authority.Digest = null,
        field_effects: FieldEffects = .canonical,
    };

    pub fn image(self: PreparedSource) Image {
        return .{ .transaction = self.transaction, .namespace = self.namespace, .digest = self.digest, .field_effects = self.field_effects };
    }

    pub fn authorityBindingDigest(self: PreparedSource) !authority.Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/dag-source-authority-bindings/v1");
        hash.update(&self.digest);
        for (self.changes) |change| {
            const namespace = change.authority_namespace orelse return error.GraphConstraintNotReady;
            hash.update(&change.domain);
            hash.update(&namespace);
        }
        return hash.finalResult();
    }

    const Vote = @import("../transactions.zig").DagDomainPrepare;

    /// Remote receipts must come from a trusted read-index lookup on the
    /// pinned authority route. Local receipts are read in the source writer.
    pub const Acceptance = struct {
        vote: Vote,
        remote_receipt: ?authority.Receipt = null,
        authority_namespace: ?[24]u8 = null,
        source_coverage: ?authority.Digest = null,
    };

    /// Only the authenticated resolver issues coverage. It has read both
    /// packets at their pinned owners and must match every selected source
    /// replacement against the accepted candidate before dropping the payload.
    pub fn certifyAcceptedVote(self: PreparedSource, vote: Vote, receipt: authority.Receipt, namespace: [24]u8) !Acceptance {
        try self.requireAcceptedVote(vote, receipt);
        var header = vote;
        header.replacements = &.{};
        return .{ .vote = header, .remote_receipt = receipt, .authority_namespace = namespace, .source_coverage = try self.coverageDigest(header, namespace) };
    }

    fn coverageDigest(self: PreparedSource, vote: Vote, namespace: [24]u8) !authority.Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/dag-accepted-source-coverage/v1");
        hash.update(&self.digest);
        const covered = try sourceChangesDigest(self.namespace, self.changes);
        hash.update(&covered);
        hash.update(&namespace);
        hash.update(&vote.domain);
        hash.update(&vote.attempt.transaction);
        hash.update(&vote.attempt.id);
        hash.update(&vote.attempt.candidate);
        hash.update(&vote.producer_versions);
        var counters: [16]u8 = undefined;
        std.mem.writeInt(u64, counters[0..8], vote.epoch, .big);
        std.mem.writeInt(u64, counters[8..16], vote.revision, .big);
        hash.update(&counters);
        return hash.finalResult();
    }

    /// Retire a prepared source only after the exact authority
    /// decisions cover every changed domain. The native writer rechecks the
    /// final image before making the retirement or physical effects visible.
    pub fn resolve(scratch: A, txn: anytype, transaction: authority.TransactionId, committed: bool, required: bool, acceptances: []const Acceptance) !?Image {
        const key = storageKey(transaction);
        const raw = txn.get(&key) catch |err| {
            if (err != error.NotFound) return err;
            if (committed and required) return error.GraphConstraintNotReady;
            return null;
        };
        const expected: ?Image = if (committed) blk: {
            if (raw.len > max_packet_bytes) return error.InvalidDagAuthority;
            const prepared = try decode(scratch, try scratch.dupe(u8, raw));
            if (!std.mem.eql(u8, &prepared.transaction, &transaction)) return error.GraphConstraintAttemptConflict;
            try prepared.requireAcceptanceCoverage(txn, acceptances);
            var resolved_image = prepared.image();
            if (prepared.hasAuthorityBindings()) resolved_image.authority_binding_digest = try prepared.authorityBindingDigest();
            break :blk resolved_image;
        } else null;
        try txn.delete(&key);
        return expected;
    }

    fn requireDigest(self: PreparedSource) !void {
        const digest = try preparedSourceDigest(self.transaction, self.namespace, self.changes);
        if (!std.mem.eql(u8, &digest, &self.digest)) return error.GraphConstraintAttemptConflict;
    }

    /// Require one exact authority acceptance for every changed domain.
    pub fn requireAcceptances(self: PreparedSource, txn: anytype, acceptances: []const Acceptance) !void {
        _ = try self.encodedSize();
        try self.requireDigest();
        try self.requireAcceptanceCoverage(txn, acceptances);
    }

    fn requireAcceptanceCoverage(self: PreparedSource, txn: anytype, acceptances: []const Acceptance) !void {
        var local_key: ?[24]u8 = null;
        var start: usize = 0;
        for (acceptances) |acceptance| {
            const vote = acceptance.vote;
            if (start == self.changes.len or !std.mem.eql(u8, &self.changes[start].domain, &vote.domain))
                return error.GraphConstraintAttemptConflict;
            var end = start + 1;
            while (end < self.changes.len and std.mem.eql(u8, &self.changes[end].domain, &vote.domain)) : (end += 1) {}
            if (acceptance.remote_receipt == null and local_key == null)
                local_key = try @import("artifact_publication.zig").LocalDagBinding.localSourceKey(txn, self.namespace);
            const acceptance_namespace = acceptance.authority_namespace orelse (if (acceptance.remote_receipt == null) local_key.? else self.namespace);
            for (self.changes[start..end]) |change| {
                const expected = change.authority_namespace orelse continue;
                if (!std.mem.eql(u8, &expected, &acceptance_namespace) or
                    (acceptance.remote_receipt == null and !std.mem.eql(u8, &expected, &local_key.?)))
                    return error.GraphConstraintOwnerChanged;
            }
            const receipt = acceptance.remote_receipt orelse try authority.Storage.requireAccepted(txn, vote.domain, vote.revision, vote.attempt);
            var selected = self;
            selected.changes = self.changes[start..end];
            if (acceptance.source_coverage) |coverage| {
                if (vote.replacements.len != 0 or acceptance.remote_receipt == null or acceptance.authority_namespace == null)
                    return error.GraphConstraintAttemptConflict;
                try selected.requireVoteReceipt(vote, receipt);
                const expected = try selected.coverageDigest(vote, acceptance_namespace);
                if (!std.mem.eql(u8, &coverage, &expected)) return error.GraphConstraintAttemptConflict;
            } else try selected.requireAcceptedVote(vote, receipt);
            start = end;
        }
        if (start != self.changes.len) return error.GraphConstraintNotReady;
    }

    /// Verify that this source's contribution is covered by the exact vote
    /// whose acceptance was read from the authority. A read-index receipt is
    /// required from the trusted authority route before using this method.
    fn requireVoteReceipt(self: PreparedSource, vote: Vote, receipt: authority.Receipt) !void {
        if (!std.mem.eql(u8, &self.transaction, &vote.attempt.transaction) or
            !std.mem.eql(u8, &vote.domain, &receipt.domain) or
            !std.meta.eql(vote.attempt, receipt.attempt) or receipt.outcome != .accepted)
            return error.GraphConstraintAttemptConflict;
        const revision = std.math.add(u64, vote.revision, 1) catch return error.GraphConstraintRevisionChanged;
        if (receipt.revision != revision) return error.GraphConstraintRevisionChanged;
    }

    pub fn requireAcceptedVote(self: PreparedSource, vote: Vote, receipt: authority.Receipt) !void {
        try self.requireVoteReceipt(vote, receipt);
        const candidate = authority.Contributions.candidate(vote.producer_versions, vote.replacements);
        if (!std.mem.eql(u8, &candidate, &vote.attempt.candidate)) return error.GraphConstraintAttemptConflict;

        var index: usize = 0;
        var covered = false;
        for (self.changes) |change| {
            if (!std.mem.eql(u8, &change.domain, &vote.domain)) continue;
            const required = change.replacement;
            while (index < vote.replacements.len and lessThan({}, vote.replacements[index], required)) : (index += 1) {}
            if (index == vote.replacements.len) return error.GraphConstraintAttemptConflict;
            const actual = vote.replacements[index];
            if (lessThan({}, required, actual) or actual.targets.len != required.targets.len) return error.GraphConstraintAttemptConflict;
            for (actual.targets, required.targets) |target, expected| {
                if (!std.mem.eql(u8, target, expected)) return error.GraphConstraintAttemptConflict;
            }
            covered = true;
            index += 1;
        }
        if (!covered) return error.InvalidDagMutation;
    }

    pub fn readPacket(txn: anytype, transaction: authority.TransactionId) !?[]const u8 {
        const raw = txn.get(&storageKey(transaction)) catch |err| if (err == error.NotFound) return null else return err;
        if (raw.len > limits.bytes) return error.InvalidDagAuthority;
        return raw;
    }

    /// Copy the packet into the arena because the next backend lookup can
    /// invalidate a borrowed get result.
    pub fn load(scratch: A, txn: anytype, transaction: authority.TransactionId, namespace: [24]u8) !?PreparedSource {
        const raw = (try readPacket(txn, transaction)) orelse return null;
        const prepared = try decode(scratch, try scratch.dupe(u8, raw));
        if (!std.mem.eql(u8, &prepared.transaction, &transaction) or !std.mem.eql(u8, &prepared.namespace, &namespace))
            return error.GraphConstraintAttemptConflict;
        return prepared;
    }

    const legacy_magic = "DAGS\x01";
    const bound_magic = "DAGS\x02";
    const canonical_magic = "DAGS\x03";

    fn hasAuthorityBindings(self: PreparedSource) bool {
        return self.changes.len != 0 and self.changes[0].authority_namespace != null;
    }
    const limits: validation.Limits = .{};
    pub const max_packet_bytes = limits.bytes;
    pub const max_sources = limits.requests;

    /// The packet is an immutable prepare image. Its digest binds both the
    /// transaction and source namespace to the complete replacement sequence.
    pub fn encodedSize(self: PreparedSource) !usize {
        const bound = self.hasAuthorityBindings();
        for (self.changes) |change| {
            if ((change.authority_namespace != null) != bound) return error.InvalidDagMutation;
        }
        return self.encodedSizeVersion(bound);
    }

    fn encodedSizeVersion(self: PreparedSource, bound: bool) !usize {
        var size: usize = legacy_magic.len + self.transaction.len + self.namespace.len + self.digest.len + 4;
        if (bound) size += self.digest.len;
        if (self.changes.len > limits.requests) return error.GraphConstraintCapacity;
        var targets_left = limits.edges;
        for (self.changes) |change| {
            const replacement = change.replacement;
            size +|= 72 +| replacement.source.len;
            if (bound) size +|= 24;
            if (replacement.targets.len > targets_left) return error.GraphConstraintCapacity;
            targets_left -= replacement.targets.len;
            for (replacement.targets) |target| size +|= 4 +| target.len;
            if (size > limits.bytes) return error.GraphConstraintCapacity;
        }
        return size;
    }

    pub fn encode(self: PreparedSource, alloc: A) ![]u8 {
        return self.encodeVersion(alloc, self.hasAuthorityBindings(), try self.encodedSize());
    }

    fn encodeVersion(self: PreparedSource, alloc: A, bound: bool, size: usize) ![]u8 {
        try self.requireDigest();
        const binding_digest = if (bound) try self.authorityBindingDigest() else null;

        const bytes = try alloc.alloc(u8, size);
        var cursor = bytes;
        write(&cursor, if (!bound) legacy_magic else if (self.field_effects == .canonical) canonical_magic else bound_magic);
        write(&cursor, &self.transaction);
        write(&cursor, &self.namespace);
        write(&cursor, &self.digest);
        if (binding_digest) |digest| write(&cursor, &digest);
        writeCount(&cursor, self.changes.len);
        for (self.changes) |change| {
            const replacement = change.replacement;
            write(&cursor, &change.domain);
            if (bound) write(&cursor, &change.authority_namespace.?);
            write(&cursor, &replacement.owner);
            writeCount(&cursor, replacement.source.len);
            write(&cursor, replacement.source);
            writeCount(&cursor, replacement.targets.len);
            for (replacement.targets) |target| {
                writeCount(&cursor, target.len);
                write(&cursor, target);
            }
        }
        std.debug.assert(cursor.len == 0);
        return bytes;
    }

    fn write(cursor: *[]u8, bytes: []const u8) void {
        @memcpy(cursor.*[0..bytes.len], bytes);
        cursor.* = cursor.*[bytes.len..];
    }

    fn writeCount(cursor: *[]u8, count: usize) void {
        var raw: [4]u8 = undefined;
        std.mem.writeInt(u32, &raw, @intCast(count), .big);
        write(cursor, &raw);
    }

    /// Arrays belong to the caller's arena. Strings borrow the pinned packet.
    pub fn decode(scratch: A, bytes: []const u8) !PreparedSource {
        if (bytes.len > limits.bytes) return error.InvalidDagAuthority;
        const canonical = std.mem.startsWith(u8, bytes, canonical_magic);
        const bound = canonical or std.mem.startsWith(u8, bytes, bound_magic);
        if (!bound and !std.mem.startsWith(u8, bytes, legacy_magic)) return error.InvalidDagAuthority;
        var cursor = bytes[legacy_magic.len..];
        const transaction = (try take(&cursor, 16))[0..16].*;
        const namespace = (try take(&cursor, 24))[0..24].*;
        const digest = (try take(&cursor, 32))[0..32].*;
        const binding_digest = if (bound) (try take(&cursor, 32))[0..32].* else null;
        const count = try readCount(&cursor);
        const item_minimum: usize = if (bound) 96 else 72;
        if ((bound and count == 0) or count > limits.requests or count > cursor.len / item_minimum)
            return error.InvalidDagAuthority;
        const changes = try scratch.alloc(BoundReplacement, count);
        var targets_left = limits.edges;
        for (changes) |*change| {
            const domain = (try take(&cursor, 32))[0..32].*;
            const authority_namespace = if (bound) (try take(&cursor, 24))[0..24].* else null;
            const owner_id = (try take(&cursor, 32))[0..32].*;
            const source = try take(&cursor, try readCount(&cursor));
            const target_count = try readCount(&cursor);
            if (target_count > targets_left or target_count > cursor.len / 4) return error.InvalidDagAuthority;
            targets_left -= target_count;
            const targets = try scratch.alloc([]const u8, target_count);
            for (targets) |*target| target.* = try take(&cursor, try readCount(&cursor));
            change.* = .{ .domain = domain, .replacement = .{ .owner = owner_id, .source = source, .targets = targets }, .authority_namespace = authority_namespace };
        }
        if (cursor.len != 0) return error.InvalidDagAuthority;
        var prepared = try init(transaction, namespace, changes);
        prepared.field_effects = if (canonical) .canonical else .legacy_projection;
        if (!std.mem.eql(u8, &digest, &prepared.digest)) return error.GraphConstraintAttemptConflict;
        if (binding_digest) |expected| {
            const actual = try prepared.authorityBindingDigest();
            if (!std.mem.eql(u8, &expected, &actual)) return error.GraphConstraintAttemptConflict;
        }
        return prepared;
    }

    fn take(cursor: *[]const u8, len: usize) ![]const u8 {
        if (len > cursor.len) return error.InvalidDagAuthority;
        const bytes = cursor.*[0..len];
        cursor.* = cursor.*[len..];
        return bytes;
    }

    fn readCount(cursor: *[]const u8) !usize {
        return std.mem.readInt(u32, (try take(cursor, 4))[0..4], .big);
    }
};

fn preparedSourceDigest(transaction: authority.TransactionId, namespace: [24]u8, changes: []const BoundReplacement) !authority.Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/dag-prepared-source/v1");
    hash.update(&transaction);
    const effects = try sourceChangesDigest(namespace, changes);
    hash.update(&effects);
    return hash.finalResult();
}

pub const MergedSourceEffects = struct {
    versions: authority.Digest,
    replacements: []Replacement,
};

/// Combine complete, authenticated source effects into one authority vote.
/// The coordinator retains the source buffers through vote encoding.
pub fn mergePreparedSources(alloc: A, domain: authority.Digest, transaction: authority.TransactionId, sources: []const PreparedSource) !MergedSourceEffects {
    try validatePreparedSourceCohort(transaction, sources);
    return mergeValidatedSourceDomain(alloc, domain, transaction, sources);
}

/// Authenticate each source packet once, even when an authority owns many
/// domains. Results follow the caller's durable domain order.
pub fn mergePreparedSourcesForDomains(alloc: A, domains: []const authority.Digest, transaction: authority.TransactionId, sources: []const PreparedSource) ![]MergedSourceEffects {
    if (domains.len > 64) return error.GraphConstraintCapacity;
    for (domains, 0..) |domain, index| {
        if (index != 0 and std.mem.order(u8, &domains[index - 1], &domain) != .lt)
            return error.InvalidDagMutation;
    }
    try validatePreparedSourceCohort(transaction, sources);
    const results = try alloc.alloc(MergedSourceEffects, domains.len);
    errdefer alloc.free(results);
    var initialized: usize = 0;
    errdefer for (results[0..initialized]) |effect| alloc.free(effect.replacements);
    for (domains, results) |domain, *result| {
        result.* = try mergeValidatedSourceDomain(alloc, domain, transaction, sources);
        initialized += 1;
    }
    return results;
}

fn validatePreparedSourceCohort(transaction: authority.TransactionId, sources: []const PreparedSource) !void {
    const limits: validation.Limits = .{};
    if (sources.len == 0) return error.InvalidDagMutation;
    if (sources.len > PreparedSource.max_sources) return error.GraphConstraintCapacity;
    var remaining_changes = limits.requests;
    var remaining_targets = limits.edges;
    var remaining_bytes = limits.bytes;
    var previous: ?[24]u8 = null;
    for (sources) |source| {
        if (previous) |prior| if (std.mem.order(u8, &prior, &source.namespace) != .lt) return error.InvalidDagMutation;
        previous = source.namespace;
        if (!std.mem.eql(u8, &transaction, &source.transaction)) return error.GraphConstraintAttemptConflict;
        if (source.changes.len > remaining_changes) return error.GraphConstraintCapacity;
        remaining_changes -= source.changes.len;
        const packet_bytes = try source.encodedSize();
        if (packet_bytes > remaining_bytes) return error.GraphConstraintCapacity;
        remaining_bytes -= packet_bytes;
        for (source.changes) |change| {
            if (change.replacement.targets.len > remaining_targets) return error.GraphConstraintCapacity;
            remaining_targets -= change.replacement.targets.len;
        }
        try source.requireDigest();
    }
}

fn mergeValidatedSourceDomain(alloc: A, domain: authority.Digest, transaction: authority.TransactionId, sources: []const PreparedSource) !MergedSourceEffects {
    var versions = std.crypto.hash.sha2.Sha256.init(.{});
    versions.update("antfly/dag-prepared-domain-sources/v1");
    versions.update(&domain);
    versions.update(&transaction);
    var replacements: std.ArrayList(Replacement) = .empty;
    errdefer replacements.deinit(alloc);
    for (sources) |source| {
        versions.update(&source.digest);
        var start: usize = 0;
        var end = source.changes.len;
        while (start < end) {
            const middle = start + (end - start) / 2;
            if (std.mem.order(u8, &source.changes[middle].domain, &domain) == .lt) {
                start = middle + 1;
            } else end = middle;
        }
        for (source.changes[start..]) |change| {
            if (!std.mem.eql(u8, &change.domain, &domain)) break;
            try replacements.append(alloc, change.replacement);
        }
    }
    stable_sort.sort(Replacement, replacements.items, {}, lessThan);
    for (replacements.items, 0..) |next, index| {
        if (index != 0 and !lessThan({}, replacements.items[index - 1], next)) return error.InvalidDagMutation;
    }
    return .{ .versions = versions.finalResult(), .replacements = try replacements.toOwnedSlice(alloc) };
}

/// Stage all co-located contributions of a physical writer in their final
/// state. Already staged producer decisions are recognized by their manifest.
/// Stable across authority revision changes and publication delivery retries.
pub fn publicationTransaction(publication: authority.Digest) authority.TransactionId {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/dag-artifact-publication-transaction/v1");
    hash.update(&publication);
    var id: authority.TransactionId = undefined;
    hash.final(&id);
    return id;
}

pub fn stageLocalArtifactChanges(alloc: A, txn: anytype, namespace: [24]u8, entries: []const BoundReplacement, publication: ?authority.Digest, budget: *validation.Budget) !void {
    if (entries.len == 0) return;
    const local_key = try @import("artifact_publication.zig").LocalDagBinding.localSourceKey(txn, namespace);
    const source_digest = try sourceChangesDigest(namespace, entries);
    var replacements: std.ArrayList(Replacement) = .empty;
    defer replacements.deinit(alloc);
    var start: usize = 0;
    while (start < entries.len) {
        const domain = entries[start].domain;
        var end = start + 1;
        while (end < entries.len and std.mem.eql(u8, &domain, &entries[end].domain)) : (end += 1) {}
        // An absent contribution is meaningful only at the certified owner.
        // In particular, a removal on a remote source cannot be a local no-op.
        for (entries[start..end]) |entry| {
            if (entry.authority_namespace) |owner_namespace| {
                if (!std.mem.eql(u8, &owner_namespace, &local_key)) return error.GraphConstraintNotReady;
            }
        }
        const state = try authority.Storage.requireActive(txn, domain);
        replacements.clearRetainingCapacity();
        for (entries[start..end]) |entry| {
            try budget.consume(.requests, 1);
            if (try authority.Contributions.matchesReplacement(alloc, txn, domain, entry.replacement)) continue;
            try replacements.append(alloc, entry.replacement);
        }
        start = end;
        if (replacements.items.len == 0) continue;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/dag-physical-writer/v2");
        hash.update(&source_digest);
        hash.update(&domain);
        var revision: [8]u8 = undefined;
        std.mem.writeInt(u64, &revision, state.revision, .big);
        hash.update(&revision);
        if (publication) |digest| hash.update(&digest);
        const version = hash.finalResult();
        const transaction = if (publication) |digest|
            publicationTransaction(digest)
        else
            version[0..16].*;
        const vote = @import("../transactions.zig").DagDomainPrepare.fromSourceEffects(
            domain,
            state.owner_epoch,
            state.revision,
            transaction,
            version,
            replacements.items,
        );
        var witness: validation.Witness = .{};
        _ = try vote.stagePublication(alloc, txn, budget, &witness);
    }
}

fn matches(edge: anytype, index: []const u8, edge_type: []const u8) bool {
    return std.mem.eql(u8, index, edge.index_name) and std.mem.eql(u8, edge_type, edge.edge_type);
}

fn owner(edge: anytype) authority.Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/dag-visible-relationship/v1");
    // A named relationship can have several different endpoint rows over its
    // lifetime. Each row has its own membership, so retiring the old endpoint
    // and installing the new one are distinct records in the final delta.
    for ([_][]const u8{ edge.producingDocument(), edge.target, edge.edge_id }) |part| {
        var size: [8]u8 = undefined;
        std.mem.writeInt(u64, &size, part.len, .little);
        hash.update(&size);
        hash.update(part);
    }
    return hash.finalResult();
}

fn lessThan(_: void, left: Replacement, right: Replacement) bool {
    return switch (std.mem.order(u8, &left.owner, &right.owner)) {
        .lt => true,
        .gt => false,
        .eq => std.mem.order(u8, left.source, right.source) == .lt,
    };
}

test "DAG field ownership survives a missing replica projection and retains independent artifacts" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Reader = struct {
        rows: std.StringHashMap([]const u8),
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            return self.rows.get(key) orelse error.NotFound;
        }
        fn now(_: *anyopaque) u64 {
            return 0;
        }
    };
    var read = Reader{ .rows = .init(a) };
    var budget: validation.Budget = .{ .clock = .{ .context = &read, .now = Reader.now } };
    const field: FieldOwner = .{ .domain = @splat(1), .authority_namespace = @splat(2), .field = "parents", .index = "g", .edge_type = "parent", .generation = 7 };
    try read.rows.put(field_plan_key, try std.json.Stringify.valueAlloc(a, &.{field}, .{ .emit_strings_as_arrays = true }));
    const doc = try keys.documentKeyAlloc(a, "x");
    const value = "{\"parents\":\"y\"}";
    try read.rows.put(doc, value);
    var docs: FieldPreimages = .empty;
    try docs.put(a, doc, null);
    var projected = fieldTuple(field, "x", "y");
    projected.replacement.targets = &.{"y"};
    var artifacts = [_]BoundReplacement{projected};
    const leader = try withFieldChanges(a, &read, field.authority_namespace, &docs, &artifacts, .canonical, &budget);
    const follower = try withFieldChanges(a, &read, field.authority_namespace, &docs, &.{}, .canonical, &budget);
    try std.testing.expectEqualDeep(leader, follower);
    const legacy = try withFieldChanges(a, &read, field.authority_namespace, &docs, &artifacts, .legacy_projection, &budget);
    try std.testing.expectEqual(@as(usize, 2), legacy.len);
    var old_packet = try PreparedSource.init(@splat(3), field.authority_namespace, legacy);
    old_packet.field_effects = .legacy_projection;
    const recovered = try PreparedSource.decode(a, try old_packet.encode(a));
    try std.testing.expectEqual(FieldEffects.legacy_projection, recovered.image().field_effects);
    try std.testing.expectEqualDeep(legacy, recovered.changes);
    try std.testing.expectEqual(@as(usize, 1), leader.len);
    try docs.put(a, doc, value);
    try read.rows.put(doc, "{}");
    const retired = try withFieldChanges(a, &read, field.authority_namespace, &docs, &.{}, .canonical, &budget);
    try std.testing.expectEqual(@as(usize, 2), retired.len);
    for (retired) |change| try std.testing.expectEqual(@as(usize, 0), change.replacement.targets.len);
    const key = try keys.graphEdgeArtifactKeyAlloc(a, "x", "g", "parent", "y");
    try read.rows.put(key, try @import("enrichment/artifact_codec.zig").encodeGraphEdgeAlloc(a, null, 7, 1, 0, 0, ""));
    const surviving = try withFieldChanges(a, &read, field.authority_namespace, &docs, &.{}, .canonical, &budget);
    try std.testing.expectEqualDeep(projected, surviving[findPhysical(surviving, projected).?]);
}

test "DAG final graph effects retain relationship identity across publication and retirement" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const writes: []const edges.GraphEdgeWrite = &.{
        .{ .index_name = "g", .edge_type = "R", .source = "a", .target = "b", .owner = "first" },
        .{ .index_name = "g", .edge_type = "R", .source = "a", .target = "b", .owner_document = "second", .edge_id = "x" },
        .{ .index_name = "g", .edge_type = "S", .source = "b", .target = "a" },
    };
    const added = try collect(alloc, "g", "R", writes, &.{});
    try std.testing.expectEqual(@as(usize, 2), added.len);
    try std.testing.expect(!std.mem.eql(u8, &added[0].owner, &added[1].owner));
    const delete: edges.GraphEdgeDelete = .{ .index_name = "g", .edge_type = "R", .source = "a", .target = "b", .owner = "first" };
    const removed = try collect(alloc, "g", "R", &.{}, &.{delete});
    try std.testing.expectEqual(@as(usize, 1), removed.len);
    try std.testing.expectEqualDeep(owner(writes[0]), removed[0].owner);
    try std.testing.expectEqual(@as(usize, 0), removed[0].targets.len);
    try std.testing.expectError(error.InvalidDagMutation, collect(alloc, "g", "R", writes, &.{delete}));
    const physical = try keys.graphRelationshipArtifactKeyAlloc(alloc, "second", "g", "R", "b", "a", "x");
    const value = try @import("enrichment/artifact_codec.zig").encodeGraphEdgeAlloc(alloc, null, 7, 1, 0, 0, "{}");
    const installed = (try artifactReplacement(alloc, "g", "R", 7, physical, value, true)).?;
    try std.testing.expectEqualDeep(owner(writes[1]), installed.owner);
    try std.testing.expectEqualStrings(writes[1].source, installed.source);
    try std.testing.expectEqualStrings(writes[1].target, installed.targets[0]);
    const retired = (try artifactReplacement(alloc, "g", "R", 7, physical, value, false)).?;
    try std.testing.expectEqualDeep(installed.owner, retired.owner);
    try std.testing.expectEqualStrings(installed.source, retired.source);
    try std.testing.expectEqual(@as(usize, 0), retired.targets.len);
    try std.testing.expect((try artifactReplacement(alloc, "g", "R", 8, physical, value, true)) == null);
}

test "DAG source packet retains and authenticates authority bindings" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const source = try PreparedSource.init(@splat(1), @splat(2), &.{.{
        .domain = @splat(3),
        .replacement = .{ .owner = @splat(4), .source = "parent", .targets = &.{"child"} },
        .authority_namespace = @splat(5),
    }});
    const legacy = try source.encodeVersion(alloc, false, try source.encodedSizeVersion(false));
    const decoded_legacy = try PreparedSource.decode(alloc, legacy);
    try std.testing.expect(decoded_legacy.changes[0].authority_namespace == null);
    try std.testing.expectEqual(source.digest, decoded_legacy.digest);

    const packet = try source.encode(alloc);
    const decoded = try PreparedSource.decode(alloc, packet);
    try std.testing.expectEqualDeep(source.changes, decoded.changes);
    try std.testing.expectEqual(try source.authorityBindingDigest(), try decoded.authorityBindingDigest());
    // Skip the fixed header, item count, and the first domain ID.
    packet[PreparedSource.bound_magic.len + 16 + 24 + 32 + 32 + 4 + 32] ^= 1;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, PreparedSource.decode(alloc, packet));
}
