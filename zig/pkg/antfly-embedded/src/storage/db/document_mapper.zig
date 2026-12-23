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
const vector_codec = @import("antfly_vector").codec;
const regex_mod = @import("antfly_regex");
const introducer_mod = @import("../../introducer.zig");
const segment_mod = @import("../../segment.zig");
const typed_dv = @import("../../section/typed_doc_values.zig");
const analysis_mod = @import("../../search/analysis.zig");
const geo_mod = @import("../../search/geo.zig");
const schema_api = @import("../../schema/mod.zig");
const resource_manager_mod = @import("../resource_manager.zig");
const runtime_schema = @import("../schema.zig");
const relational_row_codec = @import("algebraic/relational_row_codec.zig");
const document_content_hash = @import("document_content_hash.zig");
const types = @import("types.zig");
const artifact_seeds = @import("artifact_seeds.zig");

pub const schema_less_exact_field_suffix = ".keyword";
pub const schema_less_exact_max_bytes: usize = 1024;

pub const MapperDoc = struct {
    key: []const u8,
    value: []const u8,
    /// Estimated retained bytes for a typed source whose `value` is empty.
    /// Publication planning uses this to preserve its memory bound without
    /// serializing the logical tree back to JSON.
    source_bytes: usize = 0,
    doc_ordinal: ?u32 = null,
    /// This copy's version (lite-full-text-storage.md), when indexed under one.
    doc_version: ?u64 = null,
    /// Relational scans can supply the already-decoded logical tree alongside
    /// the materialized source bytes, avoiding a whole-document JSON reparse.
    root: ?std.json.Value = null,
    root_arena: ?*std.heap.ArenaAllocator = null,
};

pub const SparseVectorData = struct {
    indices: []u32,
    values: []f32,

    pub fn deinit(self: *SparseVectorData, alloc: Allocator) void {
        alloc.free(self.indices);
        alloc.free(self.values);
        self.* = undefined;
    }
};

/// One row's preparation allocations. Keeping the region intact through the
/// store transaction lets commit structures borrow prepared slices without a
/// deep-copy promotion step.
const PreparedRowRegion = struct {
    backing: Allocator,
    arena: std.heap.ArenaAllocator,
    ref_count: std.atomic.Value(usize) = .init(1),

    fn create(backing: Allocator) !*PreparedRowRegion {
        const region = try backing.create(PreparedRowRegion);
        region.* = .{ .backing = backing, .arena = std.heap.ArenaAllocator.init(backing) };
        return region;
    }

    fn retain(self: *PreparedRowRegion) void {
        const previous = self.ref_count.fetchAdd(1, .monotonic);
        std.debug.assert(previous > 0);
    }

    pub fn release(self: *PreparedRowRegion) void {
        const previous = self.ref_count.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
        if (previous != 1) return;
        const backing = self.backing;
        self.arena.deinit();
        backing.destroy(self);
    }
};

pub const ExtractedWrite = struct {
    cleaned_value: ?[]u8,
    /// Prepared relational writes may borrow the request body when no reserved
    /// fields were stripped. The request owns that memory through commit.
    cleaned_value_owned: bool = true,
    /// A typed base document is independent of whether any consumer requested
    /// its JSON representation. Owned by the same row region as this write.
    logical_source: ?*LazyLogicalSource = null,
    graph_writes: []types.GraphEdgeWrite,
    mentioned_graph_indexes: [][]u8,
    dense_embeddings: []DenseEmbeddingWrite,
    sparse_embeddings: []SparseEmbeddingWrite,
    /// Explicit null directives; omission leaves caller-owned vectors intact.
    deleted_embedding_indexes: [][]u8 = &.{},
    /// Canonical `_artifacts`/`_chunks` seed JSON (see `artifact_seeds.zig`).
    /// Envelope-validated at extraction; producer preparation accepts each
    /// seed against its enrichment. Owned like the other extracted fields.
    artifact_seeds_json: ?[]u8 = null,
    /// Transient logical source for immediate full-text application. The tree
    /// borrows `prepared_region` and is deliberately never cloned or serialized;
    /// durable replay reconstructs the typed root from the committed AROW.
    prepared_text_root: ?std.json.Value = null,
    /// Per-row retained size estimate for the parsed logical tree. This keeps
    /// source batching proportional to typed-tree memory rather than the often
    /// much smaller original JSON byte slice.
    prepared_text_source_bytes: usize = 0,
    prepared_schema_version: u32 = 0,
    prepared_write_plan_generation: u64 = 0,
    /// When set, all ordinary fields above borrow this region. Artifact keys
    /// may either be caller-owned or borrow the batch effects arena, as recorded
    /// by `artifact_keys_owned_individually`.
    prepared_region: ?*PreparedRowRegion = null,
    artifact_keys_owned_individually: bool = true,

    pub const LazyLogicalSource = struct {
        alloc: Allocator,
        row: relational_row_codec.OrdinalRowView,
        json: ?[]u8 = null,
        field_json: std.StringHashMapUnmanaged([]u8) = .empty,

        fn value(self: *@This()) ![]const u8 {
            if (self.json) |bytes| return bytes;
            var root = try self.row.materializeRootAlloc(self.alloc);
            defer root.deinit(self.alloc);
            self.json = try std.json.Stringify.valueAlloc(self.alloc, root.root, .{});
            return self.json.?;
        }

        fn fieldValue(self: *@This(), name: []const u8) ![]const u8 {
            if (self.field_json.get(name)) |bytes| return bytes;
            var plan = try relational_row_codec.OrdinalProjectionPlan.init(self.alloc, self.row.table_schema, self.row.layout, &.{name});
            defer plan.deinit();
            const bytes = try self.row.projectAlloc(self.alloc, plan);
            errdefer self.alloc.free(bytes);
            const key = try self.alloc.dupe(u8, name);
            errdefer self.alloc.free(key);
            try self.field_json.put(self.alloc, key, bytes);
            return bytes;
        }
    };

    pub fn hasDocument(self: ExtractedWrite) bool {
        return self.cleaned_value != null or self.logical_source != null;
    }

    /// Legacy JSON consumers opt in explicitly. Typed consumers never call
    /// this; repeated JSON consumers share one request-owned rendering.
    pub fn logicalJson(self: ExtractedWrite) !?[]const u8 {
        if (self.cleaned_value) |bytes| return bytes;
        if (self.logical_source) |source| return try source.value();
        return null;
    }

    pub fn logicalJsonForField(self: ExtractedWrite, name: []const u8) !?[]const u8 {
        if (self.cleaned_value) |bytes| return bytes;
        if (self.logical_source) |source| return try source.fieldValue(name);
        return null;
    }

    pub fn clone(self: ExtractedWrite, alloc: Allocator) !ExtractedWrite {
        var out: ExtractedWrite = .{
            .cleaned_value = null,
            .cleaned_value_owned = self.cleaned_value_owned,
            .graph_writes = &.{},
            .mentioned_graph_indexes = &.{},
            .dense_embeddings = &.{},
            .sparse_embeddings = &.{},
            // A clone has no ownership relationship with the source row region.
            // Falling back to committed AROW materialization is both safe and
            // still avoids a JSON stringify/parse round trip.
            .prepared_text_root = null,
            .prepared_text_source_bytes = self.prepared_text_source_bytes,
        };
        errdefer out.deinit(alloc);
        if (try self.logicalJson()) |value| {
            out.cleaned_value = if (self.cleaned_value_owned or self.logical_source != null) try alloc.dupe(u8, value) else @constCast(value);
            out.cleaned_value_owned = self.cleaned_value_owned or self.logical_source != null;
        }
        out.graph_writes = blk: {
            const items = try alloc.alloc(types.GraphEdgeWrite, self.graph_writes.len);
            errdefer alloc.free(items);
            var initialized: usize = 0;
            errdefer for (items[0..initialized]) |*write| write.deinit(alloc);
            for (self.graph_writes, 0..) |write, i| {
                items[i] = try write.cloneAlloc(alloc);
                initialized += 1;
            }
            break :blk items;
        };
        out.mentioned_graph_indexes = try cloneNames(alloc, self.mentioned_graph_indexes);
        out.deleted_embedding_indexes = try cloneNames(alloc, self.deleted_embedding_indexes);
        if (self.artifact_seeds_json) |seeds| out.artifact_seeds_json = try alloc.dupe(u8, seeds);
        out.dense_embeddings = entries: {
            const items = try alloc.alloc(DenseEmbeddingWrite, self.dense_embeddings.len);
            errdefer alloc.free(items);
            var initialized: usize = 0;
            errdefer for (items[0..initialized]) |embedding| freeDenseEmbedding(alloc, embedding);
            for (self.dense_embeddings, 0..) |embedding, i| {
                items[i] = blk: {
                    const index_name = try alloc.dupe(u8, embedding.index_name);
                    errdefer alloc.free(index_name);
                    const doc_key = try alloc.dupe(u8, embedding.doc_key);
                    errdefer alloc.free(doc_key);
                    const artifact_key = if (embedding.artifact_key) |key| try alloc.dupe(u8, key) else null;
                    errdefer if (artifact_key) |key| alloc.free(key);
                    const vector = try alloc.dupe(f32, embedding.vector);
                    break :blk .{
                        .index_name = index_name,
                        .doc_key = doc_key,
                        .parent_doc_key = embedding.parent_doc_key,
                        .artifact_key = artifact_key,
                        .vector = vector,
                    };
                };
                initialized += 1;
            }
            break :entries items;
        };
        out.sparse_embeddings = entries: {
            const items = try alloc.alloc(SparseEmbeddingWrite, self.sparse_embeddings.len);
            errdefer alloc.free(items);
            var initialized: usize = 0;
            errdefer for (items[0..initialized]) |embedding| freeSparseEmbedding(alloc, embedding);
            for (self.sparse_embeddings, 0..) |embedding, i| {
                items[i] = blk: {
                    const index_name = try alloc.dupe(u8, embedding.index_name);
                    errdefer alloc.free(index_name);
                    const doc_key = try alloc.dupe(u8, embedding.doc_key);
                    errdefer alloc.free(doc_key);
                    const artifact_key = if (embedding.artifact_key) |key| try alloc.dupe(u8, key) else null;
                    errdefer if (artifact_key) |key| alloc.free(key);
                    const indices = try alloc.dupe(u32, embedding.indices);
                    errdefer alloc.free(indices);
                    const values = try alloc.dupe(f32, embedding.values);
                    break :blk .{
                        .index_name = index_name,
                        .doc_key = doc_key,
                        .artifact_key = artifact_key,
                        .indices = indices,
                        .values = values,
                    };
                };
                initialized += 1;
            }
            break :entries items;
        };
        return out;
    }

    fn cloneNames(alloc: Allocator, names: []const []u8) ![][]u8 {
        const items = try alloc.alloc([]u8, names.len);
        errdefer alloc.free(items);
        var initialized: usize = 0;
        errdefer for (items[0..initialized]) |name| alloc.free(name);
        for (names, 0..) |name, i| {
            items[i] = try alloc.dupe(u8, name);
            initialized += 1;
        }
        return items;
    }

    fn freeDenseEmbedding(alloc: Allocator, embedding: DenseEmbeddingWrite) void {
        alloc.free(embedding.index_name);
        alloc.free(embedding.doc_key);
        if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
        alloc.free(embedding.vector);
    }

    fn freeSparseEmbedding(alloc: Allocator, embedding: SparseEmbeddingWrite) void {
        alloc.free(embedding.index_name);
        alloc.free(embedding.doc_key);
        if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
        alloc.free(embedding.indices);
        alloc.free(embedding.values);
    }

    pub fn deinit(self: *ExtractedWrite, alloc: Allocator) void {
        if (self.prepared_region) |region| {
            if (self.artifact_keys_owned_individually) {
                for (self.dense_embeddings) |embedding|
                    if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
                for (self.sparse_embeddings) |embedding|
                    if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
            }
            region.release();
            self.* = undefined;
            return;
        }
        if (self.cleaned_value_owned) if (self.cleaned_value) |value| alloc.free(value);
        if (self.logical_source) |source| {
            if (source.json) |value| source.alloc.free(value);
            var fields = source.field_json.iterator();
            while (fields.next()) |field| {
                source.alloc.free(field.key_ptr.*);
                source.alloc.free(field.value_ptr.*);
            }
            source.field_json.deinit(source.alloc);
            source.alloc.destroy(source);
        }
        for (self.graph_writes) |*write| write.deinit(alloc);
        if (self.graph_writes.len > 0) alloc.free(self.graph_writes);
        for (self.mentioned_graph_indexes) |index_name| alloc.free(index_name);
        if (self.mentioned_graph_indexes.len > 0) alloc.free(self.mentioned_graph_indexes);
        for (self.deleted_embedding_indexes) |name| alloc.free(name);
        if (self.deleted_embedding_indexes.len > 0) alloc.free(self.deleted_embedding_indexes);
        for (self.dense_embeddings) |embedding| freeDenseEmbedding(alloc, embedding);
        if (self.dense_embeddings.len > 0) alloc.free(self.dense_embeddings);
        for (self.sparse_embeddings) |embedding| freeSparseEmbedding(alloc, embedding);
        if (self.sparse_embeddings.len > 0) alloc.free(self.sparse_embeddings);
        if (self.artifact_seeds_json) |seeds| alloc.free(seeds);
        self.* = undefined;
    }
};

/// Internal cold-scan projection, never a primary-row write. Omitted required
/// fields outside the selected constraint are not missing user input. Selected
/// required fields, types, NULL rules and the immutable layout still apply.
pub const PreparedRelationalProjection = struct {
    arena: std.heap.ArenaAllocator,
    view: relational_row_codec.OrdinalRowView,

    pub fn init(alloc: Allocator, json: []const u8, schema: runtime_schema.TableSchema, layout: *const relational_row_codec.PhysicalLayout, selected_fields: []const []const u8) !PreparedRelationalProjection {
        if (schema.version != layout.schema_version or schema.relational_columns.len != layout.column_count)
            return error.RelationalRowSchemaMismatch;
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, owned, json, .{ .allocate = .alloc_always, .parse_numbers = false });
        var required: std.ArrayList(u32) = .empty;
        for (selected_fields) |name| {
            const ordinal = layout.ordinalForName(schema.relational_columns, name) orelse return error.InvalidBatchRequest;
            if (schema.relational_columns[ordinal].required) try required.append(owned, @intCast(ordinal));
        }
        const encoded = try buildRelationalRowValueFromParsedInternal(owned, owned, parsed, schema, layout, required.items, &.{});
        return .{ .arena = arena, .view = try relational_row_codec.ordinalRowViewTrusted(encoded.bytes, schema, layout) };
    }

    pub fn deinit(self: *PreparedRelationalProjection) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

/// Request-owned document producers run before the serialized apply section.
/// The raw tree is retained for extraction; only the final logical JSON crosses
/// storage and replay boundaries. Input writes and captured readers are untouched.
pub const PreparedDocumentBatch = struct {
    arena: std.heap.ArenaAllocator,
    writes: []const types.BatchWrite,
    roots: []const ?std.json.Value,

    pub fn init(a: Allocator, input: []const types.BatchWrite, validator: schema_api.CompiledTableValidator, preserve: bool) !PreparedDocumentBatch {
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        const owned = arena.allocator();
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const writes = try owned.alloc(types.BatchWrite, input.len);
        const roots = try owned.alloc(?std.json.Value, input.len);
        for (input, writes, roots) |write, *out, *root| {
            out.* = write;
            root.* = null;
            const domain_prepared = write.prepared_domain != null;
            if (write.prepared_domain) |contract| {
                try validator.requirePreparedDomain(contract.*);
                const frozen = try owned.create(@import("../../schema/domain_handoff.zig").Contract);
                frozen.* = contract.*;
                out.prepared_domain = frozen;
            }
            if (write.key.len != 0 and (write.key[0] == 0 or write.key[0] == 1)) {
                if (write.json_null_fields.len != 0 or domain_prepared) return error.InvalidBatchRequest;
                continue;
            }
            _ = scratch.reset(.retain_capacity);
            var value = try std.json.parseFromSliceLeaky(std.json.Value, owned, write.value, .{ .parse_numbers = false });
            if (preserve) {
                if (write.json_null_fields.len != 0) return error.InvalidBatchRequest;
                // Document constraints govern new writes, as on ordinary
                // document restore. Historical bytes remain unchanged; only
                // immutable producer results are verified, never repaired.
                if (validator.execution.expressions) |program| try program.verifyJson(scratch.allocator(), value);
                root.* = value;
                continue;
            }
            // These commands do not replace the base document. A constant
            // producer must never turn an embeddings/edges-only command into
            // a destructive primary-row replacement. Preserved restore rows
            // still require complete, verified generated values.
            if (!preserve and isArtifactOnlyUpdate(value)) {
                if (write.json_null_fields.len != 0) return error.InvalidBatchRequest;
                root.* = value;
                continue;
            }
            const prepared = try validator.prepareTypedValueWithNulls(owned, scratch.allocator(), &value, write.json_null_fields, preserve or domain_prepared);
            defer prepared.deinit(owned);
            // Document bytes encode SQL NULL by absence and JSON null by a
            // present member, so typed transport markers end at this boundary.
            out.json_null_fields = &.{};
            out.value = try std.json.Stringify.valueAlloc(owned, value, .{});
            root.* = value;
        }
        return .{ .arena = arena, .writes = writes, .roots = roots };
    }
    pub fn deinit(self: *PreparedDocumentBatch) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

/// Fully owned output of the relational write preparation boundary. One JSON
/// parse supplies validation, special-field extraction, the semantic digest,
/// and the physical base row.
pub const PreparedRelationalWrite = struct {
    /// Bounded grouped projections retained with the prepared row region.
    group_changes: ?[]const @import("group_source_mutations.zig").Plan.Change = null,
    parsed: ?std.json.Parsed(std.json.Value),
    extracted: ExtractedWrite,
    packed_row: []u8,
    semantic_hash: document_content_hash.Digest,
    schema_version: u32,
    /// Borrowed immutable preparation identity. The request retains its epoch;
    /// a matching numeric version from another table/registry is not sufficient
    /// to reinterpret trusted row bytes under that registry's layout.
    physical_layout: *const relational_row_codec.PhysicalLayout,
    schema_columns: []const runtime_schema.RelationalColumn,
    metadata_finalized: bool = false,
    owned_region: ?*PreparedRowRegion = null,
    packed_row_owned_individually: bool = true,

    pub fn createSharedRegion(backing: Allocator) !*PreparedRowRegion {
        return try PreparedRowRegion.create(backing);
    }

    /// Recovery needs only the authoritative row, not transient index effects.
    /// Reuse the durable physical representation without parsing API JSON.
    pub fn copyDurableIntentRowAlloc(
        alloc: Allocator,
        bytes: []const u8,
        schema: runtime_schema.TableSchema,
        layout: *const relational_row_codec.PhysicalLayout,
        timestamp_ns: u64,
    ) ![]u8 {
        if (try relationalRowSchemaVersion(bytes) != schema.version) return error.InvalidTxnRecord;
        const digest = try relational_row_codec.rowSemanticHash(bytes);
        _ = try relational_row_codec.ordinalRowViewTrusted(bytes, schema, layout);
        const out = try alloc.dupe(u8, bytes);
        errdefer alloc.free(out);
        try relational_row_codec.finalizeOrdinalMetadata(out, digest, timestamp_ns);
        return out;
    }

    pub fn init(
        alloc: Allocator,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedRelationalWrite {
        return try initWithScratch(alloc, alloc, key, document_json, validator, table_schema, physical_layout);
    }

    /// `scratch` owns only preparation-temporary validation/hash/clone data;
    /// every field retained by the returned row is allocated from `alloc`.
    pub fn initWithScratch(
        alloc: Allocator,
        scratch: Allocator,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedRelationalWrite {
        return try initWithAllocators(
            alloc,
            alloc,
            scratch,
            false,
            key,
            document_json,
            validator,
            table_schema,
            physical_layout,
            null,
            false,
            &.{},
        );
    }

    /// Transaction preparation consumes the parsed root before resetting its
    /// worker arena; only the packed row and extracted side effects survive.
    pub fn initWithTransientParse(
        alloc: Allocator,
        scratch: Allocator,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedRelationalWrite {
        return try initWithAllocators(alloc, scratch, scratch, false, key, document_json, validator, table_schema, physical_layout, null, false, &.{});
    }

    pub fn initTyped(alloc: Allocator, parse_alloc: Allocator, scratch: Allocator, retain_text_root: bool, key: []const u8, document_json: []const u8, validator: ?schema_api.CompiledTableValidator, table_schema: runtime_schema.TableSchema, physical_layout: *const relational_row_codec.PhysicalLayout, json_null_fields: []const []const u8, preserve: bool) !PreparedRelationalWrite {
        return initWithAllocators(alloc, parse_alloc, scratch, retain_text_root, key, document_json, validator, table_schema, physical_layout, null, preserve, json_null_fields);
    }

    pub fn initTypedInSharedRegion(region: *PreparedRowRegion, scratch: Allocator, retain_text_root: bool, key: []const u8, document_json: []const u8, validator: ?schema_api.CompiledTableValidator, table_schema: runtime_schema.TableSchema, physical_layout: *const relational_row_codec.PhysicalLayout, json_null_fields: []const []const u8, preserve: bool) !PreparedRelationalWrite {
        var prepared = try initTyped(region.arena.allocator(), if (retain_text_root) region.arena.allocator() else scratch, scratch, retain_text_root, key, document_json, validator, table_schema, physical_layout, json_null_fields, preserve);
        region.retain();
        prepared.owned_region = region;
        if (retain_text_root) prepared.extracted.prepared_text_root = prepared.parsedValue();
        return prepared;
    }

    /// Split transient parse ownership from retained row ownership. Batch
    /// workers parse into their resettable scratch arena while the packed row
    /// and extracted effects land in the worker's retained output region. The
    /// caller must consume `parsedValue` and call `releaseParsed` before
    /// resetting `parse_alloc`.
    fn initWithAllocators(
        alloc: Allocator,
        parse_alloc: Allocator,
        scratch: Allocator,
        retain_text_root: bool,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
        durable_row: ?[]const u8,
        preserve_logical_values: bool,
        json_null_fields: []const []const u8,
    ) !PreparedRelationalWrite {
        var intent_digest: ?document_content_hash.Digest = null;
        const parsed = if (durable_row) |bytes| blk: {
            if (try relationalRowSchemaVersion(bytes) != table_schema.version) return error.InvalidTxnRecord;
            intent_digest = try relational_row_codec.rowSemanticHash(bytes);
            _ = try relational_row_codec.ordinalRowViewTrusted(bytes, table_schema, physical_layout);
            var special = try std.json.parseFromSlice(std.json.Value, parse_alloc, document_json, .{ .parse_numbers = false });
            errdefer special.deinit();
            if (special.value != .object) return error.InvalidTxnRecord;
            var fields = special.value.object.iterator();
            while (fields.next()) |field| {
                if (!isSpecialField(field.key_ptr.*)) return error.InvalidTxnRecord;
            }
            break :blk special;
        } else std.json.parseFromSlice(std.json.Value, parse_alloc, document_json, .{ .parse_numbers = false }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        return finishParsed(alloc, scratch, retain_text_root, key, document_json, validator, table_schema, physical_layout, durable_row, preserve_logical_values, json_null_fields, parsed, intent_digest, false);
    }

    /// Consume a request-owned parsed candidate without serializing or parsing
    /// it again after BEFORE triggers. The same root drives validation, index
    /// extraction, semantic hashing and the physical row. Ownership transfers
    /// on both success and failure.
    pub fn initParsedTyped(alloc: Allocator, scratch: Allocator, retain_text_root: bool, key: []const u8, original_json: []const u8, validator: ?schema_api.CompiledTableValidator, table_schema: runtime_schema.TableSchema, physical_layout: *const relational_row_codec.PhysicalLayout, json_null_fields: []const []const u8, preserve: bool, owned: std.json.Parsed(std.json.Value)) !PreparedRelationalWrite {
        return finishParsed(alloc, scratch, retain_text_root, key, original_json, validator, table_schema, physical_layout, null, preserve, json_null_fields, owned, null, true);
    }

    fn finishParsed(alloc: Allocator, scratch: Allocator, retain_text_root: bool, key: []const u8, document_json: []const u8, validator: ?schema_api.CompiledTableValidator, table_schema: runtime_schema.TableSchema, physical_layout: *const relational_row_codec.PhysicalLayout, durable_row: ?[]const u8, preserve_logical_values: bool, json_null_fields: []const []const u8, owned: std.json.Parsed(std.json.Value), intent_digest: ?document_content_hash.Digest, force_logical_source: bool) !PreparedRelationalWrite {
        var parsed = owned;
        errdefer parsed.deinit();
        var effective_json_null_fields = std.ArrayListUnmanaged([]const u8).empty;
        defer effective_json_null_fields.deinit(scratch);
        if (json_null_fields.len != 0) {
            if (durable_row != null or parsed.value != .object or json_null_fields.len > table_schema.relational_columns.len) return error.InvalidBatchRequest;
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            defer seen.deinit(scratch);
            for (json_null_fields) |name| {
                const ordinal = physical_layout.ordinalForName(table_schema.relational_columns, name) orelse return error.InvalidBatchRequest;
                const column = table_schema.relational_columns[ordinal];
                if (!column.is_json or column.json_kind != .any) return error.InvalidBatchRequest;
                const datum = parsed.value.object.get(name) orelse return error.InvalidBatchRequest;
                if (datum != .null or (try seen.getOrPut(scratch, name)).found_existing) return error.InvalidBatchRequest;
                try effective_json_null_fields.append(scratch, name);
            }
        }
        if (durable_row == null) if (validator) |compiled| {
            // Defaults and stored generated values cross the same immutable
            // schema boundary as CHECKs, extraction, indexes and logical hash.
            // Durable intents have already crossed it and must never evaluate
            // the current expression plan again during replay.
            const prepared = try compiled.prepareTypedValueWithNulls(parsed.arena.allocator(), scratch, &parsed.value, effective_json_null_fields.items, preserve_logical_values);
            // The result belongs to the parsed row region and remains alive
            // through extraction, physical encoding and semantic hashing.
            effective_json_null_fields.clearRetainingCapacity();
            try effective_json_null_fields.appendSlice(scratch, prepared.fields);
        };

        var extracted = extractWriteFromParsedPrepared(
            alloc,
            key,
            document_json,
            parsed.value,
            null,
            true,
        ) catch |err| switch (@as(anyerror, err)) {
            error.InvalidGraphEdges,
            error.InvalidEmbeddingField,
            error.InvalidVectorDimensions,
            error.InvalidVectorValue,
            error.InvalidSparseVector,
            error.UnsupportedReservedField,
            error.InvalidArtifactSeed,
            error.ArtifactSeedNotAccepted,
            error.InvalidCharacter,
            error.Overflow,
            error.InvalidNumber,
            => return if (durable_row == null) error.InvalidBatchRequest else error.InvalidTxnRecord,
            else => return err,
        };
        errdefer extracted.deinit(alloc);
        // This recursive retained-size estimate is used only to budget a parsed
        // tree that survives into full-text publication. Most relational writes
        // do not target a text index, so keep their preparation to validation,
        // extraction, and row construction without an otherwise dead DOM walk.
        if (retain_text_root)
            extracted.prepared_text_source_bytes = estimateJsonValueRetainedBytes(parsed.value);

        // Durable intents have already crossed the schema/physical boundary.
        // Verify their checksum and identity, but do not validate, hash, or
        // encode their logical content again during commit/recovery.
        if (durable_row) |bytes| {
            const packed_bytes = try alloc.dupe(u8, bytes);
            errdefer alloc.free(packed_bytes);
            const source = try alloc.create(ExtractedWrite.LazyLogicalSource);
            errdefer alloc.destroy(source);
            source.* = .{ .alloc = alloc, .row = try relational_row_codec.ordinalRowViewTrusted(packed_bytes, table_schema, physical_layout) };
            if (extracted.cleaned_value_owned) if (extracted.cleaned_value) |value| alloc.free(value);
            extracted.cleaned_value = null;
            extracted.cleaned_value_owned = false;
            extracted.logical_source = source;
            return .{
                .parsed = parsed,
                .extracted = extracted,
                .packed_row = packed_bytes,
                .semantic_hash = intent_digest.?,
                .schema_version = table_schema.version,
                .physical_layout = physical_layout,
                .schema_columns = table_schema.relational_columns,
            };
        }
        const prepared_row = try buildRelationalRowValueFromParsedInternal(
            alloc,
            scratch,
            parsed.value,
            table_schema,
            physical_layout,
            physical_layout.required_ordinals,
            effective_json_null_fields.items,
        );
        errdefer alloc.free(prepared_row.bytes);
        const generated = if (validator) |compiled| if (compiled.execution.expressions) |expressions| expressions.bindings.len != 0 else false else false;
        if (force_logical_source or generated) {
            // Original API JSON predates defaults/generated evaluation. Lazy
            // JSON consumers (including deferred text publication) must render
            // the typed authority, never index that obsolete input snapshot.
            const source = try alloc.create(ExtractedWrite.LazyLogicalSource);
            errdefer alloc.destroy(source);
            source.* = .{ .alloc = alloc, .row = try relational_row_codec.ordinalRowViewTrusted(prepared_row.bytes, table_schema, physical_layout) };
            if (extracted.cleaned_value_owned) if (extracted.cleaned_value) |value| alloc.free(value);
            extracted.cleaned_value = null;
            extracted.cleaned_value_owned = false;
            extracted.logical_source = source;
        }
        return .{
            .parsed = parsed,
            .extracted = extracted,
            .packed_row = prepared_row.bytes,
            .semantic_hash = prepared_row.semantic_hash,
            .schema_version = table_schema.version,
            .physical_layout = physical_layout,
            .schema_columns = table_schema.relational_columns,
        };
    }

    pub fn finalizeMetadata(self: *PreparedRelationalWrite, timestamp_ns: u64) !void {
        if (self.metadata_finalized) return;
        try relational_row_codec.finalizeOrdinalMetadata(self.packed_row, self.semantic_hash, timestamp_ns);
        self.metadata_finalized = true;
    }

    /// Trusted because this request just encoded the row. This view is valid
    /// even before timestamp/checksum finalization and borrows the row region.
    pub fn typedView(self: *const PreparedRelationalWrite, schema: runtime_schema.TableSchema, layout: *const relational_row_codec.PhysicalLayout) !relational_row_codec.OrdinalRowView {
        if (self.schema_version != schema.version or self.physical_layout != layout or
            self.schema_columns.ptr != schema.relational_columns.ptr or self.schema_columns.len != schema.relational_columns.len)
            return error.RelationalRowSchemaMismatch;
        return try relational_row_codec.ordinalRowViewTrusted(self.packed_row, schema, layout);
    }

    pub fn initInOwnedRegion(
        backing: Allocator,
        scratch: Allocator,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedRelationalWrite {
        const region = try PreparedRowRegion.create(backing);
        errdefer region.release();
        var prepared = try initWithScratch(
            region.arena.allocator(),
            scratch,
            key,
            document_json,
            validator,
            table_schema,
            physical_layout,
        );
        prepared.owned_region = region;
        return prepared;
    }

    /// Prepare into a worker-owned region shared by multiple rows. A batch
    /// retains one reference per completed row, allowing commit structures to
    /// release rows independently without creating an arena (and allocator
    /// page chain) for every document.
    pub fn initInSharedRegion(
        region: *PreparedRowRegion,
        scratch: Allocator,
        retain_text_root: bool,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedRelationalWrite {
        return try initInSharedRegionFromIntent(region, scratch, retain_text_root, key, document_json, validator, table_schema, physical_layout, null);
    }

    pub fn initFromIntent(
        alloc: Allocator,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
        durable_row: ?[]const u8,
    ) !PreparedRelationalWrite {
        return try initWithAllocators(alloc, alloc, alloc, false, key, document_json, validator, table_schema, physical_layout, durable_row, false, &.{});
    }

    /// A restore is not a new mutation: preserve missing values and verify
    /// stored generated results instead of applying current defaults or
    /// repairing invalid generated fields. Type/CHECK validation remains live.
    pub fn initPreserved(
        alloc: Allocator,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedRelationalWrite {
        return initWithAllocators(alloc, alloc, alloc, false, key, document_json, validator, table_schema, physical_layout, null, true, &.{});
    }

    pub fn initInSharedRegionPreserved(
        region: *PreparedRowRegion,
        scratch: Allocator,
        retain_text_root: bool,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
    ) !PreparedRelationalWrite {
        var prepared = try initWithAllocators(region.arena.allocator(), if (retain_text_root) region.arena.allocator() else scratch, scratch, retain_text_root, key, document_json, validator, table_schema, physical_layout, null, true, &.{});
        region.retain();
        prepared.owned_region = region;
        if (retain_text_root) prepared.extracted.prepared_text_root = prepared.parsedValue();
        return prepared;
    }

    pub fn initInSharedRegionFromIntent(
        region: *PreparedRowRegion,
        scratch: Allocator,
        retain_text_root: bool,
        key: []const u8,
        document_json: []const u8,
        validator: ?schema_api.CompiledTableValidator,
        table_schema: runtime_schema.TableSchema,
        physical_layout: *const relational_row_codec.PhysicalLayout,
        durable_row: ?[]const u8,
    ) !PreparedRelationalWrite {
        var prepared = try initWithAllocators(
            region.arena.allocator(),
            if (retain_text_root) region.arena.allocator() else scratch,
            scratch,
            retain_text_root,
            key,
            document_json,
            validator,
            table_schema,
            physical_layout,
            durable_row,
            false,
            &.{},
        );
        region.retain();
        prepared.owned_region = region;
        if (retain_text_root) prepared.extracted.prepared_text_root = prepared.parsedValue();
        return prepared;
    }

    pub fn preparationAllocator(self: *PreparedRelationalWrite, fallback: Allocator) Allocator {
        return if (self.owned_region) |region| region.arena.allocator() else fallback;
    }

    pub fn deinit(self: *PreparedRelationalWrite, alloc: Allocator) void {
        if (self.owned_region) |region| {
            if (self.parsed) |*parsed| parsed.deinit();
            // Ordinary extracted state belongs to the row arena. Artifact keys
            // either have individual ownership or borrow the batch-effects
            // arena which outlives this row.
            if (self.extracted.artifact_keys_owned_individually) {
                for (self.extracted.dense_embeddings) |embedding|
                    if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
                for (self.extracted.sparse_embeddings) |embedding|
                    if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
            }
            region.release();
            self.* = undefined;
            return;
        }
        if (self.parsed) |*parsed| parsed.deinit();
        self.extracted.deinit(alloc);
        if (self.packed_row_owned_individually and self.packed_row.len != 0) alloc.free(self.packed_row);
        self.* = undefined;
    }

    pub fn parsedValue(self: *const PreparedRelationalWrite) std.json.Value {
        return self.parsed.?.value;
    }

    /// Materialize only a consumer's named top-level field. Direct vector
    /// consumers instead read the ordinal payload and never call this method.
    pub fn requireLogicalField(self: *PreparedRelationalWrite, name: []const u8) !void {
        const source = self.extracted.logical_source orelse return;
        if (self.parsed.?.value.object.contains(name)) return;
        const ordinal = source.row.ordinalForName(name) orelse return;
        const cell = (try source.row.findCell(ordinal)) orelse return;
        const alloc = self.parsed.?.arena.allocator();
        const value = try relational_row_codec.ownedJsonValueFromCellAlloc(alloc, source.row.table_schema.relational_columns[ordinal], cell);
        try self.parsed.?.value.object.put(alloc, try alloc.dupe(u8, name), value);
    }

    pub fn requireLogicalRoot(self: *PreparedRelationalWrite) !void {
        const source = self.extracted.logical_source orelse return;
        var iterator = try source.row.cellIterator();
        while (try iterator.next()) |cell| try self.requireLogicalField(source.row.table_schema.relational_columns[cell.ordinal].name);
    }

    pub fn releaseParsed(self: *PreparedRelationalWrite) void {
        if (self.parsed) |*parsed| parsed.deinit();
        self.parsed = null;
    }

    /// Region-backed rows transfer the shared owner. For individually allocated
    /// rows, lazy logical projections borrow the packed row: the caller must
    /// retain this preparation, or takePackedRow() and retain those bytes, until
    /// the extracted effects are consumed. The pinned schema must also survive.
    pub fn takeExtracted(self: *PreparedRelationalWrite) ExtractedWrite {
        if (self.owned_region) |region| {
            if (self.parsed) |*parsed| parsed.deinit();
            self.parsed = null;
            self.extracted.prepared_region = region;
            self.owned_region = null;
            self.packed_row_owned_individually = false;
        }
        const extracted = self.extracted;
        self.extracted = .{
            .cleaned_value = null,
            .cleaned_value_owned = false,
            .graph_writes = &.{},
            .mentioned_graph_indexes = &.{},
            .dense_embeddings = &.{},
            .sparse_embeddings = &.{},
            .prepared_text_root = null,
        };
        return extracted;
    }

    pub fn takePackedRow(self: *PreparedRelationalWrite) []u8 {
        const row_bytes = self.packed_row;
        self.packed_row = &.{};
        return row_bytes;
    }
};

pub fn estimateJsonValueRetainedBytes(value: std.json.Value) usize {
    var total: usize = @sizeOf(std.json.Value);
    switch (value) {
        .string => |text| total +|= text.len,
        .number_string => |text| total +|= text.len,
        .array => |array| {
            total +|= @sizeOf(std.json.Array);
            for (array.items) |item| total +|= estimateJsonValueRetainedBytes(item);
        },
        .object => |object| {
            total +|= @sizeOf(std.json.ObjectMap);
            var iterator = object.iterator();
            while (iterator.next()) |entry| {
                total +|= entry.key_ptr.*.len +| 2 * @sizeOf(usize);
                total +|= estimateJsonValueRetainedBytes(entry.value_ptr.*);
            }
        },
        else => {},
    }
    return total;
}

pub const DenseEmbeddingWrite = struct {
    index_name: []u8,
    doc_key: []u8,
    parent_doc_key: ?[]const u8 = null,
    artifact_key: ?[]u8 = null,
    vector: []f32,
};

pub const SparseEmbeddingWrite = struct {
    index_name: []u8,
    doc_key: []u8,
    artifact_key: ?[]u8 = null,
    indices: []u32,
    values: []f32,
};

pub const ObservedFieldAnalyzer = struct {
    field_name: []u8,
    analyzer_name: []u8,
    field_type: runtime_schema.AntflyType = .text,
    do_index: bool = true,
    store: bool = false,
    doc_values: bool = false,
    sortable: bool = false,
    missing_null_policy: runtime_schema.MissingNullPolicy = .missing_rejected,
    include_in_all: bool = false,

    pub fn mapping(self: ObservedFieldAnalyzer) runtime_schema.FieldMapping {
        return .{
            .field_type = self.field_type,
            .do_index = self.do_index,
            .store = self.store,
            .doc_values = self.doc_values,
            .sortable = self.sortable,
            .missing_null_policy = self.missing_null_policy,
            .include_in_all = self.include_in_all,
            .analyzer = self.analyzer_name,
        };
    }
};

pub const BuildTextSegmentResult = struct {
    segment: ?[]u8 = null,
    observed_field_analyzers: []ObservedFieldAnalyzer = &.{},

    pub fn deinit(self: *BuildTextSegmentResult, alloc: Allocator) void {
        if (self.segment) |segment| alloc.free(segment);
        for (self.observed_field_analyzers) |item| {
            alloc.free(item.field_name);
            alloc.free(item.analyzer_name);
        }
        if (self.observed_field_analyzers.len > 0) alloc.free(self.observed_field_analyzers);
        self.* = undefined;
    }
};

pub const default_text_segment_target_bytes: usize = 32 * 1024 * 1024;

pub const BuildTextSegmentsOptions = struct {
    contribution_cache: ?*introducer_mod.AnalyzedContributionCache = null,
    /// Encoded results belong to the caller's allocator. Transient builders
    /// may have a shorter, reclaiming lifetime even when results use a region.
    scratch_allocator: ?Allocator = null,
    postings_run_io: ?std.Io = null,
    postings_run_directory: []const u8 = ".",
    target_segment_bytes: usize = default_text_segment_target_bytes,
    target_build_memory_bytes: ?usize = null,
    doc_scratch_retained_bytes: ?usize = null,
    index_sort: []const segment_mod.SegmentIndexSortField = &.{},
    profile: ?*introducer_mod.BuildTextProfile = null,
    profile_timings: bool = true,
    /// Resident-memory samples around each phase; costly per segment.
    profile_working_set: bool = true,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    store_document_source: bool = true,
    store_source_columns: bool = false,
};

pub const BuildTextSegmentsResult = struct {
    segments: [][]u8 = &.{},
    observed_field_analyzers: []ObservedFieldAnalyzer = &.{},

    pub fn deinit(self: *BuildTextSegmentsResult, alloc: Allocator) void {
        for (self.segments) |segment| {
            if (segment.len > 0) alloc.free(segment);
        }
        if (self.segments.len > 0) alloc.free(self.segments);
        for (self.observed_field_analyzers) |item| {
            alloc.free(item.field_name);
            alloc.free(item.analyzer_name);
        }
        if (self.observed_field_analyzers.len > 0) alloc.free(self.observed_field_analyzers);
        self.* = undefined;
    }
};

pub const TextProjectionBatch = struct {
    docs: []const introducer_mod.TextDocument,
    observed_field_analyzers: []const ObservedFieldAnalyzer = &.{},
};

/// Bind projected vectors once per producer batch. Payload views borrow the
/// producer or its ColumnOwner; selected text fields need no per-row object.
pub const TextColumnProjection = struct {
    batch: @import("../rowsource/types.zig").ColumnBatch,
    paths: []const []const u8,
    columns: []const ?@import("../rowsource/types.zig").ColumnVector,
    pub fn bind(a: Allocator, batch_: @import("../rowsource/types.zig").ColumnBatch, paths: []const []const u8) !TextColumnProjection {
        const columns = try a.alloc(?@import("../rowsource/types.zig").ColumnVector, paths.len);
        for (columns, paths) |*column, path| column.* = batch_.findColumn(path);
        return .{ .batch = batch_, .paths = paths, .columns = columns };
    }
    fn value(self: TextColumnProjection, a: Allocator, row: usize, index: usize) !std.json.Value {
        if (row >= self.batch.rowCount()) return error.InvalidSqlBackendResponse;
        if (std.mem.eql(u8, self.paths[index], "_id")) return .{ .string = try @import("../rowsource/identity.zig").allocId(a, self.batch.rowRef(row)) };
        const column = self.columns[index] orelse return .null;
        if (column.nulls.isNull(row)) return .null;
        return column.values.jsonAt(a, row);
    }
};

pub const TextProjectionBatchBuilder = struct {
    arena: Allocator,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
    selected_field: ?[]const u8 = null,
    store_source_columns: bool = false,
    selected_plans: std.StringHashMapUnmanaged(SelectedValueFields) = .empty,
    text_docs: std.ArrayListUnmanaged(introducer_mod.TextDocument) = .empty,
    numeric_coverage_terminals: std.StringHashMapUnmanaged(*NumericCoverageNode) = .empty,
    numeric_coverage_emitted: std.ArrayListUnmanaged(*NumericCoverageNode) = .empty,
    numeric_coverage_root: NumericCoverageNode = .{},
    omitted_text_sources: OmittedTextSources = .empty,
    numeric_coverage_fields: ?[]const []const u8 = null,
    numeric_witness_segment_bytes: usize = 0,

    pub fn init(
        arena: Allocator,
        text_analysis: introducer_mod.TextAnalysisConfig,
        schema: ?runtime_schema.TableSchema,
        observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
    ) TextProjectionBatchBuilder {
        return .{
            .arena = arena,
            .text_analysis = text_analysis,
            .schema = schema,
            .observed_field_analyzers = observed_field_analyzers,
        };
    }

    pub fn initWithSelectedField(
        arena: Allocator,
        text_analysis: introducer_mod.TextAnalysisConfig,
        schema: ?runtime_schema.TableSchema,
        observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
        selected_field: ?[]const u8,
    ) TextProjectionBatchBuilder {
        var builder = init(arena, text_analysis, schema, observed_field_analyzers);
        builder.selected_field = selected_field;
        return builder;
    }

    pub fn initWithSourceColumns(arena: Allocator, text_analysis: introducer_mod.TextAnalysisConfig, schema: ?runtime_schema.TableSchema, observed: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer), selected: ?[]const u8) TextProjectionBatchBuilder {
        var builder = initWithSelectedField(arena, text_analysis, schema, observed, selected);
        builder.store_source_columns = true;
        return builder;
    }

    pub fn deinit(self: *TextProjectionBatchBuilder) void {
        self.text_docs.deinit(self.arena);
        self.* = undefined;
    }

    pub fn appendSourceDoc(self: *TextProjectionBatchBuilder, doc: TextProjectionSourceDoc) !void {
        return try self.appendSourceDocWithSelectedField(doc, self.selected_field);
    }

    /// Append one source document with a source-local field projection. This
    /// keeps one analyzer/schema-aware batch builder while allowing a union
    /// index to consume artifact streams with different record shapes.
    pub fn appendSourceDocWithSelectedField(
        self: *TextProjectionBatchBuilder,
        doc: TextProjectionSourceDoc,
        selected_field: ?[]const u8,
    ) !void {
        return self.appendSourceDocForIndex(doc, selected_field, false);
    }

    fn selectedPlan(self: *TextProjectionBatchBuilder, field: []const u8) !SelectedValueFields {
        const schema = self.schema orelse return .{};
        if (self.selected_plans.get(field)) |plan| return plan;
        const plan = SelectedValueFields.resolve(schema, field);
        try self.selected_plans.put(self.arena, try self.arena.dupe(u8, field), plan);
        return plan;
    }

    /// Empty primary rows still belong to a complete default index. Retain
    /// their identities for match_all, filters and sorting without inventing
    /// postings. The catalog supplies this proof per source document.
    pub fn appendSourceDocForIndex(
        self: *TextProjectionBatchBuilder,
        doc: TextProjectionSourceDoc,
        selected_field: ?[]const u8,
        retain_empty: bool,
    ) !void {
        const has_selected_field = selected_field != null;
        const extraction_root = doc.typed_source orelse doc.root;
        const extracted = if (selected_field) |field|
            try extractSelectedTextField(self.arena, extraction_root, field, try self.selectedPlan(field), self.text_analysis)
        else if (self.schema == null and doc.schema_less_fast_projection)
            ExtractedTextFields{ .fields = doc.schema_less_text_fields }
        else
            try extractTextFieldsFromValue(self.arena, extraction_root, self.text_analysis, self.schema, self.observed_field_analyzers, &self.omitted_text_sources);
        if (!retain_empty and extracted.fields.len == 0 and !extracted.recursive_typed_fields and extracted.infer_type_dynamic_paths.len == 0 and !extractedHasTypedFields(extracted)) return;

        const order = if (!has_selected_field) try mappedIndexSortProjection(self.arena, extraction_root, self.schema, extracted.typed_fields) else IndexSortProjection{};
        const had_numeric_schema = self.numeric_coverage_fields != null;
        const has_numeric_source = !has_selected_field and doc.root == .object and self.schema != null;
        const rejections = if (has_numeric_source)
            try self.numericCoverageRejections(doc.root.object, extracted.typed_fields orelse &.{})
        else
            &.{};
        const shared = self.numeric_coverage_fields orelse &.{};
        const complete_numeric_fields = if (has_numeric_source) shared else &.{};
        const new_shared_count = if (had_numeric_schema) 0 else shared.len;
        try self.text_docs.append(self.arena, .{
            .index_sort_values = order.values,
            .complete_numeric_fields = complete_numeric_fields,
            .numeric_coverage_rejections = rejections,
            .numeric_coverage_bytes = new_shared_count * @sizeOf([]const u8) + rejections.len * @sizeOf(introducer_mod.NumericCoverageRejection),
            .numeric_witness_segment_bytes = if (complete_numeric_fields.len == 0) 0 else self.numeric_witness_segment_bytes,
            .index_sort_projection_valid = order.valid and !has_selected_field,
            .id = doc.key,
            .stored_data = if (self.store_source_columns) "" else doc.stored_data,
            .stored_source = doc.typed_source,
            .stored_source_bytes = if (self.store_source_columns and doc.typed_source != null) try @import("../typed_json.zig").encodedSize(doc.typed_source.?) else 0,
            .doc_ordinal = doc.doc_ordinal,
            .doc_version = doc.doc_version,
            .text_fields = extracted.fields,
            .recursive_typed_fields = extracted.recursive_typed_fields,
            .infer_type_dynamic_paths = extracted.infer_type_dynamic_paths,
            .unindexed_paths = extracted.unindexed_paths,
            // A selected-field index must not inherit typed doc values from the
            // whole source document. Besides violating the projection contract,
            // doing so would let filters and sorts observe fields the index was
            // explicitly configured not to consume.
            .typed_fields = if (has_selected_field) &.{} else extracted.typed_fields orelse if (doc.typed_source == null) &.{} else null,
            .typed_source = if (has_selected_field) null else if (extracted.typed_fields == null) doc.typed_source else null,
        });
    }

    fn numericCoverageRejections(
        self: *TextProjectionBatchBuilder,
        root: std.json.ObjectMap,
        projected: []const introducer_mod.TypedFieldValue,
    ) ![]const introducer_mod.NumericCoverageRejection {
        const alloc = self.arena;
        if (self.numeric_coverage_fields == null) {
            var eligible: std.ArrayList([]const u8) = .empty;
            for (self.schema.?.exact_fields) |field| {
                if (!runtime_schema.supportsNumericRangeCoverage(field)) continue;
                try eligible.append(alloc, field.field);
                var node = &self.numeric_coverage_root;
                var components = std.mem.splitScalar(u8, field.field, '.');
                while (components.next()) |part| {
                    const child = try node.children.getOrPut(alloc, part);
                    if (!child.found_existing) {
                        const end = if (components.index) |next| next - 1 else field.field.len;
                        const created = try alloc.create(NumericCoverageNode);
                        created.* = .{ .path = field.field[0..end] };
                        child.value_ptr.* = created;
                    }
                    node = child.value_ptr.*;
                }
                node.terminal = true;
                try self.numeric_coverage_terminals.put(alloc, field.field, node);
            }
            const names = try eligible.toOwnedSlice(alloc);
            self.numeric_coverage_fields = names;
            self.numeric_witness_segment_bytes = segment_mod.estimateNumericRangeWitnessBytes(names);
        }
        if (self.numeric_coverage_fields.?.len == 0) return &.{};

        const emitted = &self.numeric_coverage_emitted;
        defer {
            for (emitted.items) |node| node.observed = null;
            emitted.clearRetainingCapacity();
        }
        for (projected) |typed| {
            const node = self.numeric_coverage_terminals.get(typed.field_name) orelse continue;
            const duplicate = node.observed != null;
            if (!duplicate) try emitted.append(alloc, node);
            const numeric: ?typed_dv.NumericValue = if (duplicate or typed.conflicted or typed.value != .numeric_val)
                null
            else
                typed.value.numeric_val;
            node.observed = @as(??typed_dv.NumericValue, numeric);
        }

        var rejected: std.ArrayList(introducer_mod.NumericCoverageRejection) = .empty;
        try self.numeric_coverage_root.rejectIncomplete(alloc, root, &rejected);
        // A projected value with no matching source path cannot prove absence.
        for (emitted.items) |node| {
            if (node.observed != null) try rejected.append(alloc, .{ .path = node.path, .kind = .field });
        }
        return rejected.toOwnedSlice(alloc);
    }

    /// Borrow only under a retained column lease. Otherwise promote source
    /// values to the builder arena. Stored projections always own their tree.
    pub fn appendColumnRow(self: *TextProjectionBatchBuilder, projection: TextColumnProjection, row: usize, key: []const u8, store_source: bool, borrowed: bool) !usize {
        var input_bytes: usize = key.len + 128;
        if (self.selected_field) |field| if (!store_source) {
            const index = for (projection.paths, 0..) |path, i| {
                if (std.mem.eql(u8, path, field)) break i;
            } else return input_bytes;
            const raw = try projection.value(self.arena, row, index);
            const value = if (borrowed) raw else try cloneJsonValue(self.arena, raw);
            var values: std.ArrayListUnmanaged([]const u8) = .empty;
            try collectFieldValues(self.arena, &values, value, "");
            var fields: std.ArrayListUnmanaged(introducer_mod.TextField) = .empty;
            const plan = try self.selectedPlan(field);
            for (values.items) |text| {
                input_bytes +|= text.len;
                try plan.append(self.arena, &fields, field, text, self.text_analysis);
            }
            if (fields.items.len != 0) try self.text_docs.append(self.arena, .{ .id = key, .stored_data = "", .text_fields = fields.items, .typed_fields = &.{}, .index_sort_projection_valid = false });
            return input_bytes;
        };
        var root: std.json.Value = .{ .object = .empty };
        for (projection.paths, 0..) |path, index| {
            const raw = try projection.value(self.arena, row, index);
            const value = if (borrowed and !store_source) raw else try cloneJsonValue(self.arena, raw);
            try putTextProjectionPath(self.arena, &root, path, value);
            if (value == .string) input_bytes +|= value.string.len;
        }
        const stored = if (store_source and !self.store_source_columns) try std.json.Stringify.valueAlloc(self.arena, root, .{}) else "";
        input_bytes +|= if (store_source and self.store_source_columns) @as(usize, @intCast(try @import("../typed_json.zig").encodedSize(root))) else stored.len;
        try self.appendSourceDoc(.{ .key = key, .root = root, .stored_data = stored, .typed_source = if (store_source) root else null });
        return input_bytes;
    }

    pub fn batch(self: *const TextProjectionBatchBuilder) TextProjectionBatch {
        return .{
            .docs = self.text_docs.items,
            .observed_field_analyzers = if (self.observed_field_analyzers) |items| items.items else &.{},
        };
    }
};

fn putTextProjectionPath(a: Allocator, root: *std.json.Value, path: []const u8, value: std.json.Value) !void {
    if (std.mem.indexOfScalar(u8, path, '.')) |dot| {
        const key = path[0..dot];
        if (!root.object.contains(key)) try root.object.put(a, key, .{ .object = .empty });
        const child = root.object.getPtr(key).?;
        if (child.* != .object) return error.InvalidTextProjectionPath;
        try putTextProjectionPath(a, child, path[dot + 1 ..], value);
    } else try root.object.put(a, path, value);
}

/// The same source-to-representation resolution used for exact value queries.
pub const SelectedValueFields = struct {
    keyword: ?[]const u8 = null,
    substring: ?[]const u8 = null,

    pub fn resolve(schema: runtime_schema.TableSchema, field: []const u8) SelectedValueFields {
        return .{
            .keyword = runtime_schema.resolveLogicalTextRepresentation(schema, field, "keyword"),
            .substring = runtime_schema.resolveLogicalTextRepresentation(schema, field, "substring"),
        };
    }

    pub fn changesPostings(self: SelectedValueFields, schema: runtime_schema.TableSchema, source: []const u8) bool {
        // Since before selected companions, the writer emits the selected root
        // for every string. The catalog installs declared root analyzers from
        // full_text_documents (except _all), with index overrides winning.
        for ([_]?[]const u8{ self.keyword, self.substring }) |name| {
            const emitted = name orelse continue;
            if (schema.full_text_documents.len == 0 or std.mem.eql(u8, source, "_all") or !std.mem.eql(u8, emitted, source)) return true;
        }
        return false;
    }

    fn append(self: SelectedValueFields, a: Allocator, out: *std.ArrayListUnmanaged(introducer_mod.TextField), field: []const u8, text: []const u8, analysis: introducer_mod.TextAnalysisConfig) !void {
        const start = out.items.len;
        try appendSchemaLessStringTextFields(a, out, field, text);
        inline for (.{ self.keyword, self.substring }, .{ "keyword", "substring" }) |maybe_name, analyzer| {
            if (maybe_name) |name| {
                // The root, _all and the bounded legacy exact field may already
                // have been emitted for this value. Never double its positions.
                for (out.items[start..]) |*emitted| {
                    if (std.mem.eql(u8, emitted.field_name, name)) {
                        emitted.analyzer = introducer_mod.resolveAnalyzerName(analyzer, analysis);
                        break;
                    }
                } else try out.append(a, .{
                    .field_name = name,
                    .source_field = out.items[start].source_field,
                    .text = text,
                    .analyzer = introducer_mod.resolveAnalyzerName(analyzer, analysis),
                });
            }
        }
    }
};

/// Project exactly one source field while retaining the original stored
/// document. Missing, null, and non-text values produce no postings. Arrays
/// are traversed so a selected multi-valued string field remains searchable.
fn extractSelectedTextField(
    alloc: Allocator,
    root: std.json.Value,
    field: []const u8,
    plan: SelectedValueFields,
    analysis: introducer_mod.TextAnalysisConfig,
) !ExtractedTextFields {
    var values = std.ArrayListUnmanaged([]const u8).empty;
    defer values.deinit(alloc);
    try collectFieldValues(alloc, &values, root, field);
    if (values.items.len == 0) return .{ .fields = &.{} };

    var fields = std.ArrayListUnmanaged(introducer_mod.TextField).empty;
    defer fields.deinit(alloc);
    for (values.items) |value| try plan.append(alloc, &fields, field, value, analysis);
    return .{ .fields = try alloc.dupe(introducer_mod.TextField, fields.items) };
}

pub const TextProjectionSourceDoc = struct {
    key: []const u8,
    root: std.json.Value,
    stored_data: []const u8,
    typed_source: ?std.json.Value,
    doc_ordinal: ?u32 = null,
    doc_version: ?u64 = null,
    schema_less_text_fields: []const introducer_mod.TextField = &.{},
    schema_less_fast_projection: bool = false,
};

pub const TextProjectionSourceBatch = struct {
    docs: []const TextProjectionSourceDoc,
};

pub const TextProjectionOptions = struct {
    vector_field_paths: []const []const u8 = &.{},
    strip_numeric_array_heuristic: bool = true,
    schema_less_fast_projection: bool = false,
    /// Full-text segments normally keep the primary store authoritative for
    /// source retrieval. Disable this to avoid carrying/stringifying a second
    /// document representation through projection and segment construction.
    retain_stored_data: bool = true,
};

const ExtractedTextFields = struct {
    fields: []const introducer_mod.TextField,
    recursive_typed_fields: bool = false,
    infer_type_dynamic_paths: []const []const u8 = &.{},
    unindexed_paths: []const []const u8 = &.{},
    typed_fields: ?[]const introducer_mod.TypedFieldValue = null,
};

fn extractedHasTypedFields(extracted: ExtractedTextFields) bool {
    return if (extracted.typed_fields) |fields| fields.len > 0 else false;
}

pub fn buildTextSegmentFromDocuments(
    alloc: Allocator,
    docs: []const MapperDoc,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
) !?[]u8 {
    const result = try buildTextSegmentFromDocumentsWithMetadata(alloc, docs, text_analysis, schema);
    defer {
        for (result.observed_field_analyzers) |item| {
            alloc.free(item.field_name);
            alloc.free(item.analyzer_name);
        }
        if (result.observed_field_analyzers.len > 0) alloc.free(result.observed_field_analyzers);
    }
    return result.segment;
}

pub fn buildTextSegmentFromDocumentsWithMetadata(
    alloc: Allocator,
    docs: []const MapperDoc,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
) !BuildTextSegmentResult {
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var observed_field_analyzers = std.ArrayListUnmanaged(ObservedFieldAnalyzer).empty;
    try validateIndexSortForSchema(schema);

    const projection_batch = try buildTextProjectionBatch(arena, docs, text_analysis, schema, &observed_field_analyzers);

    if (projection_batch.docs.len == 0) {
        return .{
            .segment = null,
            .observed_field_analyzers = try cloneObservedFieldAnalyzers(alloc, observed_field_analyzers.items),
        };
    }
    const index_sort = try indexSortFieldsForSchemaAlloc(arena, schema);
    const segment = try introducer_mod.buildSegmentFromTextWithAnalysisOptions(alloc, projection_batch.docs, &analysis_mod.default_analyzer, text_analysis, .{
        .index_sort = index_sort,
    });
    return .{
        .segment = segment,
        .observed_field_analyzers = try cloneObservedFieldAnalyzers(alloc, observed_field_analyzers.items),
    };
}

pub fn buildTextSegmentsFromDocumentsWithMetadata(
    alloc: Allocator,
    docs: []const MapperDoc,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
    options: BuildTextSegmentsOptions,
) !BuildTextSegmentsResult {
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var observed_field_analyzers = std.ArrayListUnmanaged(ObservedFieldAnalyzer).empty;
    try validateIndexSortForSchema(schema);
    const projection_batch = try buildTextProjectionBatch(arena, docs, text_analysis, schema, &observed_field_analyzers);

    var build_options = options;
    if (build_options.index_sort.len == 0) {
        build_options.index_sort = try indexSortFieldsForSchemaAlloc(arena, schema);
    }
    const segments = try buildTextSegmentsFromProjectionBatch(alloc, projection_batch, text_analysis, build_options);
    errdefer freeTextSegments(alloc, segments);

    return .{
        .segments = segments,
        .observed_field_analyzers = try cloneObservedFieldAnalyzers(alloc, observed_field_analyzers.items),
    };
}

pub fn indexSortFieldsForSchemaAlloc(
    alloc: Allocator,
    schema: ?runtime_schema.TableSchema,
) ![]const segment_mod.SegmentIndexSortField {
    try validateIndexSortForSchema(schema);
    const index_sort = if (schema) |s| s.index_sort else &.{};
    if (index_sort.len == 0) return &.{};
    const fields = try alloc.alloc(segment_mod.SegmentIndexSortField, index_sort.len);
    for (index_sort, 0..) |field, i| {
        fields[i] = .{
            .field = field.field,
            .desc = field.desc,
        };
    }
    return fields;
}

fn sortFieldIsReservedId(field: []const u8) bool {
    return std.mem.eql(u8, field, "_id");
}

fn validateIndexSortField(schema: runtime_schema.TableSchema, field: runtime_schema.IndexSortField) !void {
    if (sortFieldIsReservedId(field.field)) return;
    const mapping = runtime_schema.resolveDeclaredFieldType(schema, field.field) orelse return error.UnsupportedQueryRequest;
    if (!runtime_schema.fieldTypeIsSortableScalar(mapping.field_type)) return error.UnsupportedQueryRequest;
    if (!mapping.doc_values or !mapping.sortable) return error.UnsupportedQueryRequest;
}

fn validateIndexSortForSchema(schema: ?runtime_schema.TableSchema) !void {
    const resolved_schema = schema orelse return;
    const index_sort = resolved_schema.index_sort;
    if (index_sort.len == 0) return;
    if (!sortFieldIsReservedId(index_sort[index_sort.len - 1].field)) return error.UnsupportedQueryRequest;
    if (index_sort[index_sort.len - 1].desc) return error.UnsupportedQueryRequest;
    for (index_sort, 0..) |field, i| {
        if (field.field.len == 0) return error.UnsupportedQueryRequest;
        for (index_sort[0..i]) |prior| {
            if (std.mem.eql(u8, prior.field, field.field)) return error.UnsupportedQueryRequest;
        }
        try validateIndexSortField(resolved_schema, field);
    }
}

pub fn buildTextProjectionBatch(
    arena: Allocator,
    docs: []const MapperDoc,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
) !TextProjectionBatch {
    const source = try buildTextProjectionSourceBatchWithOptions(arena, docs, .{
        .schema_less_fast_projection = schema == null,
        .strip_numeric_array_heuristic = schema == null,
    });
    return try buildTextProjectionBatchFromSource(arena, source.docs, text_analysis, schema, observed_field_analyzers);
}

pub fn buildTextProjectionSourceBatch(
    arena: Allocator,
    docs: []const MapperDoc,
) !TextProjectionSourceBatch {
    return try buildTextProjectionSourceBatchWithOptions(arena, docs, .{});
}

pub fn buildTextProjectionSourceBatchWithOptions(
    arena: Allocator,
    docs: []const MapperDoc,
    opts: TextProjectionOptions,
) !TextProjectionSourceBatch {
    var source_docs = std.ArrayListUnmanaged(TextProjectionSourceDoc).empty;
    defer source_docs.deinit(arena);

    for (docs) |doc| {
        try appendTextProjectionSourceDoc(arena, &source_docs, doc.key, doc.value, doc.doc_ordinal, doc.doc_version, doc.root, opts);
    }

    return .{
        .docs = try arena.dupe(TextProjectionSourceDoc, source_docs.items),
    };
}

pub fn buildTextProjectionSourceBatchFromWrites(
    arena: Allocator,
    writes: []const types.BatchWrite,
) !TextProjectionSourceBatch {
    return try buildTextProjectionSourceBatchFromWritesWithOptions(arena, writes, .{});
}

pub fn buildTextProjectionSourceBatchFromWritesWithOptions(
    arena: Allocator,
    writes: []const types.BatchWrite,
    opts: TextProjectionOptions,
) !TextProjectionSourceBatch {
    var source_docs = std.ArrayListUnmanaged(TextProjectionSourceDoc).empty;
    defer source_docs.deinit(arena);

    for (writes) |write| {
        try appendTextProjectionSourceDoc(arena, &source_docs, write.key, write.value, null, null, null, opts);
    }

    return .{
        .docs = try arena.dupe(TextProjectionSourceDoc, source_docs.items),
    };
}

fn appendTextProjectionSourceDoc(
    arena: Allocator,
    source_docs: *std.ArrayListUnmanaged(TextProjectionSourceDoc),
    key: []const u8,
    value: []const u8,
    doc_ordinal: ?u32,
    doc_version: ?u64,
    prepared_root: ?std.json.Value,
    opts: TextProjectionOptions,
) !void {
    if (prepared_root) |root| {
        const stored_projection = try fullTextStoredProjection(arena, root, value, opts);
        try source_docs.append(arena, .{
            .key = key,
            .root = root,
            .stored_data = stored_projection.stored_data,
            .typed_source = stored_projection.typed_source,
            .doc_ordinal = doc_ordinal,
            .doc_version = doc_version,
        });
        return;
    }
    if (opts.schema_less_fast_projection and canUseSchemaLessRawTextFastPath(value, opts)) {
        try source_docs.append(arena, .{
            .key = key,
            .root = .null,
            .stored_data = if (opts.retain_stored_data) value else "",
            .typed_source = null,
            .doc_ordinal = doc_ordinal,
            .doc_version = doc_version,
            .schema_less_text_fields = try extractStringFieldsNoSchemaRaw(arena, value, opts),
            .schema_less_fast_projection = true,
        });
        return;
    }

    // Preserve decimal tokens so a rounded projection cannot attest exact
    // source equality merely because the source parser rounded it too.
    const parsed = try std.json.parseFromSlice(std.json.Value, arena, value, .{ .parse_numbers = false });
    const root = parsed.value;
    const stored_projection = try fullTextStoredProjection(arena, root, value, opts);
    try source_docs.append(arena, .{
        .key = key,
        .root = root,
        .stored_data = stored_projection.stored_data,
        .typed_source = stored_projection.typed_source,
        .doc_ordinal = doc_ordinal,
        .doc_version = doc_version,
    });
}

pub fn buildTextProjectionBatchFromSource(
    arena: Allocator,
    source_docs: []const TextProjectionSourceDoc,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
) !TextProjectionBatch {
    var builder = TextProjectionBatchBuilder.init(arena, text_analysis, schema, observed_field_analyzers);
    defer builder.deinit();
    for (source_docs) |doc| {
        try builder.appendSourceDoc(doc);
    }

    return .{
        .docs = try arena.dupe(introducer_mod.TextDocument, builder.text_docs.items),
        .observed_field_analyzers = if (observed_field_analyzers) |items| items.items else &.{},
    };
}

pub fn buildTextSegmentFromProjectionBatch(
    alloc: Allocator,
    projection_batch: TextProjectionBatch,
    text_analysis: introducer_mod.TextAnalysisConfig,
) !?[]u8 {
    if (projection_batch.docs.len == 0) return null;
    return try buildTextSegmentFromProjectionBatchWithProfile(alloc, projection_batch, text_analysis, null);
}

fn buildTextSegmentFromProjectionBatchWithProfile(
    alloc: Allocator,
    projection_batch: TextProjectionBatch,
    text_analysis: introducer_mod.TextAnalysisConfig,
    profile: ?*introducer_mod.BuildTextProfile,
) !?[]u8 {
    if (projection_batch.docs.len == 0) return null;
    return try introducer_mod.buildSegmentFromTextWithAnalysisOptions(alloc, projection_batch.docs, &analysis_mod.default_analyzer, text_analysis, .{
        .profile = profile,
    });
}

fn buildTextOptionsFromSegmentOptions(options: BuildTextSegmentsOptions) introducer_mod.BuildTextOptions {
    var build_options = introducer_mod.BuildTextOptions{
        .contribution_cache = options.contribution_cache,
        .profile = options.profile,
        .profile_timings = options.profile_timings,
        .profile_working_set = options.profile_working_set,
        .resource_manager = options.resource_manager,
        .postings_run_io = options.postings_run_io,
        .postings_run_directory = options.postings_run_directory,
        .index_sort = options.index_sort,
        .store_document_source = options.store_document_source,
        .store_source_columns = options.store_source_columns,
    };
    if (options.target_build_memory_bytes) |target| build_options.build_memory_target_bytes = target;
    if (options.doc_scratch_retained_bytes) |retained| build_options.doc_scratch_retained_bytes = retained;
    return build_options;
}

pub fn writeTextSegmentFromProjectionBatchToSink(
    alloc: Allocator,
    projection_batch: TextProjectionBatch,
    text_analysis: introducer_mod.TextAnalysisConfig,
    build_options: introducer_mod.BuildTextOptions,
    sink: *segment_mod.SegmentSink,
) !void {
    if (projection_batch.docs.len == 0) return;
    try introducer_mod.writeSegmentFromTextWithAnalysisOptions(alloc, projection_batch.docs, &analysis_mod.default_analyzer, text_analysis, build_options, sink);
}

pub fn buildTextSegmentsFromProjectionBatch(
    alloc: Allocator,
    projection_batch: TextProjectionBatch,
    text_analysis: introducer_mod.TextAnalysisConfig,
    options: BuildTextSegmentsOptions,
) ![][]u8 {
    const Collector = struct {
        alloc: Allocator,
        analysis: introducer_mod.TextAnalysisConfig,
        scratch_allocator: Allocator,
        segments: std.ArrayListUnmanaged([]u8) = .empty,
        pub fn consume(self: *@This(), chunk: TextProjectionBatch, build_options: introducer_mod.BuildTextOptions) !void {
            var output = segment_mod.MemorySegmentSink.init(self.alloc);
            defer output.deinit();
            var sink = output.sink();
            try introducer_mod.writeSegmentFromTextWithAnalysisOptions(self.scratch_allocator, chunk.docs, &analysis_mod.default_analyzer, self.analysis, build_options, &sink);
            const bytes = try output.finishOwned();
            errdefer self.alloc.free(bytes);
            if (bytes.len == 0) {
                self.alloc.free(bytes);
                return;
            }
            try self.segments.append(self.alloc, bytes);
        }
    };
    var collector: Collector = .{ .alloc = alloc, .analysis = text_analysis, .scratch_allocator = options.scratch_allocator orelse alloc };
    errdefer {
        for (collector.segments.items) |bytes| alloc.free(bytes);
        collector.segments.deinit(alloc);
    }
    try consumeTextProjectionChunks(projection_batch, options, &collector);
    return collector.segments.toOwnedSlice(alloc);
}

/// Consume each bounded input chunk synchronously. The consumer can choose a
/// file or memory sink and take ownership immediately; no batch of encoded
/// segments or duplicate handoff buffers is required.
pub fn consumeTextProjectionChunks(batch_: TextProjectionBatch, options: BuildTextSegmentsOptions, consumer: anytype) !void {
    const build_options = buildTextOptionsFromSegmentOptions(options);
    var start: usize = 0;
    while (start < batch_.docs.len) {
        const split = try introducer_mod.splitTextDocumentsForBuildBudget(options.scratch_allocator orelse introducer_mod.textBuildScratchAllocator(), batch_.docs, start, .{
            .target_build_memory_bytes = options.target_build_memory_bytes orelse build_options.build_memory_target_bytes,
            .target_segment_bytes = @max(@as(usize, 1), options.target_segment_bytes),
        });
        try consumer.consume(.{ .docs = batch_.docs[start..split.end], .observed_field_analyzers = &.{} }, build_options);
        start = split.end;
    }
}

pub fn freeTextSegments(alloc: Allocator, segments: [][]u8) void {
    for (segments) |segment| {
        if (segment.len > 0) alloc.free(segment);
    }
    if (segments.len > 0) alloc.free(segments);
}

pub fn splitProjectionDocsEnd(docs: []const introducer_mod.TextDocument, start: usize, target_bytes: usize) usize {
    var total: usize = 0;
    var end = start;
    while (end < docs.len) : (end += 1) {
        const doc_bytes = estimateProjectedTextDocBytes(docs[end]);
        if (end > start and total +| doc_bytes > target_bytes) break;
        total +|= doc_bytes;
    }
    return end;
}

fn estimateProjectedTextDocBytes(doc: introducer_mod.TextDocument) usize {
    var total: usize = 64 + doc.id.len + @max(doc.stored_data.len, @as(usize, @intCast(doc.stored_source_bytes)));
    total +|= doc.numericCoverageInputBytes();
    for (doc.text_fields) |field| {
        total +|= 16 + field.field_name.len + field.text.len;
    }
    if (doc.typed_fields) |typed_fields| {
        total +|= typed_fields.len * 32;
        for (typed_fields) |field| total +|= field.field_name.len;
    }
    for (doc.infer_type_dynamic_paths) |path| total +|= path.len;
    return total;
}

fn cloneObservedFieldAnalyzers(
    alloc: Allocator,
    items: []const ObservedFieldAnalyzer,
) ![]ObservedFieldAnalyzer {
    if (items.len == 0) return &.{};

    const cloned = try alloc.alloc(ObservedFieldAnalyzer, items.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |item| {
            alloc.free(item.field_name);
            alloc.free(item.analyzer_name);
        }
        alloc.free(cloned);
    }
    for (items, 0..) |item, i| {
        cloned[i] = .{
            .field_name = try alloc.dupe(u8, item.field_name),
            .analyzer_name = try alloc.dupe(u8, item.analyzer_name),
            .field_type = item.field_type,
            .do_index = item.do_index,
            .store = item.store,
            .doc_values = item.doc_values,
            .sortable = item.sortable,
            .missing_null_policy = item.missing_null_policy,
            .include_in_all = item.include_in_all,
        };
        initialized += 1;
    }
    return cloned;
}

pub fn extractDenseVectorField(
    alloc: Allocator,
    data: []const u8,
    field_name: []const u8,
    dims: u32,
) !?[]f32 {
    var scanner = std.json.Scanner.initCompleteInput(alloc, data);
    defer scanner.deinit();

    switch (try scanner.next()) {
        .object_begin => {},
        else => return null,
    }

    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .object_end => {
                _ = try scanner.next();
                return null;
            },
            .string => {},
            else => return null,
        }

        const key_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, key_token);
        const key = jsonTokenSlice(key_token) orelse return error.InvalidEmbeddingField;
        if (!std.mem.eql(u8, key, field_name)) {
            try scanner.skipValue();
            continue;
        }

        switch (try scanner.next()) {
            .array_begin => {},
            else => return null,
        }

        const values = try alloc.alloc(f32, dims);
        errdefer alloc.free(values);

        var count: usize = 0;
        while (true) {
            switch (try scanner.peekNextTokenType()) {
                .array_end => {
                    _ = try scanner.next();
                    if (count != dims) return error.InvalidVectorDimensions;
                    return values;
                },
                .number => {},
                else => return error.InvalidVectorValue,
            }

            if (count >= dims) return error.InvalidVectorDimensions;
            const value_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
            defer freeJsonAllocatedToken(alloc, value_token);
            const value_bytes = jsonTokenSlice(value_token) orelse return error.InvalidVectorValue;
            values[count] = try std.fmt.parseFloat(f32, value_bytes);
            count += 1;
        }
    }
}

/// A physical vector is already converted and validated. Index consumers use
/// those exact values; JSON columns retain the document extraction contract.
pub fn extractDenseVectorFieldFromPrepared(
    alloc: Allocator,
    row: relational_row_codec.OrdinalRowView,
    root: std.json.Value,
    field_name: []const u8,
    dims: u32,
) !?[]f32 {
    if (row.ordinalForName(field_name)) |ordinal| {
        const cell = (try row.findCell(ordinal)) orelse return null;
        if (cell.is_null) return null;
        if (cell.is_dense_vector) {
            if (cell.value.bytes_val.len / @sizeOf(f32) != dims) return error.InvalidVectorDimensions;
            return try relational_row_codec.decodeDenseVectorValueAlloc(alloc, cell.value.bytes_val);
        }
    }
    return try extractDenseVectorFieldFromParsed(alloc, root, field_name, dims);
}

pub fn extractDenseVectorFieldFromParsed(
    alloc: Allocator,
    root: std.json.Value,
    field_name: []const u8,
    dims: u32,
) !?[]f32 {
    if (root != .object) return null;
    const field = root.object.get(field_name) orelse return null;
    return extractDenseVectorFromValue(alloc, field, dims);
}

/// Field-oriented producers share document vector validation without building
/// a synthetic object around an already selected value.
pub fn extractDenseVectorFromValue(alloc: Allocator, field: std.json.Value, dims: u32) !?[]f32 {
    if (field != .array) return null;
    if (field.array.items.len != dims) return error.InvalidVectorDimensions;
    const values = try alloc.alloc(f32, dims);
    errdefer alloc.free(values);
    for (field.array.items, 0..) |item, i| values[i] = relational_row_codec.denseVectorElement(item) catch return error.InvalidVectorValue;
    return values;
}

/// Decode a direct-field vector from an ordinal cell payload. Unlike the
/// document extractor this parses only the selected column, so rebuild memory
/// and CPU are independent of unrelated document size.
pub fn extractDenseVectorValue(
    alloc: Allocator,
    data: []const u8,
    dims: u32,
) ![]f32 {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, data, .{});
    defer parsed.deinit();
    const values = try parseDenseEmbeddingValue(alloc, parsed.value);
    errdefer alloc.free(values);
    if (values.len != dims) return error.InvalidVectorDimensions;
    return values;
}

/// Extract a dense vector into caller-owned scratch without retaining a
/// decoded allocation. Used by bounded exact-score fallback batches for
/// pre-artifact direct-field indexes.
pub fn extractDenseVectorFieldInto(
    alloc: Allocator,
    data: []const u8,
    field_name: []const u8,
    dims: u32,
    scratch: []f32,
) !?[]const f32 {
    if (scratch.len < dims) return error.BufferTooSmall;
    var scanner = std.json.Scanner.initCompleteInput(alloc, data);
    defer scanner.deinit();
    switch (try scanner.next()) {
        .object_begin => {},
        else => return null,
    }
    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .object_end => {
                _ = try scanner.next();
                return null;
            },
            .string => {},
            else => return null,
        }
        const key_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, key_token);
        const key = jsonTokenSlice(key_token) orelse return error.InvalidEmbeddingField;
        if (!std.mem.eql(u8, key, field_name)) {
            try scanner.skipValue();
            continue;
        }
        switch (try scanner.next()) {
            .array_begin => {},
            else => return null,
        }
        var count: usize = 0;
        while (true) {
            switch (try scanner.peekNextTokenType()) {
                .array_end => {
                    _ = try scanner.next();
                    if (count != dims) return error.InvalidVectorDimensions;
                    return scratch[0..count];
                },
                .number => {},
                else => return error.InvalidVectorValue,
            }
            if (count >= dims) return error.InvalidVectorDimensions;
            const value_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
            defer freeJsonAllocatedToken(alloc, value_token);
            const value_bytes = jsonTokenSlice(value_token) orelse return error.InvalidVectorValue;
            scratch[count] = try std.fmt.parseFloat(f32, value_bytes);
            count += 1;
        }
    }
}

pub fn extractSparseVectorField(
    alloc: Allocator,
    data: []const u8,
    field_name: []const u8,
) !?SparseVectorData {
    return extractSparseVectorFieldRawFast(alloc, data, field_name) catch |raw_err| switch (raw_err) {
        error.UnsupportedSparseFastPath => return extractSparseVectorFieldFast(alloc, data, field_name) catch |err| switch (err) {
            error.UnsupportedSparseFastPath => return extractSparseVectorFieldSlow(alloc, data, field_name),
            else => return err,
        },
        else => return raw_err,
    };
}

pub fn extractSparseVectorFieldFromParsed(
    alloc: Allocator,
    root: std.json.Value,
    field_name: []const u8,
) !?SparseVectorData {
    if (root != .object) return null;
    const field = root.object.get(field_name) orelse return null;
    if (field != .object) return null;
    const indices_value = field.object.get("indices") orelse return error.InvalidSparseVector;
    const values_value = field.object.get("values") orelse return error.InvalidSparseVector;
    if (indices_value != .array or values_value != .array or
        indices_value.array.items.len != values_value.array.items.len)
        return error.InvalidSparseVector;
    const indices = try alloc.alloc(u32, indices_value.array.items.len);
    errdefer alloc.free(indices);
    const values = try alloc.alloc(f32, values_value.array.items.len);
    errdefer alloc.free(values);
    for (indices_value.array.items, 0..) |item, i| indices[i] = switch (item) {
        .integer => |number| std.math.cast(u32, number) orelse return error.InvalidSparseVector,
        .number_string => |number| std.fmt.parseInt(u32, number, 10) catch return error.InvalidSparseVector,
        else => return error.InvalidSparseVector,
    };
    for (values_value.array.items, 0..) |item, i| values[i] = switch (item) {
        .integer => |number| @floatFromInt(number),
        .float => |number| @floatCast(number),
        .number_string => |number| std.fmt.parseFloat(f32, number) catch return error.InvalidSparseVector,
        else => return error.InvalidSparseVector,
    };
    return .{ .indices = indices, .values = values };
}

/// Decode a sparse direct-field vector from one ordinal JSON cell.
pub fn extractSparseVectorValue(alloc: Allocator, data: []const u8) !SparseVectorData {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, data, .{});
    defer parsed.deinit();
    return try parseSparseValue(alloc, parsed.value);
}

fn extractSparseVectorFieldRawFast(
    alloc: Allocator,
    data: []const u8,
    field_name: []const u8,
) !?SparseVectorData {
    var pos: usize = 0;
    skipJsonWhitespace(data, &pos);
    if (pos >= data.len or data[pos] != '{') return null;
    pos += 1;

    while (true) {
        skipJsonWhitespace(data, &pos);
        if (pos >= data.len) return error.SyntaxError;
        if (data[pos] == '}') return null;
        const key = try parseRawJsonString(data, &pos);
        skipJsonWhitespace(data, &pos);
        if (pos >= data.len or data[pos] != ':') return error.SyntaxError;
        pos += 1;
        skipJsonWhitespace(data, &pos);
        if (std.mem.eql(u8, key, field_name)) {
            if (pos >= data.len or data[pos] != '{') return null;
            return try parseSparseVectorObjectRawFast(alloc, data, &pos);
        }
        try skipRawJsonValue(data, &pos);
        skipJsonWhitespace(data, &pos);
        if (pos >= data.len) return error.SyntaxError;
        if (data[pos] == ',') {
            pos += 1;
            continue;
        }
        if (data[pos] == '}') return null;
        return error.SyntaxError;
    }
}

fn parseSparseVectorObjectRawFast(alloc: Allocator, data: []const u8, pos: *usize) !SparseVectorData {
    if (pos.* >= data.len or data[pos.*] != '{') return error.SyntaxError;
    pos.* += 1;

    var indices: ?[]u32 = null;
    var values: ?[]f32 = null;
    var saw_supported_field = false;
    errdefer {
        if (indices) |items| alloc.free(items);
        if (values) |items| alloc.free(items);
    }

    while (true) {
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == '}') {
            pos.* += 1;
            break;
        }
        const key = try parseRawJsonString(data, pos);
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len or data[pos.*] != ':') return error.SyntaxError;
        pos.* += 1;
        skipJsonWhitespace(data, pos);

        if (std.mem.eql(u8, key, "indices")) {
            if (indices != null) return error.InvalidSparseVector;
            indices = try parseRawU32Array(alloc, data, pos);
            saw_supported_field = true;
        } else if (std.mem.eql(u8, key, "values")) {
            if (values != null) return error.InvalidSparseVector;
            values = try parseRawF32Array(alloc, data, pos);
            saw_supported_field = true;
        } else if (saw_supported_field) {
            try skipRawJsonValue(data, pos);
        } else {
            return error.UnsupportedSparseFastPath;
        }

        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == ',') {
            pos.* += 1;
            continue;
        }
        if (data[pos.*] == '}') {
            pos.* += 1;
            break;
        }
        return error.SyntaxError;
    }

    const out_indices = indices orelse return error.UnsupportedSparseFastPath;
    const out_values = values orelse return error.InvalidSparseVector;
    if (out_indices.len != out_values.len) return error.InvalidSparseVector;
    indices = null;
    values = null;
    return .{
        .indices = out_indices,
        .values = out_values,
    };
}

fn parseRawU32Array(alloc: Allocator, data: []const u8, pos: *usize) ![]u32 {
    if (pos.* >= data.len or data[pos.*] != '[') return error.InvalidSparseVector;
    pos.* += 1;
    var out = std.ArrayListUnmanaged(u32).empty;
    errdefer out.deinit(alloc);
    while (true) {
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == ']') {
            pos.* += 1;
            return try out.toOwnedSlice(alloc);
        }
        const raw = try parseRawJsonNumber(data, pos);
        try out.append(alloc, try std.fmt.parseInt(u32, raw, 10));
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == ',') {
            pos.* += 1;
            continue;
        }
        if (data[pos.*] == ']') {
            pos.* += 1;
            return try out.toOwnedSlice(alloc);
        }
        return error.SyntaxError;
    }
}

fn parseRawF32Array(alloc: Allocator, data: []const u8, pos: *usize) ![]f32 {
    if (pos.* >= data.len or data[pos.*] != '[') return error.InvalidSparseVector;
    pos.* += 1;
    var out = std.ArrayListUnmanaged(f32).empty;
    errdefer out.deinit(alloc);
    while (true) {
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == ']') {
            pos.* += 1;
            return try out.toOwnedSlice(alloc);
        }
        const raw = try parseRawJsonNumber(data, pos);
        try out.append(alloc, try std.fmt.parseFloat(f32, raw));
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == ',') {
            pos.* += 1;
            continue;
        }
        if (data[pos.*] == ']') {
            pos.* += 1;
            return try out.toOwnedSlice(alloc);
        }
        return error.SyntaxError;
    }
}

fn parseRawJsonNumber(data: []const u8, pos: *usize) ![]const u8 {
    const start = pos.*;
    if (pos.* < data.len and (data[pos.*] == '-' or data[pos.*] == '+')) pos.* += 1;
    var saw_digit = false;
    while (pos.* < data.len and std.ascii.isDigit(data[pos.*])) : (pos.* += 1) saw_digit = true;
    if (pos.* < data.len and data[pos.*] == '.') {
        pos.* += 1;
        while (pos.* < data.len and std.ascii.isDigit(data[pos.*])) : (pos.* += 1) saw_digit = true;
    }
    if (!saw_digit) return error.InvalidSparseVector;
    if (pos.* < data.len and (data[pos.*] == 'e' or data[pos.*] == 'E')) {
        pos.* += 1;
        if (pos.* < data.len and (data[pos.*] == '-' or data[pos.*] == '+')) pos.* += 1;
        var saw_exponent_digit = false;
        while (pos.* < data.len and std.ascii.isDigit(data[pos.*])) : (pos.* += 1) saw_exponent_digit = true;
        if (!saw_exponent_digit) return error.InvalidSparseVector;
    }
    return data[start..pos.*];
}

fn parseRawJsonString(data: []const u8, pos: *usize) ![]const u8 {
    if (pos.* >= data.len or data[pos.*] != '"') return error.SyntaxError;
    pos.* += 1;
    const start = pos.*;
    while (pos.* < data.len) : (pos.* += 1) {
        switch (data[pos.*]) {
            '"' => {
                const out = data[start..pos.*];
                pos.* += 1;
                return out;
            },
            '\\' => return error.UnsupportedSparseFastPath,
            else => {},
        }
    }
    return error.SyntaxError;
}

fn skipJsonWhitespace(data: []const u8, pos: *usize) void {
    while (pos.* < data.len) : (pos.* += 1) {
        switch (data[pos.*]) {
            ' ', '\n', '\r', '\t' => {},
            else => return,
        }
    }
}

fn skipRawJsonValue(data: []const u8, pos: *usize) !void {
    skipJsonWhitespace(data, pos);
    if (pos.* >= data.len) return error.SyntaxError;
    switch (data[pos.*]) {
        '"' => {
            _ = try parseRawJsonStringAllowEscapes(data, pos);
            return;
        },
        '{', '[' => {},
        else => {
            while (pos.* < data.len) : (pos.* += 1) {
                switch (data[pos.*]) {
                    ',', '}', ']', ' ', '\n', '\r', '\t' => return,
                    else => {},
                }
            }
            return;
        },
    }

    var depth: usize = 0;
    while (pos.* < data.len) {
        switch (data[pos.*]) {
            '"' => {
                _ = try parseRawJsonStringAllowEscapes(data, pos);
                continue;
            },
            '{', '[' => {
                depth += 1;
                pos.* += 1;
            },
            '}', ']' => {
                if (depth == 0) return error.SyntaxError;
                depth -= 1;
                pos.* += 1;
                if (depth == 0) return;
            },
            else => pos.* += 1,
        }
    }
    return error.SyntaxError;
}

fn parseRawJsonStringAllowEscapes(data: []const u8, pos: *usize) !void {
    if (pos.* >= data.len or data[pos.*] != '"') return error.SyntaxError;
    pos.* += 1;
    while (pos.* < data.len) : (pos.* += 1) {
        switch (data[pos.*]) {
            '"' => {
                pos.* += 1;
                return;
            },
            '\\' => {
                pos.* += 1;
                if (pos.* >= data.len) return error.SyntaxError;
            },
            else => {},
        }
    }
    return error.SyntaxError;
}

fn extractSparseVectorFieldFast(
    alloc: Allocator,
    data: []const u8,
    field_name: []const u8,
) !?SparseVectorData {
    var scanner = std.json.Scanner.initCompleteInput(alloc, data);
    defer scanner.deinit();

    switch (try scanner.next()) {
        .object_begin => {},
        else => return null,
    }

    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .object_end => {
                _ = try scanner.next();
                return null;
            },
            .string => {},
            else => return null,
        }

        const key_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, key_token);
        const key = jsonTokenSlice(key_token) orelse return error.InvalidSparseVector;
        if (!std.mem.eql(u8, key, field_name)) {
            try scanner.skipValue();
            continue;
        }

        switch (try scanner.peekNextTokenType()) {
            .object_begin => return try parseSparseVectorObjectFast(alloc, &scanner),
            else => return null,
        }
    }
}

fn extractSparseVectorFieldSlow(
    alloc: Allocator,
    data: []const u8,
    field_name: []const u8,
) !?SparseVectorData {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, data, .{ .parse_numbers = false });
    defer parsed.deinit();
    const root = parsed.value;
    if (root != .object) return null;
    const field = root.object.get(field_name) orelse return null;
    if (field != .object) return null;

    const indices_val = field.object.get("indices") orelse return error.InvalidSparseVector;
    const values_val = field.object.get("values") orelse return error.InvalidSparseVector;
    if (indices_val != .array or values_val != .array) return error.InvalidSparseVector;
    if (indices_val.array.items.len != values_val.array.items.len) return error.InvalidSparseVector;

    const indices = try alloc.alloc(u32, indices_val.array.items.len);
    errdefer alloc.free(indices);
    const values = try alloc.alloc(f32, values_val.array.items.len);
    errdefer alloc.free(values);

    for (indices_val.array.items, 0..) |item, i| {
        indices[i] = try jsonNumberToU32(item);
    }
    for (values_val.array.items, 0..) |item, i| {
        values[i] = try jsonNumberToF32(item);
    }

    return .{
        .indices = indices,
        .values = values,
    };
}

fn parseSparseVectorObjectFast(alloc: Allocator, scanner: *std.json.Scanner) !SparseVectorData {
    switch (try scanner.next()) {
        .object_begin => {},
        else => return error.InvalidSparseVector,
    }

    var indices: ?[]u32 = null;
    var values: ?[]f32 = null;
    var packed_indices: ?[]u8 = null;
    var packed_values: ?[]u8 = null;
    var saw_supported_field = false;
    errdefer {
        if (indices) |items| alloc.free(items);
        if (values) |items| alloc.free(items);
        if (packed_indices) |items| alloc.free(items);
        if (packed_values) |items| alloc.free(items);
    }

    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .object_end => {
                _ = try scanner.next();
                break;
            },
            .string => {},
            else => return error.InvalidSparseVector,
        }

        const key_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, key_token);
        const key = jsonTokenSlice(key_token) orelse return error.InvalidSparseVector;
        if (std.mem.eql(u8, key, "indices")) {
            if (indices != null) return error.InvalidSparseVector;
            indices = try parseSparseU32ArrayFast(alloc, scanner);
            saw_supported_field = true;
        } else if (std.mem.eql(u8, key, "values")) {
            if (values != null) return error.InvalidSparseVector;
            values = try parseSparseF32ArrayFast(alloc, scanner);
            saw_supported_field = true;
        } else if (std.mem.eql(u8, key, "packed_indices")) {
            if (packed_indices != null) return error.InvalidSparseVector;
            packed_indices = try parseSparseStringDupFast(alloc, scanner);
            saw_supported_field = true;
        } else if (std.mem.eql(u8, key, "packed_values")) {
            if (packed_values != null) return error.InvalidSparseVector;
            packed_values = try parseSparseStringDupFast(alloc, scanner);
            saw_supported_field = true;
        } else if (saw_supported_field) {
            try scanner.skipValue();
        } else {
            return error.UnsupportedSparseFastPath;
        }
    }

    if (packed_indices != null or packed_values != null) {
        const raw_indices = packed_indices orelse return error.InvalidSparseVector;
        const raw_values = packed_values orelse return error.InvalidSparseVector;
        var sparse = vector_codec.decodePackedSparseBase64Alloc(alloc, raw_indices, raw_values) catch return error.InvalidSparseVector;
        errdefer sparse.deinit(alloc);
        alloc.free(raw_indices);
        packed_indices = null;
        alloc.free(raw_values);
        packed_values = null;
        return .{
            .indices = sparse.indices,
            .values = sparse.values,
        };
    }

    const out_indices = indices orelse return error.UnsupportedSparseFastPath;
    const out_values = values orelse return error.InvalidSparseVector;
    if (out_indices.len != out_values.len) return error.InvalidSparseVector;
    indices = null;
    values = null;
    return .{
        .indices = out_indices,
        .values = out_values,
    };
}

fn parseSparseU32ArrayFast(alloc: Allocator, scanner: *std.json.Scanner) ![]u32 {
    switch (try scanner.next()) {
        .array_begin => {},
        else => return error.InvalidSparseVector,
    }

    var out = std.ArrayListUnmanaged(u32).empty;
    errdefer out.deinit(alloc);
    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .array_end => {
                _ = try scanner.next();
                return try out.toOwnedSlice(alloc);
            },
            .number => {},
            else => return error.InvalidSparseVector,
        }
        const token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, token);
        const raw = jsonTokenSlice(token) orelse return error.InvalidSparseVector;
        try out.append(alloc, try std.fmt.parseInt(u32, raw, 10));
    }
}

fn parseSparseF32ArrayFast(alloc: Allocator, scanner: *std.json.Scanner) ![]f32 {
    switch (try scanner.next()) {
        .array_begin => {},
        else => return error.InvalidSparseVector,
    }

    var out = std.ArrayListUnmanaged(f32).empty;
    errdefer out.deinit(alloc);
    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .array_end => {
                _ = try scanner.next();
                return try out.toOwnedSlice(alloc);
            },
            .number => {},
            else => return error.InvalidSparseVector,
        }
        const token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, token);
        const raw = jsonTokenSlice(token) orelse return error.InvalidSparseVector;
        try out.append(alloc, try std.fmt.parseFloat(f32, raw));
    }
}

fn parseSparseStringDupFast(alloc: Allocator, scanner: *std.json.Scanner) ![]u8 {
    const token = try scanner.nextAlloc(alloc, .alloc_if_needed);
    defer freeJsonAllocatedToken(alloc, token);
    const raw = switch (token) {
        .string, .allocated_string => jsonTokenSlice(token) orelse return error.InvalidSparseVector,
        else => return error.InvalidSparseVector,
    };
    return try alloc.dupe(u8, raw);
}

pub fn extractWrite(alloc: Allocator, key: []const u8, data: []const u8) !ExtractedWrite {
    if (canUseOpaqueJsonFastPath(data)) {
        try validateJsonDocumentNoAlloc(alloc, data);
        return .{
            .cleaned_value = try alloc.dupe(u8, data),
            .graph_writes = &.{},
            .mentioned_graph_indexes = &.{},
            .dense_embeddings = &.{},
            .sparse_embeddings = &.{},
        };
    }

    if (try extractWriteFastDenseEmbeddingsOnly(alloc, key, data)) |extracted| {
        return extracted;
    }

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, data, .{ .parse_numbers = false });
    defer parsed.deinit();
    return try extractWriteFromParsed(alloc, key, data, parsed.value);
}

/// Extract special fields from a shared parse tree. `original_json` is copied
/// only when no special fields need removal; all extracted values are owned by
/// the returned result.
pub fn extractWriteFromParsed(
    alloc: Allocator,
    key: []const u8,
    original_json: []const u8,
    root: std.json.Value,
) !ExtractedWrite {
    return try extractWriteFromParsedPrepared(alloc, key, original_json, root, null, false);
}

fn extractWriteFromParsedPrepared(
    alloc: Allocator,
    key: []const u8,
    original_json: []const u8,
    root: std.json.Value,
    logical_without_special_fields: ?std.json.Value,
    borrow_original_json: bool,
) !ExtractedWrite {
    if (root != .object) {
        return .{
            .cleaned_value = if (borrow_original_json) @constCast(original_json) else try alloc.dupe(u8, original_json),
            .cleaned_value_owned = !borrow_original_json,
            .graph_writes = &.{},
            .mentioned_graph_indexes = &.{},
            .dense_embeddings = &.{},
            .sparse_embeddings = &.{},
        };
    }
    if (root.object.contains("_summaries")) return error.UnsupportedReservedField;

    var graph_writes = std.ArrayListUnmanaged(types.GraphEdgeWrite).empty;
    errdefer {
        for (graph_writes.items) |graph_write| {
            alloc.free(@constCast(graph_write.index_name));
            alloc.free(@constCast(graph_write.source));
            alloc.free(@constCast(graph_write.target));
            alloc.free(@constCast(graph_write.edge_type));
            if (graph_write.edge_id.len > 0) alloc.free(@constCast(graph_write.edge_id));
            if (graph_write.owner_document.len > 0) alloc.free(@constCast(graph_write.owner_document));
            if (graph_write.metadata_json.len > 0) alloc.free(@constCast(graph_write.metadata_json));
            if (graph_write.owner.len > 0) alloc.free(@constCast(graph_write.owner));
        }
        graph_writes.deinit(alloc);
    }
    var deleted_embedding_indexes = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (deleted_embedding_indexes.items) |name| alloc.free(name);
        deleted_embedding_indexes.deinit(alloc);
    }
    var dense_embeddings = std.ArrayListUnmanaged(DenseEmbeddingWrite).empty;
    errdefer {
        for (dense_embeddings.items) |embedding| {
            alloc.free(embedding.index_name);
            alloc.free(embedding.doc_key);
            if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
            alloc.free(embedding.vector);
        }
        dense_embeddings.deinit(alloc);
    }
    var sparse_embeddings = std.ArrayListUnmanaged(SparseEmbeddingWrite).empty;
    errdefer {
        for (sparse_embeddings.items) |embedding| {
            alloc.free(embedding.index_name);
            alloc.free(embedding.doc_key);
            if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
            alloc.free(embedding.indices);
            alloc.free(embedding.values);
        }
        sparse_embeddings.deinit(alloc);
    }
    var mentioned_indexes = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (mentioned_indexes.items) |index_name| alloc.free(index_name);
        mentioned_indexes.deinit(alloc);
    }

    if (root.object.get("_edges")) |edges_field| {
        if (edges_field != .object) return error.InvalidGraphEdges;

        var index_it = edges_field.object.iterator();
        while (index_it.next()) |index_entry| {
            const index_name = index_entry.key_ptr.*;
            try appendUniqueString(alloc, &mentioned_indexes, index_name);

            if (index_entry.value_ptr.* != .object) return error.InvalidGraphEdges;
            var edge_type_it = index_entry.value_ptr.object.iterator();
            while (edge_type_it.next()) |edge_type_entry| {
                const edge_type = edge_type_entry.key_ptr.*;
                const edges_value = edge_type_entry.value_ptr.*;
                if (edges_value != .array) return error.InvalidGraphEdges;

                for (edges_value.array.items) |edge_item| {
                    if (edge_item != .object) return error.InvalidGraphEdges;

                    for (edge_item.object.keys()) |field| {
                        for ([_][]const u8{ "target", "target_table", "edge_id", "weight", "metadata" }) |allowed| {
                            if (std.mem.eql(u8, field, allowed)) break;
                        } else return error.InvalidGraphEdges;
                    }
                    const target_value = edge_item.object.get("target") orelse return error.InvalidGraphEdges;
                    var target_table = edge_item.object.get("target_table");
                    const target = switch (target_value) {
                        .string => target_value.string,
                        .object => |identity| blk: {
                            if (identity.count() != 2 or target_table != null) return error.InvalidGraphEdges;
                            target_table = identity.get("table") orelse return error.InvalidGraphEdges;
                            const id = identity.get("key") orelse return error.InvalidGraphEdges;
                            if (id != .string) return error.InvalidGraphEdges;
                            break :blk id.string;
                        },
                        else => return error.InvalidGraphEdges,
                    };
                    if (target.len == 0) return error.InvalidGraphEdges;

                    const edge_id: []const u8 = if (edge_item.object.get("edge_id")) |value| blk: {
                        if (value != .string or value.string.len == 0) return error.InvalidGraphEdges;
                        break :blk value.string;
                    } else "";
                    var metadata_json: []const u8 = "";
                    const metadata = edge_item.object.get("metadata");
                    if (metadata) |value| if (value == .object) {
                        if (value.object.get("target_table")) |tag| {
                            if (target_table != null or tag != .string or tag.string.len == 0) return error.InvalidGraphEdges;
                        }
                    };
                    if (target_table) |tag| {
                        if (tag != .string or tag.string.len == 0) return error.InvalidGraphEdges;
                        var routed: std.json.Value = .{ .object = .empty };
                        defer routed.object.deinit(alloc);
                        if (metadata) |value| {
                            if (value != .object) return error.InvalidGraphEdges;
                            var fields = value.object.iterator();
                            while (fields.next()) |field| try routed.object.put(alloc, field.key_ptr.*, field.value_ptr.*);
                        }
                        try routed.object.put(alloc, "target_table", tag);
                        metadata_json = try std.json.Stringify.valueAlloc(alloc, routed, .{});
                    } else if (metadata) |metadata_value| {
                        metadata_json = try std.json.Stringify.valueAlloc(alloc, metadata_value, .{});
                    }
                    errdefer if (metadata_json.len > 0) alloc.free(@constCast(metadata_json));

                    const borrowed: types.GraphEdgeWrite = .{
                        .index_name = index_name,
                        .source = key,
                        .target = target,
                        .edge_type = edge_type,
                        .edge_id = edge_id,
                        .weight = if (edge_item.object.get("weight")) |weight_value| try jsonNumberToF64(weight_value) else 1.0,
                        .metadata_json = metadata_json,
                    };
                    try graph_writes.ensureUnusedCapacity(alloc, 1);
                    graph_writes.appendAssumeCapacity(try borrowed.cloneAlloc(alloc));
                    if (metadata_json.len > 0) alloc.free(@constCast(metadata_json));
                }
            }
        }
    }

    if (root.object.get("_embeddings")) |embeddings_field| {
        if (embeddings_field != .object) return error.InvalidEmbeddingField;

        var emb_it = embeddings_field.object.iterator();
        while (emb_it.next()) |emb_entry| {
            const index_name = emb_entry.key_ptr.*;
            const emb_value = emb_entry.value_ptr.*;
            switch (emb_value) {
                .null => {
                    try deleted_embedding_indexes.ensureUnusedCapacity(alloc, 1);
                    deleted_embedding_indexes.appendAssumeCapacity(try alloc.dupe(u8, index_name));
                },
                .array, .string => {
                    const vector = try parseDenseEmbeddingValue(alloc, emb_value);
                    errdefer alloc.free(vector);
                    try dense_embeddings.ensureUnusedCapacity(alloc, 1);
                    const owned_index = try alloc.dupe(u8, index_name);
                    errdefer alloc.free(owned_index);
                    const owned_key = try alloc.dupe(u8, key);
                    errdefer alloc.free(owned_key);
                    dense_embeddings.appendAssumeCapacity(.{
                        .index_name = owned_index,
                        .doc_key = owned_key,
                        .vector = vector,
                    });
                },
                .object => {
                    const sparse_vec = try parseSparseValue(alloc, emb_value);
                    errdefer {
                        alloc.free(sparse_vec.indices);
                        alloc.free(sparse_vec.values);
                    }
                    try sparse_embeddings.ensureUnusedCapacity(alloc, 1);
                    const owned_index = try alloc.dupe(u8, index_name);
                    errdefer alloc.free(owned_index);
                    const owned_key = try alloc.dupe(u8, key);
                    errdefer alloc.free(owned_key);
                    sparse_embeddings.appendAssumeCapacity(.{
                        .index_name = owned_index,
                        .doc_key = owned_key,
                        .indices = sparse_vec.indices,
                        .values = sparse_vec.values,
                    });
                },
                else => return error.InvalidEmbeddingField,
            }
        }
    }

    // Seeds bind to the source version in the same write. A write carrying
    // only seeds has no source to bind to; seed-only updates of an existing
    // document go through transforms, which supply the stored source fields.
    const artifact_seeds_json = try artifact_seeds.extractCanonicalAlloc(alloc, root.object);
    var artifact_seeds_moved = false;
    errdefer if (!artifact_seeds_moved) if (artifact_seeds_json) |seeds| alloc.free(seeds);
    const has_special_fields = root.object.contains("_edges") or root.object.contains("_embeddings") or artifact_seeds_json != null;
    const has_non_special_fields = hasNonSpecialFields(root);
    if (artifact_seeds_json != null and !has_non_special_fields) return error.InvalidArtifactSeed;
    const cleaned_value = if (has_special_fields) blk: {
        if (!has_non_special_fields) break :blk null;
        if (logical_without_special_fields) |logical|
            break :blk try std.json.Stringify.valueAlloc(alloc, logical, .{});
        break :blk try stringifyWithoutSpecialFieldsAlloc(alloc, root.object);
    } else if (borrow_original_json) @constCast(original_json) else try alloc.dupe(u8, original_json);

    var result: ExtractedWrite = .{
        .cleaned_value = cleaned_value,
        .cleaned_value_owned = has_special_fields or !borrow_original_json,
        .graph_writes = &.{},
        .mentioned_graph_indexes = &.{},
        .dense_embeddings = &.{},
        .sparse_embeddings = &.{},
    };
    errdefer result.deinit(alloc);
    result.artifact_seeds_json = artifact_seeds_json;
    artifact_seeds_moved = true;
    result.graph_writes = try graph_writes.toOwnedSlice(alloc);
    result.mentioned_graph_indexes = try mentioned_indexes.toOwnedSlice(alloc);
    result.deleted_embedding_indexes = try deleted_embedding_indexes.toOwnedSlice(alloc);
    result.dense_embeddings = try dense_embeddings.toOwnedSlice(alloc);
    result.sparse_embeddings = try sparse_embeddings.toOwnedSlice(alloc);
    return result;
}

fn extractWriteFastDenseEmbeddingsOnly(alloc: Allocator, key: []const u8, data: []const u8) !?ExtractedWrite {
    // This writer owns an allocating buffer; WriteFailed means OOM.
    return extractWriteFastDenseEmbeddingsOnlyImpl(alloc, key, data) catch |err| switch (err) {
        error.WriteFailed => error.OutOfMemory,
        else => err,
    };
}

fn extractWriteFastDenseEmbeddingsOnlyImpl(alloc: Allocator, key: []const u8, data: []const u8) !?ExtractedWrite {
    var scanner = std.json.Scanner.initCompleteInput(alloc, data);
    defer scanner.deinit();

    switch (try scanner.next()) {
        .object_begin => {},
        else => return null,
    }

    var dense_embeddings = std.ArrayListUnmanaged(DenseEmbeddingWrite).empty;
    var dense_owned = false;
    defer if (!dense_owned) {
        for (dense_embeddings.items) |embedding| {
            alloc.free(embedding.index_name);
            alloc.free(embedding.doc_key);
            if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
            alloc.free(embedding.vector);
        }
        dense_embeddings.deinit(alloc);
    };

    var cleaned_writer: std.Io.Writer.Allocating = .init(alloc);
    defer cleaned_writer.deinit();
    var json_writer: std.json.Stringify = .{
        .writer = &cleaned_writer.writer,
        .options = .{},
    };
    try json_writer.beginObject();

    var has_non_special_fields = false;
    var saw_embeddings = false;
    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .object_end => {
                _ = try scanner.next();
                break;
            },
            .string => {},
            else => return null,
        }

        const key_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, key_token);
        const field_name = jsonTokenSlice(key_token) orelse return error.InvalidEmbeddingField;

        if (std.mem.eql(u8, field_name, "_embeddings")) {
            if (!(try extractFastDenseEmbeddingsField(alloc, key, &scanner, &dense_embeddings))) return null;
            saw_embeddings = true;
            continue;
        }
        if (std.mem.eql(u8, field_name, "_summaries")) return error.UnsupportedReservedField;
        if (std.mem.eql(u8, field_name, "_edges") or artifact_seeds.isSeedField(field_name)) return null;
        if (!(try appendFastScalarField(alloc, &scanner, field_name, &json_writer))) return null;
        has_non_special_fields = true;
    }
    try json_writer.endObject();

    if (try scanner.next() != .end_of_document) return error.SyntaxError;
    if (!saw_embeddings) return null;

    const cleaned_value = if (has_non_special_fields) try alloc.dupe(u8, cleaned_writer.writer.buffered()) else null;
    errdefer if (cleaned_value) |value| alloc.free(value);
    const owned_dense = try dense_embeddings.toOwnedSlice(alloc);
    dense_owned = true;
    return .{
        .cleaned_value = cleaned_value,
        .graph_writes = &.{},
        .mentioned_graph_indexes = &.{},
        .dense_embeddings = owned_dense,
        .sparse_embeddings = &.{},
    };
}

fn appendFastScalarField(
    alloc: Allocator,
    scanner: *std.json.Scanner,
    field_name: []const u8,
    json_writer: *std.json.Stringify,
) !bool {
    switch (try scanner.peekNextTokenType()) {
        .string => {
            const value_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
            defer freeJsonAllocatedToken(alloc, value_token);
            const value = jsonTokenSlice(value_token) orelse return error.InvalidEmbeddingField;
            try json_writer.objectField(field_name);
            try json_writer.write(value);
            return true;
        },
        .number => {
            const value_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
            defer freeJsonAllocatedToken(alloc, value_token);
            const value = jsonTokenSlice(value_token) orelse return error.InvalidEmbeddingField;
            try json_writer.objectField(field_name);
            try json_writer.beginWriteRaw();
            try json_writer.writer.writeAll(value);
            json_writer.endWriteRaw();
            return true;
        },
        .true => {
            _ = try scanner.next();
            try json_writer.objectField(field_name);
            try json_writer.write(true);
            return true;
        },
        .false => {
            _ = try scanner.next();
            try json_writer.objectField(field_name);
            try json_writer.write(false);
            return true;
        },
        .null => {
            _ = try scanner.next();
            try json_writer.objectField(field_name);
            try json_writer.write(null);
            return true;
        },
        else => return false,
    }
}

fn extractFastDenseEmbeddingsField(
    alloc: Allocator,
    key: []const u8,
    scanner: *std.json.Scanner,
    dense_embeddings: *std.ArrayListUnmanaged(DenseEmbeddingWrite),
) !bool {
    switch (try scanner.next()) {
        .object_begin => {},
        else => return error.InvalidEmbeddingField,
    }

    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .object_end => {
                _ = try scanner.next();
                return true;
            },
            .string => {},
            else => return false,
        }

        const key_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, key_token);
        const index_name = jsonTokenSlice(key_token) orelse return error.InvalidEmbeddingField;

        const vector = switch (try scanner.peekNextTokenType()) {
            .string => try parseFastDenseEmbeddingString(alloc, scanner),
            .array_begin => try parseFastDenseEmbeddingArray(alloc, scanner),
            else => return false,
        };
        errdefer alloc.free(vector);

        try dense_embeddings.ensureUnusedCapacity(alloc, 1);
        const owned_index = try alloc.dupe(u8, index_name);
        errdefer alloc.free(owned_index);
        const owned_key = try alloc.dupe(u8, key);
        errdefer alloc.free(owned_key);
        dense_embeddings.appendAssumeCapacity(.{ .index_name = owned_index, .doc_key = owned_key, .vector = vector });
    }
}

fn parseFastDenseEmbeddingString(alloc: Allocator, scanner: *std.json.Scanner) ![]f32 {
    const value_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
    defer freeJsonAllocatedToken(alloc, value_token);
    const value = jsonTokenSlice(value_token) orelse return error.InvalidEmbeddingField;
    return vector_codec.decodePackedF32Base64Alloc(alloc, value) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidEmbeddingField,
    };
}

fn parseFastDenseEmbeddingArray(alloc: Allocator, scanner: *std.json.Scanner) ![]f32 {
    switch (try scanner.next()) {
        .array_begin => {},
        else => return error.InvalidEmbeddingField,
    }

    var values = std.ArrayListUnmanaged(f32).empty;
    errdefer values.deinit(alloc);

    while (true) {
        switch (try scanner.peekNextTokenType()) {
            .array_end => {
                _ = try scanner.next();
                return try values.toOwnedSlice(alloc);
            },
            .number => {},
            else => return error.InvalidVectorValue,
        }

        const value_token = try scanner.nextAlloc(alloc, .alloc_if_needed);
        defer freeJsonAllocatedToken(alloc, value_token);
        const value = jsonTokenSlice(value_token) orelse return error.InvalidVectorValue;
        try values.append(alloc, try std.fmt.parseFloat(f32, value));
    }
}

fn canUseOpaqueJsonFastPath(data: []const u8) bool {
    // Escaped field names can spell a special field without containing its
    // literal bytes, so keep those on the full parser path.
    if (std.mem.indexOfScalar(u8, data, '\\') != null) return false;
    if (std.mem.indexOf(u8, data, "_edges") != null) return false;
    if (std.mem.indexOf(u8, data, "_embeddings") != null) return false;
    if (std.mem.indexOf(u8, data, "_summaries") != null) return false;
    if (std.mem.indexOf(u8, data, artifact_seeds.artifacts_field) != null) return false;
    if (std.mem.indexOf(u8, data, artifact_seeds.chunks_field) != null) return false;
    if (std.mem.indexOf(u8, data, artifact_seeds.conflict_field) != null) return false;
    return true;
}

/// Streaming structural validation for unconstrained native JSON rows.
/// Ordinary nesting uses stack storage independent of document width. Deep
/// values retain the caller's bounded allocator and existing accepted domain.
pub fn validateJsonDocumentNoAlloc(alloc: Allocator, data: []const u8) !void {
    var nesting: [2 * std.atomic.cache_line]u8 = undefined;
    var fixed: std.heap.FixedBufferAllocator = .init(&nesting);
    validateJsonDocumentStreaming(fixed.allocator(), data) catch |err| switch (err) {
        error.OutOfMemory => return validateJsonDocumentStreaming(alloc, data),
        else => return err,
    };
}

fn validateJsonDocumentStreaming(alloc: Allocator, data: []const u8) !void {
    var scanner = std.json.Scanner.initCompleteInput(alloc, data);
    defer scanner.deinit();
    // skipValue requires a value token; closing delimiters and an empty
    // payload are ordinary malformed input rather than unreachable states.
    switch (try scanner.peekNextTokenType()) {
        .object_end, .array_end, .end_of_document => return error.SyntaxError,
        else => {},
    }
    try scanner.skipValue();
    if (try scanner.next() != .end_of_document) return error.SyntaxError;
}

fn extractTextFields(
    alloc: Allocator,
    data: []const u8,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
) !ExtractedTextFields {
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, data, .{});
    defer parsed.deinit();
    return try extractTextFieldsFromValue(alloc, parsed.value, text_analysis, schema, observed_field_analyzers, null);
}

fn extractTextFieldsFromValue(
    alloc: Allocator,
    root: std.json.Value,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
    omitted_sources: ?*OmittedTextSources,
) !ExtractedTextFields {
    if (root != .object) return .{ .fields = &.{} };

    if (schema) |runtime| {
        if (!runtimeHasSchemaDrivenText(runtime)) {
            // A schema that declares no text mapping still indexes every
            // string like a schema-less table, but a declaration that
            // disables indexing is honoured even here.
            const unindexed_paths = if (resolveFullTextDocument(runtime, root.object)) |resolved|
                resolved.unindexed_paths
            else
                &.{};
            return .{
                .fields = try extractStringFieldsNoSchema(alloc, root.object, unindexed_paths),
                .unindexed_paths = unindexed_paths,
            };
        }

        var fields = std.ArrayListUnmanaged(introducer_mod.TextField).empty;
        defer fields.deinit(alloc);
        var typed_fields = std.ArrayListUnmanaged(introducer_mod.TypedFieldValue).empty;
        defer typed_fields.deinit(alloc);

        const document_schema = if (runtime.full_text_documents.len > 0)
            resolveFullTextDocument(runtime, root.object)
        else
            null;

        if (document_schema) |resolved| {
            try appendSchemaTextFields(alloc, &fields, root, runtime, resolved, text_analysis, observed_field_analyzers, false, omitted_sources);
        }
        try appendDynamicSchemaTextFields(alloc, &fields, &typed_fields, root, runtime, document_schema, text_analysis, observed_field_analyzers);
        try appendSchemaTypedDocValueFields(alloc, &typed_fields, root, runtime);
        return .{
            .fields = if (fields.items.len > 0) try alloc.dupe(introducer_mod.TextField, fields.items) else &.{},
            .infer_type_dynamic_paths = if (document_schema) |resolved| resolved.infer_type_dynamic_paths else &.{},
            .unindexed_paths = if (document_schema) |resolved| resolved.unindexed_paths else &.{},
            .typed_fields = if (typed_fields.items.len > 0) try alloc.dupe(introducer_mod.TypedFieldValue, typed_fields.items) else null,
        };
    }

    return try extractSchemaLessTextAndTypedFields(alloc, root.object, text_analysis);
}

/// Analyzer provenance for one value emitted into the text index. Highlight
/// from these contributions instead of guessing analysis from a source name.
pub const HighlightTextField = struct {
    indexed_field: []const u8,
    source_field: []const u8,
    text: []const u8,
    analyzer: *const analysis_mod.Analyzer,
};

pub fn highlightTextFieldsFromValue(
    alloc: Allocator,
    root: std.json.Value,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
) ![]const HighlightTextField {
    return highlightTextFieldsFromValueWithSelectedField(alloc, root, text_analysis, schema, null, null);
}

/// Keep highlight provenance identical to TextProjectionBatchBuilder, including
/// explicit field indexes that override the table's general text mapping.
pub fn highlightTextFieldsFromValueWithSelectedField(
    alloc: Allocator,
    root: std.json.Value,
    text_analysis: introducer_mod.TextAnalysisConfig,
    schema: ?runtime_schema.TableSchema,
    selected_field: ?[]const u8,
) ![]const HighlightTextField {
    const extracted = if (selected_field) |field| try extractSelectedTextField(alloc, root, field, if (schema) |v| SelectedValueFields.resolve(v, field) else .{}, text_analysis) else try extractTextFieldsFromValue(alloc, root, text_analysis, schema, null, null);
    var fields = std.ArrayListUnmanaged(HighlightTextField).empty;
    for (extracted.fields) |field| {
        try fields.append(alloc, .{
            .indexed_field = field.field_name,
            .source_field = field.source_field orelse field.field_name,
            .text = field.text,
            .analyzer = introducer_mod.effectiveTextFieldAnalyzer(field, text_analysis),
        });
    }
    return try fields.toOwnedSlice(alloc);
}

pub fn runtimeHasSchemaDrivenText(schema: runtime_schema.TableSchema) bool {
    if (schema.exact_fields.len > 0) return true;
    if (schema.dynamic_templates.len > 0) return true;
    for (schema.full_text_documents) |doc| {
        if (doc.fields.len > 0) return true;
        if (doc.dynamic_rules.len > 0) return true;
        if (doc.open_dynamic_paths.len > 0) return true;
        if (doc.infer_type_dynamic_paths.len > 0) return true;
    }
    return false;
}

/// Static provenance uses the same declaration emitter as indexing and normal
/// highlighting. Text is not inspected: the empty value is an unused emitter
/// argument, not a probe used to infer mapping. Dynamic and selected-field
/// schema-less policies retain their value-dependent mapping path.
pub const HighlightTextRoute = struct { indexed_field: []const u8, source_field: []const u8, analyzer: *const analysis_mod.Analyzer };
pub const HighlightDocumentRoutes = struct { fields: []const HighlightTextRoute };
pub fn compileHighlightRouting(alloc: Allocator, text_analysis: introducer_mod.TextAnalysisConfig, schema: ?runtime_schema.TableSchema, selected_field: ?[]const u8) !?[]const HighlightDocumentRoutes {
    if (selected_field != null) return null;
    const table = schema orelse return null;
    if (!runtimeHasSchemaDrivenText(table) or table.dynamic_templates.len != 0 or table.full_text_documents.len == 0) return null;
    for (table.full_text_documents) |document| {
        if (document.dynamic_rules.len != 0 or document.open_dynamic_paths.len != 0 or document.infer_type_dynamic_paths.len != 0) return null;
        if (document.physical_exact_fields == null) for (table.exact_fields) |field| {
            const known = runtime_schema.containsPath(document.declared_paths, field.source_field) or for (document.fields) |declared| {
                if (std.mem.eql(u8, declared.path, field.source_field)) break true;
            } else false;
            if (!known) return null;
        };
    }
    const documents = try alloc.alloc(HighlightDocumentRoutes, table.full_text_documents.len);
    for (table.full_text_documents, documents) |document, *out| {
        var fields: std.ArrayListUnmanaged(introducer_mod.TextField) = .empty;
        try appendSchemaTextFields(alloc, &fields, .{ .object = .empty }, table, document, text_analysis, null, true, null);
        const routes = try alloc.alloc(HighlightTextRoute, fields.items.len);
        for (fields.items, routes) |field, *route| route.* = .{ .source_field = field.source_field orelse field.field_name, .indexed_field = field.field_name, .analyzer = introducer_mod.effectiveTextFieldAnalyzer(field, text_analysis) };
        out.* = .{ .fields = routes };
    }
    return documents;
}

const OmittedTextSources = std.StringHashMapUnmanaged([]const []const u8);

fn omittedTextSourcesAlloc(
    alloc: Allocator,
    exact_fields: []const runtime_schema.ExactField,
    document: runtime_schema.FullTextDocument,
) ![]const []const u8 {
    var declared: std.StringHashMapUnmanaged(void) = .empty;
    defer declared.deinit(alloc);
    for (document.declared_paths) |path| try declared.put(alloc, path, {});
    var emitted: std.StringHashMapUnmanaged(void) = .empty;
    defer emitted.deinit(alloc);
    for (document.fields) |field| {
        if (std.mem.eql(u8, field.path, field.emitted_name)) try emitted.put(alloc, field.path, {});
    }
    var sources: std.ArrayList([]const u8) = .empty;
    errdefer sources.deinit(alloc);
    for (exact_fields) |field| {
        if (field.mapping.do_index or !std.mem.eql(u8, field.field, field.source_field)) continue;
        if (!declared.contains(field.source_field) or emitted.contains(field.source_field) or
            runtime_schema.pathFallsUnderAnyPrefix(document.unindexed_paths, field.source_field)) continue;
        try sources.append(alloc, field.source_field);
    }
    return sources.toOwnedSlice(alloc);
}

fn appendSchemaTextFields(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    root: std.json.Value,
    schema: runtime_schema.TableSchema,
    document_schema: runtime_schema.FullTextDocument,
    text_analysis: introducer_mod.TextAnalysisConfig,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
    metadata_only: bool,
    omitted_sources: ?*OmittedTextSources,
) !void {
    var physical_schema = schema;
    if (document_schema.physical_exact_fields) |rules| physical_schema.exact_fields = rules;
    for (document_schema.fields) |field| {
        var values = std.ArrayListUnmanaged([]const u8).empty;
        defer values.deinit(alloc);
        if (metadata_only) try values.append(alloc, "") else try collectFieldValues(alloc, &values, root, field.path);
        if (values.items.len == 0) continue;

        // ASCH describes potential sources; immutable logical epochs must keep
        // their deployed lowering. Physical policy belongs to the versioned
        // projection, so exclusions never invalidate an existing schema epoch.
        // Declared sources own their physical policy. A declaration-only
        // resolver also matches dynamic templates without checking the runtime
        // JSON type; those templates belong to the dynamic-value path below.
        if (runtime_schema.declaredTextSourceDisabled(physical_schema, field.path)) {
            if (std.mem.eql(u8, field.path, field.emitted_name)) {
                for (values.items) |text| try appendMappedSubfieldTextFields(alloc, fields, field.path, text, physical_schema, text_analysis, observed_field_analyzers);
            }
            continue;
        }
        const analyzer = introducer_mod.resolveAnalyzerName(field.analyzer, text_analysis);
        for (values.items) |text| {
            try fields.append(alloc, .{
                .field_name = field.emitted_name,
                .source_field = field.path,
                .text = text,
                .analyzer = analyzer,
            });
            if (field.include_in_all) {
                try fields.append(alloc, .{
                    .field_name = "_all",
                    .source_field = field.path,
                    .text = text,
                    .analyzer = analyzer,
                });
            }
        }
        if (std.mem.eql(u8, field.path, field.emitted_name)) {
            for (values.items) |text| {
                try appendMappedSubfieldTextFields(alloc, fields, field.path, text, physical_schema, text_analysis, observed_field_analyzers);
            }
        }
    }
    // Compatibility for the omitted-source schema producer.
    const sources = if (omitted_sources) |cache| cached: {
        if (cache.get(document_schema.name)) |paths| break :cached paths;
        const paths = try omittedTextSourcesAlloc(alloc, physical_schema.exact_fields, document_schema);
        errdefer alloc.free(paths);
        try cache.put(alloc, document_schema.name, paths);
        break :cached paths;
    } else try omittedTextSourcesAlloc(alloc, physical_schema.exact_fields, document_schema);
    defer if (omitted_sources == null) alloc.free(sources);
    for (sources) |path| {
        var values: std.ArrayListUnmanaged([]const u8) = .empty;
        defer values.deinit(alloc);
        if (metadata_only) try values.append(alloc, "") else try collectFieldValues(alloc, &values, root, path);
        for (values.items) |text| try appendMappedSubfieldTextFields(alloc, fields, path, text, physical_schema, text_analysis, observed_field_analyzers);
    }
}

fn appendDynamicSchemaTextFields(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    root: std.json.Value,
    schema: runtime_schema.TableSchema,
    document_schema: ?runtime_schema.FullTextDocument,
    text_analysis: introducer_mod.TextAnalysisConfig,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
) !void {
    var explicit_paths = std.ArrayListUnmanaged([]const u8).empty;
    defer explicit_paths.deinit(alloc);

    if (document_schema) |resolved| {
        for (resolved.fields) |field| try explicit_paths.append(alloc, field.path);
    }

    try collectDynamicSchemaTextFields(alloc, fields, typed_fields, root, "", schema, document_schema, explicit_paths.items, text_analysis, observed_field_analyzers);
}

fn appendSchemaTypedDocValueFields(
    alloc: Allocator,
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    root: std.json.Value,
    schema: runtime_schema.TableSchema,
) !void {
    try collectSchemaTypedDocValueFields(alloc, typed_fields, root, "", schema);
}

fn collectSchemaTypedDocValueFields(
    alloc: Allocator,
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    value: std.json.Value,
    path: []const u8,
    schema: runtime_schema.TableSchema,
) !void {
    if (path.len > 0) {
        if (mappedTypedDocValueFieldAlloc(alloc, schema, path, value)) |maybe_field| {
            if (maybe_field) |typed_field| try typed_fields.append(alloc, typed_field);
        } else |err| {
            return err;
        }
        try appendMappedSubfieldTypedDocValueFields(alloc, typed_fields, schema, path, value);
    }

    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                if (entry.key_ptr.*.len > 0 and entry.key_ptr.*[0] == '_') continue;
                const child_path = if (path.len == 0)
                    try alloc.dupe(u8, entry.key_ptr.*)
                else
                    try std.fmt.allocPrint(alloc, "{s}.{s}", .{ path, entry.key_ptr.* });
                defer alloc.free(child_path);
                try collectSchemaTypedDocValueFields(alloc, typed_fields, entry.value_ptr.*, child_path, schema);
            }
        },
        .array => |array| {
            if (path.len > 0) {
                if (resolveArrayTypedDocValueMapping(schema, path, array.items)) |mapping| {
                    if (mapping.doc_values) {
                        try appendSchemaTypedDocValueConflict(alloc, typed_fields, path);
                        return;
                    }
                }
                try appendMappedSubfieldTypedDocValueConflicts(alloc, typed_fields, schema, path);
            }
            for (array.items) |item| {
                try collectSchemaTypedDocValueFields(alloc, typed_fields, item, path, schema);
            }
        },
        else => {},
    }
}

fn appendMappedSubfieldTypedDocValueFields(
    alloc: Allocator,
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    schema: runtime_schema.TableSchema,
    path: []const u8,
    value: std.json.Value,
) !void {
    const start = runtime_schema.exactSubfieldLowerBound(schema.exact_fields, path);
    for (schema.exact_fields[start..]) |field| {
        const subfield_path = directMappedSubfieldPath(field, path) orelse {
            if (!exactFieldMaySharePathPrefix(field.field, path)) break;
            continue;
        };
        const mapping = field.mapping;
        if (!mapping.doc_values) continue;
        const typed_value = (try typedDocValueForMappedFieldAlloc(alloc, mapping, value)) orelse continue;
        try typed_fields.append(alloc, .{
            .field_name = try alloc.dupe(u8, subfield_path),
            .value_type = typedValueType(typed_value),
            .value = typed_value,
        });
    }
}

fn appendMappedSubfieldTypedDocValueConflicts(
    alloc: Allocator,
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    schema: runtime_schema.TableSchema,
    path: []const u8,
) !void {
    const start = runtime_schema.exactSubfieldLowerBound(schema.exact_fields, path);
    for (schema.exact_fields[start..]) |field| {
        const subfield_path = directMappedSubfieldPath(field, path) orelse {
            if (!exactFieldMaySharePathPrefix(field.field, path)) break;
            continue;
        };
        if (!field.mapping.doc_values) continue;
        try appendSchemaTypedDocValueConflict(alloc, typed_fields, subfield_path);
    }
}

fn directMappedSubfieldPath(field: runtime_schema.ExactField, path: []const u8) ?[]const u8 {
    if (!std.mem.eql(u8, field.source_field, path)) return null;
    const exact_path = field.field;
    if (exact_path.len <= path.len + 1) return null;
    if (!std.mem.startsWith(u8, exact_path, path)) return null;
    if (exact_path[path.len] != '.') return null;
    const suffix = exact_path[path.len + 1 ..];
    if (std.mem.indexOfScalar(u8, suffix, '.') != null) return null;
    return exact_path;
}

fn exactFieldMaySharePathPrefix(field: []const u8, path: []const u8) bool {
    if (!std.mem.startsWith(u8, field, path)) return false;
    return field.len == path.len or (field.len > path.len and field[path.len] == '.');
}

fn resolveArrayTypedDocValueMapping(
    schema: runtime_schema.TableSchema,
    path: []const u8,
    items: []const std.json.Value,
) ?runtime_schema.FieldMapping {
    for (items) |item| {
        if (runtime_schema.resolveSourceFieldTypeForValue(schema, path, item)) |mapping| {
            if (mapping.doc_values) return mapping;
        }
    }
    return runtime_schema.resolveSourceFieldType(schema, path);
}

fn appendSchemaTypedDocValueConflict(
    alloc: Allocator,
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    path: []const u8,
) !void {
    try typed_fields.append(alloc, .{
        .field_name = try alloc.dupe(u8, path),
        .value_type = .bytes_val,
        .value = .{ .bytes_val = &.{} },
        .conflicted = true,
    });
}

fn mappedTypedDocValueFieldAlloc(
    alloc: Allocator,
    schema: runtime_schema.TableSchema,
    path: []const u8,
    value: std.json.Value,
) !?introducer_mod.TypedFieldValue {
    const mapping = runtime_schema.resolveSourceFieldTypeForValue(schema, path, value) orelse return null;
    if (!mapping.doc_values) return null;
    const typed_value = (try typedDocValueForMappedFieldAlloc(alloc, mapping, value)) orelse return null;
    return .{
        .field_name = try alloc.dupe(u8, path),
        .value_type = typedValueType(typed_value),
        .value = typed_value,
    };
}

const NumericCoverageNode = struct {
    path: []const u8 = "",
    terminal: bool = false,
    observed: ??typed_dv.NumericValue = null,
    children: std.StringHashMapUnmanaged(*NumericCoverageNode) = .empty,

    fn rejectIncomplete(
        self: *const NumericCoverageNode,
        alloc: Allocator,
        object: std.json.ObjectMap,
        rejected: *std.ArrayList(introducer_mod.NumericCoverageRejection),
    ) Allocator.Error!void {
        for (object.keys(), object.values()) |key, value| {
            if (self.children.get(key)) |child| {
                if (child.terminal) {
                    const observed = child.observed;
                    child.observed = null;
                    if (!numericSourceMatchesProjection(value, observed)) {
                        const equivalent = if (observed orelse null) |emitted|
                            if (typed_dv.numericValueFromJson(value)) |source|
                                typed_dv.numericValueAsF64(emitted) == typed_dv.numericValueAsF64(source)
                            else
                                false
                        else
                            false;
                        try rejected.append(alloc, .{ .path = child.path, .kind = if (equivalent) .exact_source else .field });
                    }
                }
                if (child.children.count() == 0 or value == .null) continue;
                if (value == .object)
                    try child.rejectIncomplete(alloc, value.object, rejected)
                else
                    try rejected.append(alloc, .{ .path = child.path, .kind = .descendants });
            } else if (std.mem.indexOfScalar(u8, key, '.') != null) {
                // Literal dotted keys can alias the column beneath this object.
                var node = self;
                var components = std.mem.splitScalar(u8, key, '.');
                while (components.next()) |part| {
                    node = node.children.get(part) orelse break;
                } else {
                    try rejected.append(alloc, .{ .path = node.path, .kind = .subtree });
                }
            }
        }
    }
};

fn numericSourceMatchesProjection(raw: std.json.Value, observed: ??typed_dv.NumericValue) bool {
    if (raw == .null) return observed == null;
    const emitted = (observed orelse return false) orelse return false;
    if (typed_dv.exactNumericValueFromJson(raw)) |expected| {
        return typed_dv.compareNumericValues(emitted, expected) == .eq;
    }
    if (raw != .number_string or std.mem.indexOfAny(u8, raw.number_string, ".eE") == null) return false;
    // Compare the preserved decimal token with the exact binary value.
    // A rounded projection cannot certify the source for standard ranges.
    var work: @import("../../sql/json_order.zig").Budget = .{};
    const projected: std.json.Value = switch (emitted) {
        .f64_val => |v| .{ .float = v },
        .i64_val => |v| .{ .integer = v },
        .u64_val => return false,
    };
    return (@import("../../sql/json_order.zig").compare(raw, projected, &work, 0) catch return false) == .eq;
}

const IndexSortProjection = struct { values: []const introducer_mod.NamedSortValue = &.{}, valid: bool = true };
/// Bind virtual fields to their actual source before certifying semantic NULLs.
fn mappedIndexSortProjection(a: Allocator, root: std.json.Value, maybe_schema: ?runtime_schema.TableSchema, projected: ?[]const introducer_mod.TypedFieldValue) !IndexSortProjection {
    const schema = maybe_schema orelse return .{};
    var values: std.ArrayList(introducer_mod.NamedSortValue) = .empty;
    for (schema.index_sort) |field| {
        if (std.mem.eql(u8, field.field, "_id")) continue;
        const mapping = runtime_schema.resolveDeclaredFieldType(schema, field.field) orelse return .{ .valid = false };
        const source = for (schema.exact_fields) |exact| {
            if (std.mem.eql(u8, exact.field, field.field)) break exact.source_field;
        } else field.field;
        // The emitted typed projection owns the value and conflict semantics,
        // including literal dotted names and virtual subfields. Do not retype a
        // competing source path and accidentally certify it as semantic NULL.
        var observed: ?typed_dv.TypedValue = null;
        if (projected) |typed_fields| for (typed_fields) |typed| {
            if (!std.mem.eql(u8, typed.field_name, field.field)) continue;
            if (typed.conflicted or observed != null) return .{ .valid = false };
            observed = typed.value;
        };
        const value: segment_mod.SegmentIndexSortBoundValue = scalar: {
            const typed = observed orelse absent: {
                var raw = root;
                var remaining = source;
                while (raw != .null) {
                    if (raw != .object) return .{ .valid = false };
                    if (raw.object.get(remaining)) |direct| {
                        raw = direct;
                        break;
                    }
                    const dot = std.mem.indexOfScalar(u8, remaining, '.') orelse {
                        raw = .null;
                        break;
                    };
                    raw = raw.object.get(remaining[0..dot]) orelse .null;
                    remaining = remaining[dot + 1 ..];
                }
                if (raw == .null) break :scalar .null_value;
                if (projected != null) return .{ .valid = false };
                break :absent (try typedDocValueForMappedFieldAlloc(a, mapping, raw)) orelse return .{ .valid = false };
            };
            break :scalar switch (typed) {
                .numeric_val => |number| switch (number) {
                    inline else => |v, tag| @unionInit(segment_mod.SegmentIndexSortBoundValue, @tagName(tag), v),
                },
                inline .datetime_ns, .u64_val, .i64_val, .f64_val, .bool_val, .bytes_val => |v, tag| @unionInit(segment_mod.SegmentIndexSortBoundValue, @tagName(tag), v),
                else => return .{ .valid = false },
            };
        };
        try values.append(a, .{ .field_name = field.field, .value = value });
    }
    return .{ .values = values.items };
}

pub fn typedDocValueForMappedFieldAlloc(
    alloc: Allocator,
    mapping: runtime_schema.FieldMapping,
    value: std.json.Value,
) !?typed_dv.TypedValue {
    if (!runtime_schema.fieldTypeAcceptsRuntimeValue(mapping.field_type, value)) return null;
    return switch (mapping.field_type) {
        .keyword, .link => switch (value) {
            .string => |text| .{ .bytes_val = try alloc.dupe(u8, text) },
            else => null,
        },
        .numeric => if (typed_dv.numericValueFromJson(value)) |number| .{ .numeric_val = number } else null,
        .datetime => if (if (value == .string) @import("../../datetime.zig").parseDateTimeToSignedNs(value.string) else @import("../../datetime.zig").rangeNanoseconds(value)) |ns| .{ .datetime_ns = ns } else null,
        .boolean => switch (value) {
            .bool => |boolean| .{ .bool_val = boolean },
            else => null,
        },
        .geopoint => blk: {
            const point = jsonValueToMappedGeoPoint(value) orelse break :blk null;
            break :blk .{ .geo_point = point };
        },
        else => null,
    };
}

fn jsonValueToMappedGeoPoint(value: std.json.Value) ?typed_dv.GeoPoint {
    if (value != .object) return null;
    const lat_value = value.object.get("lat") orelse return null;
    const lon_value = value.object.get("lon") orelse return null;
    const lat = jsonValueToFiniteF64(lat_value) orelse return null;
    const lon = jsonValueToFiniteF64(lon_value) orelse return null;
    if (!geo_mod.latitudeIsValid(lat) or !geo_mod.longitudeIsValid(lon)) return null;
    return .{ .lat = lat, .lon = lon };
}

fn jsonValueToFiniteF64(value: std.json.Value) ?f64 {
    const number = switch (value) {
        .integer => |integer| @as(f64, @floatFromInt(integer)),
        .float => |float| float,
        .number_string => |number_string| std.fmt.parseFloat(f64, number_string) catch return null,
        else => return null,
    };
    if (!std.math.isFinite(number)) return null;
    return number;
}

pub fn typedValueType(value: typed_dv.TypedValue) typed_dv.ValueType {
    return switch (value) {
        .datetime_ns => .datetime_ns,
        .u64_val => .u64_val,
        .i64_val => .i64_val,
        .f64_val => .f64_val,
        .bytes_val => .bytes_val,
        .geo_point => .geo_point,
        .bool_val => .bool_val,
        .numeric_val => .numeric_val,
    };
}

fn collectDynamicSchemaTextFields(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    value: std.json.Value,
    path: []const u8,
    schema: runtime_schema.TableSchema,
    document_schema: ?runtime_schema.FullTextDocument,
    explicit_paths: []const []const u8,
    text_analysis: introducer_mod.TextAnalysisConfig,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
) !void {
    // `x-antfly-index: false` disables every dynamic projection for the whole
    // subtree, regardless of how the enclosing object opts into dynamic
    // indexing. Explicit fields never reach here, so this only guards the
    // dynamic fallbacks below.
    if (path.len > 0) {
        if (document_schema) |resolved| {
            if (runtime_schema.pathFallsUnderAnyPrefix(resolved.unindexed_paths, path)) return;
        }
    }

    var dynamic_typed_terminal = false;
    if (path.len > 0 and !containsStringSlice(explicit_paths, path)) {
        if (document_schema) |resolved| {
            if (pathFallsUnderInferTypeDynamicPath(resolved, path) and
                runtime_schema.resolveSourceFieldTypeForValue(schema, path, value) == null)
            {
                dynamic_typed_terminal = try appendDynamicInferredTypedField(alloc, typed_fields, path, value, text_analysis);
            }
        }
    }
    if (dynamic_typed_terminal) return;

    switch (value) {
        .object => |object| {
            if (path.len > 0 and !containsStringSlice(explicit_paths, path)) {
                if (resolveDynamicGeoPointMapping(schema, path, value)) |mapping| {
                    try appendMappedGeoPointTextField(alloc, fields, path, value, mapping, text_analysis);
                    if (observed_field_analyzers) |collector| {
                        try appendObservedFieldAnalyzer(alloc, collector, path, mapping);
                    }
                    return;
                }
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (entry.key_ptr.*.len > 0 and entry.key_ptr.*[0] == '_') continue;
                const child_path = if (path.len == 0)
                    try alloc.dupe(u8, entry.key_ptr.*)
                else
                    try std.fmt.allocPrint(alloc, "{s}.{s}", .{ path, entry.key_ptr.* });
                defer alloc.free(child_path);
                try collectDynamicSchemaTextFields(
                    alloc,
                    fields,
                    typed_fields,
                    entry.value_ptr.*,
                    child_path,
                    schema,
                    document_schema,
                    explicit_paths,
                    text_analysis,
                    observed_field_analyzers,
                );
            }
        },
        .array => |array| {
            for (array.items) |item| {
                try collectDynamicSchemaTextFields(alloc, fields, typed_fields, item, path, schema, document_schema, explicit_paths, text_analysis, observed_field_analyzers);
            }
        },
        .string => |text| {
            if (path.len == 0) return;
            if (containsStringSlice(explicit_paths, path)) return;
            // A declared property is indexed only as its declaration says.
            // One that emits no text field (`blob`, `embedding`, numeric
            // shorthand, ...) is not an undeclared string for the dynamic
            // rules, templates, or open paths to pick up.
            if (document_schema) |resolved| {
                if (runtime_schema.containsPath(resolved.declared_paths, path)) return;
                if (resolveDynamicRule(resolved, path)) |rule| {
                    try appendDynamicRuleTextField(alloc, fields, path, text, rule, text_analysis);
                    return;
                }
            }
            var text_schema = schema;
            if (document_schema) |resolved| if (resolved.physical_exact_fields) |rules| {
                text_schema.exact_fields = rules;
            };
            if (resolveDynamicTextMapping(text_schema, path, text)) |mapping| {
                try appendMappedTextField(alloc, fields, path, text, mapping, text_analysis);
                if (observed_field_analyzers) |collector| {
                    try appendObservedFieldAnalyzer(alloc, collector, path, mapping);
                }
                try appendMappedSubfieldTextFields(alloc, fields, path, text, text_schema, text_analysis, observed_field_analyzers);
                return;
            }
            if (document_schema) |resolved| {
                if (pathFallsUnderInferTypeDynamicPath(resolved, path)) {
                    try appendDynamicSchemaLessStringTextFields(alloc, fields, path, text, text_analysis, observed_field_analyzers);
                    return;
                }
                if (pathFallsUnderOpenDynamicPath(resolved, path)) {
                    try appendDynamicSchemaLessStringTextFields(alloc, fields, path, text, text_analysis, observed_field_analyzers);
                }
            }
        },
        else => {},
    }
}

fn appendDynamicInferredTypedField(
    alloc: Allocator,
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    path: []const u8,
    value: std.json.Value,
    text_analysis: introducer_mod.TextAnalysisConfig,
) !bool {
    const inferred = (try introducer_mod.detectTypedFieldProjectionValue(alloc, path, value, text_analysis)) orelse return false;
    if (inferred.value_type == .f64_val and !std.math.isFinite(inferred.value.f64_val)) return false;
    try typed_fields.append(alloc, inferred);
    return value == .object and inferred.value_type == .geo_point;
}

fn appendMappedSubfieldTextFields(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    path: []const u8,
    text: []const u8,
    schema: runtime_schema.TableSchema,
    text_analysis: introducer_mod.TextAnalysisConfig,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
) !void {
    const start = runtime_schema.exactSubfieldLowerBound(schema.exact_fields, path);
    for (schema.exact_fields[start..]) |field| {
        const subfield_path = directMappedSubfieldPath(field, path) orelse {
            if (!exactFieldMaySharePathPrefix(field.field, path)) break;
            continue;
        };
        const mapping = field.mapping;
        if (!isTextFieldType(mapping.field_type)) continue;
        if (mapping.do_index) try appendNamedTextField(alloc, fields, subfield_path, path, text, mapping.analyzer, mapping.include_in_all, text_analysis);
        if (observed_field_analyzers) |collector| {
            try appendObservedFieldAnalyzer(alloc, collector, subfield_path, mapping);
        }
    }
}

fn appendObservedFieldAnalyzer(
    alloc: Allocator,
    observed: *std.ArrayListUnmanaged(ObservedFieldAnalyzer),
    field_name: []const u8,
    mapping: runtime_schema.FieldMapping,
) !void {
    for (observed.items) |item| {
        if (std.mem.eql(u8, item.field_name, field_name) and observedMappingEquals(item.mapping(), mapping)) return;
    }
    try observed.append(alloc, .{
        .field_name = try alloc.dupe(u8, field_name),
        .analyzer_name = try alloc.dupe(u8, mapping.analyzer),
        .field_type = mapping.field_type,
        .do_index = mapping.do_index,
        .store = mapping.store,
        .doc_values = mapping.doc_values,
        .sortable = mapping.sortable,
        .missing_null_policy = mapping.missing_null_policy,
        .include_in_all = mapping.include_in_all,
    });
}

fn observedMappingEquals(left: runtime_schema.FieldMapping, right: runtime_schema.FieldMapping) bool {
    return left.field_type == right.field_type and
        left.do_index == right.do_index and
        left.store == right.store and
        left.doc_values == right.doc_values and
        left.sortable == right.sortable and
        left.missing_null_policy == right.missing_null_policy and
        left.include_in_all == right.include_in_all and
        std.mem.eql(u8, left.analyzer, right.analyzer);
}

fn resolveDynamicRule(document_schema: runtime_schema.FullTextDocument, path: []const u8) ?runtime_schema.FullTextDynamicRule {
    for (document_schema.dynamic_rules) |rule| {
        if (pathMatchesDynamicRule(path, rule)) return rule;
    }
    return null;
}

fn resolveDynamicTextMapping(schema: runtime_schema.TableSchema, path: []const u8, text: []const u8) ?runtime_schema.FieldMapping {
    const value = std.json.Value{ .string = text };
    if (runtime_schema.resolveSourceFieldTypeForValue(schema, path, value)) |mapping| {
        if (isTextFieldType(mapping.field_type)) return mapping;
    }

    const field_name = fieldNameFromPath(path);
    if (runtime_schema.resolveDynamicTemplateForValue(schema, field_name, value)) |mapping| {
        if (isTextFieldType(mapping.field_type)) return mapping;
    }
    return null;
}

fn resolveDynamicGeoPointMapping(schema: runtime_schema.TableSchema, path: []const u8, value: std.json.Value) ?runtime_schema.FieldMapping {
    if (runtime_schema.resolveSourceFieldTypeForValue(schema, path, value)) |mapping| {
        if (mapping.field_type == .geopoint) return mapping;
    }

    const field_name = fieldNameFromPath(path);
    if (runtime_schema.resolveDynamicTemplateForValue(schema, field_name, value)) |mapping| {
        if (mapping.field_type == .geopoint) return mapping;
    }
    return null;
}

fn pathFallsUnderOpenDynamicPath(document_schema: runtime_schema.FullTextDocument, path: []const u8) bool {
    return pathFallsUnderAnyDynamicPath(document_schema.open_dynamic_paths, path);
}

fn pathFallsUnderInferTypeDynamicPath(document_schema: runtime_schema.FullTextDocument, path: []const u8) bool {
    return pathFallsUnderAnyDynamicPath(document_schema.infer_type_dynamic_paths, path);
}

fn pathFallsUnderAnyDynamicPath(paths: []const []const u8, path: []const u8) bool {
    for (paths) |open_path| {
        if (open_path.len == 0) return true;
        if (!std.mem.startsWith(u8, path, open_path)) continue;
        if (path.len == open_path.len) return true;
        if (path.len > open_path.len and path[open_path.len] == '.') return true;
    }
    return false;
}

fn appendMappedGeoPointTextField(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    path: []const u8,
    value: std.json.Value,
    mapping: runtime_schema.FieldMapping,
    text_analysis: introducer_mod.TextAnalysisConfig,
) !void {
    if (!mapping.do_index or mapping.field_type != .geopoint) return;
    const point = jsonValueToMappedGeoPoint(value) orelse return;
    const precision = geo_mod.index_geohash_precision;
    const geohash = geo_mod.encode(.{ .lat = point.lat, .lon = point.lon }, precision);
    const term = try alloc.dupe(u8, geohash[0..precision]);
    try appendNamedTextField(alloc, fields, path, path, term, "keyword", false, text_analysis);
}

fn appendMappedTextField(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    path: []const u8,
    text: []const u8,
    mapping: runtime_schema.FieldMapping,
    text_analysis: introducer_mod.TextAnalysisConfig,
) !void {
    if (!mapping.do_index) return;

    switch (mapping.field_type) {
        .text, .html, .keyword, .link, .search_as_you_type, .substring => try appendNamedTextField(alloc, fields, path, path, text, mapping.analyzer, mapping.include_in_all, text_analysis),
        else => {},
    }
}

fn appendDynamicRuleTextField(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    path: []const u8,
    text: []const u8,
    rule: runtime_schema.FullTextDynamicRule,
    text_analysis: introducer_mod.TextAnalysisConfig,
) !void {
    for (rule.variants) |variant| {
        const field_name = if (variant.suffix.len == 0)
            try alloc.dupe(u8, path)
        else
            try std.fmt.allocPrint(alloc, "{s}{s}", .{ path, variant.suffix });
        defer alloc.free(field_name);
        try appendNamedTextField(
            alloc,
            fields,
            field_name,
            path,
            text,
            variant.analyzer,
            variant.include_in_all,
            text_analysis,
        );
    }
}

fn appendNamedTextField(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    field_name: []const u8,
    source_field: []const u8,
    text: []const u8,
    analyzer_name: []const u8,
    include_in_all: bool,
    text_analysis: introducer_mod.TextAnalysisConfig,
) !void {
    const analyzer = introducer_mod.resolveAnalyzerName(analyzer_name, text_analysis);
    const owned_name = try alloc.dupe(u8, field_name);
    const owned_source = if (std.mem.eql(u8, field_name, source_field)) owned_name else try alloc.dupe(u8, source_field);
    try fields.append(alloc, .{
        .field_name = owned_name,
        .source_field = owned_source,
        .text = text,
        .analyzer = analyzer,
    });
    if (include_in_all) {
        try fields.append(alloc, .{
            .field_name = "_all",
            .source_field = owned_source,
            .text = text,
            .analyzer = analyzer,
        });
    }
}

fn appendDynamicSchemaLessStringTextFields(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    path: []const u8,
    text: []const u8,
    text_analysis: introducer_mod.TextAnalysisConfig,
    observed_field_analyzers: ?*std.ArrayListUnmanaged(ObservedFieldAnalyzer),
) !void {
    // Unmapped dynamic strings have the same cross-field search default as
    // schemaless strings. Explicit mappings are handled before this fallback.
    try appendNamedTextField(alloc, fields, path, path, text, "standard", true, text_analysis);
    if (observed_field_analyzers) |collector| {
        try appendObservedFieldAnalyzer(alloc, collector, path, .{
            .field_type = .text,
            .do_index = true,
            .doc_values = false,
            .sortable = false,
            .include_in_all = true,
            .analyzer = "standard",
        });
    }
    if (text.len > schema_less_exact_max_bytes or std.mem.endsWith(u8, path, schema_less_exact_field_suffix)) return;

    const exact_field = try schemaLessExactFieldNameAlloc(alloc, path);
    defer alloc.free(exact_field);
    try appendNamedTextField(alloc, fields, exact_field, path, text, "keyword", false, text_analysis);
    if (observed_field_analyzers) |collector| {
        try appendObservedFieldAnalyzer(alloc, collector, exact_field, .{
            .field_type = .keyword,
            .do_index = true,
            .doc_values = false,
            .sortable = false,
            .include_in_all = false,
            .analyzer = "keyword",
        });
    }
}

fn extractStringFieldsNoSchema(
    alloc: Allocator,
    object: std.json.ObjectMap,
    unindexed_paths: []const []const u8,
) ![]introducer_mod.TextField {
    var fields = std.ArrayListUnmanaged(introducer_mod.TextField).empty;
    defer fields.deinit(alloc);
    try collectStringFieldsNoSchema(alloc, &fields, .{ .object = object }, "", unindexed_paths);
    return try alloc.dupe(introducer_mod.TextField, fields.items);
}

fn extractSchemaLessTextAndTypedFields(
    alloc: Allocator,
    object: std.json.ObjectMap,
    text_analysis: introducer_mod.TextAnalysisConfig,
) !ExtractedTextFields {
    var text_fields = std.ArrayListUnmanaged(introducer_mod.TextField).empty;
    defer text_fields.deinit(alloc);
    var typed_fields = std.ArrayListUnmanaged(introducer_mod.TypedFieldValue).empty;
    defer typed_fields.deinit(alloc);
    var path = std.ArrayListUnmanaged(u8).empty;
    defer path.deinit(alloc);

    try collectSchemaLessTextAndTypedFieldsRecursive(
        alloc,
        .{ .object = object },
        &path,
        &text_fields,
        &typed_fields,
        text_analysis,
    );

    return .{
        .fields = if (text_fields.items.len > 0) try alloc.dupe(introducer_mod.TextField, text_fields.items) else &.{},
        .typed_fields = if (typed_fields.items.len > 0) try alloc.dupe(introducer_mod.TypedFieldValue, typed_fields.items) else &.{},
    };
}

fn collectSchemaLessTextAndTypedFieldsRecursive(
    alloc: Allocator,
    value: std.json.Value,
    path: *std.ArrayListUnmanaged(u8),
    text_fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    typed_fields: *std.ArrayListUnmanaged(introducer_mod.TypedFieldValue),
    text_analysis: introducer_mod.TextAnalysisConfig,
) !void {
    if (path.items.len > 0) {
        if (try introducer_mod.detectTypedFieldProjectionValue(alloc, path.items, value, text_analysis)) |typed_field| {
            try typed_fields.append(alloc, typed_field);
            if (value == .object and typed_field.value_type == .geo_point) return;
        }
    }

    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                if (entry.key_ptr.*.len > 0 and entry.key_ptr.*[0] == '_') continue;
                const old_len = try pushProjectionPath(alloc, path, entry.key_ptr.*);
                defer path.shrinkRetainingCapacity(old_len);
                try collectSchemaLessTextAndTypedFieldsRecursive(
                    alloc,
                    entry.value_ptr.*,
                    path,
                    text_fields,
                    typed_fields,
                    text_analysis,
                );
            }
        },
        .array => |array| {
            for (array.items) |item| {
                try collectSchemaLessTextAndTypedFieldsRecursive(
                    alloc,
                    item,
                    path,
                    text_fields,
                    typed_fields,
                    text_analysis,
                );
            }
        },
        .string => |text| {
            if (path.items.len > 0) try appendSchemaLessStringTextFields(alloc, text_fields, path.items, text);
        },
        else => {},
    }
}

fn canUseSchemaLessRawTextFastPath(data: []const u8, opts: TextProjectionOptions) bool {
    if (opts.strip_numeric_array_heuristic) return false;
    if (rawJsonMayContainTypedField(data)) return false;
    // Raw strings are borrowed from the document. Escapes require JSON string
    // decoding, so keep those on the full parser path.
    if (std.mem.indexOfScalar(u8, data, '\\') != null) return false;
    if (std.mem.indexOf(u8, data, "\"_edges\"") != null) return false;
    if (std.mem.indexOf(u8, data, "\"_embeddings\"") != null) return false;
    for (opts.vector_field_paths) |path| {
        const first = firstProjectionPathSegment(path);
        if (first.len == 0) continue;
        if (rawJsonObjectMayContainField(data, first)) return false;
    }
    return true;
}

fn rawJsonMayContainTypedField(data: []const u8) bool {
    var pos: usize = 0;
    while (pos < data.len) : (pos += 1) {
        if (data[pos] != ':') continue;
        pos += 1;
        while (pos < data.len and std.ascii.isWhitespace(data[pos])) : (pos += 1) {}
        if (pos >= data.len) return false;
        switch (data[pos]) {
            '-', '0'...'9', 't', 'f', 'n' => return true,
            '[' => {
                var scan = pos + 1;
                while (scan < data.len and std.ascii.isWhitespace(data[scan])) : (scan += 1) {}
                if (scan < data.len and data[scan] != '"' and data[scan] != ']') return true;
            },
            else => {},
        }
    }
    return false;
}

fn firstProjectionPathSegment(path: []const u8) []const u8 {
    const dot = std.mem.indexOfScalar(u8, path, '.') orelse return path;
    return path[0..dot];
}

fn rawJsonObjectMayContainField(data: []const u8, field: []const u8) bool {
    var pos: usize = 0;
    while (std.mem.indexOfScalarPos(u8, data, pos, '"')) |start| {
        pos = start + 1;
        const end = std.mem.indexOfScalarPos(u8, data, pos, '"') orelse return false;
        if (std.mem.eql(u8, data[pos..end], field)) return true;
        pos = end + 1;
    }
    return false;
}

fn extractStringFieldsNoSchemaRaw(
    alloc: Allocator,
    data: []const u8,
    opts: TextProjectionOptions,
) ![]introducer_mod.TextField {
    var fields = std.ArrayListUnmanaged(introducer_mod.TextField).empty;
    defer fields.deinit(alloc);
    var path = std.ArrayListUnmanaged(u8).empty;
    defer path.deinit(alloc);

    var pos: usize = 0;
    skipJsonWhitespace(data, &pos);
    if (pos >= data.len or data[pos] != '{') return error.SyntaxError;
    pos += 1;
    try collectStringFieldsNoSchemaRawObject(alloc, &fields, data, &pos, &path, opts);
    skipJsonWhitespace(data, &pos);
    if (pos != data.len) return error.SyntaxError;
    return try alloc.dupe(introducer_mod.TextField, fields.items);
}

fn collectStringFieldsNoSchemaRawObject(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    data: []const u8,
    pos: *usize,
    path: *std.ArrayListUnmanaged(u8),
    opts: TextProjectionOptions,
) anyerror!void {
    var first = true;
    while (true) {
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == '}') {
            pos.* += 1;
            return;
        }
        if (!first) {
            if (data[pos.*] != ',') return error.SyntaxError;
            pos.* += 1;
            skipJsonWhitespace(data, pos);
        }
        first = false;

        const key = try parseRawJsonString(data, pos);
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len or data[pos.*] != ':') return error.SyntaxError;
        pos.* += 1;

        if (key.len > 0 and key[0] == '_') {
            try skipRawJsonValue(data, pos);
            continue;
        }

        const old_len = try pushProjectionPath(alloc, path, key);
        defer path.shrinkRetainingCapacity(old_len);
        if (projectionPathMatchesAny(opts.vector_field_paths, path.items)) {
            try skipRawJsonValue(data, pos);
            continue;
        }
        try collectStringFieldsNoSchemaRawValue(alloc, fields, data, pos, path, opts);
    }
}

fn collectStringFieldsNoSchemaRawArray(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    data: []const u8,
    pos: *usize,
    path: *std.ArrayListUnmanaged(u8),
    opts: TextProjectionOptions,
) anyerror!void {
    var first = true;
    while (true) {
        skipJsonWhitespace(data, pos);
        if (pos.* >= data.len) return error.SyntaxError;
        if (data[pos.*] == ']') {
            pos.* += 1;
            return;
        }
        if (!first) {
            if (data[pos.*] != ',') return error.SyntaxError;
            pos.* += 1;
            skipJsonWhitespace(data, pos);
        }
        first = false;
        try collectStringFieldsNoSchemaRawValue(alloc, fields, data, pos, path, opts);
    }
}

fn collectStringFieldsNoSchemaRawValue(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    data: []const u8,
    pos: *usize,
    path: *std.ArrayListUnmanaged(u8),
    opts: TextProjectionOptions,
) anyerror!void {
    skipJsonWhitespace(data, pos);
    if (pos.* >= data.len) return error.SyntaxError;
    switch (data[pos.*]) {
        '"' => {
            const text = try parseRawJsonString(data, pos);
            if (path.items.len == 0) return;
            try appendSchemaLessStringTextFields(alloc, fields, path.items, text);
        },
        '{' => {
            pos.* += 1;
            try collectStringFieldsNoSchemaRawObject(alloc, fields, data, pos, path, opts);
        },
        '[' => {
            pos.* += 1;
            try collectStringFieldsNoSchemaRawArray(alloc, fields, data, pos, path, opts);
        },
        else => try skipRawJsonValue(data, pos),
    }
}

fn collectStringFieldsNoSchema(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    value: std.json.Value,
    path: []const u8,
    unindexed_paths: []const []const u8,
) !void {
    if (path.len > 0 and runtime_schema.pathFallsUnderAnyPrefix(unindexed_paths, path)) return;
    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                if (entry.key_ptr.*.len > 0 and entry.key_ptr.*[0] == '_') continue;
                const child_path = if (path.len == 0)
                    try alloc.dupe(u8, entry.key_ptr.*)
                else
                    try std.fmt.allocPrint(alloc, "{s}.{s}", .{ path, entry.key_ptr.* });
                defer alloc.free(child_path);
                try collectStringFieldsNoSchema(alloc, fields, entry.value_ptr.*, child_path, unindexed_paths);
            }
        },
        .array => |array| {
            for (array.items) |item| {
                try collectStringFieldsNoSchema(alloc, fields, item, path, unindexed_paths);
            }
        },
        .string => |text| {
            if (path.len == 0) return;
            try appendSchemaLessStringTextFields(alloc, fields, path, text);
        },
        else => {},
    }
}

fn appendSchemaLessStringTextFields(
    alloc: Allocator,
    fields: *std.ArrayListUnmanaged(introducer_mod.TextField),
    path: []const u8,
    text: []const u8,
) !void {
    const owned_path = try alloc.dupe(u8, path);
    try fields.append(alloc, .{
        .field_name = owned_path,
        .source_field = owned_path,
        .text = text,
    });
    try fields.append(alloc, .{
        .field_name = "_all",
        .source_field = owned_path,
        .text = text,
    });
    if (text.len > schema_less_exact_max_bytes or std.mem.endsWith(u8, path, schema_less_exact_field_suffix)) return;
    const exact_field = try schemaLessExactFieldNameAlloc(alloc, path);
    try fields.append(alloc, .{
        .field_name = exact_field,
        .source_field = owned_path,
        .text = text,
        .analyzer = &analysis_mod.keyword_analyzer,
    });
}

pub fn schemaLessExactFieldNameAlloc(alloc: Allocator, field: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{s}", .{ field, schema_less_exact_field_suffix });
}

fn resolveFullTextDocument(schema: runtime_schema.TableSchema, root: std.json.ObjectMap) ?runtime_schema.FullTextDocument {
    return schema.full_text_documents[highlightDocumentIndex(schema, root) orelse return null];
}
pub fn highlightDocumentIndex(schema: runtime_schema.TableSchema, root: std.json.ObjectMap) ?usize {
    if (root.get("_type")) |type_value| {
        if (type_value == .string) {
            for (schema.full_text_documents, 0..) |document_schema, index| {
                if (std.mem.eql(u8, document_schema.name, type_value.string)) return index;
            }
            return null;
        }
    }

    if (schema.default_type.len > 0) {
        for (schema.full_text_documents, 0..) |document_schema, index| {
            if (std.mem.eql(u8, document_schema.name, schema.default_type)) return index;
        }
    }
    if (schema.full_text_documents.len == 1) return 0;
    return null;
}

fn collectFieldValues(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged([]const u8),
    value: std.json.Value,
    path: []const u8,
) !void {
    if (path.len == 0) {
        switch (value) {
            .string => |text| try out.append(alloc, text),
            .array => |array| for (array.items) |item| try collectFieldValues(alloc, out, item, ""),
            else => {},
        }
        return;
    }

    switch (value) {
        .object => |object| {
            const dot = std.mem.indexOfScalar(u8, path, '.');
            const head = if (dot) |idx| path[0..idx] else path;
            const tail = if (dot) |idx| path[idx + 1 ..] else "";
            if (object.get(head)) |child| try collectFieldValues(alloc, out, child, tail);
        },
        .array => |array| {
            for (array.items) |item| try collectFieldValues(alloc, out, item, path);
        },
        else => {},
    }
}

fn isTextFieldType(field_type: runtime_schema.AntflyType) bool {
    return switch (field_type) {
        .text, .html, .keyword, .link, .search_as_you_type, .substring => true,
        else => false,
    };
}

fn containsStringSlice(items: []const []const u8, needle: []const u8) bool {
    for (items) |item| {
        if (std.mem.eql(u8, item, needle)) return true;
    }
    return false;
}

fn fieldNameFromPath(path: []const u8) []const u8 {
    const last_dot = std.mem.lastIndexOfScalar(u8, path, '.') orelse return path;
    return path[last_dot + 1 ..];
}

fn parentPath(path: []const u8) []const u8 {
    const last_dot = std.mem.lastIndexOfScalar(u8, path, '.') orelse return "";
    return path[0..last_dot];
}

fn pathMatchesDynamicRule(path: []const u8, rule: runtime_schema.FullTextDynamicRule) bool {
    if (rule.parent_path.len == 0) {
        const first_dot = std.mem.indexOfScalar(u8, path, '.');
        const dynamic_segment = if (first_dot) |idx| path[0..idx] else path;
        const remainder = if (first_dot) |idx| path[idx + 1 ..] else "";
        if (!segmentMatchesPattern(dynamic_segment, rule.segment_pattern)) return false;
        return std.mem.eql(u8, remainder, rule.relative_path);
    }

    if (!std.mem.startsWith(u8, path, rule.parent_path)) return false;
    if (path.len <= rule.parent_path.len or path[rule.parent_path.len] != '.') return false;

    const after_parent = path[rule.parent_path.len + 1 ..];
    const dynamic_end = std.mem.indexOfScalar(u8, after_parent, '.');
    const dynamic_segment = if (dynamic_end) |idx| after_parent[0..idx] else after_parent;
    const remainder = if (dynamic_end) |idx| after_parent[idx + 1 ..] else "";
    if (!segmentMatchesPattern(dynamic_segment, rule.segment_pattern)) return false;
    return std.mem.eql(u8, remainder, rule.relative_path);
}

fn segmentMatchesPattern(segment: []const u8, pattern: ?[]const u8) bool {
    if (segment.len == 0) return false;
    if (pattern) |compiled| {
        return regex_mod.matches(std.heap.page_allocator, compiled, segment) catch false;
    }
    return true;
}

fn jsonNumberToF32(value: std.json.Value) !f32 {
    return switch (value) {
        .integer => |i| @floatFromInt(i),
        .float => |f| @floatCast(f),
        .number_string => |s| try std.fmt.parseFloat(f32, s),
        else => error.InvalidVectorValue,
    };
}

fn jsonTokenSlice(token: std.json.Token) ?[]const u8 {
    return switch (token) {
        .string => |s| s,
        .allocated_string => |s| s,
        .number => |s| s,
        .allocated_number => |s| s,
        else => null,
    };
}

fn freeJsonAllocatedToken(alloc: Allocator, token: std.json.Token) void {
    switch (token) {
        .allocated_string => |s| alloc.free(s),
        .allocated_number => |s| alloc.free(s),
        else => {},
    }
}

fn jsonNumberToU32(value: std.json.Value) !u32 {
    return switch (value) {
        .integer => |i| std.math.cast(u32, i) orelse return error.InvalidVectorValue,
        .number_string => |s| try std.fmt.parseInt(u32, s, 10),
        else => error.InvalidVectorValue,
    };
}

fn parseDenseEmbeddingValue(alloc: Allocator, value: std.json.Value) ![]f32 {
    return switch (value) {
        .array => blk: {
            const vector = try alloc.alloc(f32, value.array.items.len);
            errdefer alloc.free(vector);
            for (value.array.items, 0..) |item, i| {
                vector[i] = try jsonNumberToF32(item);
            }
            break :blk vector;
        },
        .string => vector_codec.decodePackedF32Base64Alloc(alloc, value.string) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidEmbeddingField,
        },
        else => error.InvalidEmbeddingField,
    };
}

pub fn parseSparseValue(alloc: Allocator, value: std.json.Value) !SparseVectorData {
    if (value != .object) return error.InvalidEmbeddingField;
    if (value.object.get("packed_indices") != null or value.object.get("packed_values") != null) {
        const packed_indices = value.object.get("packed_indices") orelse return error.InvalidSparseVector;
        const packed_values = value.object.get("packed_values") orelse return error.InvalidSparseVector;
        if (packed_indices != .string or packed_values != .string) return error.InvalidSparseVector;

        var sparse = vector_codec.decodePackedSparseBase64Alloc(alloc, packed_indices.string, packed_values.string) catch return error.InvalidSparseVector;
        errdefer sparse.deinit(alloc);

        return .{
            .indices = sparse.indices,
            .values = sparse.values,
        };
    }
    if (value.object.get("indices") != null or value.object.get("values") != null) {
        const indices_val = value.object.get("indices") orelse return error.InvalidSparseVector;
        const values_val = value.object.get("values") orelse return error.InvalidSparseVector;
        if (indices_val != .array or values_val != .array) return error.InvalidSparseVector;
        if (indices_val.array.items.len != values_val.array.items.len) return error.InvalidSparseVector;

        const indices = try alloc.alloc(u32, indices_val.array.items.len);
        errdefer alloc.free(indices);
        const values = try alloc.alloc(f32, values_val.array.items.len);
        errdefer alloc.free(values);

        for (indices_val.array.items, 0..) |item, i| indices[i] = try jsonNumberToU32(item);
        for (values_val.array.items, 0..) |item, i| values[i] = try jsonNumberToF32(item);

        return .{
            .indices = indices,
            .values = values,
        };
    }

    const indices = try alloc.alloc(u32, value.object.count());
    errdefer alloc.free(indices);
    const values = try alloc.alloc(f32, value.object.count());
    errdefer alloc.free(values);

    var count: usize = 0;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        indices[count] = try std.fmt.parseInt(u32, entry.key_ptr.*, 10);
        values[count] = try jsonNumberToF32(entry.value_ptr.*);
        count += 1;
    }

    // Re-sort sparse coordinates by index for deterministic downstream behavior.
    std.sort.pdqContext(0, count, struct {
        indices: []u32,
        values: []f32,
        pub fn lessThan(self: @This(), left: usize, right: usize) bool {
            return self.indices[left] < self.indices[right];
        }
        pub fn swap(self: @This(), left: usize, right: usize) void {
            std.mem.swap(u32, &self.indices[left], &self.indices[right]);
            std.mem.swap(f32, &self.values[left], &self.values[right]);
        }
    }{ .indices = indices, .values = values });

    return .{
        .indices = indices,
        .values = values,
    };
}

fn jsonNumberToF64(value: std.json.Value) !f64 {
    return switch (value) {
        .integer => |i| @floatFromInt(i),
        .float => |f| f,
        .number_string => |s| try std.fmt.parseFloat(f64, s),
        else => error.InvalidVectorValue,
    };
}

pub fn isArtifactOnlyUpdate(root: std.json.Value) bool {
    return root == .object and (root.object.contains("_edges") or root.object.contains("_embeddings")) and !hasNonSpecialFields(root);
}

fn hasNonSpecialFields(root: std.json.Value) bool {
    var it = root.object.iterator();
    while (it.next()) |entry| {
        if (!isSpecialField(entry.key_ptr.*)) return true;
    }
    return false;
}

const FullTextStoredProjection = struct {
    stored_data: []const u8,
    typed_source: ?std.json.Value,
};

fn fullTextStoredProjection(alloc: Allocator, root: std.json.Value, original: []const u8, opts: TextProjectionOptions) !FullTextStoredProjection {
    if (!try fullTextProjectionNeedsSanitization(alloc, root, opts)) {
        return .{
            .stored_data = if (opts.retain_stored_data) original else "",
            .typed_source = root,
        };
    }
    var path = std.ArrayListUnmanaged(u8).empty;
    defer path.deinit(alloc);
    const projected = (try cloneFullTextProjectionValue(alloc, root, &path, opts)) orelse std.json.Value{ .object = std.json.ObjectMap.empty };
    return .{
        .stored_data = if (opts.retain_stored_data)
            try std.json.Stringify.valueAlloc(alloc, projected, .{})
        else
            "",
        .typed_source = projected,
    };
}

fn fullTextProjectionNeedsSanitization(alloc: Allocator, value: std.json.Value, opts: TextProjectionOptions) !bool {
    var path = std.ArrayListUnmanaged(u8).empty;
    defer path.deinit(alloc);
    return try fullTextProjectionNeedsSanitizationAtPath(alloc, value, &path, opts);
}

fn fullTextProjectionNeedsSanitizationAtPath(alloc: Allocator, value: std.json.Value, path: *std.ArrayListUnmanaged(u8), opts: TextProjectionOptions) !bool {
    if (isVectorLikeFullTextValue(value, path.items, opts)) return true;
    return switch (value) {
        .object => |object| blk: {
            var it = object.iterator();
            while (it.next()) |entry| {
                if (isSpecialField(entry.key_ptr.*)) break :blk true;
                const old_len = try pushProjectionPath(alloc, path, entry.key_ptr.*);
                defer path.shrinkRetainingCapacity(old_len);
                if (try fullTextProjectionNeedsSanitizationAtPath(alloc, entry.value_ptr.*, path, opts)) break :blk true;
            }
            break :blk false;
        },
        .array => |array| blk: {
            for (array.items) |item| {
                if (try fullTextProjectionNeedsSanitizationAtPath(alloc, item, path, opts)) break :blk true;
            }
            break :blk false;
        },
        else => false,
    };
}

fn cloneFullTextProjectionValue(alloc: Allocator, value: std.json.Value, path: *std.ArrayListUnmanaged(u8), opts: TextProjectionOptions) !?std.json.Value {
    if (isVectorLikeFullTextValue(value, path.items, opts)) return null;
    return switch (value) {
        .null => .null,
        .bool => |b| .{ .bool = b },
        .integer => |i| .{ .integer = i },
        .float => |f| .{ .float = f },
        .number_string => |s| .{ .number_string = try alloc.dupe(u8, s) },
        .string => |s| .{ .string = try alloc.dupe(u8, s) },
        .array => |arr| blk: {
            var cloned = std.json.Array.init(alloc);
            for (arr.items) |item| {
                if (try cloneFullTextProjectionValue(alloc, item, path, opts)) |child| {
                    try cloned.append(child);
                }
            }
            break :blk .{ .array = cloned };
        },
        .object => |obj| blk: {
            var cloned = std.json.ObjectMap.empty;
            var it = obj.iterator();
            while (it.next()) |entry| {
                if (isSpecialField(entry.key_ptr.*)) continue;
                const old_len = try pushProjectionPath(alloc, path, entry.key_ptr.*);
                defer path.shrinkRetainingCapacity(old_len);
                if (try cloneFullTextProjectionValue(alloc, entry.value_ptr.*, path, opts)) |child| {
                    try cloned.put(alloc, try alloc.dupe(u8, entry.key_ptr.*), child);
                }
            }
            break :blk .{ .object = cloned };
        },
    };
}

fn isVectorLikeFullTextValue(value: std.json.Value, path: []const u8, opts: TextProjectionOptions) bool {
    const configured_vector_field = projectionPathMatchesAny(opts.vector_field_paths, path);
    if (configured_vector_field) {
        return isNumericArrayValue(value) or isSparseVectorObjectValue(value);
    }
    if (!opts.strip_numeric_array_heuristic) return false;
    return isNumericArrayValue(value) or isSparseVectorObjectValue(value);
}

fn pushProjectionPath(alloc: Allocator, path: *std.ArrayListUnmanaged(u8), child: []const u8) !usize {
    const old_len = path.items.len;
    if (old_len > 0) try path.append(alloc, '.');
    try path.appendSlice(alloc, child);
    return old_len;
}

fn projectionPathMatchesAny(paths: []const []const u8, path: []const u8) bool {
    if (path.len == 0) return false;
    for (paths) |configured| {
        if (std.mem.eql(u8, configured, path)) return true;
    }
    return false;
}

fn isNumericArrayValue(value: std.json.Value) bool {
    if (value != .array) return false;
    if (value.array.items.len == 0) return false;
    for (value.array.items) |item| {
        if (!isJsonNumericValue(item)) return false;
    }
    return true;
}

fn isSparseVectorObjectValue(value: std.json.Value) bool {
    if (value != .object) return false;
    const indices = value.object.get("indices") orelse return false;
    const values = value.object.get("values") orelse return false;
    if (!isNumericArrayValue(indices) or !isNumericArrayValue(values)) return false;
    return indices.array.items.len == values.array.items.len;
}

fn isJsonNumericValue(value: std.json.Value) bool {
    return switch (value) {
        .integer, .float, .number_string => true,
        else => false,
    };
}

fn cloneWithoutSpecialFields(alloc: Allocator, root: std.json.Value) !std.json.Value {
    var value = std.json.Value{ .object = std.json.ObjectMap.empty };
    errdefer freeJsonValue(alloc, &value);

    var it = root.object.iterator();
    while (it.next()) |entry| {
        if (isSpecialField(entry.key_ptr.*)) continue;
        try value.object.put(alloc, try alloc.dupe(u8, entry.key_ptr.*), try cloneJsonValue(alloc, entry.value_ptr.*));
    }

    return value;
}

fn stringifyWithoutSpecialFieldsAlloc(alloc: Allocator, object: std.json.ObjectMap) ![]u8 {
    // This writer owns an allocating buffer; WriteFailed means OOM.
    return stringifyWithoutSpecialFieldsAllocImpl(alloc, object) catch |err| switch (err) {
        error.WriteFailed => error.OutOfMemory,
        else => err,
    };
}

fn stringifyWithoutSpecialFieldsAllocImpl(alloc: Allocator, object: std.json.ObjectMap) ![]u8 {
    var writer: std.Io.Writer.Allocating = .init(alloc);
    errdefer writer.deinit();
    try writer.writer.writeByte('{');
    var first = true;
    var iterator = object.iterator();
    while (iterator.next()) |entry| {
        if (isSpecialField(entry.key_ptr.*)) continue;
        if (!first) try writer.writer.writeByte(',');
        first = false;
        try std.json.Stringify.value(entry.key_ptr.*, .{}, &writer.writer);
        try writer.writer.writeByte(':');
        try std.json.Stringify.value(entry.value_ptr.*, .{}, &writer.writer);
    }
    try writer.writer.writeByte('}');
    return try writer.toOwnedSlice();
}

pub const TopLevelFieldSet = std.StringArrayHashMapUnmanaged(void);

pub fn stripTopLevelFieldsAlloc(alloc: Allocator, data: []const u8, fields: []const []const u8) !?[]u8 {
    return stripSelectedFieldsAlloc(alloc, data, FieldList{ .names = fields });
}

pub fn stripIndexedTopLevelFieldsAlloc(alloc: Allocator, data: []const u8, fields: *const TopLevelFieldSet) !?[]u8 {
    return stripSelectedFieldsAlloc(alloc, data, fields);
}

fn stripSelectedFieldsAlloc(alloc: Allocator, data: []const u8, fields: anytype) !?[]u8 {
    if (fields.count() == 0) return try alloc.dupe(u8, data);
    fast_path: {
        const stripped = stripTopLevelFieldsRawFastAlloc(alloc, data, fields) catch |err| switch (err) {
            error.UnsupportedSparseFastPath => break :fast_path,
            else => return err,
        };
        return stripped;
    }

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, data, .{
        .allocate = .alloc_always,
        .parse_numbers = false,
    });
    defer parsed.deinit();
    if (parsed.value != .object) return try alloc.dupe(u8, data);

    var value = std.json.Value{ .object = std.json.ObjectMap.empty };
    // The parse tree stays alive through serialization. Borrow its entries
    // so failed insertions only need to unwind the new map.
    defer value.object.deinit(alloc);

    var it = parsed.value.object.iterator();
    while (it.next()) |entry| {
        if (fields.contains(entry.key_ptr.*)) continue;
        try value.object.put(alloc, entry.key_ptr.*, entry.value_ptr.*);
    }

    if (value.object.count() == 0) return null;
    return try std.json.Stringify.valueAlloc(alloc, value, .{});
}

fn stripTopLevelFieldsRawFastAlloc(alloc: Allocator, data: []const u8, fields: anytype) !?[]u8 {
    var pos: usize = 0;
    skipJsonWhitespace(data, &pos);
    if (pos >= data.len or data[pos] != '{') return try alloc.dupe(u8, data);
    pos += 1;

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    var wrote_any = false;
    var removed_any = false;

    while (true) {
        skipJsonWhitespace(data, &pos);
        if (pos >= data.len) return error.SyntaxError;
        if (data[pos] == '}') {
            pos += 1;
            break;
        }

        const entry_start = pos;
        const field = try parseRawJsonString(data, &pos);
        skipJsonWhitespace(data, &pos);
        if (pos >= data.len or data[pos] != ':') return error.SyntaxError;
        pos += 1;
        skipJsonWhitespace(data, &pos);
        try skipRawJsonValue(data, &pos);
        const entry_end = pos;

        if (fields.contains(field)) {
            removed_any = true;
        } else {
            if (wrote_any) try out.append(alloc, ',');
            try out.appendSlice(alloc, data[entry_start..entry_end]);
            wrote_any = true;
        }

        skipJsonWhitespace(data, &pos);
        if (pos >= data.len) return error.SyntaxError;
        if (data[pos] == ',') {
            pos += 1;
            continue;
        }
        if (data[pos] == '}') {
            pos += 1;
            break;
        }
        return error.SyntaxError;
    }

    skipJsonWhitespace(data, &pos);
    if (pos != data.len) return error.SyntaxError;
    if (!removed_any) {
        out.deinit(alloc);
        return try alloc.dupe(u8, data);
    }
    if (!wrote_any) {
        out.deinit(alloc);
        return null;
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

const FieldList = struct {
    names: []const []const u8,

    fn count(self: FieldList) usize {
        return self.names.len;
    }

    fn contains(self: FieldList, field: []const u8) bool {
        for (self.names) |item| if (std.mem.eql(u8, item, field)) return true;
        return false;
    }
};

fn cloneJsonValue(alloc: Allocator, value: std.json.Value) !std.json.Value {
    return switch (value) {
        .null => .null,
        .bool => |b| .{ .bool = b },
        .integer => |i| .{ .integer = i },
        .float => |f| .{ .float = f },
        .number_string => |s| .{ .number_string = try alloc.dupe(u8, s) },
        .string => |s| .{ .string = try alloc.dupe(u8, s) },
        .array => |arr| blk: {
            var cloned = std.json.Array.init(alloc);
            errdefer cloned.deinit();
            for (arr.items) |item| try cloned.append(try cloneJsonValue(alloc, item));
            break :blk .{ .array = cloned };
        },
        .object => |obj| blk: {
            var cloned = std.json.ObjectMap.empty;
            errdefer {
                var it = cloned.iterator();
                while (it.next()) |entry| {
                    alloc.free(entry.key_ptr.*);
                    freeJsonValue(alloc, entry.value_ptr);
                }
                cloned.deinit(alloc);
            }
            var it = obj.iterator();
            while (it.next()) |entry| {
                try cloned.put(alloc, try alloc.dupe(u8, entry.key_ptr.*), try cloneJsonValue(alloc, entry.value_ptr.*));
            }
            break :blk .{ .object = cloned };
        },
    };
}

pub fn freeJsonValue(alloc: Allocator, value: *std.json.Value) void {
    switch (value.*) {
        .null, .bool, .integer, .float => {},
        .number_string => |s| alloc.free(s),
        .string => |s| alloc.free(s),
        .array => |*arr| {
            for (arr.items) |*item| freeJsonValue(alloc, item);
            arr.deinit();
        },
        .object => |*obj| {
            var it = obj.iterator();
            while (it.next()) |entry| {
                alloc.free(entry.key_ptr.*);
                freeJsonValue(alloc, entry.value_ptr);
            }
            obj.deinit(alloc);
        },
    }
    value.* = undefined;
}

fn isSpecialField(field_name: []const u8) bool {
    return std.mem.eql(u8, field_name, "_edges") or
        std.mem.eql(u8, field_name, "_embeddings") or
        artifact_seeds.isSeedField(field_name);
}

fn appendUniqueString(alloc: Allocator, list: *std.ArrayListUnmanaged([]u8), value: []const u8) !void {
    for (list.items) |existing| {
        if (std.mem.eql(u8, existing, value)) return;
    }
    try list.ensureUnusedCapacity(alloc, 1);
    list.appendAssumeCapacity(try alloc.dupe(u8, value));
}

pub fn buildRelationalRowValueForSchemaFromParsedAlloc(
    alloc: Allocator,
    root: std.json.Value,
    table_schema: runtime_schema.TableSchema,
) ![]u8 {
    var physical_layout = try relational_row_codec.PhysicalLayout.init(alloc, table_schema);
    defer physical_layout.deinit();
    const prepared = try buildPreparedRelationalRowValueForSchemaFromParsedAlloc(alloc, alloc, root, table_schema, &physical_layout);
    errdefer alloc.free(prepared.bytes);
    try relational_row_codec.finalizeOrdinalMetadata(prepared.bytes, prepared.semantic_hash, 0);
    return prepared.bytes;
}

/// Size the immutable producer row with the same codec used by prepare.
pub fn frozenRelationalRowSize(a: Allocator, root: std.json.Value, table: runtime_schema.TableSchema, layout: *const relational_row_codec.PhysicalLayout, json_null_fields: []const []const u8) !usize {
    const encoded = try buildRelationalRowValueFromParsedInternal(a, a, root, table, layout, layout.required_ordinals, json_null_fields);
    defer a.free(encoded.bytes);
    return encoded.bytes.len;
}

const PreparedEncodedRow = struct {
    bytes: []u8,
    semantic_hash: document_content_hash.Digest,
};

fn buildPreparedRelationalRowValueForSchemaFromParsedAlloc(
    alloc: Allocator,
    scratch: Allocator,
    root: std.json.Value,
    table_schema: runtime_schema.TableSchema,
    physical_layout: *const relational_row_codec.PhysicalLayout,
) !PreparedEncodedRow {
    if (root != .object) return error.InvalidBatchRequest;
    return try buildRelationalRowValueFromParsedInternal(
        alloc,
        scratch,
        root,
        table_schema,
        physical_layout,
        physical_layout.required_ordinals,
        &.{},
    );
}

fn buildRelationalRowValueFromParsedInternal(
    alloc: Allocator,
    scratch: Allocator,
    root: std.json.Value,
    table_schema: runtime_schema.TableSchema,
    physical_layout: *const relational_row_codec.PhysicalLayout,
    required_ordinals: []const u32,
    json_null_fields: []const []const u8,
) !PreparedEncodedRow {
    if (root != .object) return error.InvalidBatchRequest;
    const columns = table_schema.relational_columns;
    const schema_version = table_schema.version;
    var cells = std.ArrayListUnmanaged(relational_row_codec.Cell).empty;
    defer cells.deinit(scratch);
    var owned = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (owned.items) |buffer| scratch.free(buffer);
        owned.deinit(scratch);
    }
    // Sparse rows reserve only for members actually present. This prevents a
    // wide schema from multiplying per-row scratch by its full column count.
    const present_capacity = @min(root.object.count(), columns.len);
    try cells.ensureTotalCapacity(scratch, present_capacity);
    try owned.ensureTotalCapacity(scratch, present_capacity);

    const makeCell = struct {
        fn call(
            output_alloc: Allocator,
            ordinal: usize,
            column: runtime_schema.RelationalColumn,
            enum_view: ?*const @import("../../common/sql_enum_value.zig").View,
            found: std.json.Value,
            json_literal_null: bool,
            preserve_json_display: bool,
            owned_buffers: *std.ArrayListUnmanaged([]u8),
        ) !relational_row_codec.Cell {
            const value_type = relationalValueType(column.column_type);
            if (found == .null and !json_literal_null) {
                if (!column.allows_null) return error.InvalidBatchRequest;
                return .{
                    .ordinal = @intCast(ordinal),
                    .path = column.path,
                    .value_type = value_type,
                    .is_json = column.is_json,
                    .is_dense_vector = column.column_type == .dense_vector,
                    .is_numeric = column.column_type == .numeric,
                    .enum_record = if (enum_view) |view| &view.record else null,
                    .sql_array_element_type = if (column.column_type == .sql_array) column.sql_element_type else null,
                    .sql_range_kind = @import("../../sql/range/value.zig").kindFromType(column.column_type),
                    .is_null = true,
                    .value = relationalZeroValue(value_type),
                };
            }

            if (column.is_json) switch (column.json_kind) {
                .object => if (found != .object) return error.InvalidBatchRequest,
                .array => if (found != .array) return error.InvalidBatchRequest,
                .any => {},
                .none => return error.InvalidBatchRequest,
            };

            const value = if (column.column_type == .enumeration) blk: {
                if (found != .string) return error.SqlInvalidTextRepresentation;
                const view = enum_view orelse return error.InvalidSchema;
                break :blk typed_dv.TypedValue{ .i64_val = (try view.input(found.string)).symbol };
            } else if (@import("../../sql/range/value.zig").kindFromType(column.column_type)) |kind| blk: {
                const encoded = try @import("../../sql/range/storage.zig").encodeJsonAlloc(output_alloc, kind, found);
                errdefer output_alloc.free(encoded);
                try owned_buffers.append(output_alloc, encoded);
                break :blk typed_dv.TypedValue{ .bytes_val = encoded };
            } else if (column.column_type == .sql_array) blk: {
                const kind = column.sql_element_type orelse return error.InvalidBatchRequest;
                var decoded = try @import("../../sql/array/wire.zig").decodeBorrowedWithModifier(output_alloc, kind, found, column.numeric_modifier, .{});
                defer decoded.deinit();
                const encoded = try @import("../../sql/array/storage.zig").encodeAlloc(output_alloc, decoded.value, .{});
                errdefer output_alloc.free(encoded);
                try owned_buffers.append(output_alloc, encoded);
                break :blk typed_dv.TypedValue{ .bytes_val = encoded };
            } else if (column.column_type == .numeric) blk: {
                if (column.sql_element_type != .numeric) return error.InvalidBatchRequest;
                var context: @import("../../sql/numeric/value.zig").Context = .{ .alloc = output_alloc };
                const encoded = try @import("../../sql/numeric/storage.zig").encodeJsonWithModifier(&context, found, column.numeric_modifier);
                errdefer output_alloc.free(encoded);
                try owned_buffers.append(output_alloc, encoded);
                break :blk typed_dv.TypedValue{ .bytes_val = encoded };
            } else if (column.is_json) blk: {
                const encoded = if (preserve_json_display)
                    try document_content_hash.canonicalJsonStorageValueAlloc(output_alloc, found)
                else
                    try document_content_hash.canonicalJsonValueAlloc(output_alloc, found);
                errdefer output_alloc.free(encoded);
                try owned_buffers.append(output_alloc, encoded);
                break :blk typed_dv.TypedValue{ .bytes_val = encoded };
            } else try relationalTypedValueAlloc(output_alloc, column.column_type, found, owned_buffers) orelse
                return error.InvalidBatchRequest;

            return .{
                .ordinal = @intCast(ordinal),
                .path = column.path,
                .value_type = value_type,
                .is_json = column.is_json,
                .is_dense_vector = column.column_type == .dense_vector,
                .is_numeric = column.column_type == .numeric,
                .enum_record = if (enum_view) |view| &view.record else null,
                .sql_array_element_type = if (column.column_type == .sql_array) column.sql_element_type else null,
                .sql_range_kind = @import("../../sql/range/value.zig").kindFromType(column.column_type),
                .value = value,
            };
        }
    }.call;

    {
        const layout = physical_layout;
        if (layout.schema_version != schema_version or layout.column_count != columns.len)
            return error.RelationalRowSchemaMismatch;
        // Resolve each input member once through the immutable epoch's
        // name-to-ordinal index. This avoids a hash-table probe for every
        // schema column and immediately rejects unknown members.
        var fields = root.object.iterator();
        while (fields.next()) |entry| {
            if (isSpecialField(entry.key_ptr.*)) continue;
            const ordinal = layout.ordinalForName(columns, entry.key_ptr.*) orelse
                return error.InvalidBatchRequest;
            const found = entry.value_ptr.*;
            try cells.append(scratch, try makeCell(
                scratch,
                ordinal,
                columns[ordinal],
                layout.enumView(ordinal),
                found,
                for (json_null_fields) |name| {
                    if (std.mem.eql(u8, name, entry.key_ptr.*)) break true;
                } else false,
                table_schema.requires_jsonb_display,
                &owned,
            ));
        }
    }

    const ordinalSort = struct {
        fn lessThan(_: void, lhs: relational_row_codec.Cell, rhs: relational_row_codec.Cell) bool {
            return lhs.ordinal < rhs.ordinal;
        }
    }.lessThan;
    const sparse_schema = columns.len > cells.items.len *| 2;
    const semantic_hash = if (sparse_schema) blk: {
        // On very sparse rows, walking every schema ordinal and binary-searching
        // the present cells costs more than sorting the small present set. Check
        // required columns directly through the already-parsed object, then do
        // one canonical-name sort and one final physical-ordinal sort.
        for (required_ordinals) |required_ordinal| {
            const required_name = columns[required_ordinal].name;
            if (isSpecialField(required_name) or root.object.get(required_name) == null)
                return error.InvalidBatchRequest;
        }
        std.mem.sort(relational_row_codec.Cell, cells.items, columns, struct {
            fn lessThan(schema_columns: []const runtime_schema.RelationalColumn, lhs: relational_row_codec.Cell, rhs: relational_row_codec.Cell) bool {
                return std.mem.lessThan(u8, schema_columns[lhs.ordinal].name, schema_columns[rhs.ordinal].name);
            }
        }.lessThan);
        const digest = try document_content_hash.hashRelationalSparseCellsCanonicalWithLayout(scratch, cells.items, table_schema, physical_layout);
        std.mem.sort(relational_row_codec.Cell, cells.items, {}, ordinalSort);
        break :blk digest;
    } else blk: {
        // Dense rows use worker-local ordinal scratch. Its width is at most
        // twice the number of present cells, and the worker recycles it after
        // each row. Neither sorting nor a binary lookup per hash ordinal is
        // needed when even one optional column is absent.
        const positions = try scratch.alloc(u32, columns.len);
        defer scratch.free(positions);
        @memset(positions, std.math.maxInt(u32));
        for (cells.items, 0..) |cell, index| {
            if (positions[cell.ordinal] != std.math.maxInt(u32)) return error.InvalidBatchRequest;
            positions[cell.ordinal] = @intCast(index);
        }
        for (required_ordinals) |ordinal|
            if (positions[ordinal] == std.math.maxInt(u32)) return error.InvalidBatchRequest;
        // Gather in place, updating the inverse map after every swap. Scratch
        // is four bytes per schema column rather than another full Cell array.
        var target: usize = 0;
        for (positions, 0..) |source, ordinal| {
            if (source == std.math.maxInt(u32)) continue;
            if (source != target) {
                std.mem.swap(relational_row_codec.Cell, &cells.items[target], &cells.items[source]);
                positions[cells.items[source].ordinal] = source;
                positions[ordinal] = @intCast(target);
            }
            target += 1;
        }
        const digest = try document_content_hash.hashRelationalIndexedCellsCanonicalWithLayout(
            scratch,
            cells.items,
            table_schema,
            physical_layout.hash_ordinals,
            positions,
            physical_layout,
        );
        break :blk digest;
    };
    const bytes = try relational_row_codec.serializePreparedOrdinalDeferredHash(
        alloc,
        schema_version,
        columns,
        cells.items,
        physical_layout,
    );
    // Header metadata and the physical checksum are finalized together after
    // request-derived system metadata (notably the write timestamp) is known.
    return .{ .bytes = bytes, .semantic_hash = semantic_hash };
}

pub fn materializeRelationalRowValueForSchemaAlloc(
    alloc: Allocator,
    value: []const u8,
    table_schema: runtime_schema.TableSchema,
) ![]u8 {
    _ = try relational_row_codec.rowSchemaVersion(value);
    return try relational_row_codec.reconstructOrdinalValueAlloc(alloc, value, table_schema);
}

pub fn relationalRowSchemaVersion(value: []const u8) !u32 {
    return try relational_row_codec.rowSchemaVersion(value);
}

pub fn isRelationalRowValue(value: []const u8) bool {
    return relational_row_codec.looksLikeRow(value);
}

pub fn validateRelationalRowValueForSchema(value: []const u8, table_schema: runtime_schema.TableSchema) !void {
    _ = try relational_row_codec.rowSchemaVersion(value);
    try relational_row_codec.validateOrdinal(value, table_schema);
}

fn relationalValueType(column_type: runtime_schema.RelationalColumnType) typed_dv.ValueType {
    return switch (column_type) {
        .datetime => .u64_val,
        .integer, .enumeration => .i64_val,
        .number => .f64_val,
        .boolean => .bool_val,
        .geopoint => .geo_point,
        .string, .blob, .geoshape, .json, .dense_vector, .sql_array, .numeric, .numrange, .daterange, .tsrange, .tstzrange => .bytes_val,
    };
}

fn relationalZeroValue(value_type: typed_dv.ValueType) typed_dv.TypedValue {
    return switch (value_type) {
        .datetime_ns => .{ .datetime_ns = 0 },
        .u64_val => .{ .u64_val = 0 },
        .i64_val => .{ .i64_val = 0 },
        .f64_val => .{ .f64_val = 0 },
        .bytes_val => .{ .bytes_val = "" },
        .bool_val => .{ .bool_val = false },
        .geo_point => .{ .geo_point = .{ .lat = 0, .lon = 0 } },
        .numeric_val => .{ .numeric_val = .{ .u64_val = 0 } },
    };
}

fn relationalTypedValueAlloc(
    alloc: Allocator,
    column_type: runtime_schema.RelationalColumnType,
    value: std.json.Value,
    owned: *std.ArrayListUnmanaged([]u8),
) !?typed_dv.TypedValue {
    return switch (column_type) {
        // SQL arrays require the complete immutable column descriptor and are
        // prepared by makeCell, never inferred from this coarse type alone.
        .sql_array, .numeric, .numrange, .daterange, .tsrange, .tstzrange, .enumeration => error.InvalidBatchRequest,
        .string, .blob, .geoshape => switch (value) {
            .string => |text| .{ .bytes_val = text },
            else => null,
        },
        .boolean => switch (value) {
            .bool => |flag| .{ .bool_val = flag },
            else => null,
        },
        .integer => if (schema_api.documentIntegerToI64(value)) |number|
            .{ .i64_val = number }
        else
            null,
        .number => if (schema_api.documentNumberToF64(value)) |number|
            .{ .f64_val = number }
        else
            null,
        .datetime => if (schema_api.documentDateTimeToNs(value)) |timestamp|
            .{ .u64_val = timestamp }
        else
            null,
        .geopoint => blk: {
            if (value != .object or value.object.count() != 2) break :blk null;
            const lat = schema_api.documentNumberToF64(value.object.get("lat") orelse break :blk null) orelse break :blk null;
            const lon = schema_api.documentNumberToF64(value.object.get("lon") orelse break :blk null) orelse break :blk null;
            if (!geo_mod.latitudeIsValid(lat) or !geo_mod.longitudeIsValid(lon)) break :blk null;
            break :blk .{ .geo_point = .{ .lat = lat, .lon = lon } };
        },
        .dense_vector => blk: {
            const encoded = try relational_row_codec.encodeDenseVectorValueAlloc(alloc, value);
            errdefer alloc.free(encoded);
            try owned.append(alloc, encoded);
            break :blk .{ .bytes_val = encoded };
        },
        .json => blk: {
            const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
            errdefer alloc.free(encoded);
            try owned.append(alloc, encoded);
            break :blk .{ .bytes_val = encoded };
        },
    };
}

test "document mapper builds text segment from top-level string fields" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"alpha\",\"count\":1,\"body\":\"beta gamma\"}" },
    }, text_analysis, null)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expectEqual(@as(u32, 1), reader.doc_count);
    try std.testing.expect((try reader.invertedIndex("title")) != null);
    try std.testing.expect((try reader.invertedIndex("title.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("body")) != null);
    try std.testing.expect((try reader.invertedIndex("body.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("_all")) != null);
    try std.testing.expect((try reader.invertedIndex("count")) == null);
}

test "document mapper splits oversized text batches into bounded segments" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};

    var built = try buildTextSegmentsFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"alpha one\",\"body\":\"first document text\"}" },
        .{ .key = "doc:2", .value = "{\"title\":\"beta two\",\"body\":\"second document text\"}" },
        .{ .key = "doc:3", .value = "{\"title\":\"gamma three\",\"body\":\"third document text\"}" },
    }, text_analysis, null, .{ .target_segment_bytes = 1 });
    defer built.deinit(alloc);

    try std.testing.expect(built.segments.len > 1);
    var total_docs: u32 = 0;
    for (built.segments) |segment| {
        var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
        defer reader.deinit();
        try std.testing.expect(reader.doc_count > 0);
        try std.testing.expect((try reader.invertedIndex("title")) != null);
        total_docs += reader.doc_count;
    }
    try std.testing.expectEqual(@as(u32, 3), total_docs);
}

test "document mapper full text projection omits vector-like stored payloads" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const source =
        \\{"title":"alpha","embedding":[0.1,0.2,0.3],"sparse":{"indices":[1,5],"values":[0.25,0.75]},"tags":["keep","me"]}
    ;

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = source },
    }, text_analysis, null)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();
    const stored = (try reader.storedDocDecompressed(alloc, 0)).?;
    defer alloc.free(stored.data);

    try std.testing.expect(std.mem.indexOf(u8, source, "\"embedding\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "\"sparse\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, stored.data, "\"embedding\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, stored.data, "\"sparse\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, stored.data, "\"title\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, stored.data, "\"tags\"") != null);
    try std.testing.expect((try reader.getSection("embedding", .typed_doc_values)) == null);
    try std.testing.expect((try reader.getSection("sparse.indices", .typed_doc_values)) == null);
    try std.testing.expect((try reader.getSection("sparse.values", .typed_doc_values)) == null);
}

test "document mapper typed projection does not reparse redundant stored source" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const source = "{\"title\":\"alpha\",\"embedding\":[0.1,0.2]}";
    const parsed = try std.json.parseFromSlice(std.json.Value, arena, source, .{});

    const source_batch = try buildTextProjectionSourceBatchWithOptions(arena, &.{.{
        .key = "doc:1",
        // A prepared relational projection has no JSON source bytes. Invalid
        // input here proves the typed root is the sole projection boundary.
        .value = "not-json",
        .root = parsed.value,
    }}, .{
        .vector_field_paths = &.{"embedding"},
        .strip_numeric_array_heuristic = false,
        .retain_stored_data = false,
    });
    try std.testing.expectEqual(@as(usize, 1), source_batch.docs.len);
    try std.testing.expectEqual(@as(usize, 0), source_batch.docs[0].stored_data.len);

    const projection = try buildTextProjectionBatchFromSource(
        arena,
        source_batch.docs,
        .{},
        null,
        null,
    );
    try std.testing.expectEqual(@as(usize, 1), projection.docs.len);
    var found_title = false;
    for (projection.docs[0].text_fields) |field| {
        if (std.mem.eql(u8, field.field_name, "title") and std.mem.eql(u8, field.text, "alpha"))
            found_title = true;
    }
    try std.testing.expect(found_title);
}

test "document mapper full text projection uses configured vector fields before numeric array heuristic" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const source =
        \\{"title":"alpha","embedding":[0.1,0.2,0.3],"ratings":[1,2,3],"score":9.5}
    ;

    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const source_batch = try buildTextProjectionSourceBatchWithOptions(arena, &.{
        .{ .key = "doc:1", .value = source },
    }, .{
        .vector_field_paths = &.{"embedding"},
        .strip_numeric_array_heuristic = false,
    });
    const projection_batch = try buildTextProjectionBatchFromSource(arena, source_batch.docs, text_analysis, null, null);
    const segment = (try buildTextSegmentFromProjectionBatch(alloc, projection_batch, text_analysis)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();
    const stored = (try reader.storedDocDecompressed(alloc, 0)).?;
    defer alloc.free(stored.data);

    try std.testing.expect(std.mem.indexOf(u8, stored.data, "\"embedding\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, stored.data, "\"ratings\"") != null);
    try std.testing.expect((try reader.getSection("embedding", .typed_doc_values)) == null);
    try std.testing.expect((try reader.getSection("score", .typed_doc_values)) != null);
}

test "document mapper builds text segment from nested string fields without schema" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"alpha\",\"meta\":{\"summary\":\"beta gamma\",\"tags\":[\"delta\"]}}" },
    }, text_analysis, null)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("title")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.summary")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.tags")) != null);
    try std.testing.expect((try reader.invertedIndex("_all")) != null);
}

test "document mapper selected full text field excludes unrelated source content" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const source_batch = try buildTextProjectionSourceBatch(arena, &.{.{
        .key = "artifact:1",
        .value = "{\"payload\":{\"text\":[\"alpha\",\"beta\"]},\"secret\":\"sentinel\",\"internal_rank\":42}",
    }});
    var builder = TextProjectionBatchBuilder.initWithSelectedField(
        arena,
        text_analysis,
        null,
        null,
        "payload.text",
    );
    defer builder.deinit();
    try builder.appendSourceDoc(source_batch.docs[0]);
    const batch = builder.batch();

    try std.testing.expectEqual(@as(usize, 1), batch.docs.len);
    try std.testing.expect(batch.docs[0].typed_source == null);
    try std.testing.expectEqual(@as(usize, 0), batch.docs[0].typed_fields.?.len);
    var selected_values: usize = 0;
    for (batch.docs[0].text_fields) |field| {
        try std.testing.expect(!std.mem.eql(u8, field.field_name, "secret"));
        if (std.mem.eql(u8, field.field_name, "payload.text")) selected_values += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), selected_values);
}

test "document mapper schema-less fast projection indexes nested string fields" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const source_batch = try buildTextProjectionSourceBatchWithOptions(arena, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"alpha\",\"meta\":{\"summary\":\"beta gamma\",\"tags\":[\"delta\"]}}" },
    }, .{
        .strip_numeric_array_heuristic = false,
        .schema_less_fast_projection = true,
    });
    try std.testing.expect(source_batch.docs[0].schema_less_fast_projection);

    const projection_batch = try buildTextProjectionBatchFromSource(arena, source_batch.docs, text_analysis, null, null);
    const segment = (try buildTextSegmentFromProjectionBatch(alloc, projection_batch, text_analysis)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("title")) != null);
    try std.testing.expect((try reader.invertedIndex("title.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.summary")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.summary.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.tags")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.tags.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("_all")) != null);
}

test "document mapper schema-less projection indexes exact fields with embeddings stripped" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"status\":\"active\",\"tenant\":\"tenanta\",\"_embeddings\":{\"dense_idx\":\"AACAPwAAAEAAAEBA\"}}" },
    }, text_analysis, null)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("status")) != null);
    try std.testing.expect((try reader.invertedIndex("status.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("tenant")) != null);
    try std.testing.expect((try reader.invertedIndex("tenant.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("_embeddings")) == null);
}

test "document mapper emits schema-driven search_as_you_type variants" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .full_text_documents = &.{
            .{
                .name = "product",
                .fields = &.{
                    .{
                        .path = "name",
                        .emitted_name = "name",
                        .analyzer = "standard",
                    },
                    .{
                        .path = "name",
                        .emitted_name = "name.keyword",
                        .analyzer = "keyword",
                    },
                    .{
                        .path = "name",
                        .emitted_name = "name._root_prefix",
                        .analyzer = "search_as_you_type_root_prefix",
                    },
                    .{
                        .path = "name",
                        .emitted_name = "name._2gram",
                        .analyzer = "search_as_you_type_2gram",
                    },
                    .{
                        .path = "name",
                        .emitted_name = "name._3gram",
                        .analyzer = "search_as_you_type_3gram",
                    },
                    .{
                        .path = "name",
                        .emitted_name = "name._index_prefix",
                        .analyzer = "search_as_you_type_index_prefix",
                    },
                },
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"name\":\"Smartphone Apple iPhone\"}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("name")) != null);
    try std.testing.expect((try reader.invertedIndex("name.keyword")) != null);
    const root_prefix = (try reader.invertedIndex("name._root_prefix")) orelse return error.TestExpectedEqual;
    try std.testing.expect(root_prefix.lookup("smartphon") != null);
    try std.testing.expect((try reader.invertedIndex("name._2gram")) != null);
    try std.testing.expect((try reader.invertedIndex("name._3gram")) != null);
    try std.testing.expect((try reader.invertedIndex("name._index_prefix")) != null);
}

test "document mapper emits schema keyword typed doc values" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "tenant",
            .path_match = "tenant",
            .mapping = .{
                .field_type = .keyword,
                .doc_values = true,
                .sortable = true,
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"tenant\":\"acme\"}" },
        .{ .key = "doc:2", .value = "{\"tenant\":\"beta\"}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    const section = (try reader.getSection("tenant", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.bytes_val, values.value_type);
    const first = (try values.getBytesAlloc(0)) orelse return error.TestExpectedEqual;
    defer alloc.free(first);
    const second = (try values.getBytesAlloc(1)) orelse return error.TestExpectedEqual;
    defer alloc.free(second);
    try std.testing.expectEqualStrings("acme", first);
    try std.testing.expectEqualStrings("beta", second);
}

test "document mapper emits mapped keyword subfield postings and typed doc values" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const exact_fields = [_]runtime_schema.ExactField{
        .{
            .source_field = "title",
            .field = "title",
            .mapping = .{
                .field_type = .text,
                .doc_values = false,
                .sortable = false,
                .analyzer = "standard",
            },
        },
        .{
            .source_field = "title",
            .field = "title.keyword",
            .mapping = .{
                .field_type = .keyword,
                .doc_values = true,
                .sortable = true,
                .analyzer = "keyword",
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .exact_fields = &exact_fields,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"Alpha Phone\"}" },
        .{ .key = "doc:2", .value = "{\"title\":\"Beta Phone\"}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("title")) != null);
    try std.testing.expect((try reader.invertedIndex("title.keyword")) != null);
    try std.testing.expect((try reader.getSection("title", .typed_doc_values)) == null);

    const section = (try reader.getSection("title.keyword", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.bytes_val, values.value_type);
    const first = (try values.getBytesAlloc(0)) orelse return error.TestExpectedEqual;
    defer alloc.free(first);
    const second = (try values.getBytesAlloc(1)) orelse return error.TestExpectedEqual;
    defer alloc.free(second);
    try std.testing.expectEqualStrings("Alpha Phone", first);
    try std.testing.expectEqualStrings("Beta Phone", second);
}

test "exact document mappings do not leak through dynamic leaf-name fallback" {
    const exact_fields = [_]runtime_schema.ExactField{.{
        .source_field = "title",
        .field = "title",
        .mapping = .{ .field_type = .keyword, .analyzer = "keyword" },
    }};
    const schema: runtime_schema.TableSchema = .{ .exact_fields = &exact_fields };

    try std.testing.expect(resolveDynamicTextMapping(schema, "title", "top-level") != null);
    try std.testing.expect(resolveDynamicTextMapping(schema, "meta.title", "nested") == null);
}

test "nested exact mappings do not consume their parent value as a multi-field" {
    const alloc = std.testing.allocator;
    const exact_fields = [_]runtime_schema.ExactField{.{
        .source_field = "meta.status",
        .field = "meta.status",
        .mapping = .{
            .field_type = .keyword,
            .doc_values = true,
            .sortable = true,
            .analyzer = "keyword",
        },
    }};
    const schema: runtime_schema.TableSchema = .{ .exact_fields = &exact_fields };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:parent", .value = "{\"meta\":\"wrong-parent\"}" },
        .{ .key = "doc:nested", .value = "{\"meta\":{\"status\":\"nested\"}}" },
    }, .{}, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();
    const section = (try reader.getSection("meta.status", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    const first = try values.getBytesAlloc(0);
    defer if (first) |owned| alloc.free(owned);
    const second = try values.getBytesAlloc(1);
    defer if (second) |owned| alloc.free(owned);
    const present = if (first != null) first.? else second orelse return error.TestExpectedEqual;
    try std.testing.expect((first == null) != (second == null));
    try std.testing.expectEqualStrings("nested", present);
}

test "document mapper emits schema-derived mapped keyword subfield coverage" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "title": {
        \\            "type": "string",
        \\            "x-antfly-field": {
        \\              "type": "text",
        \\              "fields": {
        \\                "keyword": {"type":"keyword","sortable":true}
        \\              }
        \\            }
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);

    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"Alpha Phone\"}" },
        .{ .key = "doc:2", .value = "{\"title\":\"Beta Phone\"}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("title")) != null);
    try std.testing.expect((try reader.invertedIndex("title.keyword")) != null);
    try std.testing.expect((try reader.getSection("title", .typed_doc_values)) == null);

    const section = (try reader.getSection("title.keyword", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.bytes_val, values.value_type);
    const first = (try values.getBytesAlloc(0)) orelse return error.TestExpectedEqual;
    defer alloc.free(first);
    const second = (try values.getBytesAlloc(1)) orelse return error.TestExpectedEqual;
    defer alloc.free(second);
    try std.testing.expectEqualStrings("Alpha Phone", first);
    try std.testing.expectEqualStrings("Beta Phone", second);
}

test "document schema shorthand keyword companion is indexed exactly once" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{
        \\  "default_type": "doc",
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "title": {
        \\            "type": "string",
        \\            "x-antfly-types": ["text", "keyword"]
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);

    // Shorthand declarations describe capability UX without becoming a
    // second executable dynamic template.
    try std.testing.expectEqual(@as(usize, 0), schema.dynamic_templates.len);
    try std.testing.expectEqual(@as(usize, 1), schema.declared_fields.len);

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"Alpha Phone\"}" },
    }, .{}, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();
    const keyword = (try reader.invertedIndex("title.keyword")) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(u64, 1), keyword.total_field_len);
}

test "document mapper emits schema-derived direct keyword postings and typed doc values" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{
        \\  "document_schemas": {
        \\    "doc": {
        \\      "schema": {
        \\        "type": "object",
        \\        "properties": {
        \\          "status": {
        \\            "type": "string",
        \\            "x-antfly-field": {"type":"keyword","sortable":true}
        \\          }
        \\        }
        \\      }
        \\    }
        \\  }
        \\}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);

    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"status\":\"active\"}" },
        .{ .key = "doc:2", .value = "{\"status\":\"draft\"}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    var status_inv = (try reader.invertedIndex("status")) orelse return error.TestExpectedEqual;
    try std.testing.expect((try reader.invertedIndex("status.keyword")) == null);
    try std.testing.expect(status_inv.lookup("active") != null);

    const section = (try reader.getSection("status", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.bytes_val, values.value_type);
    const first = (try values.getBytesAlloc(0)) orelse return error.TestExpectedEqual;
    defer alloc.free(first);
    const second = (try values.getBytesAlloc(1)) orelse return error.TestExpectedEqual;
    defer alloc.free(second);
    try std.testing.expectEqualStrings("active", first);
    try std.testing.expectEqualStrings("draft", second);
}

test "document mapper omits multi-valued mapped keyword subfield typed doc values" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "title",
            .path_match = "title",
            .mapping = .{
                .field_type = .text,
                .analyzer = "standard",
            },
        },
        .{
            .name = "title.keyword",
            .path_match = "title.keyword",
            .mapping = .{
                .field_type = .keyword,
                .doc_values = true,
                .sortable = true,
                .analyzer = "keyword",
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":[\"alpha\",\"beta\"]}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.getSection("title.keyword", .typed_doc_values)) == null);
}

test "document mapper omits multi-valued schema keyword typed doc values" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "tags",
            .path_match = "tags",
            .mapping = .{
                .field_type = .keyword,
                .doc_values = true,
                .sortable = true,
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"tags\":[\"alpha\",\"beta\"]}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.getSection("tags", .typed_doc_values)) == null);
}

test "document mapper omits multi-valued schema numeric typed doc values" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "rank",
            .path_match = "rank",
            .mapping = .{
                .field_type = .numeric,
                .doc_values = true,
                .sortable = true,
            },
        },
        .{
            .name = "body",
            .path_match = "body",
            .mapping = .{
                .field_type = .text,
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const docs = [_]MapperDoc{
        .{ .key = "doc:scalar", .value = "{\"rank\":1,\"body\":\"scalar\"}" },
        .{ .key = "doc:array", .value = "{\"rank\":[2,3],\"body\":\"array\"}" },
    };

    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const projection = try buildTextProjectionBatch(arena_state.allocator(), &docs, text_analysis, schema, null);
    try std.testing.expectEqual(@as(usize, 2), projection.docs.len);
    const array_typed_fields = projection.docs[1].typed_fields orelse return error.TestExpectedEqual;
    try std.testing.expect(array_typed_fields.len > 0);
    try std.testing.expect(array_typed_fields[0].conflicted);

    const segment = (try buildTextSegmentFromDocuments(alloc, &docs, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.getSection("rank", .typed_doc_values)) == null);
}

test "document mapper preserves integer numeric doc values as i64" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "rank",
            .path_match = "rank",
            .mapping = .{
                .field_type = .numeric,
                .doc_values = true,
                .sortable = true,
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"rank\":-9007199254740993}" },
        .{ .key = "doc:2", .value = "{\"rank\":42}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    const section = (try reader.getSection("rank", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.numeric_val, values.value_type);
    try std.testing.expectEqual(typed_dv.NumericValue{ .i64_val = -9007199254740993 }, (try values.getNumeric(0)).?);
    try std.testing.expectEqual(typed_dv.NumericValue{ .i64_val = 42 }, (try values.getNumeric(1)).?);
}

test "document mapper preserves unsigned numeric doc values beyond i64 as u64" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "rank",
            .path_match = "rank",
            .mapping = .{
                .field_type = .numeric,
                .doc_values = true,
                .sortable = true,
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"rank\":9223372036854775808}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    const section = (try reader.getSection("rank", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.numeric_val, values.value_type);
    try std.testing.expectEqual(typed_dv.NumericValue{ .u64_val = 9223372036854775808 }, (try values.getNumeric(0)).?);
}

test "document mapper preserves mixed numeric typed doc value domains" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "rank",
            .path_match = "rank",
            .mapping = .{
                .field_type = .numeric,
                .doc_values = true,
                .sortable = true,
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:negative", .value = "{\"rank\":-9007199254740993}" },
        .{ .key = "doc:unsigned", .value = "{\"rank\":18446744073709551615}" },
        .{ .key = "doc:float", .value = "{\"rank\":10.5}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    const section = (try reader.getSection("rank", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.numeric_val, values.value_type);
    try std.testing.expectEqual(typed_dv.NumericValue{ .i64_val = -9007199254740993 }, (try values.getNumeric(0)).?);
    try std.testing.expectEqual(typed_dv.NumericValue{ .u64_val = std.math.maxInt(u64) }, (try values.getNumeric(1)).?);
    try std.testing.expectEqual(typed_dv.NumericValue{ .f64_val = 10.5 }, (try values.getNumeric(2)).?);
}

test "document mapper omits non-finite numeric doc values" {
    const alloc = std.testing.allocator;
    const mapping = runtime_schema.FieldMapping{
        .field_type = .numeric,
        .doc_values = true,
        .sortable = true,
    };

    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, .{ .number_string = "nan" })) == null);
    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, .{ .number_string = "inf" })) == null);
    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, .{ .number_string = "-inf" })) == null);
    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, .{ .number_string = "10.5" })) != null);
}

test "document mapper emits schema geo point typed doc values" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "location",
            .path_match = "location",
            .mapping = .{
                .field_type = .geopoint,
                .doc_values = true,
            },
        },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"location\":{\"lat\":37.7749,\"lon\":-122.4194}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();

    const section = (try reader.getSection("location", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.geo_point, values.value_type);
    const point = (try values.getGeoPoint(0)) orelse return error.TestExpectedEqual;
    try std.testing.expectApproxEqAbs(@as(f64, 37.7749), point.lat, 0.00001);
    try std.testing.expectApproxEqAbs(@as(f64, -122.4194), point.lon, 0.00001);

    const inv_reader = (try reader.invertedIndex("location")) orelse return error.TestExpectedEqual;
    const geohash = geo_mod.encode(.{ .lat = 37.7749, .lon = -122.4194 }, geo_mod.index_geohash_precision);
    const lookup = inv_reader.lookup(geohash[0..geo_mod.index_geohash_precision]) orelse return error.TestExpectedEqual;
    switch (lookup) {
        .one_hit => |hit| try std.testing.expectEqual(@as(u32, 0), hit.doc_num),
        .postings => |postings| {
            var bitmap = try postings.docBitmap(alloc);
            defer bitmap.deinit();
            try std.testing.expectEqual(@as(usize, 1), bitmap.cardinality());
            try std.testing.expect(bitmap.contains(0));
        },
    }
    const coarse_geohash = geo_mod.encode(.{ .lat = 37.7749, .lon = -122.4194 }, geo_mod.min_index_geohash_precision);
    try std.testing.expect(inv_reader.lookup(coarse_geohash[0..geo_mod.min_index_geohash_precision]) == null);

    const mapping = runtime_schema.FieldMapping{
        .field_type = .geopoint,
        .doc_values = true,
    };
    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, .{ .object = std.json.ObjectMap.empty })) == null);
    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, .{ .number_string = "nan" })) == null);

    var invalid_lat = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"lat":91.0,"lon":10.0}
    , .{});
    defer invalid_lat.deinit();
    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, invalid_lat.value)) == null);

    var invalid_lon = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"lat":10.0,"lon":181.0}
    , .{});
    defer invalid_lon.deinit();
    try std.testing.expect((try typedDocValueForMappedFieldAlloc(alloc, mapping, invalid_lon.value)) == null);
}

test "document mapper indexes substring companions under every suffix" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .full_text_documents = &.{
            .{
                .name = "product",
                .fields = &.{
                    .{ .path = "name", .emitted_name = "name", .analyzer = "standard" },
                    .{ .path = "name", .emitted_name = "name._substring", .analyzer = "substring" },
                },
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"name\":\"Rag3-Weaver Kit\"}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    const root = (try reader.invertedIndex("name")) orelse return error.TestExpectedEqual;
    try std.testing.expect(root.lookup("rag3") != null);
    try std.testing.expect(root.lookup("g3weaver") == null);

    const companion = (try reader.invertedIndex("name._substring")) orelse return error.TestExpectedEqual;
    // Whole tokens, inner suffixes, and suffixes of the joined adjacent pair.
    try std.testing.expect(companion.lookup("rag3") != null);
    try std.testing.expect(companion.lookup("ag3") != null);
    try std.testing.expect(companion.lookup("g3weaver") != null);
    try std.testing.expect(companion.lookup("weaverkit") != null);
    try std.testing.expect(companion.lookup("g3weaverkit") == null);
    try std.testing.expect(companion.lookup("t") == null);
}

test "document mapper emits Go-style dynamic-template search_as_you_type field" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .dynamic_templates = &.{
            .{
                .name = "meta_search",
                .path_match = "meta.*",
                .mapping = .{
                    .field_type = .search_as_you_type,
                    .analyzer = "search_as_you_type_index_prefix",
                },
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"meta\":{\"nickname\":\"Gamma\"}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("meta.nickname")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.nickname._2gram")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.nickname._3gram")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.nickname._index_prefix")) == null);
}

test "document mapper honors dynamic-template exclusions and mapping type" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .dynamic_templates = &.{
            .{
                .name = "dates_only",
                .match_pattern = "*_at",
                .unmatch_pattern = "skip_*",
                .path_match = "meta.*",
                .path_unmatch = "meta.private.*",
                .match_mapping_type = "date",
                .mapping = .{
                    .field_type = .keyword,
                    .do_index = true,
                    .include_in_all = true,
                    .analyzer = "keyword",
                },
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"meta\":{\"created_at\":\"2026-01-03T00:00:00Z\",\"skip_created_at\":\"2026-01-03T00:00:00Z\",\"private\":{\"archived_at\":\"2026-01-03T00:00:00Z\"},\"updated_at\":\"not-a-date\"}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("meta.created_at")) != null);
    try std.testing.expect((try reader.invertedIndex("_all")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.skip_created_at")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.private.archived_at")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.updated_at")) == null);
}

test "document mapper records observed dynamic-template field analyzers" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &.{
            .{
                .name = "meta_text",
                .path_match = "meta.*",
                .match_mapping_type = "string",
                .mapping = .{
                    .field_type = .text,
                    .analyzer = "french",
                },
            },
            .{
                .name = "meta_date",
                .path_match = "meta.*",
                .match_mapping_type = "date",
                .mapping = .{
                    .field_type = .keyword,
                    .analyzer = "keyword",
                },
            },
        },
    };

    var result = try buildTextSegmentFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:1", .value = "{\"meta\":{\"body\":\"les maisons\",\"published\":\"2025-01-02\"}}" },
    }, text_analysis, schema);
    defer result.deinit(alloc);

    try std.testing.expect(result.segment != null);
    var reader = try segment_mod.SegmentReader.init(alloc, result.segment.?);
    defer reader.deinit();
    try std.testing.expect((try reader.invertedIndex("_all")) == null);
    try std.testing.expectEqual(@as(usize, 2), result.observed_field_analyzers.len);
    try std.testing.expectEqualStrings("meta.body", result.observed_field_analyzers[0].field_name);
    try std.testing.expectEqualStrings("french", result.observed_field_analyzers[0].analyzer_name);
    try std.testing.expectEqual(runtime_schema.AntflyType.text, result.observed_field_analyzers[0].field_type);
    try std.testing.expect(result.observed_field_analyzers[0].do_index);
    try std.testing.expect(result.observed_field_analyzers[0].store);
    try std.testing.expect(!result.observed_field_analyzers[0].doc_values);
    try std.testing.expect(!result.observed_field_analyzers[0].sortable);
    try std.testing.expect(!result.observed_field_analyzers[0].include_in_all);
    try std.testing.expectEqualStrings("meta.published", result.observed_field_analyzers[1].field_name);
    try std.testing.expectEqualStrings("keyword", result.observed_field_analyzers[1].analyzer_name);
    try std.testing.expectEqual(runtime_schema.AntflyType.keyword, result.observed_field_analyzers[1].field_type);
    try std.testing.expect(result.observed_field_analyzers[1].do_index);
    try std.testing.expect(result.observed_field_analyzers[1].store);
    try std.testing.expect(!result.observed_field_analyzers[1].doc_values);
    try std.testing.expect(!result.observed_field_analyzers[1].sortable);
    try std.testing.expect(!result.observed_field_analyzers[1].include_in_all);
}

test "document mapper flushes schema index_sort segments in physical sort order" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "price",
            .path_match = "price",
            .mapping = .{
                .field_type = .numeric,
                .doc_values = true,
                .sortable = true,
            },
        },
        .{
            .name = "content",
            .path_match = "content",
            .match_mapping_type = "string",
            .mapping = .{
                .field_type = .text,
                .analyzer = "standard",
            },
        },
    };
    const index_sort = [_]runtime_schema.IndexSortField{
        .{ .field = "price", .desc = false },
        .{ .field = "_id", .desc = false },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
        .index_sort = &index_sort,
    };

    var result = try buildTextSegmentFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:b", .value = "{\"price\":2,\"content\":\"second\"}" },
        .{ .key = "doc:a", .value = "{\"price\":1,\"content\":\"first\"}" },
    }, text_analysis, schema);
    defer result.deinit(alloc);

    const segment = result.segment orelse return error.TestExpectedEqual;
    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();
    try std.testing.expectEqualStrings("doc:a", (try reader.storedDoc(0)).?.id);
    try std.testing.expectEqualStrings("doc:b", (try reader.storedDoc(1)).?.id);

    const fields = (try reader.indexSortFieldsAlloc(alloc)) orelse return error.TestExpectedEqual;
    defer segment_mod.freeIndexSortFields(alloc, fields);
    try std.testing.expectEqual(@as(usize, 2), fields.len);
    try std.testing.expectEqualStrings("price", fields[0].field);
    try std.testing.expectEqualStrings("_id", fields[1].field);

    var bounds = (try reader.indexSortBoundsAlloc(alloc)) orelse return error.TestExpectedEqual;
    defer bounds.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), bounds.first.len);
    try std.testing.expect(bounds.first[0] == .i64_val);
    try std.testing.expectEqual(@as(i64, 1), bounds.first[0].i64_val);
    try std.testing.expect(bounds.first[1] == .id);
    try std.testing.expectEqualStrings("doc:a", bounds.first[1].id);
    try std.testing.expect(bounds.last[0] == .i64_val);
    try std.testing.expectEqual(@as(i64, 2), bounds.last[0].i64_val);
    try std.testing.expect(bounds.last[1] == .id);
    try std.testing.expectEqualStrings("doc:b", bounds.last[1].id);

    const stats = reader.layoutStats();
    try std.testing.expect(stats.index_sort_bytes > 0);
    try std.testing.expect(stats.index_sort_bounds_bytes > 0);

    const section = (try reader.getSection("price", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.numeric_val, values.value_type);
    try std.testing.expectEqual(typed_dv.NumericValue{ .i64_val = 1 }, (try values.getNumeric(0)).?);
    try std.testing.expectEqual(typed_dv.NumericValue{ .i64_val = 2 }, (try values.getNumeric(1)).?);
}

test "document mapper accepts match-mapping-type dynamic template index_sort field" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "dates",
            .path_match = "created_at",
            .match_mapping_type = "date",
            .mapping = .{
                .field_type = .datetime,
                .doc_values = true,
                .sortable = true,
                .analyzer = "keyword",
            },
        },
    };
    const index_sort = [_]runtime_schema.IndexSortField{
        .{ .field = "created_at", .desc = true },
        .{ .field = "_id", .desc = false },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
        .index_sort = &index_sort,
    };

    var result = try buildTextSegmentFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:old", .value = "{\"created_at\":\"2026-01-01T00:00:00Z\"}" },
        .{ .key = "doc:new", .value = "{\"created_at\":\"2026-01-02T00:00:00Z\"}" },
    }, text_analysis, schema);
    defer result.deinit(alloc);

    const segment = result.segment orelse return error.TestExpectedEqual;
    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();
    try std.testing.expectEqualStrings("doc:new", (try reader.storedDoc(0)).?.id);
    try std.testing.expectEqualStrings("doc:old", (try reader.storedDoc(1)).?.id);

    const fields = (try reader.indexSortFieldsAlloc(alloc)) orelse return error.TestExpectedEqual;
    defer segment_mod.freeIndexSortFields(alloc, fields);
    try std.testing.expectEqual(@as(usize, 2), fields.len);
    try std.testing.expectEqualStrings("created_at", fields[0].field);
    try std.testing.expect(fields[0].desc);
    try std.testing.expectEqualStrings("_id", fields[1].field);
    try std.testing.expect(!fields[1].desc);

    const section = (try reader.getSection("created_at", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var values = try typed_dv.TypedDocValuesReader.init(alloc, section);
    try std.testing.expectEqual(typed_dv.ValueType.datetime_ns, values.value_type);
    try std.testing.expect((try values.getDateTimeNs(0)).? > (try values.getDateTimeNs(1)).?);
}

test "document mapper orders mixed numeric domains for index_sort field" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "price",
            .path_match = "price",
            .mapping = .{
                .field_type = .numeric,
                .doc_values = true,
                .sortable = true,
            },
        },
    };
    const index_sort = [_]runtime_schema.IndexSortField{
        .{ .field = "price", .desc = false },
        .{ .field = "_id", .desc = false },
    };
    const schema: runtime_schema.TableSchema = .{
        .dynamic_templates = &templates,
        .index_sort = &index_sort,
    };

    var result = try buildTextSegmentFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:large", .value = "{\"price\":9007199254740993}" },
        .{ .key = "doc:decimal", .value = "{\"price\":1.5}" },
        .{ .key = "doc:negative", .value = "{\"price\":-2}" },
    }, text_analysis, schema);
    defer result.deinit(alloc);
    const segment = result.segment orelse return error.TestExpectedEqual;
    var reader = try segment_mod.SegmentReader.init(alloc, segment);
    defer reader.deinit();
    try std.testing.expectEqualStrings("doc:negative", (try reader.storedDoc(0)).?.id);
    try std.testing.expectEqualStrings("doc:decimal", (try reader.storedDoc(1)).?.id);
    try std.testing.expectEqualStrings("doc:large", (try reader.storedDoc(2)).?.id);
}

test "document mapper validates schema index_sort field capabilities" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const templates = [_]runtime_schema.DynamicTemplate{
        .{
            .name = "price",
            .path_match = "price",
            .mapping = .{
                .field_type = .numeric,
                .doc_values = true,
                .sortable = true,
            },
        },
        .{
            .name = "content",
            .path_match = "content",
            .mapping = .{
                .field_type = .text,
                .doc_values = false,
                .sortable = false,
                .analyzer = "standard",
            },
        },
    };
    const docs = [_]MapperDoc{
        .{ .key = "doc:a", .value = "{\"price\":1,\"content\":\"first\"}" },
    };

    const missing_id_sort = [_]runtime_schema.IndexSortField{
        .{ .field = "price", .desc = false },
    };
    try std.testing.expectError(error.UnsupportedQueryRequest, buildTextSegmentFromDocumentsWithMetadata(alloc, &docs, text_analysis, .{
        .dynamic_templates = &templates,
        .index_sort = &missing_id_sort,
    }));

    const descending_id_sort = [_]runtime_schema.IndexSortField{
        .{ .field = "price", .desc = false },
        .{ .field = "_id", .desc = true },
    };
    try std.testing.expectError(error.UnsupportedQueryRequest, buildTextSegmentFromDocumentsWithMetadata(alloc, &docs, text_analysis, .{
        .dynamic_templates = &templates,
        .index_sort = &descending_id_sort,
    }));

    const non_sortable_sort = [_]runtime_schema.IndexSortField{
        .{ .field = "content", .desc = false },
        .{ .field = "_id", .desc = false },
    };
    try std.testing.expectError(error.UnsupportedQueryRequest, buildTextSegmentFromDocumentsWithMetadata(alloc, &docs, text_analysis, .{
        .dynamic_templates = &templates,
        .index_sort = &non_sortable_sort,
    }));

    const duplicate_sort = [_]runtime_schema.IndexSortField{
        .{ .field = "price", .desc = false },
        .{ .field = "price", .desc = false },
        .{ .field = "_id", .desc = false },
    };
    try std.testing.expectError(error.UnsupportedQueryRequest, buildTextSegmentFromDocumentsWithMetadata(alloc, &docs, text_analysis, .{
        .dynamic_templates = &templates,
        .index_sort = &duplicate_sort,
    }));
}

test "document mapper emits additional-properties search_as_you_type variants" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .full_text_documents = &.{
            .{
                .name = "product",
                .dynamic_rules = &.{
                    .{
                        .parent_path = "meta",
                        .variants = &.{
                            .{
                                .suffix = "",
                                .analyzer = "standard",
                            },
                            .{
                                .suffix = "._2gram",
                                .analyzer = "search_as_you_type_2gram",
                            },
                            .{
                                .suffix = "._3gram",
                                .analyzer = "search_as_you_type_3gram",
                            },
                            .{
                                .suffix = "._index_prefix",
                                .analyzer = "search_as_you_type_index_prefix",
                            },
                        },
                    },
                },
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"_type\":\"product\",\"meta\":{\"nickname\":\"Gamma Ray Burst\"}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("meta.nickname")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.nickname._2gram")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.nickname._3gram")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.nickname._index_prefix")) != null);
}

test "document mapper emits nested additional-properties search_as_you_type variants" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .full_text_documents = &.{
            .{
                .name = "product",
                .dynamic_rules = &.{
                    .{
                        .parent_path = "meta",
                        .relative_path = "title",
                        .variants = &.{
                            .{
                                .suffix = "",
                                .analyzer = "standard",
                            },
                            .{
                                .suffix = "._2gram",
                                .analyzer = "search_as_you_type_2gram",
                            },
                            .{
                                .suffix = "._3gram",
                                .analyzer = "search_as_you_type_3gram",
                            },
                            .{
                                .suffix = "._index_prefix",
                                .analyzer = "search_as_you_type_index_prefix",
                            },
                        },
                    },
                },
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"_type\":\"product\",\"meta\":{\"foo\":{\"title\":\"Gamma Ray Burst\"}}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("meta.foo.title")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.foo.title._2gram")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.foo.title._3gram")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.foo.title._index_prefix")) != null);
}

test "document mapper emits pattern-properties search_as_you_type variants" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .full_text_documents = &.{
            .{
                .name = "product",
                .dynamic_rules = &.{
                    .{
                        .parent_path = "meta",
                        .segment_pattern = "^tag_[a-z]+$",
                        .relative_path = "title",
                        .variants = &.{
                            .{
                                .suffix = "",
                                .analyzer = "standard",
                            },
                            .{
                                .suffix = "._2gram",
                                .analyzer = "search_as_you_type_2gram",
                            },
                            .{
                                .suffix = "._3gram",
                                .analyzer = "search_as_you_type_3gram",
                            },
                            .{
                                .suffix = "._index_prefix",
                                .analyzer = "search_as_you_type_index_prefix",
                            },
                        },
                    },
                },
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"_type\":\"product\",\"meta\":{\"tag_blue\":{\"title\":\"Gamma Ray Burst\"},\"skip\":{\"title\":\"Nope\"}}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("meta.tag_blue.title")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.tag_blue.title._2gram")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.tag_blue.title._3gram")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.tag_blue.title._index_prefix")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.skip.title")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.skip.title._2gram")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.skip.title._3gram")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.skip.title._index_prefix")) == null);
}

test "document mapper emits additionalProperties true fallback text fields" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .full_text_documents = &.{
            .{
                .name = "product",
                .open_dynamic_paths = &.{"meta"},
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"_type\":\"product\",\"meta\":{\"foo\":{\"title\":\"Gamma\"}},\"skip\":{\"title\":\"Nope\"}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("meta.foo.title")) != null);
    try std.testing.expect((try reader.invertedIndex("skip.title")) == null);
}

test "document mapper honours explicit declarations under additionalProperties true" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{"version":0,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"properties":{
        \\  "body":{"type":"string","x-antfly-types":["text"]},
        \\  "stored_only":{"type":"string","x-antfly-index":false},
        \\  "attachment":{"type":"string","x-antfly-types":["blob"]},
        \\  "notes":{"type":"array","items":{"type":"string","x-antfly-index":false}},
        \\  "meta":{"type":"object","properties":{
        \\    "label":{"type":"string"},
        \\    "secret":{"type":"object","x-antfly-index":false,"properties":{"token":{"type":"string"}}}
        \\  }}
        \\}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);

    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value =
        \\{"_type":"doc","body":"zebrafish","stored_only":"xylophone","attachment":"aGVsbG8=","notes":["quince"],
        \\ "undeclared":"quokka","meta":{"label":"lemur","secret":{"token":"walrus","extra":"yak"},"loose":"ibex"}}
        },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    // Declared text fields and undeclared fields are indexed as before.
    try std.testing.expect((try reader.invertedIndex("body")) != null);
    try std.testing.expect((try reader.invertedIndex("undeclared")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.label")) != null);
    try std.testing.expect((try reader.invertedIndex("meta.loose")) != null);

    // Explicit declarations win over the open dynamic mapper.
    try std.testing.expect((try reader.invertedIndex("stored_only")) == null);
    try std.testing.expect((try reader.invertedIndex("stored_only.keyword")) == null);
    try std.testing.expect((try reader.invertedIndex("attachment")) == null);
    try std.testing.expect((try reader.invertedIndex("notes")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.secret.token")) == null);
    try std.testing.expect((try reader.invertedIndex("meta.secret.extra")) == null);
}

test "document mapper skips unindexed subtrees for infer_types and dynamic rules" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{"version":0,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object",
        \\  "additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"},
        \\  "properties":{
        \\    "count":{"type":"integer"},
        \\    "hidden_count":{"type":"integer","x-antfly-index":false},
        \\    "stored_only":{"type":"string","x-antfly-index":false},
        \\    "tags":{"type":"object","additionalProperties":{"type":"string","x-antfly-types":["text","search_as_you_type"]},
        \\      "properties":{"private":{"type":"string","x-antfly-index":false}}}
        \\}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);

    const text_analysis = introducer_mod.TextAnalysisConfig{};
    var result = try buildTextSegmentFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:1", .value =
        \\{"count":7,"hidden_count":11,"stored_only":"2024-01-02T03:04:05Z","free":"ocelot",
        \\ "tags":{"public":"gamma ray","private":"delta ray"}}
        },
    }, text_analysis, schema);
    defer result.deinit(alloc);
    const segment = result.segment.?;

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    // Declared shorthand integers and undeclared fields keep their inferred
    // projections; unindexed fields get neither text nor typed doc values.
    try std.testing.expect((try reader.getSection("count", .typed_doc_values)) != null);
    try std.testing.expect((try reader.invertedIndex("free")) != null);
    try std.testing.expect((try reader.getSection("hidden_count", .typed_doc_values)) == null);
    try std.testing.expect((try reader.invertedIndex("stored_only")) == null);
    try std.testing.expect((try reader.getSection("stored_only", .typed_doc_values)) == null);

    // The additionalProperties rule applies to undeclared members only.
    try std.testing.expect((try reader.invertedIndex("tags.public")) != null);
    try std.testing.expect((try reader.invertedIndex("tags.public._2gram")) != null);
    try std.testing.expect((try reader.invertedIndex("tags.private")) == null);
    try std.testing.expect((try reader.invertedIndex("tags.private._2gram")) == null);
}

test "document mapper honours x-antfly-index false without any schema-driven text" {
    const alloc = std.testing.allocator;
    // No declaration produces a text mapping, so the table indexes strings
    // like a schema-less one; the unindexed declarations still hold.
    const schema_json =
        \\{"version":0,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{
        \\  "count":{"type":"integer"},
        \\  "hidden_count":{"type":"integer","x-antfly-index":false},
        \\  "content":{"type":"string","x-antfly-index":false}
        \\}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);
    try std.testing.expect(!runtimeHasSchemaDrivenText(schema));

    const text_analysis = introducer_mod.TextAnalysisConfig{};
    var result = try buildTextSegmentFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:1", .value = "{\"count\":7,\"hidden_count\":11,\"content\":\"xylophone\",\"title\":\"zebrafish\"}" },
    }, text_analysis, schema);
    defer result.deinit(alloc);
    const segment = result.segment.?;

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("title")) != null);
    try std.testing.expect((try reader.getSection("count", .typed_doc_values)) != null);
    try std.testing.expect((try reader.invertedIndex("content")) == null);
    try std.testing.expect((try reader.getSection("hidden_count", .typed_doc_values)) == null);
}

test "document mapper emits schema-present infer_types text fields" {
    const alloc = std.testing.allocator;
    const text_analysis = introducer_mod.TextAnalysisConfig{};
    const schema: runtime_schema.TableSchema = .{
        .version = 0,
        .default_type = "product",
        .ttl_field = "_timestamp",
        .full_text_documents = &.{
            .{
                .name = "product",
                .infer_type_dynamic_paths = &.{"meta"},
            },
        },
    };

    const segment = (try buildTextSegmentFromDocuments(alloc, &.{
        .{ .key = "doc:1", .value = "{\"_type\":\"product\",\"meta\":{\"foo\":{\"title\":\"Gamma\"}},\"skip\":{\"title\":\"Nope\"}}" },
    }, text_analysis, schema)).?;
    defer alloc.free(segment);

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("meta.foo.title")) != null);
    try std.testing.expect((try reader.invertedIndex("skip.title")) == null);
}

test "document mapper emits default dynamic schema text fields" {
    const alloc = std.testing.allocator;
    const default_schema_json =
        \\{"version":0,"default_type":"doc","enforce_types":false,"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, default_schema_json);
    defer parsed.deinit(alloc);
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);

    const text_analysis = introducer_mod.TextAnalysisConfig{};
    var result = try buildTextSegmentFromDocumentsWithMetadata(alloc, &.{
        .{ .key = "doc:1", .value = "{\"title\":\"Document One\",\"body\":\"alpha benchmark body\",\"status\":\"active\",\"tenant\":\"tenanta\",\"id\":42,\"active\":true}" },
        .{ .key = "doc:2", .value = "{\"title\":\"Document Two\",\"body\":\"beta benchmark body\",\"status\":\"active\",\"tenant\":\"tenanta\",\"id\":42.5,\"active\":false}" },
    }, text_analysis, schema);
    defer result.deinit(alloc);
    const segment = result.segment.?;

    var reader = try @import("../../segment.zig").SegmentReader.init(alloc, segment);
    defer reader.deinit();

    try std.testing.expect((try reader.invertedIndex("title")) != null);
    try std.testing.expect((try reader.invertedIndex("body")) != null);
    try std.testing.expect((try reader.invertedIndex("status")) != null);
    try std.testing.expect((try reader.invertedIndex("status.keyword")) != null);
    try std.testing.expect((try reader.invertedIndex("tenant")) != null);
    try std.testing.expect((try reader.invertedIndex("tenant.keyword")) != null);

    var all_index = (try reader.invertedIndex("_all")) orelse return error.TestExpectedEqual;
    try std.testing.expect(all_index.lookup("alpha") != null);
    try std.testing.expect(all_index.lookup("document") != null);
    for (result.observed_field_analyzers) |field| {
        // Only the analyzed primary field contributes, not its exact copy.
        try std.testing.expectEqual(!std.mem.endsWith(u8, field.field_name, ".keyword"), field.include_in_all);
    }

    const id_section = (try reader.getSection("id", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var id_values = try typed_dv.TypedDocValuesReader.init(alloc, id_section);
    try std.testing.expectEqual(typed_dv.ValueType.f64_val, id_values.value_type);
    try std.testing.expectEqual(@as(?f64, 42), try id_values.getF64(0));
    try std.testing.expectEqual(@as(?f64, 42.5), try id_values.getF64(1));

    const active_section = (try reader.getSection("active", .typed_doc_values)) orelse return error.TestExpectedEqual;
    var active_values = try typed_dv.TypedDocValuesReader.init(alloc, active_section);
    try std.testing.expectEqual(typed_dv.ValueType.bool_val, active_values.value_type);
    try std.testing.expectEqual(@as(?bool, true), try active_values.getBool(0));
    try std.testing.expectEqual(@as(?bool, false), try active_values.getBool(1));
}

test "document mapper extracts dense vector from configured field" {
    const alloc = std.testing.allocator;

    const values = (try extractDenseVectorField(alloc, "{\"embedding\":[1,2.5,3]}", "embedding", 3)).?;
    defer alloc.free(values);

    try std.testing.expectEqual(@as(usize, 3), values.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), values[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 2.5), values[1], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), values[2], 0.0001);
}

test "document mapper dense extractor skips unrelated top-level values" {
    const alloc = std.testing.allocator;

    const values = (try extractDenseVectorField(alloc,
        \\{"title":"alpha","meta":{"nested":[1,2,3]},"embedding":[1,2.5,3],"tail":true}
    , "embedding", 3)).?;
    defer alloc.free(values);

    try std.testing.expectEqual(@as(usize, 3), values.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), values[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 2.5), values[1], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), values[2], 0.0001);
}

test "document mapper dense extractor returns null when field is absent" {
    const alloc = std.testing.allocator;
    try std.testing.expect((try extractDenseVectorField(alloc, "{\"title\":\"alpha\"}", "embedding", 3)) == null);
}

test "document mapper extracts sparse vector from configured field" {
    const alloc = std.testing.allocator;

    var vec = (try extractSparseVectorField(alloc, "{\"sparse\":{\"indices\":[1,5],\"values\":[0.25,0.75]}}", "sparse")).?;
    defer vec.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), vec.indices.len);
    try std.testing.expectEqual(@as(u32, 1), vec.indices[0]);
    try std.testing.expectEqual(@as(u32, 5), vec.indices[1]);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25), vec.values[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 0.75), vec.values[1], 0.0001);
}

test "document mapper strips top-level vector fields with raw fast path" {
    const alloc = std.testing.allocator;

    const stripped = (try stripTopLevelFieldsAlloc(
        alloc,
        "{\"title\":\"alpha\",\"sparse\":{\"indices\":[1],\"values\":[1.0]},\"tail\":true}",
        &.{"sparse"},
    )).?;
    defer alloc.free(stripped);

    try std.testing.expectEqualStrings("{\"title\":\"alpha\",\"tail\":true}", stripped);
}

test "document mapper strips all selected top-level fields to null document" {
    const alloc = std.testing.allocator;

    try std.testing.expect((try stripTopLevelFieldsAlloc(
        alloc,
        "{\"sparse\":{\"indices\":[1],\"values\":[1.0]}}",
        &.{"sparse"},
    )) == null);
}

test "document mapper extracts sparse vector from token weight map" {
    const alloc = std.testing.allocator;

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"42":2.0,"7":1.5}
    , .{});
    defer parsed.deinit();

    var vec = try parseSparseValue(alloc, parsed.value);
    defer vec.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), vec.indices.len);
    try std.testing.expectEqual(@as(u32, 7), vec.indices[0]);
    try std.testing.expectEqual(@as(u32, 42), vec.indices[1]);
    try std.testing.expectApproxEqAbs(@as(f32, 1.5), vec.values[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), vec.values[1], 0.0001);
}

test "document mapper extracts packed dense embeddings from _embeddings" {
    const alloc = std.testing.allocator;

    var extracted = try extractWrite(alloc, "doc:a",
        \\{"title":"alpha","_embeddings":{"dense_idx":"AACAPwAAAEAAAEBA"}}
    );
    defer extracted.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), extracted.dense_embeddings.len);
    try std.testing.expectEqualStrings("dense_idx", extracted.dense_embeddings[0].index_name);
    try std.testing.expectEqual(@as(usize, 3), extracted.dense_embeddings[0].vector.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), extracted.dense_embeddings[0].vector[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), extracted.dense_embeddings[0].vector[1], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), extracted.dense_embeddings[0].vector[2], 0.0001);
}

test "document mapper fast path extracts benchmark-shaped packed dense embeddings" {
    const alloc = std.testing.allocator;

    var extracted = try extractWrite(alloc, "key:42",
        \\{"id":42,"metadata":42,"source":"42","_embeddings":{"vec":"AACAPwAAAEAAAEBA"}}
    );
    defer extracted.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), extracted.dense_embeddings.len);
    try std.testing.expectEqualStrings("vec", extracted.dense_embeddings[0].index_name);
    try std.testing.expectEqualStrings("key:42", extracted.dense_embeddings[0].doc_key);
    try std.testing.expectEqual(@as(usize, 3), extracted.dense_embeddings[0].vector.len);
    try std.testing.expectEqualStrings(
        \\{"id":42,"metadata":42,"source":"42"}
    , extracted.cleaned_value.?);
}

test "document mapper falls back for nested non-special fields with dense embeddings" {
    const alloc = std.testing.allocator;

    var extracted = try extractWrite(alloc, "doc:a",
        \\{"title":"alpha","meta":{"nested":true},"_embeddings":{"dense_idx":"AACAPwAAAEAAAEBA"}}
    );
    defer extracted.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), extracted.dense_embeddings.len);
    try std.testing.expectEqualStrings(
        \\{"title":"alpha","meta":{"nested":true}}
    , extracted.cleaned_value.?);
}

test "document mapper fast path keeps plain vector docs opaque" {
    const alloc = std.testing.allocator;

    var extracted = try extractWrite(alloc, "doc:a",
        \\{"title":"alpha","embedding":[1,2,3]}
    );
    defer extracted.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 0), extracted.dense_embeddings.len);
    try std.testing.expectEqual(@as(usize, 0), extracted.sparse_embeddings.len);
    try std.testing.expect(extracted.cleaned_value != null);
    try std.testing.expectEqualStrings(
        \\{"title":"alpha","embedding":[1,2,3]}
    , extracted.cleaned_value.?);
}

test "document mapper fast path still rejects invalid json" {
    try std.testing.expectError(error.UnexpectedEndOfInput, extractWrite(std.testing.allocator, "doc:a", "{\"embedding\":[1,2,3]"));
}

test "document mapper escaped special field uses full parser" {
    const alloc = std.testing.allocator;

    var extracted = try extractWrite(alloc, "doc:a",
        \\{"title":"alpha","_\u0065mbeddings":{"dense_idx":"AACAPwAAAEAAAEBA"}}
    );
    defer extracted.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), extracted.dense_embeddings.len);
    try std.testing.expectEqualStrings("dense_idx", extracted.dense_embeddings[0].index_name);
}

test "document mapper extracts packed sparse embeddings from _embeddings" {
    const alloc = std.testing.allocator;

    var extracted = try extractWrite(alloc, "doc:a",
        \\{"title":"alpha","_embeddings":{"sparse_idx":{"packed_indices":"AQAAAAUAAAA=","packed_values":"AAAAPwAAQD8="}}}
    );
    defer extracted.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), extracted.sparse_embeddings.len);
    try std.testing.expectEqualStrings("sparse_idx", extracted.sparse_embeddings[0].index_name);
    try std.testing.expectEqual(@as(usize, 2), extracted.sparse_embeddings[0].indices.len);
    try std.testing.expectEqual(@as(u32, 1), extracted.sparse_embeddings[0].indices[0]);
    try std.testing.expectEqual(@as(u32, 5), extracted.sparse_embeddings[0].indices[1]);
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), extracted.sparse_embeddings[0].values[0], 0.0001);
    try std.testing.expectApproxEqAbs(@as(f32, 0.75), extracted.sparse_embeddings[0].values[1], 0.0001);
}

test "relational JSON cells have canonical physical bytes" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{
            .name = "payload",
            .path = "payload",
            .column_type = .json,
            .required = true,
            .is_json = true,
            .json_kind = .object,
        },
        .{ .name = "name", .path = "name", .column_type = .string, .required = true },
    };
    const table_schema: runtime_schema.TableSchema = .{
        .version = 11,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    var left = try std.json.parseFromSlice(std.json.Value, alloc, "{\"payload\":{\"z\":1.0,\"a\":{\"y\":2.00,\"b\":3e0}},\"name\":\"same\"}", .{ .parse_numbers = false });
    defer left.deinit();
    var right = try std.json.parseFromSlice(std.json.Value, alloc, "{\"name\":\"same\",\"payload\":{\"a\":{\"b\":30e-1,\"y\":0.2e1},\"z\":10e-1}}", .{ .parse_numbers = false });
    defer right.deinit();
    const left_row = try buildRelationalRowValueForSchemaFromParsedAlloc(alloc, left.value, table_schema);
    defer alloc.free(left_row);
    const right_row = try buildRelationalRowValueForSchemaFromParsedAlloc(alloc, right.value, table_schema);
    defer alloc.free(right_row);
    try std.testing.expectEqualSlices(u8, left_row, right_row);
}

test "relational UUID ingress shares canonical typed bytes and semantic hash" {
    const alloc = std.testing.allocator;
    const parsed = try schema_api.parseValidatedTableSchema(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword","format":"uuid"}},"additionalProperties":false}}}}
    );
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);
    var validator = try schema_api.CompiledTableValidator.takeParsed(alloc, parsed);
    defer validator.deinit(alloc);
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    var upper = try PreparedRelationalWrite.init(alloc, "row", "{\"id\":\"{A0EEBC999C0B4EF8BB6D6BB9BD380A11}\"}", validator, schema, &layout);
    defer upper.deinit(alloc);
    var lower = try PreparedRelationalWrite.init(alloc, "row", "{\"id\":\"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\"}", validator, schema, &layout);
    defer lower.deinit(alloc);
    try std.testing.expectEqualSlices(u8, &upper.semantic_hash, &lower.semantic_hash);
    try std.testing.expectEqualSlices(u8, upper.packed_row, lower.packed_row);
    try std.testing.expectEqualStrings("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", upper.parsedValue().object.get("id").?.string);
}

test "relational index system SQL array preparation roundtrips PostgreSQL fixtures and logical hashes" {
    const alloc = std.testing.allocator;
    const Faults = struct {
        fn run(backing: Allocator, json: []const u8, schema: runtime_schema.TableSchema) !void {
            var vtable = backing.vtable.*;
            vtable.resize = Allocator.noResize;
            vtable.remap = Allocator.noRemap;
            const a: Allocator = .{ .ptr = backing.ptr, .vtable = &vtable };
            var layout = try relational_row_codec.PhysicalLayout.init(a, schema);
            defer layout.deinit();
            var row = try PreparedRelationalWrite.init(a, "row", json, null, schema, &layout);
            defer row.deinit(a);
            try row.finalizeMetadata(0);
            const cell = (try relational_row_codec.findCellByOrdinalWithLayout(row.packed_row, schema, &layout, 0)).?;
            const rendered = try relational_row_codec.reconstructDocumentAlloc(a, &.{cell});
            defer a.free(rendered);
        }
    };
    const arrays = @import("../../sql/array/value.zig");
    const wire = @import("../../sql/array/wire.zig");
    const storage = @import("../../sql/array/storage.zig");
    const Fixture = struct { entries: []const struct { element_type: arrays.ElementType, binary: []const u8 } };
    const fixture = try std.json.parseFromSlice(Fixture, alloc, @embedFile("../../sql/fixtures/sql_array_binary_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    for (fixture.value.entries) |entry| {
        const pg = try alloc.alloc(u8, entry.binary.len / 2);
        defer alloc.free(pg);
        _ = try std.fmt.hexToBytes(pg, entry.binary);
        var original = try @import("../../sql/array/binary.zig").decode(alloc, entry.element_type, pg, .{});
        defer original.deinit();
        const envelope = try wire.encodeAlloc(alloc, original.value, .{});
        defer alloc.free(envelope);
        const json = try std.mem.concat(alloc, u8, &.{ "{\"a\":", envelope, "}" });
        defer alloc.free(json);
        const schema: runtime_schema.TableSchema = .{ .version = 9, .storage_mode = .relational, .relational_columns = &.{.{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = entry.element_type, .allows_null = true }} };
        var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
        defer layout.deinit();
        var prepared = try PreparedRelationalWrite.init(alloc, "row", json, null, schema, &layout);
        defer prepared.deinit(alloc);
        try prepared.finalizeMetadata(0);
        try relational_row_codec.validateOrdinalWithLayout(prepared.packed_row, schema, &layout);
        const cell = (try relational_row_codec.findCellByOrdinalWithLayout(prepared.packed_row, schema, &layout, 0)).?;
        try std.testing.expectEqual(entry.element_type, cell.sql_array_element_type.?);
        var decoded = try storage.decode(alloc, entry.element_type, cell.value.bytes_val, .{});
        defer decoded.deinit();
        var work: arrays.Budget = .{ .remaining = 1_000_000 };
        try std.testing.expectEqual(std.math.Order.eq, try original.value.compare(decoded.value, &work));
        const logical = try document_content_hash.hashRelationalParsedValue(alloc, prepared.parsedValue(), schema);
        try std.testing.expectEqualSlices(u8, &logical, &prepared.semantic_hash);
        const rendered = try relational_row_codec.reconstructDocumentAlloc(alloc, &.{cell});
        defer alloc.free(rendered);
        var restored = try PreparedRelationalWrite.init(alloc, "row", rendered, null, schema, &layout);
        defer restored.deinit(alloc);
        try restored.finalizeMetadata(0);
        try std.testing.expectEqualSlices(u8, prepared.packed_row, restored.packed_row);
        var region = std.heap.ArenaAllocator.init(alloc);
        defer region.deinit();
        const owned_json = try relational_row_codec.ownedJsonValueFromCellAlloc(region.allocator(), schema.relational_columns[0], cell);
        var from_json = try wire.decode(alloc, entry.element_type, owned_json, .{});
        defer from_json.deinit();
        try std.testing.expectEqual(std.math.Order.eq, try original.value.compare(from_json.value, &work));
        try std.testing.checkAllAllocationFailures(alloc, Faults.run, .{ json, schema });
    }
}

test "relational index system SQL array hashes normalize equality without discarding physical zero signs" {
    const alloc = std.testing.allocator;
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .float64 }} };
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    const prefix = "{\"a\":{\"dimensions\":[{\"length\":1,\"lower_bound\":1}],\"values\":[";
    const suffix = "],\"sql_nulls\":[false]}}";
    var negative = try PreparedRelationalWrite.init(alloc, "row", prefix ++ "-0.0" ++ suffix, null, schema, &layout);
    defer negative.deinit(alloc);
    var positive = try PreparedRelationalWrite.init(alloc, "row", prefix ++ "0.0" ++ suffix, null, schema, &layout);
    defer positive.deinit(alloc);
    try std.testing.expectEqualSlices(u8, &negative.semantic_hash, &positive.semantic_hash);
    try std.testing.expect(!std.mem.eql(u8, negative.packed_row, positive.packed_row));
}

test "relational index system NUMERIC array rows preserve scale while hashing logical identity across restore" {
    const a = std.testing.allocator;
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .numeric }} };
    var layout = try relational_row_codec.PhysicalLayout.init(a, schema);
    defer layout.deinit();
    const prefix = "{\"a\":{\"dimensions\":[{\"length\":1,\"lower_bound\":-7}],\"values\":[\"";
    const suffix = "\"],\"sql_nulls\":[false]}}";
    const cases = [_][2][]const u8{ .{ "1.20", "1.2" }, .{ "-0.00", "0" }, .{ "10000000000.00", "1e10" } };
    for (cases) |pair| {
        const left_json = try std.mem.concat(a, u8, &.{ prefix, pair[0], suffix });
        defer a.free(left_json);
        const right_json = try std.mem.concat(a, u8, &.{ prefix, pair[1], suffix });
        defer a.free(right_json);
        var left = try PreparedRelationalWrite.init(a, "row", left_json, null, schema, &layout);
        defer left.deinit(a);
        var right = try PreparedRelationalWrite.init(a, "row", right_json, null, schema, &layout);
        defer right.deinit(a);
        try left.finalizeMetadata(0);
        try right.finalizeMetadata(0);
        try std.testing.expectEqualSlices(u8, &left.semantic_hash, &right.semantic_hash);
        try std.testing.expect(!std.mem.eql(u8, left.packed_row, right.packed_row));
        try relational_row_codec.validateOrdinalWithLayout(left.packed_row, schema, &layout);
        const parsed_hash = try document_content_hash.hashRelationalParsedValue(a, left.parsedValue(), schema);
        try std.testing.expectEqualSlices(u8, &left.semantic_hash, &parsed_hash);
        const cell = (try relational_row_codec.findCellByOrdinalWithLayout(left.packed_row, schema, &layout, 0)).?;
        const rendered = try relational_row_codec.reconstructDocumentAlloc(a, &.{cell});
        defer a.free(rendered);
        var restored = try PreparedRelationalWrite.init(a, "row", rendered, null, schema, &layout);
        defer restored.deinit(a);
        try restored.finalizeMetadata(0);
        try std.testing.expectEqualSlices(u8, left.packed_row, restored.packed_row);
    }
}

test "relational index system NUMERIC scalar preparation matches PostgreSQL binary senders" {
    const a = std.testing.allocator;
    const fixture = try std.json.parseFromSlice(struct {
        senders: []const struct { input: []const u8, binary: []const u8 },
    }, a, @embedFile("../../sql/fixtures/sql_exact_numeric_binary_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 65), fixture.value.senders.len);
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric, .allows_null = true }} };
    var layout = try relational_row_codec.PhysicalLayout.init(a, schema);
    defer layout.deinit();
    for (fixture.value.senders) |entry| {
        const json = try std.json.Stringify.valueAlloc(a, .{ .n = entry.input }, .{});
        defer a.free(json);
        var prepared = try PreparedRelationalWrite.init(a, "row", json, null, schema, &layout);
        defer prepared.deinit(a);
        try prepared.finalizeMetadata(0);
        try relational_row_codec.validateOrdinalWithLayout(prepared.packed_row, schema, &layout);
        const cell = (try relational_row_codec.findCellByOrdinalWithLayout(prepared.packed_row, schema, &layout, 0)).?;
        try std.testing.expect(cell.is_numeric and !cell.is_json);
        const expected = try a.alloc(u8, entry.binary.len / 2);
        defer a.free(expected);
        _ = try std.fmt.hexToBytes(expected, entry.binary);
        try std.testing.expectEqualSlices(u8, expected, cell.value.bytes_val);
        const parsed_hash = try document_content_hash.hashRelationalParsedValue(a, prepared.parsedValue(), schema);
        try std.testing.expectEqualSlices(u8, &prepared.semantic_hash, &parsed_hash);
        const rendered = try relational_row_codec.reconstructDocumentAlloc(a, &.{cell});
        defer a.free(rendered);
        var restored = try PreparedRelationalWrite.init(a, "row", rendered, null, schema, &layout);
        defer restored.deinit(a);
        try restored.finalizeMetadata(0);
        try std.testing.expectEqualSlices(u8, prepared.packed_row, restored.packed_row);
    }
}

test "relational index system NUMERIC modifiers round before row hash and strict restore admission" {
    const a = std.testing.allocator;
    const table: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .requires_public_schema = true, .requires_numeric_modifiers = true, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric, .numeric_modifier = .{ .precision = 4, .scale = 2 } }} };
    var layout = try relational_row_codec.PhysicalLayout.init(a, table);
    defer layout.deinit();
    const Run = struct {
        fn run(alloc: Allocator, schema: runtime_schema.TableSchema, physical: *const relational_row_codec.PhysicalLayout) !void {
            var row = try PreparedRelationalWrite.init(alloc, "row", "{\"n\":12.345}", null, schema, physical);
            defer row.deinit(alloc);
            try row.finalizeMetadata(0);
            try relational_row_codec.validateOrdinalWithLayout(row.packed_row, schema, physical);
            const digest = try document_content_hash.hashRelationalParsedValue(alloc, row.parsedValue(), schema);
            try std.testing.expectEqualSlices(u8, &row.semantic_hash, &digest);
            const cell = (try relational_row_codec.findCellByOrdinalWithLayout(row.packed_row, schema, physical, 0)).?;
            const numeric = @import("../../sql/numeric/storage.zig");
            const value = try numeric.jsonValueAlloc(alloc, cell.value.bytes_val);
            defer alloc.free(value.number_string);
            try std.testing.expectEqualStrings("12.35", value.number_string);
        }
    };
    try Run.run(a, table, &layout);
    try std.testing.checkAllAllocationFailures(a, Run.run, .{ table, &layout });
    try std.testing.expectError(error.InvalidSqlNumber, PreparedRelationalWrite.init(a, "row", "{\"n\":99.995}", null, table, &layout));
}

test "relational index system NUMERIC array modifiers round before hashing and strict restore" {
    const a = std.testing.allocator;
    const table: runtime_schema.TableSchema = .{
        .version = 1,
        .storage_mode = .relational,
        .requires_public_schema = true,
        .requires_numeric_modifiers = true,
        .relational_columns = &.{.{ .name = "a", .path = "a", .column_type = .sql_array, .sql_element_type = .numeric, .numeric_modifier = .{ .precision = 4, .scale = 2 } }},
    };
    var layout = try relational_row_codec.PhysicalLayout.init(a, table);
    defer layout.deinit();
    const json =
        \\{"a":{"dimensions":[{"length":3,"lower_bound":-7}],"values":["12.345",null,"0.001"],"sql_nulls":[false,true,false]}}
    ;
    const Run = struct {
        fn run(alloc: Allocator, schema: runtime_schema.TableSchema, physical: *const relational_row_codec.PhysicalLayout, input: []const u8) !void {
            var row = try PreparedRelationalWrite.init(alloc, "row", input, null, schema, physical);
            defer row.deinit(alloc);
            try row.finalizeMetadata(0);
            try relational_row_codec.validateOrdinalWithLayout(row.packed_row, schema, physical);
            const digest = try document_content_hash.hashRelationalParsedValue(alloc, row.parsedValue(), schema);
            try std.testing.expectEqualSlices(u8, &row.semantic_hash, &digest);
            const cell = (try relational_row_codec.findCellByOrdinalWithLayout(row.packed_row, schema, physical, 0)).?;
            const view = try @import("../../common/sql_array_layout.zig").View.open(.numeric, cell.value.bytes_val, .{});
            try std.testing.expectEqual(@as(usize, 3), view.count);
            try std.testing.expect((try view.cell(1)).sql_null);
            const value = try @import("../../sql/numeric/storage.zig").jsonValueAlloc(alloc, (try view.cell(0)).bytes);
            defer alloc.free(value.number_string);
            try std.testing.expectEqualStrings("12.35", value.number_string);
            const rendered = try relational_row_codec.reconstructDocumentAlloc(alloc, &.{cell});
            defer alloc.free(rendered);
            var restored = try PreparedRelationalWrite.init(alloc, "row", rendered, null, schema, physical);
            defer restored.deinit(alloc);
            try restored.finalizeMetadata(0);
            try std.testing.expectEqualSlices(u8, row.packed_row, restored.packed_row);
        }
    };
    try Run.run(a, table, &layout, json);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Run.run, .{ table, &layout, json });
    const overflow =
        \\{"a":{"dimensions":[{"length":2,"lower_bound":-7}],"values":["12.345","99.995"],"sql_nulls":[false,false]}}
    ;
    try std.testing.expectError(error.InvalidSqlNumber, PreparedRelationalWrite.init(a, "row", overflow, null, table, &layout));
}

test "relational index system NUMERIC scalar rows hash logical identity and unwind preparation faults" {
    const a = std.testing.allocator;
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &.{.{ .name = "n", .path = "n", .column_type = .numeric, .sql_element_type = .numeric, .allows_null = true }} };
    var layout = try relational_row_codec.PhysicalLayout.init(a, schema);
    defer layout.deinit();
    const cases = [_][2][]const u8{
        .{ "{\"n\":1.20}", "{\"n\":1.2}" },
        .{ "{\"n\":-0.00}", "{\"n\":0}" },
        .{ "{\"n\":10000000000.00}", "{\"n\":1e10}" },
    };
    for (cases) |pair| {
        var left = try PreparedRelationalWrite.init(a, "row", pair[0], null, schema, &layout);
        defer left.deinit(a);
        var right = try PreparedRelationalWrite.init(a, "row", pair[1], null, schema, &layout);
        defer right.deinit(a);
        try std.testing.expectEqualSlices(u8, &left.semantic_hash, &right.semantic_hash);
        try std.testing.expect(!std.mem.eql(u8, left.packed_row, right.packed_row));
    }
    const Run = struct {
        fn run(alloc: Allocator, table: runtime_schema.TableSchema, physical: *const relational_row_codec.PhysicalLayout) !void {
            for ([_][]const u8{ "{\"n\":123456789012345678901234567890.00001}", "{\"n\":\"NaN\"}", "{\"n\":null}", "{}" }) |json| {
                var prepared = try PreparedRelationalWrite.init(alloc, "row", json, null, table, physical);
                defer prepared.deinit(alloc);
                try prepared.finalizeMetadata(0);
                try relational_row_codec.validateOrdinalWithLayout(prepared.packed_row, table, physical);
            }
        }
    };
    try Run.run(a, schema, &layout);
    var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{ schema, &layout });
    var ctx: @import("../../sql/numeric/value.zig").Context = .{ .alloc = a };
    try std.testing.expectError(error.InvalidBatchRequest, @import("../../sql/numeric/storage.zig").fromJson(&ctx, .{ .float = 1.25 }));
}

test "relational index system SQL float4 preparation hashes and indexes canonical logical values" {
    const alloc = std.testing.allocator;
    const parsed = try schema_api.parseValidatedTableSchema(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"f":{"type":"number","x-antfly-sql-type":"float32"}},"additionalProperties":false}}}}
    );
    const schema = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer runtime_schema.freeSchema(alloc, schema);
    var validator = try schema_api.CompiledTableValidator.takeParsed(alloc, parsed);
    defer validator.deinit(alloc);
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    var source = try PreparedRelationalWrite.init(alloc, "row", "{\"f\":0.1}", validator, schema, &layout);
    defer source.deinit(alloc);
    var canonical = try PreparedRelationalWrite.init(alloc, "row", "{\"f\":0.10000000149011612}", validator, schema, &layout);
    defer canonical.deinit(alloc);
    try std.testing.expectEqualSlices(u8, &source.semantic_hash, &canonical.semantic_hash);
    try std.testing.expectEqualSlices(u8, source.packed_row, canonical.packed_row);
    try std.testing.expectEqual(@as(f64, @as(f32, 0.1)), source.parsedValue().object.get("f").?.float);
}

test "sparse relational preparation preserves canonical hash order with one physical sort" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "zeta", .path = "zeta", .column_type = .integer, .required = true },
        .{ .name = "unused_a", .path = "unused_a", .column_type = .string },
        .{ .name = "alpha", .path = "alpha", .column_type = .string },
        .{ .name = "unused_b", .path = "unused_b", .column_type = .boolean },
        .{ .name = "unused_c", .path = "unused_c", .column_type = .number },
    };
    const table_schema: runtime_schema.TableSchema = .{
        .version = 13,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    var left = try std.json.parseFromSlice(std.json.Value, alloc, "{\"zeta\":7,\"alpha\":\"same\"}", .{ .parse_numbers = false });
    defer left.deinit();
    var right = try std.json.parseFromSlice(std.json.Value, alloc, "{\"alpha\":\"same\",\"zeta\":7}", .{ .parse_numbers = false });
    defer right.deinit();
    const left_row = try buildRelationalRowValueForSchemaFromParsedAlloc(alloc, left.value, table_schema);
    defer alloc.free(left_row);
    const right_row = try buildRelationalRowValueForSchemaFromParsedAlloc(alloc, right.value, table_schema);
    defer alloc.free(right_row);
    try std.testing.expectEqualSlices(u8, left_row, right_row);

    var missing_required = try std.json.parseFromSlice(std.json.Value, alloc, "{\"alpha\":\"same\"}", .{ .parse_numbers = false });
    defer missing_required.deinit();
    try std.testing.expectError(
        error.InvalidBatchRequest,
        buildRelationalRowValueForSchemaFromParsedAlloc(alloc, missing_required.value, table_schema),
    );
}

test "dense relational preparation gathers ordinal holes and preserves logical hashes" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "zeta", .path = "zeta", .column_type = .integer, .required = true },
        .{ .name = "hole", .path = "hole", .column_type = .string },
        .{ .name = "alpha", .path = "alpha", .column_type = .string, .allows_null = true },
        .{ .name = "last", .path = "last", .column_type = .boolean },
    };
    const schema: runtime_schema.TableSchema = .{ .version = 14, .storage_mode = .relational, .relational_columns = &columns };
    const documents = [_][]const u8{
        "{\"last\":true,\"alpha\":null,\"zeta\":7}",
        "{\"alpha\":\"same\",\"zeta\":7}",
        "{\"hole\":\"present\",\"last\":false,\"alpha\":\"same\",\"zeta\":7}",
    };
    for (documents) |json| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, json, .{ .parse_numbers = false });
        defer parsed.deinit();
        const encoded = try buildRelationalRowValueForSchemaFromParsedAlloc(alloc, parsed.value, schema);
        defer alloc.free(encoded);
        const expected = try document_content_hash.hashRelationalParsedValue(alloc, parsed.value, schema);
        try std.testing.expectEqualSlices(u8, &expected, &(try relational_row_codec.rowSemanticHash(encoded)));
        try relational_row_codec.validateOrdinal(encoded, schema);
    }
    var missing = try std.json.parseFromSlice(std.json.Value, alloc, "{\"alpha\":\"x\",\"last\":true}", .{});
    defer missing.deinit();
    try std.testing.expectError(error.InvalidBatchRequest, buildRelationalRowValueForSchemaFromParsedAlloc(alloc, missing.value, schema));
}

test "relational prepared vector consumers share directly rounded typed values" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{ .name = "embedding", .path = "embedding", .column_type = .dense_vector },
    };
    const schema: runtime_schema.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, schema);
    defer layout.deinit();
    var prepared = try PreparedRelationalWrite.init(alloc, "row", "{\"embedding\":[1.000000059604644775390626,-1.000000059604644775390626]}", null, schema, &layout);
    defer prepared.deinit(alloc);
    const row = try prepared.typedView(schema, &layout);
    // Deliberately omit the JSON source: native vector consumers must read the
    // canonical typed row, not accidentally fall back to numeric reparsing.
    const vector = (try extractDenseVectorFieldFromPrepared(alloc, row, .null, "embedding", 2)).?;
    defer alloc.free(vector);
    try std.testing.expectEqual(@as(u32, 0x3f800001), @as(u32, @bitCast(vector[0])));
    try std.testing.expectEqual(@as(u32, 0xbf800001), @as(u32, @bitCast(vector[1])));
    const parsed_vector = (try extractDenseVectorFieldFromParsed(alloc, prepared.parsedValue(), "embedding", 2)).?;
    defer alloc.free(parsed_vector);
    try std.testing.expectEqualSlices(f32, vector, parsed_vector);
    try std.testing.expectError(error.InvalidVectorDimensions, extractDenseVectorFieldFromPrepared(alloc, row, .null, "embedding", 3));
    try prepared.finalizeMetadata(0);
    try relational_row_codec.validateOrdinalWithLayout(prepared.packed_row, schema, &layout);
}

test "relational dense vectors bypass JSON storage and hash logical values" {
    const alloc = std.testing.allocator;
    const columns = [_]runtime_schema.RelationalColumn{
        .{
            .name = "embedding",
            .path = "embedding",
            .column_type = .dense_vector,
            .required = true,
        },
    };
    const table_schema: runtime_schema.TableSchema = .{
        .version = 12,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    var integer_spelling = try std.json.parseFromSlice(std.json.Value, alloc, "{\"embedding\":[1,2,3]}", .{ .parse_numbers = false });
    defer integer_spelling.deinit();
    var decimal_spelling = try std.json.parseFromSlice(std.json.Value, alloc, "{\"embedding\":[1.0,2.0,3.0]}", .{ .parse_numbers = false });
    defer decimal_spelling.deinit();
    const left_row = try buildRelationalRowValueForSchemaFromParsedAlloc(alloc, integer_spelling.value, table_schema);
    defer alloc.free(left_row);
    const right_row = try buildRelationalRowValueForSchemaFromParsedAlloc(alloc, decimal_spelling.value, table_schema);
    defer alloc.free(right_row);
    try std.testing.expectEqualSlices(u8, left_row, right_row);

    const cell = (try relational_row_codec.findCellByOrdinal(left_row, table_schema, 0)).?;
    try std.testing.expect(cell.is_dense_vector);
    try std.testing.expect(!cell.is_json);
    try std.testing.expectEqual(@as(usize, 3 * @sizeOf(f32)), cell.value.bytes_val.len);
}

test "external lake mapped datetime projection sorts signed and wide instants" {
    const a = std.testing.allocator;
    const templates = [_]runtime_schema.DynamicTemplate{.{
        .name = "dates",
        .path_match = "created_at",
        .match_mapping_type = "date",
        .mapping = .{ .field_type = .datetime, .doc_values = true, .sortable = true, .analyzer = "keyword" },
    }};
    const fields = [_]runtime_schema.IndexSortField{ .{ .field = "created_at", .desc = false }, .{ .field = "_id", .desc = false } };
    var result = try buildTextSegmentFromDocumentsWithMetadata(a, &.{
        .{ .key = "future", .value = "{\"created_at\":\"9999-12-31T23:59:59.999999999Z\"}" },
        .{ .key = "epoch", .value = "{\"created_at\":\"1970-01-01T00:00:00Z\"}" },
        .{ .key = "old", .value = "{\"created_at\":\"1969-12-31T23:59:59.999999999Z\"}" },
    }, .{}, .{ .dynamic_templates = &templates, .index_sort = &fields });
    defer result.deinit(a);
    var reader = try segment_mod.SegmentReader.init(a, result.segment.?);
    defer reader.deinit();
    try std.testing.expectEqualStrings("old", (try reader.storedDoc(0)).?.id);
    try std.testing.expectEqualStrings("epoch", (try reader.storedDoc(1)).?.id);
    try std.testing.expectEqualStrings("future", (try reader.storedDoc(2)).?.id);
    var values = try typed_dv.TypedDocValuesReader.init(a, (try reader.getSection("created_at", .typed_doc_values)).?);
    defer values.deinit();
    try std.testing.expectEqual(@as(i128, -1), (try values.getDateTimeNs(0)).?);
    try std.testing.expectEqual(@as(i128, 0), (try values.getDateTimeNs(1)).?);
    try std.testing.expectEqual(@as(i128, 253402300799999999999), (try values.getDateTimeNs(2)).?);
}

test "default text projection retains empty primary identity without postings (#1095)" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const source = (try buildTextProjectionSourceBatchFromWrites(arena, &.{.{ .key = "empty", .value = "{}" }})).docs[0];
    var builder = TextProjectionBatchBuilder.init(arena, .{}, null, null);
    defer builder.deinit();
    try builder.appendSourceDocForIndex(source, null, true);
    try std.testing.expectEqual(@as(usize, 1), builder.text_docs.items.len);
    try std.testing.expectEqualStrings("empty", builder.text_docs.items[0].id);
    try std.testing.expectEqual(@as(usize, 0), builder.text_docs.items[0].text_fields.len);
    // Partial and artifact projections retain their actual emitted population.
    try builder.appendSourceDocForIndex(source, "body", false);
    try builder.appendSourceDocForIndex(source, null, false);
    try std.testing.expectEqual(@as(usize, 1), builder.text_docs.items.len);
}

test "document mapper explicit null embeddings own extraction and clone allocation failures" {
    const Case = struct {
        fn run(alloc: Allocator) !void {
            var extracted = try extractWrite(alloc, "doc:a", "{\"title\":\"kept\",\"_embeddings\":{\"dense\":null,\"sparse\":null,\"dense_kept\":[1,0,0],\"sparse_kept\":{\"indices\":[7],\"values\":[1]}},\"_edges\":{\"g\":{\"links\":[{\"target\":\"doc:b\"}]}}}");
            defer extracted.deinit(alloc);
            try std.testing.expectEqual(@as(usize, 2), extracted.deleted_embedding_indexes.len);
            try std.testing.expectEqual(@as(usize, 1), extracted.dense_embeddings.len);
            try std.testing.expectEqual(@as(usize, 1), extracted.sparse_embeddings.len);
            var cloned = try extracted.clone(alloc);
            defer cloned.deinit(alloc);
            try std.testing.expectEqualStrings("dense", cloned.deleted_embedding_indexes[0]);
            try std.testing.expectEqualStrings("sparse", cloned.deleted_embedding_indexes[1]);
            try std.testing.expect(std.mem.indexOf(u8, cloned.cleaned_value.?, "_embeddings") == null);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "external lake typed column text projection matches source schemas arrays nulls and stored provenance" {
    const a = std.testing.allocator;
    const columns = @import("../rowsource/types.zig");
    const paths = &.{ "payload.text", "tags", "n", "missing" };
    const batch_: columns.ColumnBatch = .{
        .snapshot = .{ .table_id = "t", .snapshot_id = "s" },
        .row_refs = &.{ .{ .relational_key = "a" }, .{ .relational_key = "b" }, .{ .relational_key = "c" } },
        .columns = &.{
            .{ .name = "payload.text", .values = .{ .json = &.{ "[\"Alpha\",\"Beta\"]", "null", "\"Gamma\"" } } },
            .{ .name = "tags", .values = .{ .dictionary_bytes = .{ .values = &.{ "one", "two" }, .indices = &.{ 0, 1, 0 } } } },
            .{ .name = "n", .values = .{ .i64 = &.{ 4, 5, 6 } }, .nulls = .{ .bytes = &.{ 0, 1, 0 } } },
        },
    };
    const expected = [_][]const u8{
        "{\"payload\":{\"text\":[\"Alpha\",\"Beta\"]},\"tags\":\"one\",\"n\":4,\"missing\":null}",
        "{\"payload\":{\"text\":null},\"tags\":\"two\",\"n\":null,\"missing\":null}",
        "{\"payload\":{\"text\":\"Gamma\"},\"tags\":\"one\",\"n\":6,\"missing\":null}",
    };
    const schema: runtime_schema.TableSchema = .{ .version = 0, .default_type = "record", .ttl_field = "_timestamp", .full_text_documents = &.{.{ .name = "record", .fields = &.{.{ .path = "payload.text", .emitted_name = "headline", .analyzer = "keyword", .include_in_all = false }} }} };
    for ([_]?runtime_schema.TableSchema{ null, schema }) |runtime| {
        for ([_]?[]const u8{ null, "payload.text" }) |selected| {
            for ([_]bool{ false, true }) |store_source| {
                for ([_]bool{ false, true }) |borrowed| {
                    var arena = std.heap.ArenaAllocator.init(a);
                    defer arena.deinit();
                    const out = arena.allocator();
                    const projection = try TextColumnProjection.bind(out, batch_, paths);
                    var direct = TextProjectionBatchBuilder.initWithSelectedField(out, .{}, runtime, null, selected);
                    var source = TextProjectionBatchBuilder.initWithSelectedField(out, .{}, runtime, null, selected);
                    for (expected, 0..) |json, row| {
                        const key = batch_.rowRef(row).relational_key;
                        _ = try direct.appendColumnRow(projection, row, key, store_source, borrowed);
                        const root = try std.json.parseFromSliceLeaky(std.json.Value, out, json, .{});
                        const stored = if (store_source) try std.json.Stringify.valueAlloc(out, root, .{}) else "";
                        try source.appendSourceDoc(.{ .key = key, .root = root, .stored_data = stored, .typed_source = if (store_source) root else null });
                    }
                    const actual = (try buildTextSegmentFromProjectionBatch(a, direct.batch(), .{})).?;
                    defer a.free(actual);
                    const reference = (try buildTextSegmentFromProjectionBatch(a, source.batch(), .{})).?;
                    defer a.free(reference);
                    try std.testing.expectEqualSlices(u8, reference, actual);
                }
            }
        }
    }
    // Flat string vectors stay borrowed under a lease and are promoted when
    // no lease exists; this verifies the fast path's ownership contract.
    var text = [_]u8{ 's', 't', 'a', 'r' };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const out = arena.allocator();
    var flat = batch_;
    flat.row_refs = batch_.row_refs[0..1];
    flat.columns = &.{.{ .name = "body", .values = .{ .bytes = &.{&text} } }};
    const projection = try TextColumnProjection.bind(out, flat, &.{"body"});
    var borrowing = TextProjectionBatchBuilder.initWithSelectedField(out, .{}, null, null, "body");
    var owning = TextProjectionBatchBuilder.initWithSelectedField(out, .{}, null, null, "body");
    _ = try borrowing.appendColumnRow(projection, 0, "a", false, true);
    _ = try owning.appendColumnRow(projection, 0, "a", false, false);
    try std.testing.expect(borrowing.batch().docs[0].text_fields[0].text.ptr == text[0..].ptr);
    text[0] = 'S';
    try std.testing.expectEqualStrings("star", owning.batch().docs[0].text_fields[0].text);
}

test "disabled physical text mappings retain source and independently indexed subfields" {
    const a = std.testing.allocator;
    const schema_json =
        \\{"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"properties":{
        \\ "body":{"type":"string","x-antfly-field":{"type":"text"}},
        \\ "payload":{"type":"string","x-antfly-field":{"type":"text","index":false}},
        \\ "label":{"type":"string","x-antfly-field":{"type":"text","index":false,"fields":{"exact":{"type":"keyword"}}}},
        \\ "amount":{"type":"integer","x-antfly-field":{"type":"number","index":false,"sortable":true}}
        \\}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(a, schema_json);
    defer parsed.deinit(a);
    const schema = try schema_api.deriveRuntimeTableSchema(a, parsed);
    defer runtime_schema.freeSchema(a, schema);
    // Deployed ASCH epochs include this logical source. Physical exclusion
    // must not change that immutable lowering during a binary upgrade.
    try std.testing.expect(for (schema.full_text_documents[0].fields) |field| {
        if (std.mem.eql(u8, field.path, "payload") and std.mem.eql(u8, field.emitted_name, "payload")) break true;
    } else false);
    const source = "{\"body\":\"quasar\",\"payload\":\"stored-only-long-payload\",\"label\":\"Exact Label\",\"amount\":42}";
    const bytes = (try buildTextSegmentFromDocuments(a, &.{.{ .key = "doc", .value = source }}, .{}, schema)).?;
    defer a.free(bytes);
    var reader = try segment_mod.SegmentReader.init(a, bytes);
    defer reader.deinit();
    try std.testing.expect((try reader.invertedIndex("body")) != null);
    try std.testing.expect((try reader.invertedIndex("payload")) == null);
    try std.testing.expect((try reader.invertedIndex("label")) == null);
    try std.testing.expect((try reader.invertedIndex("label.exact")) != null);
    try std.testing.expect((try reader.getSection("amount", .typed_doc_values)) != null);
    const stored = (try reader.storedDocDecompressed(a, 0)).?;
    defer a.free(stored.data);
    try std.testing.expectEqualStrings(source, stored.data);
}

test "disabled named subfields stay within their selected document schema" {
    const a = std.testing.allocator;
    const schema_json =
        \\{"default_type":"alpha","document_schemas":{"alpha":{"schema":{"type":"object","properties":{"body":{"type":"string","x-antfly-field":{"type":"text"}},"payload":{"type":"string","x-antfly-index":false}}}},"beta":{"schema":{"type":"object","properties":{"body":{"type":"string","x-antfly-field":{"type":"text"}},"payload":{"type":"string","x-antfly-field":{"type":"text","index":false,"fields":{"exact":{"type":"keyword"}}}}}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(a, schema_json);
    defer parsed.deinit(a);
    const schema = try schema_api.deriveRuntimeTableSchema(a, parsed);
    defer runtime_schema.freeSchema(a, schema);
    const bytes = (try buildTextSegmentFromDocuments(a, &.{
        .{ .key = "alpha", .value = "{\"_type\":\"alpha\",\"body\":\"first\",\"payload\":\"hiddenvalue\"}" },
        .{ .key = "beta", .value = "{\"_type\":\"beta\",\"body\":\"second\",\"payload\":\"hiddenvalue\"}" },
    }, .{}, schema)).?;
    defer a.free(bytes);
    var reader = try segment_mod.SegmentReader.init(a, bytes);
    defer reader.deinit();
    var inverted = (try reader.invertedIndexScoped(a, "payload.exact")).?;
    defer inverted.deinit();
    const postings = (try inverted.lookup("hiddenvalue")).?;
    try std.testing.expectEqual(@as(u32, 1), postings.docFreq());
}

test "logical query disabled physical mappings never apply unmatched dynamic selectors to declared text" {
    const a = std.testing.allocator;
    const schema_json =
        \\{"default_type":"doc","dynamic_templates":[{"name":"numbers_only","match":"*","match_mapping_type":"number","mapping":{"type":"number","index":false}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"}}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(a, schema_json);
    defer parsed.deinit(a);
    const schema = try schema_api.deriveRuntimeTableSchema(a, parsed);
    defer runtime_schema.freeSchema(a, schema);
    const bytes = (try buildTextSegmentFromDocuments(a, &.{.{ .key = "doc", .value = "{\"body\":\"zebrafish\"}" }}, .{}, schema)).?;
    defer a.free(bytes);
    var reader = try segment_mod.SegmentReader.init(a, bytes);
    defer reader.deinit();
    var inverted = (try reader.invertedIndexScoped(a, "body")).?;
    defer inverted.deinit();
    try std.testing.expectEqual(@as(u32, 1), (try inverted.lookup("zebrafish")).?.docFreq());
}

test "logical query physical text policies stay within their document type" {
    const a = std.testing.allocator;
    const json =
        \\{"default_type":"alpha","document_schemas":{"alpha":{"schema":{"type":"object","properties":{"body":{"type":"string"},"payload":{"type":"string","x-antfly-field":{"type":"text","index":false,"fields":{"exact":{"type":"keyword"}}}}}}},"beta":{"schema":{"type":"object","properties":{"body":{"type":"string"},"payload":{"type":"string"}}}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(a, json);
    defer parsed.deinit(a);
    const schema = try schema_api.deriveRuntimeTableSchema(a, parsed);
    defer runtime_schema.freeSchema(a, schema);
    try std.testing.expect(runtime_schema.hasCrossDocumentTextExclusions(schema));
    const encoded = try runtime_schema.serializeSchema(a, schema);
    defer a.free(encoded);
    var restored = try runtime_schema.deserializeSchema(a, encoded);
    defer runtime_schema.freeSchema(a, restored);
    try schema_api.bindTextProjectionPolicies(a, &restored, parsed);
    const rebound = try runtime_schema.serializeSchema(a, restored);
    defer a.free(rebound);
    try std.testing.expectEqualSlices(u8, encoded, rebound);
    for ([_]runtime_schema.TableSchema{ schema, restored }) |view| {
        const bytes = (try buildTextSegmentFromDocuments(a, &.{
            .{ .key = "alpha", .value = "{\"_type\":\"alpha\",\"body\":\"control\",\"payload\":\"zebrafish\"}" },
            .{ .key = "beta", .value = "{\"_type\":\"beta\",\"body\":\"control\",\"payload\":\"zebrafish\"}" },
        }, .{}, view)).?;
        defer a.free(bytes);
        var reader = try segment_mod.SegmentReader.init(a, bytes);
        defer reader.deinit();
        for ([_][]const u8{ "payload", "payload.exact" }) |field| {
            var inverted = (try reader.invertedIndexScoped(a, field)).?;
            defer inverted.deinit();
            try std.testing.expectEqual(@as(u32, 1), (try inverted.lookup("zebrafish")).?.docFreq());
        }
    }
}

test "observed physical ordering rejects conflicted and invalid virtual nullable projections" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "rank", "title.exact" }) |field| {
        var region = std.heap.ArenaAllocator.init(a);
        defer region.deinit();
        const out = region.allocator();
        const schema_json = if (std.mem.eql(u8, field, "rank"))
            \\{"default_type":"doc","index_sort":[{"field":"rank","order":"asc"},{"field":"_id","order":"asc"}],"dynamic_templates":[{"name":"rank","path_match":"rank","mapping":{"type":"keyword","sortable":true,"missing_null_policy":"nulls_ordered"}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"},"title":{"type":"string","x-antfly-field":{"type":"text","fields":{"exact":{"type":"keyword","sortable":true,"missing_null_policy":"nulls_ordered"}}}}}}}}}
        else
            \\{"default_type":"doc","index_sort":[{"field":"title.exact","order":"asc"},{"field":"_id","order":"asc"}],"dynamic_templates":[{"name":"rank","path_match":"rank","mapping":{"type":"keyword","sortable":true,"missing_null_policy":"nulls_ordered"}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"},"title":{"type":"string","x-antfly-field":{"type":"text","fields":{"exact":{"type":"keyword","sortable":true,"missing_null_policy":"nulls_ordered"}}}}}}}}}
        ;
        var parsed = try schema_api.parseValidatedTableSchema(out, schema_json);
        defer parsed.deinit(out);
        const schema = try schema_api.deriveRuntimeTableSchema(out, parsed);
        const bytes = (try buildTextSegmentFromDocuments(out, &.{
            .{ .key = "a", .value = "{\"body\":\"quasar\",\"rank\":[\"z\"],\"title\":42}" },
            .{ .key = "b", .value = "{\"body\":\"quasar\",\"rank\":\"z\",\"title\":\"z\"}" },
            .{ .key = "c", .value = "{\"body\":\"quasar\",\"rank\":\"a\",\"title\":\"a\"}" },
        }, .{}, schema)).?;
        var reader = try segment_mod.SegmentReader.init(out, bytes);
        defer reader.deinit();
        try std.testing.expect(!try reader.provesNullIndexSortField(field));
        try std.testing.expect((try reader.indexSortFieldsAlloc(out)) == null);
        try std.testing.expect((try reader.invertedIndex("body")) != null);

        // Source-free selected-field columns cannot attest table sort fields
        // excluded from that projection, even when nullable ordering is enabled.
        const batch_: @import("../rowsource/types.zig").ColumnBatch = .{
            .snapshot = .{ .table_id = "table", .snapshot_id = "snapshot" },
            .row_refs = &.{.{ .relational_key = "selected" }},
            .columns = &.{.{ .name = "body", .values = .{ .bytes = &.{"quasar"} } }},
        };
        const projection = try TextColumnProjection.bind(out, batch_, &.{"body"});
        var selected = TextProjectionBatchBuilder.initWithSelectedField(out, .{}, schema, null, "body");
        _ = try selected.appendColumnRow(projection, 0, "selected", false, false);
        try std.testing.expect(!selected.batch().docs[0].index_sort_projection_valid);
        const selected_bytes = try introducer_mod.buildSegmentFromTextWithAnalysisOptions(out, selected.batch().docs, &analysis_mod.default_analyzer, .{}, .{ .index_sort = try indexSortFieldsForSchemaAlloc(out, schema) });
        var selected_reader = try segment_mod.SegmentReader.init(out, selected_bytes);
        defer selected_reader.deinit();
        try std.testing.expect(!try selected_reader.provesNullIndexSortField(field));
        try std.testing.expect((try selected_reader.indexSortFieldsAlloc(out)) == null);
    }
}

test "observed physical ordering preserves literal dotted typed fields and rejects ambiguous projections" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const out = arena.allocator();
    var parsed = try schema_api.parseValidatedTableSchema(out,
        \\{"default_type":"doc","index_sort":[{"field":"rank.key","order":"asc"},{"field":"_id","order":"asc"}],"dynamic_templates":[{"name":"rank","path_match":"rank.key","mapping":{"type":"keyword","sortable":true,"missing_null_policy":"nulls_ordered"}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"}}}}}}
    );
    defer parsed.deinit(out);
    const schema = try schema_api.deriveRuntimeTableSchema(out, parsed);
    for ([_][]const u8{
        "{\"body\":\"quasar\",\"rank.key\":\"z\"}",
        "{\"body\":\"quasar\",\"rank\":{\"key\":\"a\"}}",
        "{\"body\":\"quasar\",\"rank.key\":\"z\",\"rank\":{\"key\":\"a\"}}",
    }, 0..) |json, i| {
        const root = try std.json.parseFromSliceLeaky(std.json.Value, out, json, .{});
        var builder = TextProjectionBatchBuilder.init(out, .{}, schema, null);
        try builder.appendSourceDoc(.{ .key = "doc", .root = root, .stored_data = json, .typed_source = root });
        const doc = builder.batch().docs[0];
        try std.testing.expectEqual(i != 2, doc.index_sort_projection_valid);
        if (i < 2) try std.testing.expectEqualStrings(if (i == 0) "z" else "a", doc.index_sort_values[0].value.bytes_val);
    }
}

test "external lake bounded window profiles native source column inputs keep typed values and byte admission without JSON" {
    const a = std.testing.allocator;
    const columns = @import("../rowsource/types.zig");
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    const payload = try sa.alloc(u8, 256 * 1024);
    @memset(payload, 'x');
    const batch_: columns.ColumnBatch = .{
        .snapshot = .{ .table_id = "t", .snapshot_id = "s" },
        .row_refs = &.{.{ .relational_key = "a" }},
        .columns = &.{ .{ .name = "body", .values = .{ .bytes = &.{"needle"} } }, .{ .name = "payload", .values = .{ .bytes = &.{payload} } } },
    };
    var builder = TextProjectionBatchBuilder.initWithSourceColumns(sa, .{}, null, null, "body");
    defer builder.deinit();
    const bytes = try builder.appendColumnRow(try TextColumnProjection.bind(sa, batch_, &.{ "body", "payload" }), 0, "a", true, true);
    const doc = builder.batch().docs[0];
    try std.testing.expectEqual(@as(usize, 0), doc.stored_data.len);
    try std.testing.expectEqualStrings(payload, doc.stored_source.?.object.get("payload").?.string);
    try std.testing.expect(doc.stored_source_bytes > payload.len and bytes >= payload.len);
    try std.testing.expect(introducer_mod.estimateTextDocumentSegmentBytes(doc) >= payload.len);
    try std.testing.expect((try introducer_mod.estimateTextDocumentBuildMemoryBytes(a, doc)) >= payload.len);
}

test "trigger prepared DOM owns one row authority for encoding hashing and deferred text" {
    const Fault = struct {
        fn run(a: Allocator) !void {
            const table: runtime_schema.TableSchema = .{ .version = 7, .storage_mode = .relational, .relational_columns = &.{.{ .name = "amount", .path = "amount", .column_type = .integer, .required = true }} };
            var layout = try relational_row_codec.PhysicalLayout.init(a, table);
            defer layout.deinit();
            var candidate = try std.json.parseFromSlice(std.json.Value, a, "{\"amount\":1}", .{ .parse_numbers = false });
            candidate.value.object.getPtr("amount").?.* = .{ .integer = 42 };
            // initParsedTyped consumes candidate on errors as well as success.
            var prepared = try PreparedRelationalWrite.initParsedTyped(a, a, false, "row", "{\"amount\":1}", null, table, &layout, &.{}, true, candidate);
            defer prepared.deinit(a);
            var expected = try PreparedRelationalWrite.init(a, "row", "{\"amount\":42}", null, table, &layout);
            defer expected.deinit(a);
            try prepared.finalizeMetadata(0);
            try expected.finalizeMetadata(0);
            try std.testing.expectEqualSlices(u8, expected.packed_row, prepared.packed_row);
            try std.testing.expectEqualSlices(u8, &expected.semantic_hash, &prepared.semantic_hash);
            const logical = (try prepared.extracted.logicalJson()).?;
            var observed = try std.json.parseFromSlice(std.json.Value, a, logical, .{});
            defer observed.deinit();
            try std.testing.expectEqual(@as(i64, 42), observed.value.object.get("amount").?.integer);
        }
    };
    try Fault.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fault.run, .{});
}

test "document mapper normalizes qualified direct edges and rejects ambiguous routing" {
    const a = std.testing.allocator;
    var write = try extractWrite(a, "task",
        \\{"_edges":{"g":{"assigned":[{"target":{"table":"people","key":"ada"},"metadata":{"rank":2}},{"target":"ada","target_table":"people"}]}}}
    );
    defer write.deinit(a);
    try std.testing.expectEqualStrings("ada", write.graph_writes[0].target);
    try std.testing.expectEqualStrings("{\"rank\":2,\"target_table\":\"people\"}", write.graph_writes[0].metadata_json);
    try std.testing.expectEqualStrings("{\"target_table\":\"people\"}", write.graph_writes[1].metadata_json);
    try std.testing.expectError(error.InvalidGraphEdges, extractWrite(a, "task",
        \\{"_edges":{"g":{"assigned":[{"target":"ada","target_table":"people","metadata":{"target_table":"tasks"}}]}}}
    ));
}
