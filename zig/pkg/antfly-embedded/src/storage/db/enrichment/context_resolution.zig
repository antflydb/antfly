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

//! Resolve bound context sources into a rendered, fingerprinted producer
//! input plus the lineage needed to publish it.
//!
//! Reads go through a host `Reader` so the same resolution runs in embedded,
//! standalone, and distributed runtimes: the resident DB serves its own table,
//! and hosts that own a table registry (Lite's table handles, the server's
//! routing-aware `TableReadSource`) serve foreign table identities under the
//! enrichment's execution identity. A host that cannot serve a table returns
//! `error.ContextSourceTableUnavailable`, which surfaces as explicit retry or
//! terminal debt; context is never silently dropped.
//!
//! Query sources are executed as a recall-safe *prefilter* (string conjuncts
//! as analyzed AND matches; numeric/boolean conjuncts omitted) and every
//! returned row is re-verified against the exact bound predicate. Prefilter
//! pages continue until the host reports exhaustion, so a verified member
//! set is complete or the resolution fails with `ContextBudgetExceeded`.

const std = @import("std");
const Allocator = std.mem.Allocator;
const ctx = @import("context_sources.zig");
const store = @import("context_dependency_store.zig");

pub const Row = struct {
    key: []u8,
    /// JSON document.
    value: []u8,
    /// The trusted reader obtained this entire value from primary storage.
    primary_image: bool = false,
    /// Owned by the page. Only a statement issuer can supply these inputs.
    statement_artifact_inputs_json: ?[]const u8 = null,

    fn lineageDigest(self: Row, enabled: bool) ?store.Digest {
        return if (enabled and self.primary_image) store.sourceRowDigest(self.value) else null;
    }
};

/// The routed host binds a generated text index and the complete set of
/// source tables admitted by its owner-side publication check. A separate
/// wire field keeps older readers from treating it as primary-only evidence.
pub const RankedProducerAudience = struct {
    corpus: u64,
    sources: []const u64,
};

pub const Page = struct {
    /// Owned, issuer-qualified metadata for the complete statement. A
    /// statement with no members still has an access dependency.
    statement_audience: ?[]const u8 = null,
    ranked_producer_audience: ?RankedProducerAudience = null,
    ranked_primary_table_id: ?u64 = null,
    rows: []Row,
    /// True when the host has no rows after this page.
    exhausted: bool,
    /// An indexed query continues by the number of hits consumed, even
    /// when a hit disappears during hydration. Scans resume by key.
    indexed_rows: ?u32 = null,

    pub fn deinit(self: *Page, alloc: Allocator) void {
        if (self.statement_audience) |id| alloc.free(id);
        if (self.ranked_producer_audience) |proof| alloc.free(proof.sources);
        for (self.rows) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
            if (row.statement_artifact_inputs_json) |capture| alloc.free(capture);
        }
        alloc.free(self.rows);
        self.* = undefined;
    }
};

pub const CapturedArtifactInputs = struct {
    values_json: []const u8,
    inherited_source_table_ids: []const []const u8,
    complete: bool,
    inherited_rows: ?[]const store.BoundSourceRow = null,
};

pub const Reader = struct {
    ptr: *anyopaque,
    /// Immutable identity of the enrichment's own table ("" when the host has
    /// no table identities, e.g. a standalone single-table DB).
    own_table_id: []const u8 = "",
    lookup_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8) anyerror!?[]u8,
    query_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, filter_query_json: []const u8, offset: u32, limit: u32) anyerror!Page,
    /// Optional key-ordered continuation, exclusive of the previous page's
    /// last key. Each resolution owns its cursor, even for identical filters.
    scan_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, filter_query_json: []const u8, after: []const u8, limit: u32) anyerror!Page = null,
    /// Opaque position the subsequent reads are at least as fresh as.
    frontier_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8) anyerror![]u8 = null,
    /// Direct (non-generated) adjacency of one node, at most `limit` edges.
    edges_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, graph_index: []const u8, node: []const u8, edge_types: []const []const u8, direction: ctx.GraphSpec.Direction, options: EdgeOptions) anyerror![]Edge = null,
    /// Current values of a row's generated artifacts as a JSON object
    /// `{"<artifact>": value|null}` (asset: parsed JSON or text; chunk:
    /// array of payloads; embedding: vector).
    artifacts_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 = null,
    /// Callers enable this only when the publication owner can retain the
    /// inherited audience and the source owner can attest it.
    artifact_inputs_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror!CapturedArtifactInputs = null,
    artifact_inputs_ready_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool = null,
    capture_document_rows: bool = false,
    row_evidence_ready_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool = null,
    artifact_input_row_evidence_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror!CapturedArtifactInputs = null,
    inherited_rows_ready_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool = null,
    statement_audience_ready_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool = null,
    /// Storage-engine evaluation of lowered row filters (`{"row":...}` tree
    /// nodes). Required when a declaration has any.
    row_filter: ?ctx.RowFilter = null,
    /// A full public `QueryRequest` against a table, hits in rank order with
    /// stored documents (at most `k`).
    request_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, request_json: []const u8, k: u32) anyerror!Page = null,
    /// Ranked retrieval (full-text relevance or vector k-NN), rank order.
    search_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, query: SearchQuery) anyerror!Page = null,

    /// A busy publication owner cannot attest this audience. Retry the
    /// bounded pipeline with a fresh owner check before rendering or commit.
    pub fn statementAudienceReady(self: Reader, alloc: Allocator) !bool {
        const ready = self.statement_audience_ready_fn orelse return false;
        return ready(self.ptr, alloc) catch |err| switch (err) {
            error.ReadUnavailable, error.StorageReadTemporarilyUnavailable => return error.ContextDependencyNotOwner,
            else => return err,
        };
    }

    pub fn isOwn(self: Reader, table_id: []const u8) bool {
        return table_id.len == 0 or std.mem.eql(u8, table_id, self.own_table_id);
    }

    /// Identity recorded in lineage: the canonical id even for own-table reads.
    pub fn identity(self: Reader, table_id: []const u8) []const u8 {
        return if (table_id.len == 0) self.own_table_id else table_id;
    }
};

pub const EdgeOptions = struct {
    limit: u32,
    /// Include field-derived and enrichment-generated edges.
    include_generated: bool = false,
};

pub const Edge = struct {
    edge_type: []u8,
    neighbor: []u8,
    outgoing: bool,
};

pub fn freeEdges(alloc: Allocator, edges: []Edge) void {
    for (edges) |e| {
        alloc.free(e.edge_type);
        alloc.free(e.neighbor);
    }
    alloc.free(edges);
}

pub const SearchQuery = struct {
    text: []const u8 = "",
    text_field: []const u8 = "",
    vector: []const f32 = &.{},
    vector_index: []const u8 = "",
    k: u32,
};

pub const Limits = struct {
    page_rows: u32 = 256,
    /// Prefilter rows examined per source, as a multiple of max_documents
    /// plus a floor. Exceeding it fails explicitly instead of truncating.
    scan_factor: u32 = 8,
    scan_floor: u32 = 1024,
    /// Local publishers can always capture rows obtained from primary storage.
    /// Replicated publishers use the negotiated reader capability.
    capture_document_rows: bool = false,
};

pub const Resolution = struct {
    arena: std.heap.ArenaAllocator,
    rendered: ctx.Rendered,
    inputs: []const store.ManifestInput,
    queries: []const store.ManifestQuery,
    absent: []const store.ManifestInput,
    /// `{"<table_id>":"<position>",...}` sorted by table id.
    frontier: []const u8,
    inherited_source_table_ids: []const []const u8,
    inherited_audience_complete: bool,
    inherited_rows: []const store.BoundSourceRow,
    /// The worker accounted for every statement selector. This is about
    /// the provenance of a publication, independent of row eligibility.
    statement_coverage: bool = false,
    /// Exact subscription set after reading: bound tuples plus nodes and
    /// members discovered while traversing, with residual values updated
    /// (top-N boundaries). Register before publishing.
    tuples: []const ctx.SubscriptionTuple,
    /// Some consumed source is a snapshot (publish as `unverified`).
    snapshot: bool,
    refresh_interval_ms: u64,

    pub fn deinit(self: *Resolution, alloc: Allocator) void {
        self.rendered.deinit(alloc);
        self.arena.deinit();
        self.* = undefined;
    }
};

/// Recall-safe prefilter for a bound query. Returns `{"match_all":{}}` when
/// no conjunct can be pushed down (verification still enforces equality).
pub fn prefilterJsonAlloc(alloc: Allocator, bound: *const ctx.Bound) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var pushed: usize = 0;
    try out.appendSlice(alloc, "{\"bool\":{\"filter\":[");
    for (bound.source.conjuncts, bound.values) |c, set| {
        // Artifact values are not in the table's text index.
        if (!c.isEquality() or ctx.artifactOfField(c.field) != null) continue;
        var strings: usize = 0;
        for (set) |v| {
            if (v.len > 0 and v[0] == '"') strings += 1;
        }
        // Mixed or non-string sets cannot be pushed down safely.
        if (strings == 0 or strings != set.len) continue;
        if (pushed != 0) try out.append(alloc, ',');
        pushed += 1;
        if (set.len > 1) try out.appendSlice(alloc, "{\"bool\":{\"should\":[");
        for (set, 0..) |v, i| {
            if (i != 0) try out.append(alloc, ',');
            try out.appendSlice(alloc, "{\"match\":{\"field\":");
            try ctx.appendJsonString(alloc, &out, c.field);
            try out.appendSlice(alloc, ",\"text\":");
            try out.appendSlice(alloc, v);
            try out.appendSlice(alloc, "}}");
        }
        if (set.len > 1) try out.appendSlice(alloc, "]}}");
    }
    if (pushed == 0) {
        out.clearRetainingCapacity();
        try out.appendSlice(alloc, "{\"match_all\":{}}");
        return try out.toOwnedSlice(alloc);
    }
    try out.appendSlice(alloc, "]}}");
    return try out.toOwnedSlice(alloc);
}

/// Storage-evaluated filter for scans (no text index required; relational
/// tables prune columnar blocks): string equality and numeric ranges, which
/// the stored-row predicate evaluates with the same semantics as context
/// resolution. Everything else stays a verified residual.
pub fn scanFilterJsonAlloc(alloc: Allocator, bound: *const ctx.Bound) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var pushed: usize = 0;
    try out.appendSlice(alloc, "{\"bool\":{\"filter\":[");
    var residual: ?std.json.Value = null;
    if (bound.residual.len != 0) residual = std.json.parseFromSliceLeaky(std.json.Value, a, bound.residual, .{}) catch null;
    for (bound.source.conjuncts, bound.values, 0..) |c, set, ci| {
        if (ctx.artifactOfField(c.field) != null) continue;
        if (c.isEquality()) {
            var strings: usize = 0;
            for (set) |v| {
                if (v.len > 0 and v[0] == '"') strings += 1;
            }
            if (strings == 0 or strings != set.len) continue;
            if (pushed != 0) try out.append(alloc, ',');
            pushed += 1;
            try out.appendSlice(alloc, "{\"terms\":{\"field\":");
            try ctx.appendJsonString(alloc, &out, c.field);
            try out.appendSlice(alloc, ",\"values\":[");
            for (set, 0..) |v, i| {
                if (i != 0) try out.append(alloc, ',');
                try out.appendSlice(alloc, v);
            }
            try out.appendSlice(alloc, "]}}");
        } else if (c.op == .range) {
            const params = residual orelse continue;
            const entries = params.object.get("c") orelse continue;
            if (entries != .array or ci >= entries.array.items.len or entries.array.items[ci] != .object) continue;
            const bounds = entries.array.items[ci].object;
            var lower: ?f64 = null;
            var upper: ?f64 = null;
            var inclusive_min = true;
            var inclusive_max = true;
            var numeric = true;
            var it = bounds.iterator();
            while (it.next()) |entry| {
                const v: f64 = switch (entry.value_ptr.*) {
                    .integer => |n| @floatFromInt(n),
                    .float => |f| f,
                    else => blk: {
                        numeric = false;
                        break :blk 0;
                    },
                };
                const name = entry.key_ptr.*;
                if (std.mem.eql(u8, name, "gt") or std.mem.eql(u8, name, "gte")) {
                    lower = v;
                    inclusive_min = name.len == 3;
                } else {
                    upper = v;
                    inclusive_max = name.len == 3;
                }
            }
            if (!numeric or (lower == null and upper == null)) continue;
            if (pushed != 0) try out.append(alloc, ',');
            pushed += 1;
            try out.appendSlice(alloc, "{\"numeric_range\":{\"field\":");
            try ctx.appendJsonString(alloc, &out, c.field);
            if (lower) |v| try out.print(alloc, ",\"min\":{d},\"inclusive_min\":{}", .{ v, inclusive_min });
            if (upper) |v| try out.print(alloc, ",\"max\":{d},\"inclusive_max\":{}", .{ v, inclusive_max });
            try out.appendSlice(alloc, "}}");
        }
    }
    // Lowered row filters at the top of the residual tree are exactly what
    // the storage scan evaluates; artifact fields are not in stored rows.
    if (residual) |params| if (params == .object) if (params.object.get("x")) |tree| if (tree == .array) {
        for (tree.array.items) |node| {
            if (node != .object) continue;
            const row = node.object.get("row") orelse continue;
            const text = try std.json.Stringify.valueAlloc(a, row, .{});
            if (std.mem.indexOf(u8, text, ctx.artifacts_prefix) != null) continue;
            if (pushed != 0) try out.append(alloc, ',');
            pushed += 1;
            try out.appendSlice(alloc, text);
        }
    };
    if (pushed == 0) {
        out.clearRetainingCapacity();
        return try out.toOwnedSlice(alloc);
    }
    try out.appendSlice(alloc, "]}}");
    return try out.toOwnedSlice(alloc);
}

/// Envelope handed to `Reader.query_fn`: `{"search":<text-index filter>,
/// "scan":<storage filter or null>}`. Hosts choose the path they can serve.
pub fn queryEnvelopeAlloc(alloc: Allocator, bound: *const ctx.Bound) ![]u8 {
    const search = try prefilterJsonAlloc(alloc, bound);
    defer alloc.free(search);
    const scan = try scanFilterJsonAlloc(alloc, bound);
    defer alloc.free(scan);
    return std.fmt.allocPrint(alloc, "{{\"search\":{s},\"scan\":{s}}}", .{ search, if (scan.len == 0) "null" else scan });
}

/// Select one audience policy for the entire publication. Ranked pages
/// and generated values must agree on the same activation decision. A
/// ranked corpus always requires table-wide access, even if every other
/// input could supply exact rows.
fn negotiateAudience(a: Allocator, reader: *Reader, bindings: *const ctx.Bindings) !bool {
    var artifacts = false;
    var generated_edges = false;
    var ranked = false;
    var eligible = true;
    for (bindings.items) |bound| {
        const source = bound.source;
        artifacts = artifacts or source.artifact_names.len != 0;
        switch (source.kind) {
            .document, .query => {},
            .graph => {
                generated_edges = generated_edges or source.graph.include_generated;
                // The edge reader excludes field- and artifact-derived
                // edges unless explicitly requested. Generated edges lack
                // the producer evidence needed for inheritance.
                if (source.graph.include_generated) eligible = false;
            },
            .search => {
                ranked = true;
                if (bound.unsatisfiable) eligible = false;
            },
        }
    }
    const capture = artifacts or generated_edges;
    var attest = false;
    if (reader.artifact_inputs_ready_fn) |ready| {
        const candidate = ranked and eligible and reader.artifact_inputs_fn != null;
        const active = (capture or candidate) and try ready(reader.ptr, a);
        attest = active and candidate;
        if (!active or !capture) reader.artifact_inputs_fn = null;
    }
    if (artifacts and !ranked and reader.artifact_inputs_fn != null) {
        if (reader.artifact_input_row_evidence_fn) |with_rows| {
            if (reader.inherited_rows_ready_fn) |ready| {
                if (try ready(reader.ptr, a)) reader.artifact_inputs_fn = with_rows;
            }
        }
    }
    return attest;
}

/// Both the local and distributed readers borrow the filters from the
/// validated envelope. No parsed tree has to live across a storage call.
pub fn queryFilters(alloc: Allocator, envelope: []const u8) !struct { search: ?[]const u8, scan: []const u8 } {
    var fields: [2]?[]const u8 = undefined;
    @import("antfly-json").objectFields(alloc, envelope, &.{ "search", "scan" }, &fields) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidContextBinding,
    };
    const scan = fields[1] orelse "null";
    return .{ .search = fields[0], .scan = if (std.mem.eql(u8, scan, "null")) "" else scan };
}

test "context resolution borrows both validated query filters" {
    const alloc = testing.allocator;
    const raw =
        \\{"search":{"match":"x"},"sc\u0061n":{"field":"size", "range":{"gte":2}}}
    ;
    const filters = try queryFilters(alloc, raw);
    try testing.expectEqualStrings("{\"match\":\"x\"}", filters.search.?);
    try testing.expectEqualStrings("{\"field\":\"size\", \"range\":{\"gte\":2}}", filters.scan);
    try testing.expectEqual(@intFromPtr(raw.ptr) + std.mem.indexOf(u8, raw, filters.scan).?, @intFromPtr(filters.scan.ptr));
    try testing.expectEqualStrings("", (try queryFilters(alloc, "{\"scan\":null}")).scan);
    try testing.expectError(error.InvalidContextBinding, queryFilters(alloc, "{\"scan\":{},\"scan\":null}"));
    try testing.expectError(error.InvalidContextBinding, queryFilters(alloc, "{\"search\":{\"x\":0,\"x\":1}}"));
}

/// Separate the provider's lineage from render-only projections and the
/// current candidate. In particular, skipped rows cannot pin a page of JSON.
const Workspace = struct {
    alloc: Allocator,
    keep: Allocator,
    scratch: Allocator,
    audience: *InputAudience,
    capture_row_images: bool,
    row_arena: std.heap.ArenaAllocator,

    fn nextRow(self: *Workspace) Allocator {
        _ = self.row_arena.reset(.{ .retain_with_limit = 256 * 1024 });
        return self.row_arena.allocator();
    }
};

/// Resolve every bound source and render the producer input. Errors:
/// `RequiredContextMissing`, `ContextBudgetExceeded` (explicit refusal, never
/// truncated output) and any host read error.
pub fn resolveAlloc(alloc: Allocator, host: Reader, bindings: *const ctx.Bindings, limits: Limits) !Resolution {
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    var reader = host;
    var capture_row_images = limits.capture_document_rows;
    if (reader.row_evidence_ready_fn) |ready| {
        for (bindings.items) |bound| {
            const reads_primary = switch (bound.source.kind) {
                .document => bound.key != null,
                .graph => bound.start != null,
                .query => !bound.unsatisfiable,
                .search => !bound.unsatisfiable and bound.source.search.request.len != 0,
            };
            if (!reads_primary) continue;
            capture_row_images = try ready(reader.ptr, a);
            break;
        }
    }
    const attest_ranked = try negotiateAudience(a, &reader, bindings);
    var audience: InputAudience = .{};
    // A typical one-document resolution fits in this scratch buffer. The
    // arena spills to the caller for larger rows and dies before publication.
    var buffer: [2048]u8 align(8) = undefined;
    var temporary = std.heap.ArenaAllocator.init(alloc);
    defer temporary.deinit();
    var small = std.heap.BufferFirstAllocator.init(&buffer, temporary.allocator());
    const scratch = small.allocator();
    var work = Workspace{ .alloc = alloc, .keep = a, .scratch = scratch, .row_arena = .init(alloc), .audience = &audience, .capture_row_images = capture_row_images };
    defer work.row_arena.deinit();
    var resolved = try scratch.alloc(ctx.ResolvedSource, bindings.items.len);
    var inputs = std.ArrayListUnmanaged(store.ManifestInput).empty;
    var queries = std.ArrayListUnmanaged(store.ManifestQuery).empty;
    var absent = std.ArrayListUnmanaged(store.ManifestInput).empty;
    const Position = struct {
        table: []const u8,
        value: []const u8,
        fn lt(_: void, l: @This(), r: @This()) bool {
            return std.mem.lessThan(u8, l.table, r.table);
        }
    };
    // At most max_sources entries. Most resolutions read a single table.
    const positions = try scratch.alloc(Position, bindings.items.len);
    var frontier_count: usize = 0;
    var tuples = std.ArrayListUnmanaged(ctx.SubscriptionTuple).empty;
    var snapshot = false;
    var refresh_interval_ms: u64 = 0;
    for (bindings.items) |*bound| {
        if (!bound.source.isLive()) {
            snapshot = true;
            const interval = bound.source.refresh_interval_ms;
            if (interval != 0 and (refresh_interval_ms == 0 or interval < refresh_interval_ms)) refresh_interval_ms = interval;
        }
        // Graph and ordered sources replace their own tuples after reading.
        if (bound.source.kind == .graph or bound.source.order_by != null) continue;
        const residual = try a.dupe(u8, bound.residual);
        const pivot: ?ctx.PivotQuery = if (bound.pivot) |p| .{ .unit = try a.dupe(f32, p.unit), .radius = p.radius } else null;
        for (bound.tuples) |t| try tuples.append(a, .{ .spec = bound.spec, .tuple = t, .residual = residual, .pivot = pivot });
    }

    for (bindings.items, 0..) |*bound, i| {
        const source = bound.source;
        // Results outlive the bindings and declaration: own every string.
        const source_name = try a.dupe(u8, source.name);
        const table_identity = try a.dupe(u8, reader.identity(source.table_id));
        if (store.StatementAudience.matches(table_identity)) return error.InvalidDependencyState;
        for (positions[0..frontier_count]) |position| {
            if (std.mem.eql(u8, position.table, table_identity)) break;
        } else {
            positions[frontier_count] = .{
                .table = table_identity,
                .value = if (reader.frontier_fn) |f| try f(reader.ptr, scratch, source.table_id) else "",
            };
            frontier_count += 1;
        }
        switch (source.kind) {
            .document => {
                resolved[i] = .{ .bound = bound, .members = &.{} };
                const key = try a.dupe(u8, bound.key orelse continue);
                const row = if (bindings.items.len == 1) scratch else work.nextRow();
                const raw = (try reader.lookup_fn(reader.ptr, row, source.table_id, key)) orelse {
                    try absent.append(a, .{ .source = source_name, .table_id = table_identity, .key = key, .revision = @splat(0) });
                    continue;
                };
                const parsed = try logicalRow(&work, row, reader, source, key, raw, null);
                const member = ctx.ConsumedInput{ .key = key, .projection = try ctx.projectAlloc(scratch, parsed, source.fields) };
                if (member.projection.len > source.max_bytes) return error.ContextBudgetExceeded;
                const members = try scratch.alloc(ctx.ConsumedInput, 1);
                members[0] = member;
                resolved[i] = .{ .bound = bound, .members = members, .present = true };
                try inputs.append(a, .{
                    .source = source_name,
                    .table_id = table_identity,
                    .key = key,
                    .revision = member.revision(),
                    .row_digest = if (capture_row_images) store.sourceRowDigest(raw) else null,
                });
            },
            .query, .graph, .search => {
                var exhaustive = false;
                const members = switch (source.kind) {
                    .query => try resolveQuery(&work, reader, bound, limits, &tuples, &exhaustive),
                    .graph => try resolveGraph(&work, reader, bound, &tuples),
                    .search => try resolveSearch(&work, reader, bound, attest_ranked),
                    .document => unreachable,
                };
                // Unreturned nodes can affect reachability even for an empty traversal.
                if (source.kind == .graph and attest_ranked) try audience.includeCorpus(a, table_identity);
                const start = inputs.items.len;
                try inputs.ensureUnusedCapacity(a, members.len);
                for (members) |m| inputs.appendAssumeCapacity(.{
                    .source = source_name,
                    .table_id = table_identity,
                    .key = try a.dupe(u8, m.key),
                    .revision = m.revision(),
                    .row_digest = m.row_digest,
                });
                try queries.append(a, .{
                    .source = source_name,
                    .table_id = table_identity,
                    .query_identity = bound.query_identity,
                    .member_count = @intCast(members.len),
                    .membership = if (source.order_by != null and exhaustive and capture_row_images)
                        store.exhaustiveOrderedMembership(inputs.items[start..], source.max_documents)
                    else
                        store.membershipDigest(inputs.items[start..]),
                    .complete = source.kind != .search and (source.order_by == null or exhaustive),
                });
                resolved[i] = .{ .bound = bound, .members = members, .ordered = source.kind != .query or source.order_by != null };
            },
        }
    }
    // A partial list would make an unproven search look qualified to a
    // downstream producer. Preserve the legacy absence of evidence instead.
    // When generated values were captured, retain their identities and
    // the explicit incomplete marker, including for a failed corpus proof.
    if (attest_ranked and !audience.complete and reader.artifact_inputs_fn == null and audience.statement_inputs == null)
        audience.identities.clearRetainingCapacity();
    const record_audience = audience.statement_inputs != null or reader.artifact_inputs_fn != null or (attest_ranked and audience.complete);
    // A provider call cannot be undone. Check the publication owner's readers
    // before rendering even an empty statement result, or a document which
    // inherited a statement through one of its generated values.
    const statement_coverage = try audience.statementCoverage(a, reader, bindings);
    var rendered = try ctx.renderAlloc(alloc, resolved);
    errdefer {
        var r = rendered;
        r.deinit(alloc);
    }
    // Frontier vector: one opaque position per table identity, never a scalar
    // pretending to order independent tables.
    const frontiers = positions[0..frontier_count];
    std.mem.sort(Position, frontiers, {}, Position.lt);
    var frontier = std.ArrayListUnmanaged(u8).empty;
    try frontier.append(a, '{');
    for (frontiers, 0..) |position, i| {
        if (i != 0) try frontier.append(a, ',');
        try ctx.appendJsonString(a, &frontier, position.table);
        try frontier.append(a, ':');
        try ctx.appendJsonString(a, &frontier, position.value);
    }
    try frontier.append(a, '}');
    const inherited = audience.identities.keys();
    std.mem.sort([]const u8, inherited, {}, struct {
        fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.lessThan);
    if (record_audience and (inherited.len != 0 or !audience.complete)) {
        // The generation digest must change even when a new source has
        // reproduced exactly the same bytes. Otherwise reuse would keep
        // the previous output's weaker publication audience.
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-context-inherited-audience-v1\x00");
        hash.update(&rendered.fingerprint);
        hash.update(&.{@intFromBool(audience.complete)});
        for (inherited) |identity| {
            hash.update(identity);
            hash.update(&.{0});
        }
        if (audience.statement_inputs) |*statement| hash.update(&statement.finalResult());
        rendered.fingerprint = hash.finalResult();
    }
    if (capture_row_images) {
        // The same visible top-N may have come from a larger match set.
        // Reusing a previous output must never reuse its stronger proof.
        var query_index: usize = 0;
        for (bindings.items) |binding| {
            if (binding.source.kind == .document) continue;
            const query = queries.items[query_index];
            query_index += 1;
            if (binding.source.order_by == null or !query.complete) continue;
            var order_hash = std.crypto.hash.sha2.Sha256.init(.{});
            order_hash.update("antfly-context-ordered-evidence-v1\x00");
            order_hash.update(&rendered.fingerprint);
            order_hash.update(&query.query_identity);
            order_hash.update(&query.membership);
            rendered.fingerprint = order_hash.finalResult();
        }
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-context-row-images-v1\x00");
        hash.update(&rendered.fingerprint);
        var captured = false;
        for (inputs.items) |input| {
            hash.update(&.{@intFromBool(input.row_digest != null)});
            if (input.row_digest) |digest| {
                hash.update(&digest);
                captured = true;
            }
        }
        if (captured) rendered.fingerprint = hash.finalResult();
    }
    const inherited_rows = audience.qualifiedRows();
    if (inherited_rows.len != 0) {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-context-inherited-rows-v1\x00");
        hash.update(&rendered.fingerprint);
        for (inherited_rows) |row| {
            for ([_][]const u8{ row.table_id, row.key }) |part| {
                var length: [8]u8 = undefined;
                std.mem.writeInt(u64, &length, part.len, .little);
                hash.update(&length);
                hash.update(part);
            }
            hash.update(&row.row_digest);
        }
        rendered.fingerprint = hash.finalResult();
    }
    if (statement_coverage) {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-context-statement-coverage-v1\x00");
        hash.update(&rendered.fingerprint);
        rendered.fingerprint = hash.finalResult();
    }
    const source_ids = if (record_audience and !audience.complete)
        try std.mem.concat(a, []const u8, &.{ inherited, &.{store.incomplete_inherited_audience} })
    else
        inherited;
    return .{
        .arena = arena,
        .rendered = rendered,
        .inputs = inputs.items,
        .queries = queries.items,
        .absent = absent.items,
        .frontier = frontier.items,
        .inherited_source_table_ids = source_ids,
        .inherited_audience_complete = audience.complete,
        .statement_coverage = statement_coverage,
        .inherited_rows = inherited_rows,
        .tuples = blk: {
            ctx.sortUniqueTuples(&tuples);
            break :blk tuples.items;
        },
        .snapshot = snapshot,
        .refresh_interval_ms = refresh_interval_ms,
    };
}

const InputAudience = struct {
    statement_inputs: ?std.crypto.hash.sha2.Sha256 = null,
    identities: std.StringArrayHashMapUnmanaged(void) = .empty,
    complete: bool = true,
    rows_complete: bool = true,
    rows: std.ArrayListUnmanaged(store.BoundSourceRow) = .empty,
    row_key_bytes: usize = 0,

    fn statementCoverage(self: *InputAudience, a: Allocator, reader: Reader, bindings: *const ctx.Bindings) !bool {
        var server = store.parseServerTableIdentity(reader.own_table_id) != null;
        for (bindings.items) |bound| {
            if (server) break;
            server = store.parseServerTableIdentity(bound.source.table_id) != null;
        }
        const active = server and try reader.statementAudienceReady(a);
        if (!active) {
            if (server and self.statement_inputs != null) return error.TableTopologyProtocolUpgradeRequired;
            for (self.identities.keys()) |id| if (store.StatementAudience.matches(id)) return error.TableTopologyProtocolUpgradeRequired;
        }
        return active;
    }

    fn beginStatement(self: *InputAudience, query_identity: store.Digest) void {
        if (self.statement_inputs == null) {
            self.statement_inputs = std.crypto.hash.sha2.Sha256.init(.{});
            self.statement_inputs.?.update("antfly-context-statement-evidence-v1\x00");
        }
        self.statement_inputs.?.update(&.{0});
        self.statement_inputs.?.update(&query_identity);
    }

    fn includeStatement(self: *InputAudience, key: []const u8, encoded: []const u8) void {
        self.statement_inputs.?.update(&.{1});
        for ([_][]const u8{ key, encoded }) |part| {
            var length: [8]u8 = undefined;
            std.mem.writeInt(u64, &length, part.len, .little);
            self.statement_inputs.?.update(&length);
            self.statement_inputs.?.update(part);
        }
    }

    fn includeCorpus(self: *InputAudience, a: Allocator, identity: []const u8) !void {
        self.rows_complete = false;
        if (store.parseServerTableIdentity(identity) == null) {
            self.complete = false;
            return;
        }
        if (!self.identities.contains(identity)) try self.identities.put(a, try a.dupe(u8, identity), {});
    }

    fn qualifiedRows(self: *InputAudience) []const store.BoundSourceRow {
        if (!self.complete or !self.rows_complete) return &.{};
        return store.canonicalizeBoundSourceRows(self.rows.items) orelse &.{};
    }

    fn include(self: *InputAudience, a: Allocator, capture: CapturedArtifactInputs) !void {
        self.complete = self.complete and capture.complete;
        for (capture.inherited_source_table_ids) |id| {
            if (store.StatementAudience.matches(id)) {
                try store.StatementAudience.validateIdentity(id);
                if (capture.inherited_rows != null) return error.InvalidDependencyState;
                self.rows_complete = false;
            } else if (store.parseServerTableIdentity(id) == null) return error.InvalidDependencyState;
            if (!self.identities.contains(id)) try self.identities.put(a, try a.dupe(u8, id), {});
        }
        if (!self.complete or !self.rows_complete) return;
        const rows = capture.inherited_rows orelse {
            self.rows_complete = false;
            return;
        };
        self.rows_complete = self.rows.items.len +| rows.len <= store.max_inherited_rows;
        for (rows) |row| self.row_key_bytes +|= row.key.len;
        self.rows_complete = self.rows_complete and self.row_key_bytes <= store.max_inherited_row_key_bytes;
        // The provider's capture belongs to the current row. Only bounded
        // lineage survives the row reset, including for discarded candidates.
        if (!self.rows_complete) return;
        try self.rows.ensureUnusedCapacity(a, rows.len);
        for (rows) |row| self.rows.appendAssumeCapacity(.{
            .table_id = try a.dupe(u8, row.table_id),
            .key = try a.dupe(u8, row.key),
            .row_digest = row.row_digest,
        });
    }
};

/// Parse a row and, when the source reads generated artifacts, attach them
/// under `_artifacts` so projections and predicates see one logical row.
fn logicalRow(work: *Workspace, a: Allocator, reader: Reader, source: *const ctx.Source, key: []const u8, raw: []const u8, statement_inputs: ?[]const u8) !std.json.Value {
    const audience = work.audience;
    var row = try ctx.readRow(a, source, raw);
    if (statement_inputs) |encoded| {
        if (row != .object) return error.InvalidDependencyState;
        const wire = @import("../context_host_wire.zig");
        const approved = try std.json.parseFromSliceLeaky(wire.ApprovedStatementInputs, a, encoded, .{});
        const values = try approved.capture.statementValues(a, source.artifact_names);
        try audience.include(work.keep, try approved.capture.resolved(a));
        audience.includeStatement(key, encoded);
        try row.object.put(a, "_artifacts", values);
        return row;
    }
    if (source.artifact_names.len == 0 or row != .object) return row;
    const values = if (reader.artifact_inputs_fn) |capture_fn| captured: {
        const capture = try capture_fn(reader.ptr, a, source.table_id, key, source.artifact_names);
        try audience.include(work.keep, capture);
        break :captured capture.values_json;
    } else legacy: {
        audience.complete = false;
        const artifacts_fn = reader.artifacts_fn orelse return error.ContextArtifactsUnavailable;
        break :legacy try artifacts_fn(reader.ptr, a, source.table_id, key, source.artifact_names);
    };
    try row.object.put(a, "_artifacts", try std.json.parseFromSliceLeaky(std.json.Value, a, values, .{}));
    return row;
}

/// The worst retained result stays at the root. Eviction releases its owned
/// bytes immediately, even on an ascending scan with a descending order.
const TopN = struct {
    const Candidate = struct {
        key_len: usize,
        order: ctx.OrderValue,
        row_digest: ?store.Digest,
        // One owned allocation for the canonical rank, key and projection.
        // An empty projection marks a byte-budget cutoff.
        bytes: []u8,

        fn key(self: Candidate) []const u8 {
            return self.bytes[self.order.json.len..][0..self.key_len];
        }

        fn projection(self: Candidate) []const u8 {
            return self.bytes[self.order.json.len + self.key_len ..];
        }

        fn memberBytes(self: Candidate) usize {
            return if (self.projection().len == 0) 0 else self.bytes.len - self.order.json.len;
        }

        fn worstFirst(descending: bool, l: Candidate, r: Candidate) std.math.Order {
            return r.order.compare(r.key(), l.order, l.key(), descending);
        }

        fn free(self: Candidate, alloc: Allocator) void {
            alloc.free(self.bytes);
        }
    };
    const Queue = std.PriorityQueue(Candidate, bool, Candidate.worstFirst);
    queue: Queue,
    bytes: u64 = 0,

    fn deinit(self: *TopN, alloc: Allocator) void {
        for (self.queue.items) |item| item.free(alloc);
        self.queue.deinit(alloc);
    }

    fn removeWorst(self: *TopN) Candidate {
        const item = self.queue.pop().?;
        self.bytes -= item.memberBytes();
        return item;
    }

    fn consider(self: *TopN, alloc: Allocator, tmp: Allocator, source: *const ctx.Source, key: []const u8, row: std.json.Value, row_digest: ?store.Digest) !void {
        const order = source.order_by.?;
        const value = ctx.resolveFieldPath(row, order.field) orelse std.json.Value.null;
        var encoded = std.ArrayListUnmanaged(u8).empty;
        // Compare numeric candidates without formatting and reparsing them.
        // Non-scalars tie by key, so their contents never enter the rank.
        var rank: ctx.OrderValue = switch (value) {
            .integer => |n| .{ .json = "", .number = @floatFromInt(n) },
            .float => |n| .{ .json = "", .number = n },
            else => blk: {
                switch (value) {
                    .object, .array => try encoded.appendSlice(tmp, "{}"),
                    else => try ctx.appendCanonicalValue(tmp, &encoded, value),
                }
                break :blk ctx.OrderValue.init(encoded.items);
            },
        };
        const full = self.queue.count() == source.max_documents;
        if (self.queue.peek()) |last| {
            if ((full or last.projection().len == 0) and rank.compare(key, last.order, last.key(), order.descending) != .lt) return;
        }
        if (encoded.items.len == 0) try ctx.appendCanonicalValue(tmp, &encoded, value);
        const rank_len = encoded.items.len;
        try ctx.appendProjection(tmp, &encoded, row, source.fields);
        rank.json = encoded.items[0..rank_len];
        if (key.len +| (encoded.items.len - rank_len) > source.max_bytes) {
            // This member cannot fit even by itself. Discard lower ranks
            // before storing just the cutoff, without copying its payload.
            while (self.queue.peek()) |last| {
                if (rank.compare(key, last.order, last.key(), order.descending) != .lt) break;
                self.removeWorst().free(alloc);
            }
            encoded.shrinkRetainingCapacity(rank_len);
        }
        {
            var owned: []u8 = if (self.queue.count() == source.max_documents) self.removeWorst().bytes else &.{};
            errdefer alloc.free(owned);
            owned = try alloc.realloc(owned, encoded.items.len + key.len);
            @memcpy(owned[0..rank_len], encoded.items[0..rank_len]);
            @memcpy(owned[rank_len..][0..key.len], key);
            @memcpy(owned[rank_len + key.len ..], encoded.items[rank_len..]);
            rank.json = owned[0..rank_len];
            const item = Candidate{ .key_len = key.len, .order = rank, .bytes = owned, .row_digest = row_digest };
            try self.queue.push(alloc, item);
            self.bytes += item.memberBytes();
        }
        // A provisional winner can overflow the byte budget and later be
        // displaced. Keep only the rank of the first non-fitting member.
        // Every worse result is irrelevant even if more candidates arrive.
        if (self.bytes > source.max_bytes) {
            var cutoff = self.removeWorst();
            while (self.bytes > source.max_bytes) {
                cutoff.free(alloc);
                cutoff = self.removeWorst();
            }
            errdefer cutoff.free(alloc);
            const end = cutoff.order.json.len;
            cutoff.bytes = try alloc.realloc(cutoff.bytes, end + cutoff.key_len);
            cutoff.order.json = cutoff.bytes[0..end];
            try self.queue.push(alloc, cutoff);
        }
    }

    fn finish(self: *TopN, work: *Workspace, bound: *const ctx.Bound, tuples: *std.ArrayListUnmanaged(ctx.SubscriptionTuple)) ![]ctx.ConsumedInput {
        const last = self.queue.peek();
        if (last != null and last.?.projection().len == 0) return error.ContextBudgetExceeded;
        if (bound.source.isLive()) {
            const full = self.queue.count() == bound.source.max_documents;
            const boundary = if (last) |item| try std.json.parseFromSliceLeaky(std.json.Value, work.scratch, item.order.json, .{}) else null;
            const residual = if (last) |item|
                try ctx.withBoundaryAlloc(work.keep, bound.residual, boundary, item.key(), full)
            else
                try work.keep.dupe(u8, bound.residual);
            const ordered_tuples = try ctx.orderedTuplesAlloc(work.scratch, bound, boundary, full);
            for (ordered_tuples) |t| try tuples.append(work.keep, .{ .spec = bound.spec, .tuple = t, .residual = residual });
        }
        const members = try work.scratch.alloc(ctx.ConsumedInput, self.queue.count());
        while (self.queue.pop()) |item| {
            defer item.free(work.alloc);
            const member = try work.scratch.dupe(u8, item.bytes[item.order.json.len..]);
            members[self.queue.count()] = .{ .row_digest = item.row_digest, .key = member[0..item.key_len], .projection = member[item.key_len..] };
        }
        return members;
    }
};

/// Bounded candidate scan with exact verification. Unordered results larger
/// than `max_documents` fail; ordered results keep the declared top-N and
/// record its boundary in the dependent's subscription value.
fn resolveQuery(work: *Workspace, reader: Reader, bound: *const ctx.Bound, limits: Limits, tuples: *std.ArrayListUnmanaged(ctx.SubscriptionTuple), exhaustive: *bool) ![]ctx.ConsumedInput {
    const source = bound.source;
    const a = work.scratch;
    const alloc = work.alloc;
    var top = TopN{ .queue = .initContext(if (source.order_by) |order| order.descending else false) };
    defer top.deinit(alloc);
    var members = std.ArrayListUnmanaged(ctx.ConsumedInput).empty;
    var bytes: u64 = 0;
    var key_ordered = false;
    var distinct_matches: usize = 0;
    if (!bound.unsatisfiable) {
        const filter = try queryEnvelopeAlloc(a, bound);
        const budget: u32 = if (source.hasResidual()) source.max_candidates else @max(limits.scan_floor, source.max_documents *| limits.scan_factor);
        var offset: u32 = 0;
        var after: []u8 = &.{};
        defer alloc.free(after);
        var seen = std.StringHashMapUnmanaged(void).empty;
        while (true) {
            if (limits.page_rows == 0) return error.ContextBudgetExceeded;
            const remaining = budget - offset;
            const limit = @min(limits.page_rows, remaining +| 1);
            const by_key = reader.scan_fn != null and (offset == 0 or after.len != 0);
            var page = if (by_key)
                try reader.scan_fn.?(reader.ptr, alloc, source.table_id, filter, after, limit)
            else
                try reader.query_fn(reader.ptr, alloc, source.table_id, filter, offset, limit);
            defer page.deinit(alloc);
            if (page.statement_audience != null) return error.InvalidDependencyState;
            // Never switch ordering midway, e.g. if the index disappears.
            if (reader.scan_fn != null and offset != 0 and by_key != (page.indexed_rows == null))
                return error.ContextSourceUnstable;
            // The extra row only proves overflow, even on an exhausted page.
            const consumed = page.indexed_rows orelse page.rows.len;
            if (consumed < page.rows.len) return error.ContextSourceUnstable;
            if (consumed > remaining) return error.ContextBudgetExceeded;
            // A scan's previous key suffices for exact deduplication. Keep
            // a set only for offset readers, which can repeat arbitrary hits.
            key_ordered = by_key and page.indexed_rows == null;
            var previous: ?[]const u8 = if (after.len == 0) null else after;
            for (page.rows) |row| {
                if (row.statement_artifact_inputs_json != null) return error.InvalidDependencyState;
                if (key_ordered) {
                    if (previous) |prev| switch (std.mem.order(u8, prev, row.key)) {
                        .lt => {},
                        .eq => continue,
                        .gt => return error.ContextSourceUnstable,
                    };
                    previous = row.key;
                } else if (seen.contains(row.key)) continue;
                const tmp = work.nextRow();
                const parsed = try logicalRow(work, tmp, reader, source, row.key, row.value, null);
                if (!try ctx.rowMatchesKeyed(tmp, bound, row.key, parsed, reader.row_filter)) continue;
                const key = if (key_ordered and source.order_by != null) row.key else try a.dupe(u8, row.key);
                if (!key_ordered) try seen.put(a, key, {});
                distinct_matches += 1;
                if (source.order_by != null) {
                    try top.consider(alloc, tmp, source, key, parsed, row.lineageDigest(work.capture_row_images));
                } else {
                    if (members.items.len == source.max_documents) return error.ContextBudgetExceeded;
                    const member = ctx.ConsumedInput{ .key = key, .projection = try ctx.projectAlloc(a, parsed, source.fields), .row_digest = row.lineageDigest(work.capture_row_images) };
                    try accountMember(&bytes, source.max_bytes, member);
                    try members.append(a, member);
                }
            }
            offset += @intCast(consumed);
            if (page.exhausted) break;
            if (consumed == 0) return error.ContextSourceUnstable;
            if (key_ordered) {
                const last = &page.rows[page.rows.len - 1];
                if (!std.mem.lessThan(u8, after, last.key)) return error.ContextSourceUnstable;
                alloc.free(after);
                after = last.key;
                last.key = &.{};
            }
        }
        // Key scans deduplicate by cursor without populating seen. Count
        // distinct matches before heap eviction for both reader types.
        if (source.order_by != null) exhaustive.* = distinct_matches == top.queue.count();
    }
    if (source.order_by != null) return top.finish(work, bound, tuples);
    if (key_ordered) return members.items;
    std.mem.sort(ctx.ConsumedInput, members.items, {}, struct {
        fn lt(_: void, l: ctx.ConsumedInput, r: ctx.ConsumedInput) bool {
            return std.mem.lessThan(u8, l.key, r.key);
        }
    }.lt);
    return members.items;
}

/// A lower bound while collecting results. Rendering checks the exact JSON
/// length including quoting, delimiters and the per-source envelope.
fn accountMember(bytes: *u64, max: u64, member: ctx.ConsumedInput) !void {
    bytes.* +|= member.key.len +| member.projection.len +| member.extra.len;
    if (bytes.* > max) return error.ContextBudgetExceeded;
}

/// Bounded breadth-first traversal over direct edges. Every node whose
/// adjacency was read subscribes to its graph tuple; every reached member
/// subscribes to its document tuple (so its projection and creation count).
fn resolveGraph(work: *Workspace, reader: Reader, bound: *const ctx.Bound, tuples: *std.ArrayListUnmanaged(ctx.SubscriptionTuple)) ![]ctx.ConsumedInput {
    const source = bound.source;
    const a = work.scratch;
    const alloc = work.alloc;
    const g = source.graph;
    const start = bound.start orelse return &.{};
    if (g.include_generated) work.audience.complete = false;
    const edges_fn = reader.edges_fn orelse return error.ContextGraphUnavailable;
    const Visit = struct { key: []const u8, depth: u8, edge_type: []const u8, outgoing: bool };
    var visited = std.StringArrayHashMapUnmanaged(Visit).empty;
    try visited.put(a, start, .{ .key = start, .depth = 0, .edge_type = "", .outgoing = true });
    var frontier = std.ArrayListUnmanaged([]const u8).empty;
    try frontier.append(a, start);
    var depth: u8 = 0;
    while (depth < g.depth and frontier.items.len != 0) : (depth += 1) {
        var next = std.ArrayListUnmanaged([]const u8).empty;
        std.mem.sort([]const u8, frontier.items, {}, struct {
            fn lt(_: void, l: []const u8, r: []const u8) bool {
                return std.mem.lessThan(u8, l, r);
            }
        }.lt);
        for (frontier.items) |node| {
            if (source.isLive()) try tuples.append(work.keep, .{ .spec = bound.spec, .tuple = ctx.graphTuple(bound.spec, node) });
            const edges = try edges_fn(reader.ptr, alloc, source.table_id, g.graph_index, node, g.edge_types, g.direction, .{ .limit = g.max_fanout + 1, .include_generated = g.include_generated });
            defer freeEdges(alloc, edges);
            if (edges.len > g.max_fanout) return error.ContextBudgetExceeded;
            for (edges) |edge| {
                if (visited.contains(edge.neighbor)) continue;
                const key = try a.dupe(u8, edge.neighbor);
                try visited.put(a, key, .{ .key = key, .depth = depth + 1, .edge_type = try a.dupe(u8, edge.edge_type), .outgoing = edge.outgoing });
                try next.append(a, key);
                if (visited.count() - 1 > source.max_documents) return error.ContextBudgetExceeded;
            }
        }
        frontier = next;
    }
    var members = std.ArrayListUnmanaged(ctx.ConsumedInput).empty;
    var order = std.ArrayListUnmanaged(Visit).empty;
    for (visited.values()[1..]) |v| try order.append(a, v);
    std.mem.sort(Visit, order.items, {}, struct {
        fn lt(_: void, l: Visit, r: Visit) bool {
            if (l.depth != r.depth) return l.depth < r.depth;
            return std.mem.lessThan(u8, l.key, r.key);
        }
    }.lt);
    const filtered = source.conjuncts.len != 0 or source.tree.len != 0;
    var bytes: u64 = 0;
    for (order.items) |v| {
        // Every reached row is watched, members or not: a filtered-out row
        // that starts matching (or a member that stops) invalidates too.
        if (source.isLive()) try tuples.append(work.keep, .{ .spec = bound.spec, .tuple = ctx.documentTuple(bound.spec, v.key) });
        const row_alloc = work.nextRow();
        const raw = try reader.lookup_fn(reader.ptr, row_alloc, source.table_id, v.key);
        const row: ?std.json.Value = if (raw) |doc| try logicalRow(work, row_alloc, reader, source, v.key, doc, null) else null;
        if (filtered) {
            const candidate = row orelse continue;
            if (!try ctx.filterMatches(row_alloc, bound, v.key, candidate, reader.row_filter)) continue;
        }
        const projection = if (row) |value| try ctx.projectAlloc(a, value, source.fields) else "null";
        var extra = std.ArrayListUnmanaged(u8).empty;
        try extra.print(a, "\"depth\":{d},\"edge_type\":", .{v.depth});
        try ctx.appendJsonString(a, &extra, v.edge_type);
        try extra.appendSlice(a, if (v.outgoing) ",\"direction\":\"out\"" else ",\"direction\":\"in\"");
        const member = ctx.ConsumedInput{
            .key = v.key,
            .projection = projection,
            .extra = extra.items,
            .row_digest = if (work.capture_row_images and raw != null) store.sourceRowDigest(raw.?) else null,
        };
        try accountMember(&bytes, source.max_bytes, member);
        try members.append(a, member);
    }
    return members.items;
}

/// Ranked snapshot retrieval in rank order.
fn resolveSearch(work: *Workspace, reader: Reader, bound: *const ctx.Bound, attest: bool) ![]ctx.ConsumedInput {
    const source = bound.source;
    const a = work.scratch;
    const alloc = work.alloc;
    const audience = work.audience;
    if (bound.unsatisfiable) {
        audience.complete = false;
        return &.{};
    }
    const s = source.search;
    const identity = reader.identity(source.table_id);
    const statement_inputs = try ctx.requiresStatementEvidence(alloc, bound.search_request, .{
        .names = source.artifact_names,
        .fields = source.fields,
        .table_id = identity,
    });
    if (statement_inputs) {
        if (store.parseServerTableIdentity(identity) == null or
            (reader.artifact_inputs_ready_fn != null and reader.artifact_inputs_fn == null)) return error.ContextArtifactsUnavailable;
        audience.beginStatement(bound.query_identity);
    }
    var page = if (s.request.len != 0) blk: {
        const request_fn = reader.request_fn orelse return error.ContextSearchUnavailable;
        break :blk try request_fn(reader.ptr, alloc, source.table_id, bound.search_request, s.k);
    } else blk: {
        const search_fn = reader.search_fn orelse return error.ContextSearchUnavailable;
        break :blk try search_fn(reader.ptr, alloc, source.table_id, .{ .text = bound.search_text, .text_field = s.text_field, .vector = bound.query_vector, .vector_index = s.vector_index, .k = s.k });
    };
    defer page.deinit(alloc);
    const statement = try @import("../context_host_wire.zig").checkStatementPage(alloc, identity, if (s.request.len != 0) bound.search_request else "", s.k, page);
    if (statement) {
        if (page.indexed_rows != null) return error.InvalidDependencyState;
        if (!statement_inputs) audience.beginStatement(bound.query_identity);
        audience.rows_complete = false;
        if (page.statement_audience) |id| {
            try audience.includeCorpus(work.keep, identity);
            if (!audience.identities.contains(id)) try audience.identities.put(work.keep, try work.keep.dupe(u8, id), {});
        } else audience.complete = false;
        // Authorized generated inputs may be used for this prompt, but
        // statement evidence only qualifies primary-only output for release.
        if (source.artifact_names.len != 0 or (reader.artifact_inputs_ready_fn != null and !attest))
            audience.complete = false;
    } else if (attest and page.ranked_producer_audience != null) {
        const proof = page.ranked_producer_audience.?;
        if (page.ranked_primary_table_id != null or proof.corpus == 0 or proof.sources.len == 0 or
            store.parseServerTableIdentity(identity) != proof.corpus) return error.InvalidDependencyState;
        try audience.includeCorpus(work.keep, identity);
        var buf: [store.max_server_table_identity_len]u8 = undefined;
        for (proof.sources) |id| {
            if (id == 0) return error.InvalidDependencyState;
            try audience.includeCorpus(work.keep, store.formatServerTableIdentity(&buf, id));
        }
    } else if (attest and page.ranked_primary_table_id != null and
        page.ranked_primary_table_id.? != 0 and store.parseServerTableIdentity(identity) == page.ranked_primary_table_id)
    {
        // Include the corpus in the generation fingerprint and durable audience.
        // A top-k page can never prove membership for a filtered reader.
        try audience.includeCorpus(work.keep, identity);
    } else {
        audience.complete = false;
    }
    var evidence_bytes: usize = 0;
    for (page.rows) |row| try @import("../context_host_wire.zig").checkStatementRow(row, statement_inputs, &evidence_bytes);
    var bytes: u64 = 0;
    const members = try a.alloc(ctx.ConsumedInput, @min(page.rows.len, s.k));
    for (page.rows[0..members.len], members, 0..) |row, *member, rank| {
        const parsed = try logicalRow(work, work.nextRow(), reader, source, row.key, row.value, row.statement_artifact_inputs_json);
        member.* = .{
            .row_digest = if (statement and source.artifact_names.len == 0) null else row.lineageDigest(work.capture_row_images),
            .key = try a.dupe(u8, row.key),
            .projection = try ctx.projectAlloc(a, parsed, source.fields),
            .extra = try std.fmt.allocPrint(a, "\"rank\":{d}", .{rank + 1}),
        };
        try accountMember(&bytes, source.max_bytes, member.*);
    }
    return members;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

/// In-memory multi-table reader used by tests (and by embedded hosts' tests).
pub const MemoryTables = struct {
    alloc: Allocator,
    /// table_id -> sorted rows
    tables: std.StringArrayHashMapUnmanaged(std.ArrayListUnmanaged(Row)) = .empty,
    queries: usize = 0,
    /// Last bound `QueryRequest` received (owned).
    last_request: ?[]u8 = null,

    pub fn deinit(self: *MemoryTables) void {
        if (self.last_request) |r| self.alloc.free(r);
        for (self.tables.values()) |*rows| {
            for (rows.items) |row| {
                self.alloc.free(row.key);
                self.alloc.free(row.value);
            }
            rows.deinit(self.alloc);
        }
        for (self.tables.keys()) |k| self.alloc.free(k);
        self.tables.deinit(self.alloc);
    }

    pub fn put(self: *MemoryTables, table: []const u8, key: []const u8, value: ?[]const u8) !void {
        const slot = try self.tables.getOrPut(self.alloc, table);
        if (!slot.found_existing) {
            slot.key_ptr.* = try self.alloc.dupe(u8, table);
            slot.value_ptr.* = .empty;
        }
        const rows = slot.value_ptr;
        for (rows.items, 0..) |row, i| if (std.mem.eql(u8, row.key, key)) {
            self.alloc.free(row.value);
            if (value) |v| {
                rows.items[i].value = try self.alloc.dupe(u8, v);
            } else {
                self.alloc.free(row.key);
                _ = rows.orderedRemove(i);
            }
            return;
        };
        const v = value orelse return;
        var at: usize = 0;
        while (at < rows.items.len and std.mem.lessThan(u8, rows.items[at].key, key)) at += 1;
        try rows.insert(self.alloc, at, .{ .key = try self.alloc.dupe(u8, key), .value = try self.alloc.dupe(u8, v) });
    }

    pub fn reader(self: *MemoryTables, own: []const u8) Reader {
        return .{ .ptr = self, .own_table_id = own, .lookup_fn = lookup, .query_fn = query, .frontier_fn = frontier, .edges_fn = edges, .search_fn = search, .artifacts_fn = artifacts, .request_fn = request };
    }

    /// Edges are rows of table "edges:<graph_index>" keyed "<source>|<type>|<target>".
    fn edges(p: *anyopaque, alloc: Allocator, _: []const u8, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: ctx.GraphSpec.Direction, options: EdgeOptions) anyerror![]Edge {
        const limit = options.limit;
        const self: *MemoryTables = @ptrCast(@alignCast(p));
        var name_buf: [128]u8 = undefined;
        const table = try std.fmt.bufPrint(&name_buf, "edges:{s}", .{graph_index});
        var out = std.ArrayListUnmanaged(Edge).empty;
        errdefer {
            for (out.items) |e| {
                alloc.free(e.edge_type);
                alloc.free(e.neighbor);
            }
            out.deinit(alloc);
        }
        const rows = self.rowsFor(table) orelse return out.toOwnedSlice(alloc);
        for (rows.items) |row| {
            var parts = std.mem.splitScalar(u8, row.key, '|');
            const src = parts.next().?;
            const typ = parts.next().?;
            const dst = parts.next().?;
            if (types.len != 0) {
                var ok = false;
                for (types) |t| if (std.mem.eql(u8, t, typ)) {
                    ok = true;
                };
                if (!ok) continue;
            }
            const out_match = direction != .in and std.mem.eql(u8, src, node);
            const in_match = direction != .out and std.mem.eql(u8, dst, node);
            if (!out_match and !in_match) continue;
            if (out.items.len >= limit) break;
            try out.append(alloc, .{ .edge_type = try alloc.dupe(u8, typ), .neighbor = try alloc.dupe(u8, if (out_match) dst else src), .outgoing = out_match });
        }
        return out.toOwnedSlice(alloc);
    }

    /// Artifacts are rows of table "artifacts" keyed "<doc>|<name>".
    fn artifacts(p: *anyopaque, alloc: Allocator, _: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 {
        const self: *MemoryTables = @ptrCast(@alignCast(p));
        var out = std.ArrayListUnmanaged(u8).empty;
        errdefer out.deinit(alloc);
        try out.append(alloc, '{');
        for (names, 0..) |name, i| {
            if (i != 0) try out.append(alloc, ',');
            try ctx.appendJsonString(alloc, &out, name);
            try out.append(alloc, ':');
            var buf: [256]u8 = undefined;
            const id = try std.fmt.bufPrint(&buf, "{s}|{s}", .{ key, name });
            var value: []const u8 = "null";
            if (self.rowsFor("artifacts")) |rows| for (rows.items) |row| if (std.mem.eql(u8, row.key, id)) {
                value = row.value;
            };
            try out.appendSlice(alloc, value);
        }
        try out.append(alloc, '}');
        return out.toOwnedSlice(alloc);
    }

    /// Toy relevance: rows whose text field contains the query, by key.
    fn search(p: *anyopaque, alloc: Allocator, table_id: []const u8, q: SearchQuery) anyerror!Page {
        const self: *MemoryTables = @ptrCast(@alignCast(p));
        var out = std.ArrayListUnmanaged(Row).empty;
        errdefer out.deinit(alloc);
        const rows = self.rowsFor(if (table_id.len == 0) "own" else table_id) orelse return .{ .rows = &.{}, .exhausted = true };
        for (rows.items) |row| {
            if (q.text.len != 0 and std.mem.indexOf(u8, row.value, q.text) == null) continue;
            try out.append(alloc, .{ .key = try alloc.dupe(u8, row.key), .value = try alloc.dupe(u8, row.value) });
        }
        return .{ .rows = try out.toOwnedSlice(alloc), .exhausted = true };
    }

    /// Stand-in query engine: rows containing `semantic_search`, up to `k`.
    fn request(p: *anyopaque, alloc: Allocator, table_id: []const u8, request_json: []const u8, k: u32) anyerror!Page {
        const self: *MemoryTables = @ptrCast(@alignCast(p));
        if (self.last_request) |r| self.alloc.free(r);
        self.last_request = try self.alloc.dupe(u8, request_json);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, request_json, .{});
        defer parsed.deinit();
        const text = parsed.value.object.get("semantic_search").?.string;
        var out = std.ArrayListUnmanaged(Row).empty;
        errdefer out.deinit(alloc);
        const rows = self.rowsFor(if (table_id.len == 0) "own" else table_id) orelse return .{ .rows = &.{}, .exhausted = true };
        for (rows.items) |row| {
            if (out.items.len >= k) break;
            if (std.mem.indexOf(u8, row.value, text) == null) continue;
            try out.append(alloc, .{ .key = try alloc.dupe(u8, row.key), .value = try alloc.dupe(u8, row.value) });
        }
        return .{ .rows = try out.toOwnedSlice(alloc), .exhausted = true };
    }

    fn rowsFor(self: *MemoryTables, table_id: []const u8) ?*std.ArrayListUnmanaged(Row) {
        return self.tables.getPtr(table_id);
    }

    fn lookup(p: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8) anyerror!?[]u8 {
        const self: *MemoryTables = @ptrCast(@alignCast(p));
        const rows = self.rowsFor(if (table_id.len == 0) "own" else table_id) orelse return null;
        for (rows.items) |row| if (std.mem.eql(u8, row.key, key)) return try alloc.dupe(u8, row.value);
        return null;
    }

    /// Unindexed prefilter: returns every row (worst-case recall-safe host).
    fn query(p: *anyopaque, alloc: Allocator, table_id: []const u8, _: []const u8, offset: u32, limit: u32) anyerror!Page {
        const self: *MemoryTables = @ptrCast(@alignCast(p));
        self.queries += 1;
        const rows = self.rowsFor(if (table_id.len == 0) "own" else table_id) orelse return .{ .rows = &.{}, .exhausted = true };
        const start = @min(offset, rows.items.len);
        const end = @min(rows.items.len, start + limit);
        const out = try alloc.alloc(Row, end - start);
        var filled: usize = 0;
        errdefer {
            for (out[0..filled]) |row| {
                alloc.free(row.key);
                alloc.free(row.value);
            }
            alloc.free(out);
        }
        for (rows.items[start..end], out) |row, *o| {
            const key = try alloc.dupe(u8, row.key);
            errdefer alloc.free(key);
            o.* = .{ .key = key, .value = try alloc.dupe(u8, row.value) };
            filled += 1;
        }
        return .{ .rows = out, .exhausted = end == rows.items.len };
    }

    fn frontier(_: *anyopaque, alloc: Allocator, table_id: []const u8) anyerror![]u8 {
        return std.fmt.allocPrint(alloc, "pos:{s}", .{table_id});
    }
};

const issue_sources =
    \\{"organization":{"document":{"table":"organizations","key_from":"/organization_id"},"fields":["voice","guidance"],"required":true},
    \\ "policies":{"query":{"table":"policies","filter_query":{"conjuncts":[
    \\   {"field":"tenant_id","term":{"$source":"/tenant_id"}},{"field":"organization_id","term":{"$source":"/organization_id"}},
    \\   {"field":"locale","term":{"$source":"/locale"}},{"field":"status","term":"approved"}]}},
    \\   "fields":["policy_id","revision","payload"],"max_documents":3}}
;

fn testConfig(alloc: Allocator) !ctx.Config {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), issue_sources, .{});
    const Resolve = struct {
        fn resolve(_: *anyopaque, a: Allocator, table: []const u8) anyerror!?[]u8 {
            return try std.fmt.allocPrint(a, "id-{s}", .{table});
        }
    };
    var dummy: u8 = 0;
    const stored = try ctx.canonicalFromPublicAlloc(alloc, value, null, .{ .ptr = &dummy, .resolve_fn = Resolve.resolve }, null);
    defer alloc.free(stored);
    return ctx.parseStoredJson(alloc, stored);
}

fn bindJson(alloc: Allocator, config: *const ctx.Config, raw: []const u8) !ctx.Bindings {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const doc = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), raw, .{});
    return ctx.bindAlloc(alloc, config, doc);
}

test "resolution renders the issue example and records lineage and frontier vector" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    try tables.put("id-organizations", "org-1", "{\"voice\":\"warm\",\"guidance\":\"be brief\",\"logo\":\"x\"}");
    try tables.put("id-policies", "p-2", "{\"policy_id\":\"p-2\",\"revision\":2,\"payload\":\"b\",\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"approved\"}");
    try tables.put("id-policies", "p-1", "{\"policy_id\":\"p-1\",\"revision\":1,\"payload\":\"a\",\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"approved\"}");
    try tables.put("id-policies", "p-3", "{\"policy_id\":\"p-3\",\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"draft\"}");
    try tables.put("id-policies", "p-4", "{\"policy_id\":\"p-4\",\"tenant_id\":\"t2\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"approved\"}");
    var config = try testConfig(alloc);
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\"}");
    defer bindings.deinit();
    var resolution = try resolveAlloc(alloc, tables.reader("id-docs"), &bindings, .{ .page_rows = 2 });
    defer resolution.deinit(alloc);
    try testing.expectEqualStrings(
        "{\"organization\":{\"key\":\"org-1\",\"value\":{\"guidance\":\"be brief\",\"voice\":\"warm\"}},\"policies\":{\"count\":2,\"members\":[{\"key\":\"p-1\",\"value\":{\"payload\":\"a\",\"policy_id\":\"p-1\",\"revision\":1}},{\"key\":\"p-2\",\"value\":{\"payload\":\"b\",\"policy_id\":\"p-2\",\"revision\":2}}]}}",
        resolution.rendered.json,
    );
    try testing.expectEqual(@as(usize, 3), resolution.inputs.len);
    try testing.expectEqual(@as(usize, 1), resolution.queries.len);
    try testing.expectEqual(@as(u32, 2), resolution.queries[0].member_count);
    try testing.expectEqualStrings("{\"id-organizations\":\"pos:id-organizations\",\"id-policies\":\"pos:id-policies\"}", resolution.frontier);

    // Equivalent inputs in a different storage order fingerprint identically.
    var shuffled = MemoryTables{ .alloc = alloc };
    defer shuffled.deinit();
    for ([_][]const u8{ "p-4", "p-3", "p-2", "p-1" }) |key| {
        for (tables.tables.getPtr("id-policies").?.items) |row| if (std.mem.eql(u8, row.key, key)) try shuffled.put("id-policies", key, row.value);
    }
    try shuffled.put("id-organizations", "org-1", "{\"guidance\":\"be brief\",\"voice\":\"warm\",\"logo\":\"y\"}");
    var again = try resolveAlloc(alloc, shuffled.reader("id-docs"), &bindings, .{});
    defer again.deinit(alloc);
    try testing.expectEqualSlices(u8, &resolution.rendered.fingerprint, &again.rendered.fingerprint);
}

test "statement audience cannot enter through a native scan, ranking or another hydration table" {
    const a = testing.allocator;
    const Fixture = struct {
        fn query(_: *anyopaque, alloc: Allocator, _: []const u8, _: []const u8, _: u32, _: u32) anyerror!Page {
            return .{ .rows = &.{}, .exhausted = true, .statement_audience = try (store.StatementAudience{ .source_id = 10, .sql_table_id = 20 }).encode(alloc) };
        }
        fn request(ptr: *anyopaque, alloc: Allocator, table: []const u8, raw: []const u8, k: u32) anyerror!Page {
            return query(ptr, alloc, table, raw, 0, k);
        }
    };
    var tables: MemoryTables = .{ .alloc = a };
    defer tables.deinit();
    for ([_][]const u8{
        "{\"s\":{\"query\":{\"filter_query\":{\"field\":\"org\",\"term\":\"team\"}},\"fields\":[\"title\"]}}",
        "{\"s\":{\"query\":{\"semantic_search\":\"team\",\"limit\":1},\"fields\":[\"title\"]}}",
        "{\"s\":{\"query\":{\"sql\":{\"statement\":\"SELECT _id FROM members\"},\"limit\":1},\"fields\":[\"title\"]}}",
    }, 0..) |json, i| {
        var config = try ctx.parsePublicJson(a, json, "");
        defer config.deinit();
        var bindings = try ctx.bindAlloc(a, &config, .{ .object = .empty });
        defer bindings.deinit();
        var reader = tables.reader(if (i == 2) "srv:11" else "srv:10");
        reader.query_fn = Fixture.query;
        reader.request_fn = Fixture.request;
        try testing.expectError(error.InvalidDependencyState, resolveAlloc(a, reader, &bindings, .{}));
    }
}

test "statement audience propagates through inherited captures without row authority" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const id = try (store.StatementAudience{ .source_id = 10, .sql_table_id = 20 }).encode(a);
    const wire = @import("../context_host_wire.zig");
    var capture: wire.CapturedArtifactRowEvidence = .{
        .capture = .{ .values_json = "{}", .inherited_source_table_ids = &.{ "srv:10", id }, .complete = true },
        .rows = null,
    };
    var audience: InputAudience = .{};
    try audience.include(a, try capture.resolved(a));
    try testing.expect(audience.complete and !audience.rows_complete and audience.qualifiedRows().len == 0);
    try testing.expect(audience.identities.contains("srv:10") and audience.identities.contains(id));
    const ordinary: store.BoundSourceRow = .{ .table_id = "srv:10", .key = "doc", .row_digest = @splat(3) };
    capture.rows = &.{wire.CapturedArtifactRowEvidence.Row.fromBound(ordinary)};
    try testing.expectError(error.InvalidDependencyState, capture.resolved(a));
    var native = capture.capture.resolved();
    native.inherited_rows = &.{ordinary};
    try testing.expectError(error.InvalidDependencyState, audience.include(a, native));
    capture.rows = null;
    capture.capture.inherited_source_table_ids = &.{"statement:v2:invalid"};
    try testing.expectError(error.InvalidDependencyState, capture.resolved(a));
    try testing.expectError(error.InvalidDependencyState, audience.include(a, capture.capture.resolved()));
}

test "statement coverage changes the generation of identical ordinary server inputs only after activation" {
    const a = testing.allocator;
    const Ready = struct {
        fn failing(comptime cause: anyerror) *const fn (*anyopaque, Allocator) anyerror!bool {
            return struct {
                fn check(_: *anyopaque, _: Allocator) anyerror!bool {
                    return cause;
                }
            }.check;
        }
        fn enabled(_: *anyopaque, _: Allocator) !bool {
            return true;
        }
        fn disabled(_: *anyopaque, _: Allocator) !bool {
            return false;
        }
    };
    var tables = MemoryTables{ .alloc = a };
    defer tables.deinit();
    try tables.put("own", "p1", "{\"title\":\"visible\"}");
    var config = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"key_from":"/ref"},"fields":["title"]}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(a, &config, "{\"ref\":\"p1\"}");
    defer bindings.deinit();
    var reader = tables.reader("srv:20");
    reader.statement_audience_ready_fn = Ready.disabled;
    var original = try resolveAlloc(a, reader, &bindings, .{});
    defer original.deinit(a);
    try testing.expect(!original.statement_coverage);
    inline for (.{ error.ReadUnavailable, error.StorageReadTemporarilyUnavailable }) |err| {
        reader.statement_audience_ready_fn = Ready.failing(err);
        try testing.expectError(error.ContextDependencyNotOwner, resolveAlloc(a, reader, &bindings, .{}));
    }
    reader.statement_audience_ready_fn = Ready.enabled;
    var covered = try resolveAlloc(a, reader, &bindings, .{});
    defer covered.deinit(a);
    try testing.expect(covered.statement_coverage);
    try testing.expectEqual(@as(usize, 1), covered.inputs.len);
    try testing.expectEqualStrings(original.rendered.json, covered.rendered.json);
    try testing.expect(!std.meta.eql(original.rendered.fingerprint, covered.rendered.fingerprint));
    inline for (.{ error.RowPolicyDenied, error.StoredDestinationAuthorizationRevoked, error.Canceled, error.DeadlineExceeded }) |err| {
        reader.statement_audience_ready_fn = Ready.failing(err);
        try testing.expectError(err, reader.statementAudienceReady(a));
    }
    reader.own_table_id = "local";
    var isolated = try resolveAlloc(a, reader, &bindings, .{});
    defer isolated.deinit(a);
    try testing.expect(!isolated.statement_coverage);
}

test "resolution binds inherited source identity changes even for identical generated values" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    try tables.put("srv:20", "p1", "{}");
    try tables.put("artifacts", "p1|summary", "\"same bytes\"");
    var config = try ctx.parsePublicJson(alloc,
        \\{"peer":{"document":{"table":"upstream","key_from":"/ref"},"fields":["_artifacts.summary"]}}
    , "");
    defer config.deinit();
    @constCast(&config.sources[0]).table_id = "srv:20";
    var bindings = try bindJson(alloc, &config, "{\"ref\":\"p1\"}");
    defer bindings.deinit();
    const Capture = struct {
        fn ready(ptr: *anyopaque, a: Allocator) anyerror!bool {
            const raw = (try MemoryTables.lookup(ptr, a, "capture", "availability")) orelse return false;
            defer a.free(raw);
            if (std.mem.eql(u8, raw, "ready")) return true;
            return error.ContextArtifactsUnavailable;
        }
        fn read(ptr: *anyopaque, a: Allocator, _: []const u8, key: []const u8, _: []const []const u8) anyerror!CapturedArtifactInputs {
            const raw = (try MemoryTables.lookup(ptr, a, "capture", key)) orelse return error.TestUnexpectedResult;
            defer a.free(raw);
            return std.json.parseFromSliceLeaky(CapturedArtifactInputs, a, raw, .{ .allocate = .alloc_always });
        }
    };
    var reader = tables.reader("srv:50");
    reader.artifact_inputs_fn = Capture.read;
    reader.artifact_inputs_ready_fn = Capture.ready;
    var legacy = try resolveAlloc(alloc, reader, &bindings, .{});
    defer legacy.deinit(alloc);
    try testing.expect(!legacy.inherited_audience_complete);
    try testing.expectEqual(@as(usize, 0), legacy.inherited_source_table_ids.len);

    try tables.put("capture", "availability", "ready");
    try tables.put("capture", "p1",
        \\{"values_json":"{\"summary\":\"same bytes\"}","inherited_source_table_ids":["srv:31","srv:10","srv:31"],"complete":true}
    );
    var first = try resolveAlloc(alloc, reader, &bindings, .{});
    defer first.deinit(alloc);
    try testing.expect(first.inherited_audience_complete);
    try testing.expectEqualDeep(@as([]const []const u8, &.{ "srv:10", "srv:31" }), first.inherited_source_table_ids);
    try testing.expectEqualStrings("{\"srv:20\":\"pos:srv:20\"}", first.frontier);
    try testing.expectEqualStrings(legacy.rendered.json, first.rendered.json);

    try tables.put("capture", "p1",
        \\{"values_json":"{\"summary\":\"same bytes\"}","inherited_source_table_ids":["srv:42"],"complete":true}
    );
    var replacement = try resolveAlloc(alloc, reader, &bindings, .{});
    defer replacement.deinit(alloc);
    try testing.expectEqualStrings(first.rendered.json, replacement.rendered.json);
    try testing.expect(!std.mem.eql(u8, &first.rendered.fingerprint, &replacement.rendered.fingerprint));
    try testing.expect(replacement.inherited_audience_complete);
    try testing.expectEqualDeep(@as([]const []const u8, &.{"srv:42"}), replacement.inherited_source_table_ids);

    try tables.put("capture", "p1",
        \\{"values_json":"{\"summary\":\"same bytes\"}","inherited_source_table_ids":["srv:42"],"complete":false}
    );
    var unqualified = try resolveAlloc(alloc, reader, &bindings, .{});
    defer unqualified.deinit(alloc);
    try testing.expectEqualStrings(replacement.rendered.json, unqualified.rendered.json);
    try testing.expect(!std.mem.eql(u8, &replacement.rendered.fingerprint, &unqualified.rendered.fingerprint));
    try testing.expect(!unqualified.inherited_audience_complete);
    try testing.expectEqualDeep(@as([]const []const u8, &.{ "srv:42", store.incomplete_inherited_audience }), unqualified.inherited_source_table_ids);
    const marker = try (store.StatementAudience{ .source_id = 20, .sql_table_id = 77 }).encode(alloc);
    defer alloc.free(marker);
    const marked = try std.json.Stringify.valueAlloc(alloc, CapturedArtifactInputs{
        .values_json = "{\"summary\":\"same bytes\"}",
        .inherited_source_table_ids = &.{ "srv:20", marker },
        .complete = true,
    }, .{});
    defer alloc.free(marked);
    try tables.put("capture", "p1", marked);
    try testing.expectError(error.TableTopologyProtocolUpgradeRequired, resolveAlloc(alloc, reader, &bindings, .{}));
    reader.statement_audience_ready_fn = Capture.ready;
    var qualified = try resolveAlloc(alloc, reader, &bindings, .{});
    defer qualified.deinit(alloc);
    try testing.expect(qualified.statement_coverage);
    try testing.expectEqualStrings(marker, qualified.inherited_source_table_ids[1]);
    try tables.put("capture", "availability", "unavailable");
    try testing.expectError(error.ContextArtifactsUnavailable, resolveAlloc(alloc, reader, &bindings, .{}));
}

test "context audience owns inherited row evidence after candidate scratch reuse" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var audience: InputAudience = .{};
    var table = "srv:10".*;
    var key = "item:1".*;
    try audience.include(arena.allocator(), .{
        .values_json = "{}",
        .complete = true,
        .inherited_source_table_ids = &.{&table},
        .inherited_rows = &.{.{ .table_id = &table, .key = &key, .row_digest = @splat(1) }},
    });
    @memset(&table, 0);
    @memset(&key, 0);
    const rows = audience.qualifiedRows();
    try testing.expectEqual(@as(usize, 1), rows.len);
    try testing.expectEqualStrings("srv:10", rows[0].table_id);
    try testing.expectEqualStrings("item:1", rows[0].key);
}

test "inherited rows change execution identity only after the publication floor" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    try tables.put("srv:20", "p1", "{}");
    try tables.put("origin", "source:1", "{\"title\":\"same\",\"classification\":1}");
    var config = try ctx.parsePublicJson(alloc,
        \\{"peer":{"document":{"table":"upstream","key_from":"/ref"},"fields":["_artifacts.summary"]}}
    , "");
    defer config.deinit();
    @constCast(&config.sources[0]).table_id = "srv:20";
    var bindings = try bindJson(alloc, &config, "{\"ref\":\"p1\"}");
    defer bindings.deinit();

    const Capture = struct {
        fn audience(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const []const u8) anyerror!CapturedArtifactInputs {
            return .{ .values_json = "{\"summary\":\"same bytes\"}", .inherited_source_table_ids = &.{"srv:10"}, .complete = true };
        }
        fn ready(_: *anyopaque, _: Allocator) anyerror!bool {
            return true;
        }
        fn evidence(ptr: *anyopaque, a: Allocator, table: []const u8, key: []const u8, names: []const []const u8) anyerror!CapturedArtifactInputs {
            var capture = try audience(ptr, a, table, key, names);
            const raw = (try MemoryTables.lookup(ptr, a, "origin", "source:1")) orelse return capture;
            defer a.free(raw);
            const rows = try a.alloc(store.BoundSourceRow, 1);
            rows[0] = .{ .table_id = "srv:10", .key = "source:1", .row_digest = store.sourceRowDigest(raw) };
            capture.inherited_rows = rows;
            return capture;
        }
    };
    var reader = tables.reader("srv:22");
    reader.artifact_inputs_fn = Capture.audience;
    reader.artifact_input_row_evidence_fn = Capture.evidence;
    var legacy = try resolveAlloc(alloc, reader, &bindings, .{});
    defer legacy.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), legacy.inherited_rows.len);
    reader.inherited_rows_ready_fn = Capture.ready;
    var first = try resolveAlloc(alloc, reader, &bindings, .{});
    defer first.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), first.inherited_rows.len);
    try testing.expectEqualStrings(legacy.rendered.json, first.rendered.json);
    try testing.expect(!std.mem.eql(u8, &legacy.rendered.fingerprint, &first.rendered.fingerprint));

    try tables.put("origin", "source:1", "{\"title\":\"same\",\"classification\":2}");
    var changed = try resolveAlloc(alloc, reader, &bindings, .{});
    defer changed.deinit(alloc);
    try testing.expectEqualStrings(first.rendered.json, changed.rendered.json);
    try testing.expect(!std.mem.eql(u8, &first.rendered.fingerprint, &changed.rendered.fingerprint));
    try testing.expectEqualStrings("source:1", changed.inherited_rows[0].key);
    try testing.expectEqual(store.sourceRowDigest("{\"title\":\"same\",\"classification\":2}"), changed.inherited_rows[0].row_digest);

    try tables.put("origin", "source:1", null);
    var fallback = try resolveAlloc(alloc, reader, &bindings, .{});
    defer fallback.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), fallback.inherited_rows.len);
    try testing.expectEqual(legacy.rendered.fingerprint, fallback.rendered.fingerprint);
}

test "resolution fails explicitly on overflow and missing required inputs, retains empty queries" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    var config = try testConfig(alloc);
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\"}");
    defer bindings.deinit();
    try testing.expectError(error.RequiredContextMissing, resolveAlloc(alloc, tables.reader("id-docs"), &bindings, .{}));

    try tables.put("id-organizations", "org-1", "{\"voice\":\"v\"}");
    var empty = try resolveAlloc(alloc, tables.reader("id-docs"), &bindings, .{});
    defer empty.deinit(alloc);
    try testing.expect(std.mem.indexOf(u8, empty.rendered.json, "\"policies\":{\"count\":0,\"members\":[]}") != null);
    try testing.expectEqual(@as(usize, 1), empty.queries.len);

    var buf: [16]u8 = undefined;
    for (0..4) |i| {
        try tables.put("id-policies", try std.fmt.bufPrint(&buf, "p-{d}", .{i}), "{\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"approved\"}");
    }
    try testing.expectError(error.ContextBudgetExceeded, resolveAlloc(alloc, tables.reader("id-docs"), &bindings, .{}));
    // A prefilter scan budget smaller than the candidate set also refuses.
    try testing.expectError(error.ContextBudgetExceeded, resolveAlloc(alloc, tables.reader("id-docs"), &bindings, .{ .page_rows = 1, .scan_floor = 2, .scan_factor = 0 }));
}

test "prefilter pushes down only string conjuncts" {
    const alloc = testing.allocator;
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"conjuncts":[{"field":"org","term":{"$source":"/org"}},{"field":"n","term":3},{"field":"locale","terms":["en","fr"]}]}},"fields":["x"]}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{\"org\":\"o\"}");
    defer bindings.deinit();
    const filter = try prefilterJsonAlloc(alloc, &bindings.items[0]);
    defer alloc.free(filter);
    try testing.expectEqualStrings(
        "{\"bool\":{\"filter\":[{\"bool\":{\"should\":[{\"match\":{\"field\":\"locale\",\"text\":\"en\"}},{\"match\":{\"field\":\"locale\",\"text\":\"fr\"}}]}},{\"match\":{\"field\":\"org\",\"text\":\"o\"}}]}}",
        filter,
    );
}

test "context resolution retains only projections and owned lineage across provider execution" {
    const alloc = testing.allocator;
    var result = blk: {
        var tables = MemoryTables{ .alloc = alloc };
        defer tables.deinit();
        const padding = try alloc.alloc(u8, 128 * 1024);
        defer alloc.free(padding);
        @memset(padding, 'x');
        const doc = try std.mem.concat(alloc, u8, &.{
            "{\"meta\":{\"unused\":\"", padding, "\",\"title\":\"solar\"},\"org\":\"o\",\"at\":3}",
        });
        defer alloc.free(doc);
        try tables.put("own", "n1", doc);
        try tables.put("own", "n2", "{\"org\":\"o\",\"at\":1}");
        try tables.put("edges:refs", "dep|cites|n1", "{}");
        var config = try ctx.parsePublicJson(alloc,
            \\{"d":{"document":{"key_from":"/id"},"fields":["meta.title"]},
            \\ "g":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"max_depth":1}}}},"fields":["meta.title"]},
            \\ "q":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"at","order":"desc"}},"fields":["meta.title"],"max_documents":1},
            \\ "s":{"query":{"text":"solar","text_field":"meta.title","k":1},"fields":["meta.title"]}}
        , "");
        defer config.deinit();
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, "{\"id\":\"n1\"}", .{});
        defer parsed.deinit();
        var bindings = try ctx.bindForKeyAlloc(alloc, &config, "dep", parsed.value);
        defer bindings.deinit();
        break :blk try resolveAlloc(alloc, tables.reader("docs"), &bindings, .{ .page_rows = 1 });
    };
    defer result.deinit(alloc);

    try testing.expectEqual(@as(usize, 4), result.inputs.len);
    const revision = (ctx.ConsumedInput{ .key = "n1", .projection = "{\"meta.title\":\"solar\"}" }).revision();
    for (result.inputs) |input| {
        try testing.expectEqualStrings("docs", input.table_id);
        try testing.expectEqualStrings("n1", input.key);
        try testing.expectEqual(revision, input.revision);
    }
    try testing.expectEqual(@as(usize, 3), result.queries.len);
    try testing.expectEqualStrings("q", result.queries[1].source);
    try testing.expectEqualStrings("{\"docs\":\"pos:\"}", result.frontier);
    try testing.expectEqual(@as(usize, 4), std.mem.count(u8, result.rendered.json, "\"meta.title\":\"solar\""));
    for (result.tuples) |tuple| {
        if (std.mem.indexOf(u8, tuple.residual, "\"b\":{\"full\":true,\"k\":\"n1\",\"v\":3}") != null) break;
    } else return error.MissingOrderedBoundary;
    // The unprojected 128 KiB value and row trees must die before the provider runs.
    try testing.expect(result.arena.queryCapacity() < 32 * 1024);
}

test "context resolution enforces the candidate budget on the last page" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"at","order":"asc"}},"fields":["title"],"max_candidates":2,"max_documents":1}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{}");
    defer bindings.deinit();
    try tables.put("own", "n1", "{\"org\":\"o\",\"at\":2}");
    try tables.put("own", "n2", "{\"org\":\"o\",\"at\":1}");
    var exact = try resolveAlloc(alloc, tables.reader(""), &bindings, .{});
    defer exact.deinit(alloc);
    try testing.expectEqualStrings("n2", exact.inputs[0].key);
    try tables.put("own", "n3", "{\"org\":\"other\"}");
    try testing.expectError(error.ContextBudgetExceeded, resolveAlloc(alloc, tables.reader(""), &bindings, .{}));
}

test "context resolution advances by index hits before hydration and refuses mid-query ordering changes" {
    const alloc = testing.allocator;
    const Probe = struct {
        fallback: bool = false,
        fn lookup(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !?[]u8 {
            return error.UnexpectedLookup;
        }
        fn first(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, after: []const u8, limit: u32) !Page {
            try testing.expectEqualStrings("", after);
            try testing.expectEqual(@as(u32, 2), limit);
            // Both hits were deleted before their values could be fetched.
            return .{ .rows = &.{}, .exhausted = false, .indexed_rows = 2 };
        }
        fn indexed(ptr: *anyopaque, a: Allocator, _: []const u8, _: []const u8, offset: u32, _: u32) !Page {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try testing.expectEqual(@as(u32, 2), offset);
            if (self.fallback) return .{ .rows = &.{}, .exhausted = true };
            const rows = try a.alloc(Row, 1);
            errdefer a.free(rows);
            const key = try a.dupe(u8, "b");
            errdefer a.free(key);
            rows[0] = .{ .key = key, .value = try a.dupe(u8, "{\"org\":\"o\"}") };
            return .{ .rows = rows, .exhausted = true, .indexed_rows = 1 };
        }
    };
    var probe = Probe{};
    const reader = Reader{ .ptr = &probe, .lookup_fn = Probe.lookup, .scan_fn = Probe.first, .query_fn = Probe.indexed };
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"org","term":"o"}},"fields":["org"]}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{}");
    defer bindings.deinit();
    var result = try resolveAlloc(alloc, reader, &bindings, .{ .page_rows = 2 });
    defer result.deinit(alloc);
    try testing.expectEqualStrings("b", result.inputs[0].key);
    try testing.expectError(error.ContextBudgetExceeded, resolveAlloc(alloc, reader, &bindings, .{ .page_rows = 2, .scan_factor = 0, .scan_floor = 2 }));
    probe.fallback = true;
    try testing.expectError(error.ContextSourceUnstable, resolveAlloc(alloc, reader, &bindings, .{ .page_rows = 2 }));
}

test "ordered context scans retain only winning keys and reject a regressing cursor" {
    const alloc = testing.allocator;
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"at","range":{"gte":0}},"order_by":{"field":"at","order":"desc"}},"fields":["at"],"max_documents":8,"max_candidates":1024}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{}");
    defer bindings.deinit();
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    const padding = &@as([256]u8, @splat('x'));
    for (0..512) |i| {
        var key: [260]u8 = undefined;
        var value: [32]u8 = undefined;
        try tables.put("own", try std.fmt.bufPrint(&key, "{d:0>4}{s}", .{ i, padding }), try std.fmt.bufPrint(&value, "{{\"at\":{d}}}", .{i}));
    }
    var reader = tables.reader("");
    reader.scan_fn = struct {
        fn scan(ptr: *anyopaque, a: Allocator, table: []const u8, filter: []const u8, after: []const u8, limit: u32) !Page {
            const offset = if (after.len == 0) 0 else 1 + try std.fmt.parseInt(u32, after[0..4], 10);
            return MemoryTables.query(ptr, a, table, filter, offset, limit);
        }
    }.scan;
    // The row keys alone exceed twice the entire query scratch budget.
    var scratch: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    var keep = std.heap.ArenaAllocator.init(alloc);
    defer keep.deinit();
    var audience: InputAudience = .{};
    var work = Workspace{ .alloc = alloc, .keep = keep.allocator(), .scratch = fixed.allocator(), .row_arena = .init(alloc), .audience = &audience, .capture_row_images = true };
    defer work.row_arena.deinit();
    var tuples = std.ArrayListUnmanaged(ctx.SubscriptionTuple).empty;
    var exhaustive = true;
    const members = try resolveQuery(&work, reader, &bindings.items[0], .{ .page_rows = 16 }, &tuples, &exhaustive);
    try testing.expect(!exhaustive);
    try testing.expectEqual(@as(usize, 8), members.len);
    for (members, 0..) |member, i| try testing.expectEqualStrings(tables.rowsFor("own").?.items[511 - i].key, member.key);
    const rows = tables.rowsFor("own").?.items;
    {
        const table = tables.rowsFor("own").?;
        table.items = rows[0..8];
        defer table.items = rows;
        var exact = try resolveAlloc(alloc, reader, &bindings, .{ .page_rows = 2, .capture_document_rows = true });
        defer exact.deinit(alloc);
        try testing.expect(exact.queries[0].complete);
        try testing.expectEqual(store.exhaustiveOrderedMembership(exact.inputs, 8), exact.queries[0].membership);
    }
    std.mem.swap(Row, &rows[15], &rows[16]);
    try testing.expectError(error.ContextSourceUnstable, resolveAlloc(alloc, reader, &bindings, .{ .page_rows = 32 }));
}

test "ordered context evicts oversized provisional winners and preserves tie order" {
    const alloc = testing.allocator;
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"at","order":"desc"}},"fields":["title"],"max_documents":2,"max_bytes":128}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{}");
    defer bindings.deinit();
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    try tables.put("own", "a", "{\"org\":\"o\",\"at\":2,\"title\":\"" ++ &@as([512]u8, @splat('x')) ++ "\"}");
    try tables.put("own", "b", "{\"org\":\"o\",\"at\":1,\"title\":\"small\"}");
    try tables.put("own", "c", "{\"org\":\"o\",\"at\":3,\"title\":\"first\"}");
    try testing.expectError(error.ContextBudgetExceeded, resolveAlloc(alloc, tables.reader(""), &bindings, .{ .page_rows = 1 }));
    try tables.put("own", "d", "{\"org\":\"o\",\"at\":3.0,\"title\":\"second\"}");
    try tables.put("own", "e", "{\"org\":\"o\",\"at\":3,\"title\":\"later\"}");
    try tables.put("own", "f", "{\"org\":\"o\",\"at\":null}");
    try tables.put("own", "g", "{\"org\":\"o\"}");
    for ([_]u32{ 1, 2, 7 }) |page_rows| {
        var result = try resolveAlloc(alloc, tables.reader(""), &bindings, .{ .page_rows = page_rows });
        defer result.deinit(alloc);
        try testing.expectEqual(@as(usize, 2), result.inputs.len);
        try testing.expectEqualStrings("c", result.inputs[0].key);
        try testing.expectEqualStrings("d", result.inputs[1].key);
        try testing.expect(std.mem.indexOf(u8, result.tuples[0].residual, "\"b\":{\"full\":true,\"k\":\"d\",\"v\":3}") != null);
    }
}

test "ordered context retains only the rank for an oversized provisional cutoff" {
    const alloc = testing.allocator;
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"at","order":"asc"}},"fields":["title"],"max_documents":3,"max_bytes":96}}
    , "");
    defer config.deinit();
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    var backing: [4096]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&backing);
    const owned = bounded.allocator();
    var top = TopN{ .queue = .initContext(false) };
    defer top.deinit(owned);
    const source = &config.sources[0];
    for ([_][]const u8{
        "{\"at\":{\"large\":\"" ++ &@as([8192]u8, @splat('x')) ++ "\"},\"title\":\"small\"}",
        "{\"at\":2,\"title\":\"" ++ &@as([8192]u8, @splat('x')) ++ "\"}",
        "{\"at\":3,\"title\":\"out\"}",
        "{\"at\":1,\"title\":\"in\"}",
    }, [_][]const u8{ "a", "b", "c", "d" }) |row, key| {
        try top.consider(owned, a, source, key, try ctx.readRow(a, source, row), null);
    }
    try testing.expectEqual(@as(usize, 2), top.queue.count());
    try testing.expectEqualStrings("b", top.queue.peek().?.key());
    try testing.expectEqual(@as(usize, 0), top.queue.peek().?.projection().len);
}

test "context projections and order boundaries preserve valid numbers beyond f64 range" {
    const alloc = testing.allocator;
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"at","order":"desc"}},"fields":["at"],"max_documents":1}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{}");
    defer bindings.deinit();
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    try tables.put("own", "a", "{\"org\":\"o\",\"at\":1e400}");
    try tables.put("own", "b", "{\"org\":\"o\",\"at\":5}");
    var result = try resolveAlloc(alloc, tables.reader(""), &bindings, .{});
    defer result.deinit(alloc);
    try testing.expectEqualStrings("a", result.inputs[0].key);
    try testing.expect(std.mem.indexOf(u8, result.rendered.json, "\"at\":1e400") != null);
    try testing.expect(std.mem.indexOf(u8, result.tuples[0].residual, "\"v\":1e400") != null);
}

test "ordered filter evidence distinguishes identical top results after an overflow page" {
    const a = testing.allocator;
    var config = try ctx.parsePublicJson(a,
        \\{"q":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"at","order":"desc"}},"fields":["title"],"max_documents":2}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(a, &config, "{}");
    defer bindings.deinit();
    var tables = MemoryTables{ .alloc = a };
    defer tables.deinit();
    try tables.put("own", "a", "{\"org\":\"o\",\"at\":2,\"title\":\"A\"}");
    try tables.put("own", "b", "{\"org\":\"o\",\"at\":3,\"title\":\"B\"}");
    const limits: Limits = .{ .page_rows = 1, .capture_document_rows = true };
    var full = try resolveAlloc(a, tables.reader(""), &bindings, limits);
    defer full.deinit(a);
    try testing.expectEqualStrings("b", full.inputs[0].key);
    try testing.expect(full.queries[0].complete);
    try testing.expectEqual(store.exhaustiveOrderedMembership(full.inputs, 2), full.queries[0].membership);
    try tables.put("own", "c", "{\"org\":\"o\",\"at\":1,\"title\":\"C\"}");
    var truncated = try resolveAlloc(a, tables.reader(""), &bindings, limits);
    defer truncated.deinit(a);
    try testing.expectEqualStrings(full.rendered.json, truncated.rendered.json);
    try testing.expect(!truncated.queries[0].complete);
    try testing.expectEqual(store.membershipDigest(truncated.inputs), truncated.queries[0].membership);
    try testing.expect(!std.mem.eql(u8, &full.rendered.fingerprint, &truncated.rendered.fingerprint));
}

test "ordered context releases partial pages and ranks on allocation failure" {
    const alloc = testing.allocator;
    var config = try ctx.parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"name","order":"asc"}},"fields":["title"],"max_documents":1}}
    , "");
    defer config.deinit();
    var bindings = try bindJson(alloc, &config, "{}");
    defer bindings.deinit();
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    try tables.put("own", "a", "{\"org\":\"o\",\"name\":\"z\",\"title\":\"A\"}");
    try tables.put("own", "b", "{\"org\":\"o\",\"name\":\"\\n\",\"title\":\"B\",\"unused\":\"" ++ &@as([320]u8, @splat('x')) ++ "\"}");
    const Case = struct {
        fn run(a: Allocator, reader: Reader, b: *const ctx.Bindings) !void {
            var result = try resolveAlloc(a, reader, b, .{ .page_rows = 1 });
            defer result.deinit(a);
            try testing.expectEqualStrings("b", result.inputs[0].key);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Case.run, .{ tables.reader(""), &bindings });
}

test "ordered top-N, graph traversal, and snapshot search resolve with exact subscriptions" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    for ([_][2][]const u8{ .{ "n1", "{\"org\":\"o\",\"at\":1,\"title\":\"a\"}" }, .{ "n2", "{\"org\":\"o\",\"at\":3,\"title\":\"b solar\"}" }, .{ "n3", "{\"org\":\"o\",\"at\":2,\"title\":\"c solar\"}" }, .{ "n4", "{\"org\":\"x\",\"at\":9,\"title\":\"d\"}" } }) |r| try tables.put("own", r[0], r[1]);
    try tables.put("edges:refs", "dep|cites|n1", "{}");
    try tables.put("edges:refs", "n1|cites|n2", "{}");
    try tables.put("edges:refs", "n1|mentions|n3", "{}");
    var config = try ctx.parsePublicJson(alloc,
        \\{"latest":{"query":{"filter_query":{"field":"org","term":{"$source":"/org"}},"order_by":{"field":"at","order":"desc"}},"fields":["title"],"max_documents":2},
        \\ "cites":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"edge_types":["cites"],"max_depth":2}}}},"fields":["title"],"max_documents":10},
        \\ "solar":{"query":{"text":"solar","text_field":"title","k":5},"fields":["title"]}}
    , "");
    defer config.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var bindings = try ctx.bindForKeyAlloc(alloc, &config, "dep", try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"org\":\"o\"}", .{}));
    defer bindings.deinit();
    var r = try resolveAlloc(alloc, tables.reader(""), &bindings, .{});
    defer r.deinit(alloc);
    try testing.expectEqualStrings(
        "{\"cites\":{\"count\":2,\"members\":[{\"key\":\"n1\",\"depth\":1,\"edge_type\":\"cites\",\"direction\":\"out\",\"value\":{\"title\":\"a\"}},{\"key\":\"n2\",\"depth\":2,\"edge_type\":\"cites\",\"direction\":\"out\",\"value\":{\"title\":\"b solar\"}}]}," ++
            "\"latest\":{\"count\":2,\"members\":[{\"key\":\"n2\",\"value\":{\"title\":\"b solar\"}},{\"key\":\"n3\",\"value\":{\"title\":\"c solar\"}}]}," ++
            "\"solar\":{\"count\":2,\"members\":[{\"key\":\"n2\",\"rank\":1,\"value\":{\"title\":\"b solar\"}},{\"key\":\"n3\",\"rank\":2,\"value\":{\"title\":\"c solar\"}}],\"tracking\":\"snapshot\"}}",
        r.rendered.json,
    );
    try testing.expect(r.snapshot);
    // Graph: adjacency of dep and n1, document tuples of n1 and n2; ordered:
    // one equality tuple carrying the recorded boundary.
    const cites = &bindings.items[0];
    var graph_tuples: usize = 0;
    var boundary_recorded = false;
    for (r.tuples) |t| {
        if (std.mem.eql(u8, &t.spec, &cites.spec)) graph_tuples += 1;
        if (std.mem.indexOf(u8, t.residual, "\"b\":{\"full\":true,\"k\":\"n3\"") != null) boundary_recorded = true;
    }
    try testing.expectEqual(@as(usize, 4), graph_tuples);
    try testing.expect(boundary_recorded);
    // Fan-out beyond the declared bound fails explicitly.
    var tight = try ctx.parsePublicJson(alloc,
        \\{"g":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"max_depth":2,"max_fanout":1}}}},"fields":["title"]}}
    , "");
    defer tight.deinit();
    var tight_bindings = try ctx.bindForKeyAlloc(alloc, &tight, "dep", try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{}", .{}));
    defer tight_bindings.deinit();
    try testing.expectError(error.ContextBudgetExceeded, resolveAlloc(alloc, tables.reader(""), &tight_bindings, .{}));
}

test "query lineage binds only retained primary images under the negotiated floor" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    const first = "{\"org\":\"o\",\"at\":3,\"title\":\"same\",\"layout\":1}";
    const second = "{\"org\":\"o\",\"at\":3,\"title\":\"same\",\"layout\":2}";
    try tables.put("own", "primary", first);
    try tables.put("own", "indexed", "{\"org\":\"o\",\"at\":2,\"title\":\"indexed\"}");
    try tables.put("own", "discarded", "{\"org\":\"o\",\"at\":1,\"title\":\"discarded\"}");
    var config = try ctx.parsePublicJson(alloc,
        \\{"latest":{"query":{"filter_query":{"field":"org","term":{"$source":"/org"}},"order_by":{"field":"at","order":"desc"}},"fields":["title"],"max_documents":2}}
    , "");
    defer config.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var bindings = try ctx.bindForKeyAlloc(alloc, &config, "dep", try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"org\":\"o\"}", .{}));
    defer bindings.deinit();

    const Host = struct {
        fn ready(_: *anyopaque, _: Allocator) anyerror!bool {
            return true;
        }
        fn query(ptr: *anyopaque, a: Allocator, table: []const u8, filter: []const u8, offset: u32, limit: u32) anyerror!Page {
            const page = try MemoryTables.query(ptr, a, table, filter, offset, limit);
            for (page.rows) |*row| row.primary_image = !std.mem.eql(u8, row.key, "indexed");
            return page;
        }
    };
    var reader = tables.reader("srv:12");
    reader.query_fn = Host.query;
    var legacy = try resolveAlloc(alloc, reader, &bindings, .{});
    defer legacy.deinit(alloc);
    try testing.expectEqual(@as(?store.Digest, null), legacy.inputs[0].row_digest);

    reader.row_evidence_ready_fn = Host.ready;
    var original = try resolveAlloc(alloc, reader, &bindings, .{});
    defer original.deinit(alloc);
    try testing.expectEqual(@as(usize, 2), original.inputs.len);
    try testing.expectEqualStrings("primary", original.inputs[0].key);
    try testing.expectEqual(@as(?store.Digest, store.sourceRowDigest(first)), original.inputs[0].row_digest);
    try testing.expectEqualStrings("indexed", original.inputs[1].key);
    try testing.expectEqual(@as(?store.Digest, null), original.inputs[1].row_digest);
    try testing.expectEqualStrings(legacy.rendered.json, original.rendered.json);

    try tables.put("own", "primary", second);
    var revised = try resolveAlloc(alloc, reader, &bindings, .{});
    defer revised.deinit(alloc);
    try testing.expectEqual(@as(?store.Digest, store.sourceRowDigest(second)), revised.inputs[0].row_digest);
    try testing.expectEqual(original.inputs[0].revision, revised.inputs[0].revision);
    try testing.expectEqualStrings(original.rendered.json, revised.rendered.json);
    try testing.expect(!std.mem.eql(u8, &original.rendered.fingerprint, &revised.rendered.fingerprint));
}

test "graph member row images require negotiated support and bind unprojected fields" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    const first = "{\"title\":\"a\",\"layout\":1}";
    const second = "{\"title\":\"a\",\"layout\":2}";
    try tables.put("own", "n1", first);
    try tables.put("edges:refs", "dep|cites|n1", "{}");
    var config = try ctx.parsePublicJson(alloc,
        \\{"cited":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"edge_types":["cites"]}}}},"fields":["title"]}}
    , "");
    defer config.deinit();
    var bindings = try ctx.bindForKeyAlloc(alloc, &config, "dep", .{ .object = .empty });
    defer bindings.deinit();

    const Capability = struct {
        fn unavailable(_: *anyopaque, _: Allocator) anyerror!bool {
            return false;
        }
        fn ready(_: *anyopaque, _: Allocator) anyerror!bool {
            return true;
        }
    };
    var reader = tables.reader("srv:12");
    reader.row_evidence_ready_fn = Capability.unavailable;
    var legacy = try resolveAlloc(alloc, reader, &bindings, .{});
    defer legacy.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), legacy.inputs.len);
    try testing.expectEqual(@as(?store.Digest, null), legacy.inputs[0].row_digest);

    reader.row_evidence_ready_fn = Capability.ready;
    var original = try resolveAlloc(alloc, reader, &bindings, .{});
    defer original.deinit(alloc);
    try testing.expectEqual(@as(?store.Digest, store.sourceRowDigest(first)), original.inputs[0].row_digest);
    try testing.expectEqual(legacy.inputs[0].revision, original.inputs[0].revision);
    try testing.expectEqualStrings(legacy.rendered.json, original.rendered.json);

    try tables.put("own", "n1", second);
    var revised = try resolveAlloc(alloc, reader, &bindings, .{});
    defer revised.deinit(alloc);
    try testing.expectEqual(@as(?store.Digest, store.sourceRowDigest(second)), revised.inputs[0].row_digest);
    try testing.expectEqual(original.inputs[0].revision, revised.inputs[0].revision);
    try testing.expectEqualStrings(original.rendered.json, revised.rendered.json);
    try testing.expect(!std.mem.eql(u8, &original.rendered.fingerprint, &revised.rendered.fingerprint));
}

test "a traversal with a filter keeps matching reached rows and watches all of them" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    for ([_][2][]const u8{ .{ "n1", "{\"status\":\"published\",\"region\":\"eu\",\"title\":\"a\"}" }, .{ "n2", "{\"status\":\"draft\",\"region\":\"eu\",\"title\":\"b\"}" }, .{ "n3", "{\"status\":\"published\",\"region\":\"us\",\"title\":\"c\"}" } }) |r| try tables.put("own", r[0], r[1]);
    try tables.put("edges:refs", "dep|cites|n1", "{}");
    try tables.put("edges:refs", "dep|cites|n2", "{}");
    try tables.put("edges:refs", "dep|cites|n3", "{}");
    var config = try ctx.parsePublicJson(alloc,
        \\{"cited":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"edge_types":["cites"]}}},
        \\  "filter_query":{"conjuncts":[{"field":"status","term":"published"},{"field":"region","term":{"$source":"/region"}}]}},"fields":["title"]}}
    , "");
    defer config.deinit();
    // Equality fields decide membership of reached rows, so they are relevant.
    var relevant_status = false;
    for (config.sources[0].relevant_fields) |f| if (std.mem.eql(u8, f, "status")) {
        relevant_status = true;
    };
    try testing.expect(relevant_status);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var bindings = try ctx.bindForKeyAlloc(alloc, &config, "dep", try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"region\":\"eu\"}", .{}));
    defer bindings.deinit();
    var r = try resolveAlloc(alloc, tables.reader(""), &bindings, .{});
    defer r.deinit(alloc);
    // n2 is a draft and n3 is in another region: only n1 is a member.
    try testing.expectEqualStrings(
        "{\"cited\":{\"count\":1,\"members\":[{\"key\":\"n1\",\"depth\":1,\"edge_type\":\"cites\",\"direction\":\"out\",\"value\":{\"title\":\"a\"}}]}}",
        r.rendered.json,
    );
    try testing.expect(!r.snapshot);
    // Adjacency of dep plus a document tuple for every reached row (n1-n3),
    // so a filtered-out row that starts matching invalidates the dependent.
    try testing.expectEqual(@as(usize, 4), r.tuples.len);
}

test "context reads generated artifacts as fields and predicates" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    try tables.put("own", "p1", "{\"org\":\"o\",\"title\":\"one\"}");
    try tables.put("own", "p2", "{\"org\":\"o\",\"title\":\"two\"}");
    try tables.put("artifacts", "p1|classify", "{\"label\":\"policy\",\"score\":0.9}");
    try tables.put("artifacts", "p2|classify", "{\"label\":\"faq\",\"score\":0.7}");
    try tables.put("artifacts", "p1|summary", "\"short summary\"");
    var config = try ctx.parsePublicJson(alloc,
        \\{"policies":{"query":{"filter_query":{"conjuncts":[{"field":"org","term":{"$source":"/org"}},{"field":"_artifacts.classify.label","term":"policy"}]}},"fields":["title","_artifacts.summary"]}}
    , "");
    defer config.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var bindings = try ctx.bindForKeyAlloc(alloc, &config, "dep", try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"org\":\"o\"}", .{}));
    defer bindings.deinit();
    const filter = try prefilterJsonAlloc(alloc, &bindings.items[0]);
    defer alloc.free(filter);
    try testing.expect(std.mem.indexOf(u8, filter, "_artifacts") == null);
    var r = try resolveAlloc(alloc, tables.reader(""), &bindings, .{});
    defer r.deinit(alloc);
    try testing.expectEqualStrings(
        "{\"policies\":{\"count\":1,\"members\":[{\"key\":\"p1\",\"value\":{\"_artifacts.summary\":\"short summary\",\"title\":\"one\"}}]}}",
        r.rendered.json,
    );
}

test "snapshot sources run a full bound QueryRequest through the host query engine" {
    const alloc = testing.allocator;
    var tables = MemoryTables{ .alloc = alloc };
    defer tables.deinit();
    for ([_][2][]const u8{ .{ "n1", "{\"title\":\"a solar\"}" }, .{ "n2", "{\"title\":\"b wind\"}" }, .{ "n3", "{\"title\":\"c solar\"}" } }) |r| try tables.put("own", r[0], r[1]);
    var config = try ctx.parsePublicJson(alloc,
        \\{"hybrid":{"query":{"semantic_search":{"$source":"/topic"},"indexes":["emb"],
        \\  "full_text_search":{"match":{"$source":"/topic"},"field":"title"},"merge_config":{"strategy":"rrf"},
        \\  "filter_query":{"field":"lang","term":"en"},"limit":1},"fields":["title"]}}
    , "");
    defer config.deinit();
    try testing.expectEqual(@as(u32, 1), config.sources[0].search.k);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var bindings = try ctx.bindForKeyAlloc(alloc, &config, "dep", try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"topic\":\"solar\"}", .{}));
    defer bindings.deinit();
    var r = try resolveAlloc(alloc, tables.reader(""), &bindings, .{});
    defer r.deinit(alloc);
    try testing.expect(r.snapshot);
    try testing.expectEqualStrings("{\"hybrid\":{\"count\":1,\"members\":[{\"key\":\"n1\",\"rank\":1,\"value\":{\"title\":\"a solar\"}}],\"tracking\":\"snapshot\"}}", r.rendered.json);
    // A ranked snapshot negotiates corpus attestation. Without a proven
    // primary table on the returned page, preserve the legacy fingerprint
    // without fetching generated values or recording a partial audience.
    const Capture = struct {
        fn ready(_: *anyopaque, _: Allocator) anyerror!bool {
            return true;
        }
        fn read(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const []const u8) anyerror!CapturedArtifactInputs {
            return error.TestUnexpectedResult;
        }
    };
    var reader = tables.reader("");
    reader.artifact_inputs_ready_fn = Capture.ready;
    reader.artifact_inputs_fn = Capture.read;
    var ordinary = try resolveAlloc(alloc, reader, &bindings, .{});
    defer ordinary.deinit(alloc);
    try testing.expectEqual(r.rendered.fingerprint, ordinary.rendered.fingerprint);
    try testing.expectEqual(@as(usize, 0), ordinary.inherited_source_table_ids.len);
    // Every `$source` was substituted before the host saw the request.
    try testing.expect(std.mem.indexOf(u8, tables.last_request.?, "$source") == null);
    try testing.expect(std.mem.indexOf(u8, tables.last_request.?, "\"match\":\"solar\"") != null);
    // Ranked queries are snapshots, and may not page or retarget.
    try testing.expectError(error.ContextSourceRequiresSnapshot, ctx.parsePublicJson(alloc,
        \\{"h":{"query":{"semantic_search":"x"},"fields":["t"],"tracking":"live"}}
    , ""));
    try testing.expectError(error.UnsupportedContextPredicate, ctx.parsePublicJson(alloc,
        \\{"h":{"query":{"semantic_search":"x","offset":10},"fields":["t"]}}
    , ""));
}
