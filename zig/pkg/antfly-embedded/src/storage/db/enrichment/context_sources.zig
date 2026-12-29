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

//! Named context sources for asset-producer enrichments.
//!
//! A context source declares input that lives outside the enrichment's source
//! row: one referenced document (`document`) or the bounded matching set of a
//! parameterized equality query (`query`). The runtime renders the projected
//! values into a canonical `{"context":{...}}` block that participates in the
//! producer skip state, and registers *subscriptions* so a later change to an
//! input invalidates the dependent artifact.
//!
//! This module is pure: it owns the declaration grammar, typed `$source`
//! bindings, predicate evaluation, canonical projection/rendering, input
//! fingerprints, and subscription tuples. Storage of subscriptions, freshness,
//! and manifests lives in `context_dependency_store.zig`.
//!
//! Subscription tuples are the indexed invalidation strategy. A dependent row
//! subscribes to the digests of its *bound* predicate tuples; a changed input
//! row computes the tuples it matches before and after the change. Equal
//! digests identify exactly the dependents whose matching set may differ, so
//! invalidation never scans dependent artifacts. Document sources subscribe to
//! the referenced key itself, which also detects a missing optional document
//! becoming present.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const Digest = [Sha256.digest_length]u8;

pub const max_sources: usize = 16;
pub const max_conjuncts: usize = 16;
pub const max_fields: usize = 64;
pub const max_set_values: usize = 256;
pub const max_name_bytes: usize = 128;
pub const max_pointer_bytes: usize = 512;
pub const default_max_documents: u32 = 100;
pub const max_max_documents: u32 = 10_000;
pub const default_max_bytes: u64 = 1024 * 1024;
pub const max_max_bytes: u64 = 16 * 1024 * 1024;
pub const max_debounce_ms: u64 = 24 * 60 * 60 * 1000;
/// A changed input row whose array-valued predicate fields expand to more
/// tuples than this invalidates every subscriber of the source instead. That
/// stays correct (over-invalidation is safe, skip state suppresses identical
/// inputs) while bounding per-change work.
pub const max_row_tuples: usize = 256;

pub const Error = error{
    InvalidContextSourcesConfig,
    UnsupportedContextPredicate,
    /// A query with ranking clauses declared `tracking: live`: relevance
    /// ranking depends on the whole corpus, so it can only be a snapshot.
    ContextSourceRequiresSnapshot,
    ContextBudgetExceeded,
    RequiredContextMissing,
    InvalidContextBinding,
    UnknownContextSourceTable,
    OutOfMemory,
};

pub const SourceKind = enum { document, query, graph, search };
pub const RefreshMode = enum { background, manual };
pub const Overflow = enum { @"error" };

/// `live` sources register subscriptions and keep dependents current through
/// exact invalidation. `snapshot` sources (required for ranked retrieval,
/// whose membership is relative to the whole corpus) register nothing: their
/// dependents are reported `unverified` and rebuild on a schedule or manually.
pub const Tracking = enum { live, snapshot };

pub const max_graph_depth: u8 = 3;
pub const max_graph_fanout: u32 = 1000;
pub const max_vector_dims: u32 = 4096;
pub const default_max_candidates: u32 = 1000;
pub const max_max_candidates: u32 = 100_000;
pub const max_search_k: u32 = 1000;

/// A literal canonical scalar or a typed `$source` binding.
pub const Operand = struct {
    literal: []const u8 = "",
    pointer: []const u8 = "",

    pub fn present(self: Operand) bool {
        return self.literal.len != 0 or self.pointer.len != 0;
    }
};

pub const Range = struct {
    gt: Operand = .{},
    gte: Operand = .{},
    lt: Operand = .{},
    lte: Operand = .{},
};

pub const Metric = enum { cosine, dot };

pub const Similarity = struct {
    threshold: f64 = 0,
    metric: Metric = .cosine,
    dims: u32 = 0,
    /// Caller-declared identity of the embedding space. Part of the source
    /// identity: changing the model is a declaration change and rebuilds.
    model: []const u8 = "",
};

pub const MatchOperator = enum { @"and", @"or" };

/// Pinned analyzer for per-row `match` evaluation. Part of the source
/// identity so an analyzer change is a declaration change.
pub const match_analyzer = "antfly.context.simple.v1";

/// One predicate conjunct. Equality conjuncts (`term`, `terms`) form the
/// indexed subscription tuple. The others are *residual* per-row tests
/// evaluated on both the previous and next value of a changed row, which is
/// what keeps their invalidation exact without corpus-relative state.
pub const Conjunct = struct {
    field: []const u8,
    op: Op,
    /// `term`/`terms` literal set; one literal for `prefix`/`match`.
    literals: []const []const u8 = &.{},
    /// `$source` binding for `term`/`terms`/`prefix`/`match`/`similar`.
    source_pointer: []const u8 = "",
    range: Range = .{},
    match_operator: MatchOperator = .@"and",
    similarity: Similarity = .{},

    pub const Op = enum { term, terms, range, prefix, match, phrase, similar };

    /// Public operator key (`phrase` is spelled `match_phrase`).
    pub fn opName(op: Op) []const u8 {
        return if (op == .phrase) "match_phrase" else @tagName(op);
    }

    pub fn isBound(self: Conjunct) bool {
        return self.source_pointer.len != 0;
    }

    pub fn isEquality(self: Conjunct) bool {
        return self.op == .term or self.op == .terms;
    }
};

pub const OrderBy = struct {
    field: []const u8,
    descending: bool = false,
};

pub const GraphSpec = struct {
    graph_index: []const u8 = "",
    /// JSON pointer to the start node key; empty means the dependent row itself.
    start_from: []const u8 = "",
    edge_types: []const []const u8 = &.{},
    direction: Direction = .out,
    depth: u8 = 1,
    max_fanout: u32 = 100,
    /// Also traverse field-derived and enrichment-generated edges. Their
    /// producers must not depend on the consuming enrichment.
    include_generated: bool = false,

    pub const Direction = enum { out, in, both };
};

/// Ranked retrieval (snapshot only): full-text relevance or vector k-NN.
pub const SearchSpec = struct {
    text: Operand = .{},
    text_field: []const u8 = "",
    vector_index: []const u8 = "",
    /// `$source` pointer to the query vector in the dependent row.
    vector_from: []const u8 = "",
    k: u32 = 10,
    /// A full public `QueryRequest` (scored full-text, semantic, hybrid
    /// merge, rerankers, filters, order) with `$source` bindings anywhere,
    /// executed by the host's query engine. `limit` is `k`.
    request: []const u8 = "",
    /// Offsets in the canonical request. Parsed declarations always have
    /// this plan, including an empty slice for a constant query.
    bindings: ?[]const RequestBinding = null,
};

const RequestBinding = struct {
    start: usize,
    end: usize,
    pointer: []const u8,
};

pub const Source = struct {
    name: []const u8,
    kind: SourceKind,
    /// Public table name. Empty means the enrichment's own table.
    table: []const u8 = "",
    /// Immutable table identity resolved at admission. Empty means the
    /// enrichment's own table. Renaming or recreating a table changes the
    /// identity, so a dependency can never silently retarget.
    table_id: []const u8 = "",
    /// `document` only: JSON pointer yielding the referenced key.
    key_from: []const u8 = "",
    /// `query` only.
    conjuncts: []const Conjunct = &.{},
    /// `query` only: canonical predicate tree for everything that is not a
    /// top-level native conjunct (disjunctions, negations, nested clauses,
    /// and storage-evaluated row filters), as a JSON array whose members must
    /// all match. Empty when the filter is a plain conjunction.
    tree: []const u8 = "",
    /// `query` only: the declaration's public `filter_query` when `tree` is
    /// non-empty (row-filter nodes are stored lowered, not in public shape).
    public_filter: []const u8 = "",
    /// `query` only: top-N by a field (ties by key). `max_documents` is N.
    order_by: ?OrderBy = null,
    graph: GraphSpec = .{},
    search: SearchSpec = .{},
    /// Projected fields consumed by the producer, sorted and unique.
    fields: []const []const u8 = &.{},
    /// Fields whose change can alter this source's result: projected fields,
    /// residual predicate fields, and the order field (sorted, unique).
    relevant_fields: []const []const u8 = &.{},
    /// Projection, predicate (including equality) and order fields needed to
    /// evaluate a candidate. Independent of the narrower invalidation set.
    read_fields: []const []const u8 = &.{},
    /// Generated artifacts this source reads through `_artifacts.` paths
    /// (sorted, unique).
    artifact_names: []const []const u8 = &.{},
    /// `document` only: a missing referenced document fails explicitly.
    required: bool = false,
    max_documents: u32 = default_max_documents,
    max_bytes: u64 = default_max_bytes,
    /// Bound on candidate rows examined by residual or ordered queries.
    max_candidates: u32 = default_max_candidates,
    overflow: Overflow = .@"error",
    tracking: Tracking = .live,
    /// Snapshot sources: rebuild interval (0 = manual only).
    refresh_interval_ms: u64 = 0,

    /// Stable identity of the declaration. Subscriptions are keyed by it, so
    /// changing a source's meaning orphans the old subscriptions instead of
    /// matching them against a different predicate.
    pub fn specDigest(self: Source) Digest {
        var h = Sha256.init(.{});
        hashField(&h, "antfly.context_source.v2");
        hashField(&h, self.name);
        hashField(&h, @tagName(self.kind));
        hashField(&h, self.table_id);
        hashField(&h, self.key_from);
        hashField(&h, @tagName(self.tracking));
        for (self.conjuncts) |c| {
            hashField(&h, c.field);
            hashField(&h, @tagName(c.op));
            hashField(&h, c.source_pointer);
            for (c.literals) |lit| hashField(&h, lit);
            inline for (.{ "gt", "gte", "lt", "lte" }) |name| {
                hashField(&h, @field(c.range, name).literal);
                hashField(&h, @field(c.range, name).pointer);
            }
            if (c.op == .match or c.op == .phrase) {
                hashField(&h, match_analyzer);
                hashField(&h, @tagName(c.match_operator));
            }
            if (c.op == .similar) {
                var buf: [64]u8 = undefined;
                hashField(&h, std.fmt.bufPrint(&buf, "{d}:{d}", .{ c.similarity.threshold, c.similarity.dims }) catch unreachable);
                hashField(&h, @tagName(c.similarity.metric));
                hashField(&h, c.similarity.model);
            }
            hashField(&h, "|");
        }
        if (self.tree.len != 0) {
            hashField(&h, "tree");
            hashField(&h, self.tree);
        }
        if (self.order_by) |o| {
            hashField(&h, o.field);
            hashField(&h, if (o.descending) "desc" else "asc");
        }
        if (self.kind == .graph) {
            hashField(&h, self.graph.graph_index);
            hashField(&h, self.graph.start_from);
            for (self.graph.edge_types) |t| hashField(&h, t);
            hashField(&h, @tagName(self.graph.direction));
            hashField(&h, &.{ self.graph.depth, @intFromBool(self.graph.include_generated) });
        }
        if (self.kind == .search) {
            hashField(&h, self.search.text.literal);
            hashField(&h, self.search.text.pointer);
            hashField(&h, self.search.text_field);
            hashField(&h, self.search.vector_index);
            hashField(&h, self.search.vector_from);
            hashField(&h, self.search.request);
        }
        for (self.fields) |field| hashField(&h, field);
        var out: Digest = undefined;
        h.final(&out);
        return out;
    }

    pub fn targetsOwnTable(self: Source) bool {
        return self.table_id.len == 0;
    }

    pub fn isLive(self: Source) bool {
        return self.tracking == .live;
    }

    /// Whether invalidation needs per-subscriber evaluation of the changed
    /// row (residual predicates or a top-N boundary).
    pub fn hasResidual(self: Source) bool {
        if (self.order_by != null or self.tree.len != 0) return true;
        for (self.conjuncts) |c| if (!c.isEquality()) return true;
        return false;
    }
};

pub const Refresh = struct {
    mode: RefreshMode = .background,
    debounce_ms: u64 = 0,
};

/// Parsed, canonical declaration. Every string is owned by `arena`.
pub const Config = struct {
    arena: std.heap.ArenaAllocator,
    sources: []const Source,
    refresh: Refresh,

    pub fn deinit(self: *Config) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn find(self: *const Config, name: []const u8) ?*const Source {
        for (self.sources) |*source| if (std.mem.eql(u8, source.name, name)) return source;
        return null;
    }

    pub fn findSpec(self: *const Config, spec: Digest) ?*const Source {
        for (self.sources) |*source| if (std.mem.eql(u8, &source.specDigest(), &spec)) return source;
        return null;
    }

    /// Whether any live source reads generated data (artifacts or derived
    /// graph edges), which requires artifact-change notices.
    pub fn readsGenerated(self: *const Config) bool {
        for (self.sources) |s| if (s.isLive() and (s.artifact_names.len != 0 or s.graph.include_generated)) return true;
        return false;
    }

    pub fn hasSnapshot(self: *const Config) bool {
        for (self.sources) |s| if (!s.isLive()) return true;
        return false;
    }

    /// Smallest snapshot refresh interval (0 when none is scheduled).
    pub fn snapshotRefreshMs(self: *const Config) u64 {
        var best: u64 = 0;
        for (self.sources) |s| {
            if (s.isLive() or s.refresh_interval_ms == 0) continue;
            if (best == 0 or s.refresh_interval_ms < best) best = s.refresh_interval_ms;
        }
        return best;
    }

    /// Canonical stored form: `{"sources":{...sorted...},"refresh":{...}}`.
    pub fn canonicalJsonAlloc(self: *const Config, alloc: Allocator) ![]u8 {
        var out = std.ArrayListUnmanaged(u8).empty;
        errdefer out.deinit(alloc);
        try out.appendSlice(alloc, "{\"sources\":{");
        for (self.sources, 0..) |source, i| {
            if (i != 0) try out.append(alloc, ',');
            try appendJsonString(alloc, &out, source.name);
            try out.append(alloc, ':');
            try appendSourceJson(alloc, &out, source, true);
        }
        try out.appendSlice(alloc, "},\"refresh\":{\"mode\":");
        try appendJsonString(alloc, &out, @tagName(self.refresh.mode));
        try out.appendSlice(alloc, ",\"debounce_ms\":");
        try out.print(alloc, "{d}", .{self.refresh.debounce_ms});
        try out.appendSlice(alloc, "}}");
        return try out.toOwnedSlice(alloc);
    }

    /// Public form of `context_sources` (without identities).
    pub fn publicSourcesJsonAlloc(self: *const Config, alloc: Allocator) ![]u8 {
        var out = std.ArrayListUnmanaged(u8).empty;
        errdefer out.deinit(alloc);
        try out.append(alloc, '{');
        for (self.sources, 0..) |source, i| {
            if (i != 0) try out.append(alloc, ',');
            try appendJsonString(alloc, &out, source.name);
            try out.append(alloc, ':');
            try appendSourceJson(alloc, &out, source, false);
        }
        try out.append(alloc, '}');
        return try out.toOwnedSlice(alloc);
    }

    pub fn publicRefreshJsonAlloc(self: *const Config, alloc: Allocator) ![]u8 {
        var out = std.ArrayListUnmanaged(u8).empty;
        errdefer out.deinit(alloc);
        try out.appendSlice(alloc, "{\"mode\":");
        try appendJsonString(alloc, &out, @tagName(self.refresh.mode));
        if (self.refresh.debounce_ms != 0) {
            try out.appendSlice(alloc, ",\"debounce\":");
            var buf: [32]u8 = undefined;
            try appendJsonString(alloc, &out, formatDurationMs(&buf, self.refresh.debounce_ms));
        }
        try out.append(alloc, '}');
        return try out.toOwnedSlice(alloc);
    }

    pub fn digest(self: *const Config) Digest {
        var h = Sha256.init(.{});
        for (self.sources) |source| h.update(&source.specDigest());
        hashField(&h, @tagName(self.refresh.mode));
        var out: Digest = undefined;
        h.final(&out);
        return out;
    }
};

fn appendOperand(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), operand: Operand) !void {
    if (operand.pointer.len != 0) {
        try out.appendSlice(alloc, "{\"$source\":");
        try appendJsonString(alloc, out, operand.pointer);
        try out.append(alloc, '}');
    } else try out.appendSlice(alloc, operand.literal);
}

fn appendConjunctJson(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), c: Conjunct) !void {
    try out.appendSlice(alloc, "{\"field\":");
    try appendJsonString(alloc, out, c.field);
    try out.append(alloc, ',');
    switch (c.op) {
        .term, .terms, .prefix, .match, .phrase => {
            try appendJsonString(alloc, out, Conjunct.opName(c.op));
            try out.append(alloc, ':');
            if (c.isBound()) {
                try appendOperand(alloc, out, .{ .pointer = c.source_pointer });
            } else if (c.op == .terms) {
                try out.append(alloc, '[');
                for (c.literals, 0..) |lit, j| {
                    if (j != 0) try out.append(alloc, ',');
                    try out.appendSlice(alloc, lit);
                }
                try out.append(alloc, ']');
            } else try out.appendSlice(alloc, c.literals[0]);
            if (c.op == .match) {
                try out.appendSlice(alloc, ",\"operator\":");
                try appendJsonString(alloc, out, @tagName(c.match_operator));
            }
        },
        .range => {
            try out.appendSlice(alloc, "\"range\":{");
            var first = true;
            inline for (.{ "gt", "gte", "lt", "lte" }) |name| {
                const operand = @field(c.range, name);
                if (operand.present()) {
                    if (!first) try out.append(alloc, ',');
                    first = false;
                    try out.appendSlice(alloc, "\"" ++ name ++ "\":");
                    try appendOperand(alloc, out, operand);
                }
            }
            try out.append(alloc, '}');
        },
        .similar => {
            try out.appendSlice(alloc, "\"similar\":{\"vector\":");
            try appendOperand(alloc, out, .{ .pointer = c.source_pointer });
            try out.print(alloc, ",\"threshold\":{d},\"metric\":\"{s}\",\"dims\":{d},\"model\":", .{ c.similarity.threshold, @tagName(c.similarity.metric), c.similarity.dims });
            try appendJsonString(alloc, out, c.similarity.model);
            try out.append(alloc, '}');
        },
    }
    try out.append(alloc, '}');
}

/// `"filter_query":...` (plus the lowered tree in stored form) of a query
/// or a filtered traversal.
fn appendFilterJson(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), source: Source, with_identity: bool) !void {
    if (!with_identity and source.public_filter.len != 0) {
        try out.appendSlice(alloc, "\"filter_query\":");
        try out.appendSlice(alloc, source.public_filter);
    } else {
        try out.appendSlice(alloc, "\"filter_query\":{\"conjuncts\":[");
        for (source.conjuncts, 0..) |c, i| {
            if (i != 0) try out.append(alloc, ',');
            try appendConjunctJson(alloc, out, c);
        }
        try out.appendSlice(alloc, "]}");
    }
    if (with_identity and source.tree.len != 0) {
        try out.appendSlice(alloc, ",\"filter_tree\":");
        try out.appendSlice(alloc, source.tree);
        try out.appendSlice(alloc, ",\"public_filter\":");
        try out.appendSlice(alloc, source.public_filter);
    }
}

fn appendSourceJson(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), source: Source, with_identity: bool) !void {
    try out.append(alloc, '{');
    switch (source.kind) {
        .document => {
            try out.appendSlice(alloc, "\"document\":{");
            try appendTableJson(alloc, out, source, with_identity);
            try out.appendSlice(alloc, "\"key_from\":");
            try appendJsonString(alloc, out, source.key_from);
            try out.append(alloc, '}');
        },
        .query => {
            try out.appendSlice(alloc, "\"query\":{");
            try appendTableJson(alloc, out, source, with_identity);
            if (!with_identity and source.public_filter.len != 0) {
                try out.appendSlice(alloc, "\"filter_query\":");
                try out.appendSlice(alloc, source.public_filter);
            } else {
                try out.appendSlice(alloc, "\"filter_query\":{\"conjuncts\":[");
                for (source.conjuncts, 0..) |c, i| {
                    if (i != 0) try out.append(alloc, ',');
                    try appendConjunctJson(alloc, out, c);
                }
                try out.appendSlice(alloc, "]}");
            }
            if (with_identity and source.tree.len != 0) {
                try out.appendSlice(alloc, ",\"filter_tree\":");
                try out.appendSlice(alloc, source.tree);
                try out.appendSlice(alloc, ",\"public_filter\":");
                try out.appendSlice(alloc, source.public_filter);
            }
            if (source.order_by) |o| {
                try out.appendSlice(alloc, ",\"order_by\":{\"field\":");
                try appendJsonString(alloc, out, o.field);
                try out.appendSlice(alloc, if (o.descending) ",\"order\":\"desc\"}" else ",\"order\":\"asc\"}");
            }
            try out.append(alloc, '}');
        },
        .graph => {
            const g = source.graph;
            try out.appendSlice(alloc, "\"graph\":{");
            try appendTableJson(alloc, out, source, with_identity);
            try out.appendSlice(alloc, "\"graph_index\":");
            try appendJsonString(alloc, out, g.graph_index);
            if (g.start_from.len != 0) {
                try out.appendSlice(alloc, ",\"start_from\":");
                try appendJsonString(alloc, out, g.start_from);
            }
            try out.appendSlice(alloc, ",\"edge_types\":[");
            for (g.edge_types, 0..) |t, i| {
                if (i != 0) try out.append(alloc, ',');
                try appendJsonString(alloc, out, t);
            }
            try out.print(alloc, "],\"direction\":\"{s}\",\"depth\":{d},\"max_fanout\":{d}", .{ @tagName(g.direction), g.depth, g.max_fanout });
            if (g.include_generated) try out.appendSlice(alloc, ",\"include_generated\":true");
            if (source.conjuncts.len != 0 or source.tree.len != 0) {
                try out.append(alloc, ',');
                try appendFilterJson(alloc, out, source, with_identity);
            }
            try out.append(alloc, '}');
        },
        .search => {
            const q = source.search;
            try out.appendSlice(alloc, "\"search\":{");
            try appendTableJson(alloc, out, source, with_identity);
            var first = true;
            if (q.request.len != 0) {
                first = false;
                try out.appendSlice(alloc, "\"request\":");
                try out.appendSlice(alloc, q.request);
            }
            if (q.text.present()) {
                first = false;
                try out.appendSlice(alloc, "\"text\":");
                try appendOperand(alloc, out, q.text);
                try out.appendSlice(alloc, ",\"text_field\":");
                try appendJsonString(alloc, out, q.text_field);
            }
            if (q.vector_from.len != 0) {
                if (!first) try out.append(alloc, ',');
                first = false;
                try out.appendSlice(alloc, "\"vector\":");
                try appendOperand(alloc, out, .{ .pointer = q.vector_from });
                try out.appendSlice(alloc, ",\"vector_index\":");
                try appendJsonString(alloc, out, q.vector_index);
            }
            try out.print(alloc, ",\"k\":{d}}}", .{q.k});
        },
    }
    try out.appendSlice(alloc, ",\"fields\":[");
    for (source.fields, 0..) |field, i| {
        if (i != 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, field);
    }
    try out.append(alloc, ']');
    if (source.kind == .document) {
        try out.appendSlice(alloc, if (source.required) ",\"required\":true" else ",\"required\":false");
    } else if (source.kind != .search) {
        try out.print(alloc, ",\"max_documents\":{d}", .{source.max_documents});
    }
    if (source.kind == .query and (source.hasResidual() or source.tracking == .snapshot))
        try out.print(alloc, ",\"max_candidates\":{d}", .{source.max_candidates});
    try out.print(alloc, ",\"max_bytes\":{d},\"overflow\":\"error\"", .{source.max_bytes});
    if (source.tracking == .snapshot) {
        try out.appendSlice(alloc, ",\"tracking\":\"snapshot\"");
        if (source.refresh_interval_ms != 0) {
            var buf: [32]u8 = undefined;
            try out.appendSlice(alloc, ",\"refresh_interval\":");
            try appendJsonString(alloc, out, formatDurationMs(&buf, source.refresh_interval_ms));
        }
    }
    try out.append(alloc, '}');
}

fn appendTableJson(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), source: Source, with_identity: bool) !void {
    if (source.table.len != 0) {
        try out.appendSlice(alloc, "\"table\":");
        try appendJsonString(alloc, out, source.table);
        try out.append(alloc, ',');
    }
    if (with_identity and source.table_id.len != 0) {
        try out.appendSlice(alloc, "\"table_id\":");
        try appendJsonString(alloc, out, source.table_id);
        try out.append(alloc, ',');
    }
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

/// Parse the canonical stored form produced by `Config.canonicalJsonAlloc`.
pub fn parseStoredJson(alloc: Allocator, raw: []const u8) Error!Config {
    return parseStored(alloc, alloc, raw);
}

fn parseStored(scratch: Allocator, alloc: Allocator, raw: []const u8) Error!Config {
    var parsed = std.json.parseFromSlice(std.json.Value, scratch, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidContextSourcesConfig,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidContextSourcesConfig;
    const sources = parsed.value.object.get("sources") orelse return error.InvalidContextSourcesConfig;
    const refresh = parsed.value.object.get("refresh");
    return parsePublicValue(alloc, sources, refresh, true);
}

/// Parse public `context_sources` and optional `refresh` objects. Unknown
/// fields and unsupported predicates are rejected at admission so a typo can
/// never silently widen or drop a dependency.
pub fn parsePublicValue(alloc: Allocator, sources_value: std.json.Value, refresh_value: ?std.json.Value, allow_identity: bool) Error!Config {
    return parsePublicValueWith(alloc, sources_value, refresh_value, .{ .allow_identity = allow_identity });
}

/// Lowers a public filter clause into the stored-row filter the storage
/// engine evaluates per document (`PreparedPatternFilter`). Supplied by the
/// API layer at declaration time; clauses it cannot lower are rejected.
pub const FilterLowering = struct {
    ptr: ?*anyopaque = null,
    lower_fn: *const fn (ptr: ?*anyopaque, alloc: Allocator, public_filter: std.json.Value) anyerror![]u8,
};

pub const ParseOptions = struct {
    /// Stored (canonical) form: identities and lowered trees are trusted.
    allow_identity: bool = false,
    lowering: ?FilterLowering = null,
};

pub fn parsePublicValueWith(alloc: Allocator, sources_value: std.json.Value, refresh_value: ?std.json.Value, opts: ParseOptions) Error!Config {
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    if (sources_value != .object) return error.InvalidContextSourcesConfig;
    const count = sources_value.object.count();
    if (count == 0 or count > max_sources) return error.InvalidContextSourcesConfig;
    var sources = try a.alloc(Source, count);
    var it = sources_value.object.iterator();
    var i: usize = 0;
    while (it.next()) |entry| : (i += 1) {
        sources[i] = try parseSource(a, entry.key_ptr.*, entry.value_ptr.*, opts);
    }
    std.mem.sort(Source, sources, {}, struct {
        fn lt(_: void, l: Source, r: Source) bool {
            return std.mem.lessThan(u8, l.name, r.name);
        }
    }.lt);
    var refresh = Refresh{};
    if (refresh_value) |value| switch (value) {
        .null => {},
        .object => |object| {
            var rit = object.iterator();
            while (rit.next()) |entry| {
                const key = entry.key_ptr.*;
                const field = entry.value_ptr.*;
                if (std.mem.eql(u8, key, "mode")) {
                    if (field != .string) return error.InvalidContextSourcesConfig;
                    refresh.mode = std.meta.stringToEnum(RefreshMode, field.string) orelse return error.InvalidContextSourcesConfig;
                } else if (std.mem.eql(u8, key, "debounce")) {
                    if (field != .string) return error.InvalidContextSourcesConfig;
                    refresh.debounce_ms = parseDurationMs(field.string) orelse return error.InvalidContextSourcesConfig;
                } else if (std.mem.eql(u8, key, "debounce_ms")) {
                    if (field != .integer or field.integer < 0) return error.InvalidContextSourcesConfig;
                    refresh.debounce_ms = @intCast(field.integer);
                } else return error.InvalidContextSourcesConfig;
            }
            if (refresh.debounce_ms > max_debounce_ms) return error.InvalidContextSourcesConfig;
        },
        else => return error.InvalidContextSourcesConfig,
    };
    return .{ .arena = arena, .sources = sources, .refresh = refresh };
}

pub fn parsePublicJson(alloc: Allocator, sources_raw: []const u8, refresh_raw: []const u8) Error!Config {
    var sources = std.json.parseFromSlice(std.json.Value, alloc, sources_raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidContextSourcesConfig,
    };
    defer sources.deinit();
    if (refresh_raw.len == 0) return parsePublicValue(alloc, sources.value, null, false);
    var refresh = std.json.parseFromSlice(std.json.Value, alloc, refresh_raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidContextSourcesConfig,
    };
    defer refresh.deinit();
    return parsePublicValue(alloc, sources.value, refresh.value, false);
}

fn uintField(field: std.json.Value, min: u64, max: u64) Error!u64 {
    if (field != .integer or field.integer < 0) return error.InvalidContextSourcesConfig;
    const v: u64 = @intCast(field.integer);
    if (v < min or v > max) return error.InvalidContextSourcesConfig;
    return v;
}

/// Query clauses that rank by relevance. Their membership depends on the
/// whole corpus (term statistics, competing documents, rerankers), so a
/// query using any of them is a snapshot: it registers no subscriptions and
/// its dependents are never `current`. Every other query clause decides a
/// row's membership from that row alone and is tracked live.
/// Statement clauses come first: a statement decides membership on its own,
/// so it is the reason a source is a snapshot even beside a `limit`.
pub const ranking_clauses = [_][]const u8{
    "cypher",  "sql",          "full_text_search", "semantic_search", "embeddings",
    "indexes", "merge_config", "reranker",         "exclusion_query", "graph_queries",
    "limit",   "text",         "text_field",       "vector",          "vector_index",
    "k",       "retrievers",   "fusion",           "rerank",          "post_filter",
    "graph",
};
const search_shorthands = [_][]const u8{ "text", "text_field", "vector", "vector_index", "k" };

/// The first ranking clause of a public `query` object, if any. A
/// `graph_queries` holding one plain bounded traversal is not ranking: it is
/// tracked live like a filter.
pub fn rankingClause(query: std.json.ObjectMap) ?[]const u8 {
    inline for (ranking_clauses) |clause| if (query.get(clause) != null) {
        if (comptime std.mem.eql(u8, clause, "graph_queries")) {
            if (!isLiveTraversal(query)) return clause;
        } else return clause;
    };
    return null;
}

/// Traversal options context tracking follows exactly. Anything else
/// (`edge_filter`, `edge_weight`, `limit`, metric order/filters, paths) is
/// executed by the query engine as a snapshot.
const live_traverse_keys = [_][]const u8{ "start", "direction", "edge_types", "max_depth", "max_fanout", "include_generated" };

/// One `graph_queries` entry that is a plain `traverse` within the live
/// depth bound, from the dependent row or a single `$source`-bound key,
/// with nothing beside it but `table` and `filter_query`.
pub fn isLiveTraversal(query: std.json.ObjectMap) bool {
    return liveTraversalOp(query) != null;
}

fn liveTraversalOp(query: std.json.ObjectMap) ?struct { index: []const u8, traverse: std.json.ObjectMap } {
    var it = query.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (!std.mem.eql(u8, key, "table") and !std.mem.eql(u8, key, "graph_queries") and !std.mem.eql(u8, key, "filter_query") and !std.mem.eql(u8, key, "query")) return null;
    }
    const queries = query.get("graph_queries") orelse return null;
    if (queries != .object or queries.object.count() != 1) return null;
    const op = queries.object.values()[0];
    if (op != .object or op.object.count() != 2) return null;
    const index = op.object.get("index") orelse return null;
    const traverse = op.object.get("traverse") orelse return null;
    if (index != .string or traverse != .object) return null;
    var tit = traverse.object.iterator();
    while (tit.next()) |entry| {
        const known = for (live_traverse_keys) |k| {
            if (std.mem.eql(u8, k, entry.key_ptr.*)) break true;
        } else false;
        if (!known) return null;
    }
    if (traverse.object.get("max_depth")) |d| {
        if (d != .integer or d.integer < 1 or d.integer > max_graph_depth) return null;
    }
    if (traverse.object.get("start")) |start| {
        if (start != .object or start.object.count() != 1) return null;
        const keys = start.object.get("keys") orelse return null;
        if (keys != .array or keys.array.items.len != 1) return null;
        const only = keys.array.items[0];
        if (only != .object or only.object.count() != 1 or only.object.get("$source") == null) return null;
    }
    return .{ .index = index.string, .traverse = traverse.object };
}

/// A live traversal `query`, as the internal graph target: the graph index,
/// start pointer (empty: the dependent row), shape, and its filter.
fn traversalTargetAlloc(a: Allocator, query: std.json.ObjectMap) Error!std.json.ObjectMap {
    const op = liveTraversalOp(query) orelse return error.UnsupportedContextPredicate;
    var target: std.json.ObjectMap = .empty;
    if (query.get("table")) |t| try target.put(a, "table", t);
    if (query.get("filter_query")) |f| try target.put(a, "filter_query", f);
    if (query.get("query")) |f| {
        if (query.get("filter_query") != null) return error.InvalidContextSourcesConfig;
        try target.put(a, "filter_query", f);
    }
    try target.put(a, "graph_index", .{ .string = op.index });
    var it = op.traverse.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (std.mem.eql(u8, key, "start")) {
            const pointer = entry.value_ptr.object.get("keys").?.array.items[0].object.get("$source").?;
            if (pointer != .string) return error.InvalidContextSourcesConfig;
            try target.put(a, "start_from", pointer);
        } else if (std.mem.eql(u8, key, "max_depth")) {
            try target.put(a, "depth", entry.value_ptr.*);
        } else try target.put(a, key, entry.value_ptr.*);
    }
    return target;
}

/// Clauses that make a ranked request return scored hits. A request with
/// `graph_queries` and none of these is graph-only: its members are the
/// nodes its graph operations return, not the request's hits.
const hit_clauses = [_][]const u8{ "full_text_search", "semantic_search", "embeddings", "retrievers", "text", "vector" };

/// Classify a bound request for host dispatch without materializing its
/// parameters, vectors or graph body. Match the public value predicates,
/// including member presence when a value is null.
pub const RequestShape = struct {
    cypher: bool,
    sql: bool,
    graph_only: bool,
};

/// Only for requests emitted by bindRequest, which canonicalizes every
/// literal and substitution. Public raw predicates still validate input.
pub fn boundRequestShape(alloc: Allocator, raw: []const u8) Error!RequestShape {
    return requestShape(alloc, raw, true);
}

fn requestShape(alloc: Allocator, raw: []const u8, comptime validated: bool) Error!RequestShape {
    const keys = [_][]const u8{ "cypher", "sql", "graph_queries", "graph" } ++ hit_clauses;
    var values: [keys.len]?[]const u8 = undefined;
    const json = @import("antfly-json");
    const project = if (validated) json.objectFieldsFromValidated else json.objectFields;
    project(alloc, raw, &keys, &values) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidContextSourcesConfig,
    };
    const ranked = for (values[4..]) |v| {
        if (v != null) break true;
    } else false;
    return .{
        .cypher = values[0] != null,
        .sql = values[1] != null,
        .graph_only = (values[2] != null or values[3] != null) and !ranked,
    };
}

/// A request whose members are its graph results (`graph_queries`, or the
/// stage-shaped `graph`) and that ranks no hits.
pub fn graphOnlyRequestValue(request: std.json.ObjectMap) bool {
    if (request.get("graph_queries") == null and request.get("graph") == null) return false;
    inline for (hit_clauses) |clause| if (request.get(clause) != null) return false;
    return true;
}

/// Reserved member of a stored `cypher` request: the principal the
/// statement runs as and the server's MAC over it. Admission always
/// overwrites it, so a declaration cannot name another principal.
pub const statement_grant_field = "_antfly_execution_grant_v1";

/// Artifact projections on a stored statement are bound as a canonical set.
/// Dotted suffixes select subfields of an artifact, never another name.
pub fn validStatementArtifactNames(names: []const []const u8) bool {
    if (names.len == 0 or names.len > max_fields) return false;
    for (names, 0..) |name, i| {
        if (!validName(name) or std.mem.indexOfScalar(u8, name, '.') != null) return false;
        if (i != 0 and !std.mem.lessThan(u8, names[i - 1], name)) return false;
    }
    return true;
}

pub const StatementProjection = struct {
    names: []const []const u8,
    fields: []const []const u8,
    table_id: []const u8,
};

/// The host adapter advertises support only for statements that actually
/// require a captured artifact page. The resolver also supplies its declared
/// projection, so omission of a signed name cannot select a second read.
/// Credential verification and the live policy check belong to the issuer.
pub fn requiresStatementEvidence(a: Allocator, request: []const u8, expected: ?StatementProjection) !bool {
    if (request.len == 0) return false;
    const shape = try boundRequestShape(a, request);
    if (!shape.sql and !shape.cypher) return false;
    if (shape.sql and shape.cypher) return error.InvalidContextSourcesConfig;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, request, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidContextSourcesConfig;
    const spec = parsed.value.object.get(if (shape.sql) "sql" else "cypher") orelse return error.InvalidContextSourcesConfig;
    if (spec != .object) return error.InvalidContextSourcesConfig;
    const grant = spec.object.get(statement_grant_field) orelse {
        if (expected) |projection| if (projection.names.len != 0) return error.StoredDestinationAuthorizationMissing;
        return false;
    };
    if (grant != .object) return error.StoredDestinationAuthorizationInvalid;
    const signed = grant.object.get("artifact_names") orelse {
        if (grant.object.contains("artifact_fields") or grant.object.contains("artifact_source")) return error.StoredDestinationAuthorizationInvalid;
        if (expected) |projection| if (projection.names.len != 0) {
            // Only pre-existing, explicitly anonymous grants may use the
            // original host read. Their issuer must also verify this grant.
            const principal = grant.object.get("principal") orelse return error.StoredDestinationAuthorizationInvalid;
            const signature = grant.object.get("signature") orelse return error.StoredDestinationAuthorizationInvalid;
            if (principal != .string or signature != .string or
                !std.mem.eql(u8, principal.string, "service:auth-disabled") or
                !std.mem.eql(u8, signature.string, "auth-disabled")) return error.StoredDestinationAuthorizationInvalid;
        };
        return false;
    };
    if (signed != .array or signed.array.items.len > max_fields) return error.StoredDestinationAuthorizationInvalid;
    var buffer: [max_fields][]const u8 = undefined;
    const names = buffer[0..signed.array.items.len];
    for (names, signed.array.items) |*name, item| {
        if (item != .string) return error.StoredDestinationAuthorizationInvalid;
        name.* = item.string;
    }
    if (!validStatementArtifactNames(names)) return error.StoredDestinationAuthorizationInvalid;
    const source = grant.object.get("artifact_source") orelse return error.StoredDestinationAuthorizationInvalid;
    const fields = grant.object.get("artifact_fields") orelse return error.StoredDestinationAuthorizationInvalid;
    if (source != .string or fields != .array or fields.array.items.len > max_fields) return error.StoredDestinationAuthorizationInvalid;
    if (expected) |projection| {
        if (projection.names.len != names.len or projection.fields.len != fields.array.items.len or
            !std.mem.eql(u8, projection.table_id, source.string)) return error.StoredDestinationAuthorizationInvalid;
        for (names, projection.names) |name, required| if (!std.mem.eql(u8, name, required)) return error.StoredDestinationAuthorizationInvalid;
        for (fields.array.items, projection.fields) |field, required| {
            if (field != .string or !std.mem.eql(u8, field.string, required)) return error.StoredDestinationAuthorizationInvalid;
        }
    }
    return true;
}

/// A stored request that runs a read-only Cypher statement against a graph
/// instead of a QueryRequest: `{"cypher":{graph,query,parameters?},
/// "limit"?}`. Its members are the source table's nodes the statement
/// returns, in result order, each once.
pub fn cypherRequestValue(request: std.json.ObjectMap) bool {
    return request.get("cypher") != null;
}

/// A stored request that runs a read-only SQL `SELECT`:
/// `{"sql":{statement,parameters?,database?,namespace?},"limit"?}`. Its
/// members are the source table's rows named by the result's `_id` column
/// (every table exposes its document key as `_id`), in result order, each
/// once.
pub fn sqlRequestValue(request: std.json.ObjectMap) bool {
    return request.get("sql") != null;
}

pub fn sqlRequest(alloc: Allocator, request_json: []const u8) bool {
    return (requestShape(alloc, request_json, false) catch return false).sql;
}

fn validateSqlRequest(request: std.json.ObjectMap) Error!void {
    var it = request.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (!std.mem.eql(u8, key, "sql") and !std.mem.eql(u8, key, "limit")) return error.UnsupportedContextPredicate;
    }
    const spec = request.get("sql").?;
    if (spec != .object) return error.InvalidContextSourcesConfig;
    var sit = spec.object.iterator();
    while (sit.next()) |entry| {
        const key = entry.key_ptr.*;
        const value = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "statement")) {
            if (value != .string or value.string.len == 0 or value.string.len > max_cypher_statement) return error.InvalidContextSourcesConfig;
        } else if (std.mem.eql(u8, key, "parameters")) {
            if (value != .array or value.array.items.len > 1024) return error.InvalidContextSourcesConfig;
        } else if (std.mem.eql(u8, key, "database") or std.mem.eql(u8, key, "namespace")) {
            if (value != .string or !validName(value.string)) return error.InvalidContextSourcesConfig;
        } else if (std.mem.eql(u8, key, statement_grant_field)) {
            if (value != .object) return error.InvalidContextSourcesConfig;
        } else return error.InvalidContextSourcesConfig;
    }
    if (spec.object.get("statement") == null) return error.InvalidContextSourcesConfig;
}

/// Members of a SQL source: the string values of the result's `_id` column
/// (`{"columns":[name | {"name":...}],"rows":[[...]]}`), in row order, each
/// once, at most `limit`. A result without an `_id` column cannot name
/// members and is an error.
pub fn sqlResultKeysAlloc(a: Allocator, result_json: []const u8, limit: u32) ![]const []const u8 {
    const root = try std.json.parseFromSliceLeaky(std.json.Value, a, result_json, .{});
    if (root != .object) return error.InvalidContextSourcesConfig;
    const columns = root.object.get("columns") orelse return error.InvalidContextSourcesConfig;
    const rows = root.object.get("rows") orelse return error.InvalidContextSourcesConfig;
    if (columns != .array or rows != .array) return error.InvalidContextSourcesConfig;
    const index = for (columns.array.items, 0..) |column, i| {
        const name = switch (column) {
            .string => |text| text,
            .object => |object| if (object.get("name")) |n| (if (n == .string) n.string else continue) else continue,
            else => continue,
        };
        if (std.mem.eql(u8, name, "_id")) break i;
    } else return error.ContextSqlResultWithoutId;
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    var seen = std.StringHashMapUnmanaged(void).empty;
    for (rows.array.items) |row| {
        if (keys.items.len >= limit) break;
        if (row != .array or index >= row.array.items.len) continue;
        const value = row.array.items[index];
        if (value != .string) continue;
        if ((try seen.getOrPut(a, value.string)).found_existing) continue;
        try keys.append(a, value.string);
    }
    return keys.items;
}

pub fn cypherRequest(alloc: Allocator, request_json: []const u8) bool {
    return (requestShape(alloc, request_json, false) catch return false).cypher;
}

fn validateCypherRequest(request: std.json.ObjectMap) Error!void {
    var it = request.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (!std.mem.eql(u8, key, "cypher") and !std.mem.eql(u8, key, "limit")) return error.UnsupportedContextPredicate;
    }
    const spec = request.get("cypher").?;
    if (spec != .object) return error.InvalidContextSourcesConfig;
    var sit = spec.object.iterator();
    while (sit.next()) |entry| {
        const key = entry.key_ptr.*;
        const value = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "graph")) {
            if (value != .string or !validName(value.string)) return error.InvalidContextSourcesConfig;
        } else if (std.mem.eql(u8, key, "query")) {
            if (value != .string or value.string.len == 0 or value.string.len > max_cypher_statement) return error.InvalidContextSourcesConfig;
        } else if (std.mem.eql(u8, key, "parameters")) {
            if (value != .object) return error.InvalidContextSourcesConfig;
        } else if (std.mem.eql(u8, key, statement_grant_field)) {
            if (value != .object) return error.InvalidContextSourcesConfig;
        } else return error.InvalidContextSourcesConfig;
    }
    if (spec.object.get("graph") == null or spec.object.get("query") == null) return error.InvalidContextSourcesConfig;
}

const max_cypher_statement: usize = 16 * 1024;

/// Members of a Cypher source: keys of the nodes of `table` a graph query
/// result returns (`{"rows":[[value,...],...]}` in wire form), in row and
/// column order, each once, at most `limit`. Nodes inside paths, lists,
/// and maps count; nodes of other tables are context the statement used,
/// not members.
pub fn cypherResultKeysAlloc(a: Allocator, result_json: []const u8, table: []const u8, limit: u32) ![]const []const u8 {
    const root = try std.json.parseFromSliceLeaky(std.json.Value, a, result_json, .{});
    if (root != .object) return error.InvalidCypherWireValue;
    const rows = root.object.get("rows") orelse return error.InvalidCypherWireValue;
    if (rows != .array) return error.InvalidCypherWireValue;
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    var seen = std.StringHashMapUnmanaged(void).empty;
    for (rows.array.items) |row| {
        if (keys.items.len >= limit) break;
        try collectCypherNodes(a, row, table, limit, &keys, &seen, 0);
    }
    return keys.items;
}

fn collectCypherNodes(a: Allocator, value: std.json.Value, table: []const u8, limit: u32, keys: *std.ArrayListUnmanaged([]const u8), seen: *std.StringHashMapUnmanaged(void), depth: u8) !void {
    if (keys.items.len >= limit or depth > 32) return;
    switch (value) {
        .array => |array| for (array.items) |item| try collectCypherNodes(a, item, table, limit, keys, seen, depth + 1),
        .object => |object| {
            const kind = object.get("type");
            if (kind != null and kind.? == .string and std.mem.eql(u8, kind.?.string, "node")) {
                const node = object.get("value") orelse return;
                if (node != .object) return;
                const identity = node.object.get("identity") orelse return;
                if (identity != .object) return;
                const node_table = identity.object.get("table") orelse return;
                const key = identity.object.get("key") orelse return;
                if (node_table != .string or key != .string) return;
                if (!std.mem.eql(u8, node_table.string, table)) return;
                if ((try seen.getOrPut(a, key.string)).found_existing) return;
                try keys.append(a, key.string);
                return;
            }
            // Relationships name their endpoints by identity only; their
            // nodes are members when the statement returns them.
            if (kind != null and kind.? == .string and std.mem.eql(u8, kind.?.string, "relationship")) return;
            var it = object.iterator();
            while (it.next()) |entry| try collectCypherNodes(a, entry.value_ptr.*, table, limit, keys, seen, depth + 1);
        },
        else => {},
    }
}

/// Same, over a stored request's JSON (as executed by hosts).
pub fn graphOnlyRequest(alloc: Allocator, request_json: []const u8) bool {
    return (requestShape(alloc, request_json, false) catch return false).graph_only;
}

/// Public `query` with ranking clauses, as the internal ranked-retrieval
/// target: the shorthands as they are, otherwise every clause but `table`
/// as one QueryRequest (`filter_query` included). A live `order_by` has no
/// meaning under relevance ranking and is rejected.
fn rankedTargetAlloc(a: Allocator, query: std.json.ObjectMap) Error!std.json.ObjectMap {
    if (query.get("order_by") != null) return error.UnsupportedContextPredicate;
    var shorthand = false;
    inline for (search_shorthands) |clause| if (query.get(clause) != null) {
        shorthand = true;
    };
    if (shorthand) return query;
    var target: std.json.ObjectMap = .empty;
    var request: std.json.ObjectMap = .empty;
    var it = query.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "table")) {
            try target.put(a, "table", entry.value_ptr.*);
        } else try request.put(a, entry.key_ptr.*, entry.value_ptr.*);
    }
    try target.put(a, "request", .{ .object = request });
    return target;
}

/// Effective tracking of each source of an admitted public declaration:
/// `{"<name>":{"kind","tracking","reason"?}}`. A snapshot names why: the
/// ranking clause that made it one, or `declared`.
pub fn trackingSummaryJsonAlloc(alloc: Allocator, sources_value: std.json.Value) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    if (sources_value == .object) {
        var first = true;
        var it = sources_value.object.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.* != .object) continue;
            const spec = entry.value_ptr.object;
            var kind: []const u8 = "document";
            var reason: ?[]const u8 = null;
            inline for (.{ "document", "query", "graph" }) |k| if (spec.get(k)) |target| {
                kind = k;
                if (comptime std.mem.eql(u8, k, "query")) {
                    if (target == .object) reason = rankingClause(target.object);
                }
            };
            const declared = if (spec.get("tracking")) |t| (if (t == .string) t.string else "live") else "live";
            const snapshot = reason != null or std.mem.eql(u8, declared, "snapshot");
            if (snapshot and reason == null) reason = "declared";
            if (!first) try out.append(alloc, ',');
            first = false;
            try appendJsonString(alloc, &out, entry.key_ptr.*);
            try out.appendSlice(alloc, ":{\"kind\":");
            try appendJsonString(alloc, &out, kind);
            try out.appendSlice(alloc, if (snapshot) ",\"tracking\":\"snapshot\"" else ",\"tracking\":\"live\"");
            if (reason) |r| {
                try out.appendSlice(alloc, ",\"reason\":");
                try appendJsonString(alloc, &out, r);
            }
            try out.append(alloc, '}');
        }
    }
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

fn parseSource(a: Allocator, name: []const u8, value: std.json.Value, opts: ParseOptions) Error!Source {
    if (!validName(name)) return error.InvalidContextSourcesConfig;
    if (value != .object) return error.InvalidContextSourcesConfig;
    var source = Source{ .name = try a.dupe(u8, name), .kind = .document };
    var seen_target = false;
    var tree_fields: []const []const u8 = &.{};
    var seen_required = false;
    var seen_max_documents = false;
    var seen_max_candidates = false;
    var seen_tracking = false;
    var fields = std.ArrayListUnmanaged([]const u8).empty;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const field = entry.value_ptr.*;
        const kind: ?SourceKind = std.meta.stringToEnum(SourceKind, key);
        if (kind) |k| {
            if (seen_target) return error.InvalidContextSourcesConfig;
            seen_target = true;
            if (field != .object) return error.InvalidContextSourcesConfig;
            source.kind = k;
            if (!opts.allow_identity) switch (k) {
                // Ranked retrieval and traversal are declared as a `query`
                // (ranking clauses, or one plain `graph_queries` traverse);
                // the internal kinds are not public grammar.
                .search, .graph => return error.InvalidContextSourcesConfig,
                .query => if (rankingClause(field.object) != null) {
                    source.kind = .search;
                    tree_fields = try parseTarget(a, &source, try rankedTargetAlloc(a, field.object), opts);
                    continue;
                } else if (isLiveTraversal(field.object)) {
                    source.kind = .graph;
                    tree_fields = try parseTarget(a, &source, try traversalTargetAlloc(a, field.object), opts);
                    continue;
                },
                else => {},
            };
            tree_fields = try parseTarget(a, &source, field.object, opts);
        } else if (std.mem.eql(u8, key, "fields")) {
            if (field != .array or field.array.items.len == 0 or field.array.items.len > max_fields)
                return error.InvalidContextSourcesConfig;
            for (field.array.items) |item| {
                if (item != .string or !validFieldPath(item.string)) return error.InvalidContextSourcesConfig;
                try fields.append(a, try a.dupe(u8, item.string));
            }
        } else if (std.mem.eql(u8, key, "required")) {
            if (field != .bool) return error.InvalidContextSourcesConfig;
            source.required = field.bool;
            seen_required = true;
        } else if (std.mem.eql(u8, key, "max_documents")) {
            source.max_documents = @intCast(try uintField(field, 1, max_max_documents));
            seen_max_documents = true;
        } else if (std.mem.eql(u8, key, "max_candidates")) {
            source.max_candidates = @intCast(try uintField(field, 1, max_max_candidates));
            seen_max_candidates = true;
        } else if (std.mem.eql(u8, key, "max_bytes")) {
            source.max_bytes = try uintField(field, 1, max_max_bytes);
        } else if (std.mem.eql(u8, key, "overflow")) {
            // Truncated context must never publish as complete; `error` is the
            // only admitted overflow policy (ordered top-N declares its limit).
            if (field != .string or !std.mem.eql(u8, field.string, "error")) return error.InvalidContextSourcesConfig;
        } else if (std.mem.eql(u8, key, "tracking")) {
            if (field != .string) return error.InvalidContextSourcesConfig;
            source.tracking = std.meta.stringToEnum(Tracking, field.string) orelse return error.InvalidContextSourcesConfig;
            seen_tracking = true;
        } else if (std.mem.eql(u8, key, "refresh_interval")) {
            if (field != .string) return error.InvalidContextSourcesConfig;
            source.refresh_interval_ms = parseDurationMs(field.string) orelse return error.InvalidContextSourcesConfig;
            if (source.refresh_interval_ms < 1000) return error.InvalidContextSourcesConfig;
        } else return error.InvalidContextSourcesConfig;
    }
    if (!seen_target or fields.items.len == 0) return error.InvalidContextSourcesConfig;
    if (source.kind != .document and seen_required) return error.InvalidContextSourcesConfig;
    if ((source.kind == .document or source.kind == .search) and seen_max_documents) return error.InvalidContextSourcesConfig;
    if (source.kind != .query and seen_max_candidates) return error.InvalidContextSourcesConfig;
    // Ranked retrieval has no exact per-row membership test: it is always a
    // snapshot. `tracking` defaults to it; asserting `live` is refused so a
    // ranking clause can never silently downgrade a source the caller relies
    // on being current.
    if (source.kind == .search) {
        if (seen_tracking and source.tracking != .snapshot) return error.ContextSourceRequiresSnapshot;
        source.tracking = .snapshot;
    }
    if (source.refresh_interval_ms != 0 and source.tracking != .snapshot) return error.InvalidContextSourcesConfig;
    if (source.kind == .search) source.max_documents = source.search.k;
    std.mem.sort([]const u8, fields.items, {}, struct {
        fn lt(_: void, l: []const u8, r: []const u8) bool {
            return std.mem.lessThan(u8, l, r);
        }
    }.lt);
    for (fields.items[1..], 1..) |field, idx| {
        if (std.mem.eql(u8, field, fields.items[idx - 1])) return error.InvalidContextSourcesConfig;
    }
    source.fields = fields.items;
    var relevant = std.ArrayListUnmanaged([]const u8).empty;
    try relevant.appendSlice(a, fields.items);
    try relevant.appendSlice(a, tree_fields);
    for (source.conjuncts) |c| if (!c.isEquality()) try relevant.append(a, c.field);
    if (source.order_by) |o| try relevant.append(a, o.field);
    for (source.conjuncts) |c| if (c.isEquality()) try relevant.append(a, c.field);
    sortUniqueStrings(&relevant);
    source.read_fields = relevant.items;
    var artifacts = std.ArrayListUnmanaged([]const u8).empty;
    for (relevant.items) |field| if (artifactOfField(field)) |artifact| try artifacts.append(a, artifact);
    sortUniqueStrings(&artifacts);
    source.artifact_names = artifacts.items;
    // Keep `relevant_fields` to non-equality fields plus projections, as
    // before. Query equality changes are covered by indexed subscriptions.
    var trimmed = std.ArrayListUnmanaged([]const u8).empty;
    try trimmed.appendSlice(a, fields.items);
    try trimmed.appendSlice(a, tree_fields);
    for (source.conjuncts) |c| if (!c.isEquality()) try trimmed.append(a, c.field);
    // A filtered traversal re-checks each reached row on change: equality
    // fields decide membership there too (no indexed subscription covers them).
    if (source.kind == .graph) for (source.conjuncts) |c| if (c.isEquality()) try trimmed.append(a, c.field);
    if (source.order_by) |o| try trimmed.append(a, o.field);
    sortUniqueStrings(&trimmed);
    source.relevant_fields = trimmed.items;
    return source;
}

/// Collect paths while the decoded filter is live. Retain only owned
/// field names and the canonical bytes in the declaration.
fn parseTarget(a: Allocator, source: *Source, object: std.json.ObjectMap, opts: ParseOptions) Error![]const []const u8 {
    var tree: std.json.Value = .null;
    const allow_identity = opts.allow_identity;
    var it = object.iterator();
    var seen_filter = false;
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const field = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "table")) {
            if (field != .string or !validName(field.string)) return error.InvalidContextSourcesConfig;
            source.table = try a.dupe(u8, field.string);
        } else if (allow_identity and std.mem.eql(u8, key, "table_id")) {
            if (field != .string or field.string.len == 0 or field.string.len > max_name_bytes) return error.InvalidContextSourcesConfig;
            source.table_id = try a.dupe(u8, field.string);
        } else switch (source.kind) {
            .document => if (std.mem.eql(u8, key, "key_from")) {
                if (field != .string or !validPointer(field.string)) return error.InvalidContextSourcesConfig;
                source.key_from = try a.dupe(u8, field.string);
            } else return error.InvalidContextSourcesConfig,
            // Queries and filtered traversals share the same predicate.
            .query, .graph => if (std.mem.eql(u8, key, "filter_query") or std.mem.eql(u8, key, "query")) {
                if (seen_filter) return error.InvalidContextSourcesConfig;
                seen_filter = true;
                const parsed = try parseFilter(a, field, opts);
                source.conjuncts = parsed.conjuncts;
                if (parsed.tree != .null) {
                    tree = parsed.tree;
                    source.public_filter = try stringifyAlloc(a, field);
                }
            } else if (allow_identity and std.mem.eql(u8, key, "filter_tree")) {
                if (field != .array) return error.InvalidContextSourcesConfig;
                tree = if (field.array.items.len == 0) .null else field;
            } else if (allow_identity and std.mem.eql(u8, key, "public_filter")) {
                source.public_filter = try stringifyAlloc(a, field);
            } else if (source.kind == .graph) {
                try parseGraphField(a, &source.graph, key, field);
            } else if (std.mem.eql(u8, key, "order_by")) {
                source.order_by = try parseOrderBy(a, field);
            } else return error.InvalidContextSourcesConfig,
            .search => try parseSearchField(a, &source.search, key, field, allow_identity),
        }
    }
    if (tree != .null) source.tree = try stringifyAlloc(a, tree);
    switch (source.kind) {
        .document => if (source.key_from.len == 0) return error.InvalidContextSourcesConfig,
        .query => {
            if (!seen_filter) return error.InvalidContextSourcesConfig;
            if (source.conjuncts.len == 0 and source.tree.len == 0) return error.UnsupportedContextPredicate;
            if (source.tree.len == 0) source.public_filter = "";
            var similar: usize = 0;
            for (source.conjuncts) |c| if (c.op == .similar) {
                similar += 1;
            };
            if (similar > 1) return error.UnsupportedContextPredicate;
        },
        .graph => {
            if (source.graph.graph_index.len == 0) return error.InvalidContextSourcesConfig;
            if (source.tree.len == 0) source.public_filter = "";
            var similar: usize = 0;
            for (source.conjuncts) |c| if (c.op == .similar) {
                similar += 1;
            };
            if (similar > 1) return error.UnsupportedContextPredicate;
        },
        .search => {
            const s = source.search;
            const has_text = s.text.present();
            const has_vector = s.vector_from.len != 0;
            if (s.request.len != 0) {
                if (has_text or has_vector) return error.InvalidContextSourcesConfig;
                return &.{};
            }
            if (has_text == has_vector) return error.InvalidContextSourcesConfig;
            // A bare `text` searches every text field, as `/query`'s shorthand does.
            if (has_text and s.text_field.len == 0) source.search.text_field = try a.dupe(u8, "_all");
            if (has_vector and s.vector_index.len == 0) return error.InvalidContextSourcesConfig;
        },
    }
    if (tree == .null) return &.{};
    var fields = std.ArrayListUnmanaged([]const u8).empty;
    try collectTreeFields(a, tree, false, &fields);
    sortUniqueStrings(&fields);
    return fields.items;
}

fn parseOrderBy(a: Allocator, value: std.json.Value) Error!OrderBy {
    if (value != .object) return error.InvalidContextSourcesConfig;
    var out = OrderBy{ .field = "" };
    var it = value.object.iterator();
    while (it.next()) |entry| {
        const field = entry.value_ptr.*;
        if (std.mem.eql(u8, entry.key_ptr.*, "field")) {
            if (field != .string or !validFieldPath(field.string)) return error.InvalidContextSourcesConfig;
            out.field = try a.dupe(u8, field.string);
        } else if (std.mem.eql(u8, entry.key_ptr.*, "order")) {
            if (field != .string) return error.InvalidContextSourcesConfig;
            if (std.mem.eql(u8, field.string, "desc")) {
                out.descending = true;
            } else if (!std.mem.eql(u8, field.string, "asc")) return error.InvalidContextSourcesConfig;
        } else return error.InvalidContextSourcesConfig;
    }
    if (out.field.len == 0) return error.InvalidContextSourcesConfig;
    return out;
}

fn parseGraphField(a: Allocator, g: *GraphSpec, key: []const u8, field: std.json.Value) Error!void {
    if (std.mem.eql(u8, key, "graph_index")) {
        if (field != .string or !validName(field.string)) return error.InvalidContextSourcesConfig;
        g.graph_index = try a.dupe(u8, field.string);
    } else if (std.mem.eql(u8, key, "start_from")) {
        if (field != .string or !validPointer(field.string)) return error.InvalidContextSourcesConfig;
        g.start_from = try a.dupe(u8, field.string);
    } else if (std.mem.eql(u8, key, "edge_types")) {
        if (field != .array or field.array.items.len > 32) return error.InvalidContextSourcesConfig;
        var types = std.ArrayListUnmanaged([]const u8).empty;
        for (field.array.items) |item| {
            if (item != .string or item.string.len == 0 or item.string.len > max_name_bytes) return error.InvalidContextSourcesConfig;
            try types.append(a, try a.dupe(u8, item.string));
        }
        sortUniqueStrings(&types);
        g.edge_types = types.items;
    } else if (std.mem.eql(u8, key, "direction")) {
        if (field != .string) return error.InvalidContextSourcesConfig;
        g.direction = std.meta.stringToEnum(GraphSpec.Direction, field.string) orelse return error.InvalidContextSourcesConfig;
    } else if (std.mem.eql(u8, key, "depth")) {
        g.depth = @intCast(try uintField(field, 1, max_graph_depth));
    } else if (std.mem.eql(u8, key, "max_fanout")) {
        g.max_fanout = @intCast(try uintField(field, 1, max_graph_fanout));
    } else if (std.mem.eql(u8, key, "include_generated")) {
        if (field != .bool) return error.InvalidContextSourcesConfig;
        g.include_generated = field.bool;
    } else return error.InvalidContextSourcesConfig;
}

fn parseSearchField(a: Allocator, s: *SearchSpec, key: []const u8, field: std.json.Value, stored: bool) Error!void {
    if (std.mem.eql(u8, key, "text")) {
        s.text = try parseOperand(a, field, true);
        if (s.text.literal.len != 0 and s.text.literal[0] != '"') return error.InvalidContextSourcesConfig;
    } else if (std.mem.eql(u8, key, "text_field")) {
        // Canonical declarations materialize the omitted text selector.
        // Keep the sentinel out of projection paths and public field names.
        if (field != .string or (!validFieldPath(field.string) and
            !(stored and std.mem.eql(u8, field.string, "_all")))) return error.InvalidContextSourcesConfig;
        s.text_field = try a.dupe(u8, field.string);
    } else if (std.mem.eql(u8, key, "vector")) {
        const operand = try parseOperand(a, field, false);
        if (operand.pointer.len == 0) return error.InvalidContextSourcesConfig;
        s.vector_from = operand.pointer;
    } else if (std.mem.eql(u8, key, "vector_index")) {
        if (field != .string or !validName(field.string)) return error.InvalidContextSourcesConfig;
        s.vector_index = try a.dupe(u8, field.string);
    } else if (std.mem.eql(u8, key, "k")) {
        s.k = @intCast(try uintField(field, 1, max_search_k));
    } else if (std.mem.eql(u8, key, "request")) {
        if (field != .object) return error.InvalidContextSourcesConfig;
        // The source names the table; paging would make membership a window
        // of a moving ranking.
        inline for (.{ "table", "offset", "search_after", "search_before", "count", "aggregations" }) |forbidden| {
            if (field.object.get(forbidden) != null) return error.UnsupportedContextPredicate;
        }
        // A graph-only request's members are its graph results; a top-level
        // filter does not scope graph operations, so it would silently not
        // apply. Put constraints on the graph operation instead.
        if (graphOnlyRequestValue(field.object) and (field.object.get("filter_query") != null or field.object.get("query") != null)) return error.UnsupportedContextPredicate;
        if (cypherRequestValue(field.object)) try validateCypherRequest(field.object);
        if (sqlRequestValue(field.object)) try validateSqlRequest(field.object);
        if (field.object.get("limit")) |limit| s.k = @intCast(try uintField(limit, 1, max_search_k));
        var request = std.ArrayListUnmanaged(u8).empty;
        var bindings = std.ArrayListUnmanaged(RequestBinding).empty;
        try appendCanonical(a, &request, field, &bindings);
        s.request = request.items;
        s.bindings = bindings.items;
    } else return error.InvalidContextSourcesConfig;
}

fn parseOperand(a: Allocator, value: std.json.Value, allow_literal: bool) Error!Operand {
    if (try sourceBinding(a, value)) |pointer| return .{ .pointer = pointer };
    if (!allow_literal) return error.InvalidContextSourcesConfig;
    const lit = (try canonicalScalarAlloc(a, value)) orelse return error.UnsupportedContextPredicate;
    return .{ .literal = lit };
}

const ParsedFilter = struct {
    conjuncts: []const Conjunct,
    tree: std.json.Value,
};

pub const max_tree_nodes: usize = 128;
const max_tree_depth: usize = 16;
/// `$source` bindings inside lowered row filters travel as this string
/// prefix plus the pointer, replaced by the bound value at binding time.
pub const row_binding_prefix = "$source:";

/// Admitted grammar: Antfly's `filter_query` Query shape. `bool`
/// (`must`/`filter`/`should`/`must_not`/`minimum_should_match`),
/// `conjuncts`, `disjuncts` (`min`), `match_all`, and `match_none` compose
/// clauses. Native clauses are evaluated by context resolution itself:
/// `term`, `terms`, `range` (`gt`/`gte`/`lt`/`lte`), `numeric_range` and
/// `term_range` (`min`/`max`/`inclusive_*`), `prefix`, `match` and
/// `match_phrase` (pinned analyzer), and `similar`. Every other row-decidable
/// clause (wildcard, regexp, fuzzy, date/IP ranges, geo, `bool` fields,
/// `exists`, `doc_id`, `equals`/`contains`/`matches`) is lowered once by the
/// API into a storage row filter and evaluated per row by the storage
/// engine. Native clauses at the top level of the conjunction index
/// subscriptions; everything else is a per-subscriber residual. Clauses whose
/// membership depends on the corpus (scored full-text, `query_string`,
/// `multi_match`, nearest-k) are rejected for live tracking.
fn parseFilter(a: Allocator, value: std.json.Value, opts: ParseOptions) Error!ParsedFilter {
    if (value != .object) return error.UnsupportedContextPredicate;
    var top = std.ArrayListUnmanaged(std.json.Value).empty;
    try flattenAnd(a, value, &top);
    var list = std.ArrayListUnmanaged(Conjunct).empty;
    var rest = std.ArrayListUnmanaged(u8).empty;
    var nodes: usize = 0;
    for (top.items) |item| {
        if (nativeConjunct(a, item)) |c| {
            if (list.items.len < max_conjuncts) {
                try list.append(a, c);
                continue;
            }
        } else |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidContextSourcesConfig => return error.InvalidContextSourcesConfig,
            else => {},
        }
        try rest.append(a, if (rest.items.len == 0) '[' else ',');
        try appendTreeNode(a, &rest, item, opts, 0, &nodes);
    }
    var tree: std.json.Value = .null;
    if (rest.items.len != 0) {
        try rest.append(a, ']');
        tree = try parseContextValue(a, rest.items);
    }
    // Canonical member order: conjunction is commutative, so sort by field
    // then operator so equivalent declarations share one identity.
    std.mem.sort(Conjunct, list.items, {}, struct {
        fn lt(_: void, l: Conjunct, r: Conjunct) bool {
            return switch (std.mem.order(u8, l.field, r.field)) {
                .lt => true,
                .gt => false,
                .eq => @backingInt(l.op) < @backingInt(r.op),
            };
        }
    }.lt);
    var bound_sets: usize = 0;
    for (list.items) |c| if (c.op == .terms and c.isBound()) {
        bound_sets += 1;
    };
    // A dependent subscribes to the cartesian product of its bound sets; one
    // bound set keeps that linear in the bound values.
    if (bound_sets > 1) return error.UnsupportedContextPredicate;
    return .{ .conjuncts = list.items, .tree = tree };
}

/// Top-level conjunction members (nested `conjuncts`, and `bool` with only
/// `must`/`filter`, are flattened).
fn flattenAnd(a: Allocator, value: std.json.Value, out: *std.ArrayListUnmanaged(std.json.Value)) Error!void {
    if (value != .object) return error.UnsupportedContextPredicate;
    const o = value.object;
    if (o.get("conjuncts")) |items| {
        if (items != .array) return error.UnsupportedContextPredicate;
        for (items.array.items) |item| try flattenAnd(a, item, out);
        return;
    }
    if (o.get("bool")) |body| if (body == .object) {
        const b = body.object;
        var required: usize = 0;
        inline for (.{ "must", "filter" }) |name| if (b.get(name)) |items| {
            if (items != .array) return error.UnsupportedContextPredicate;
            required += items.array.items.len;
        };
        if (required != 0) {
            for ([_][]const u8{ "must", "filter" }) |name| if (b.get(name)) |items| {
                for (items.array.items) |item| try flattenAnd(a, item, out);
            };
            // The optional/negated part stays one residual clause, with the
            // effective `should` minimum made explicit (the required members
            // it was relative to are now separate conjuncts).
            const should_len: usize = if (b.get("should")) |sv| (if (sv == .array) sv.array.items.len else return error.UnsupportedContextPredicate) else 0;
            var min: usize = 0;
            if (b.get("minimum_should_match") orelse b.get("min_should")) |m| min = @intCast(try uintField(m, 0, should_len));
            var rest: std.json.ObjectMap = .empty;
            if (min > 0) {
                try rest.put(a, "should", b.get("should").?);
                try rest.put(a, "minimum_should_match", .{ .integer = @intCast(min) });
            }
            if (b.get("must_not")) |mn| try rest.put(a, "must_not", mn);
            if (rest.count() != 0) {
                var wrapper: std.json.ObjectMap = .empty;
                try wrapper.put(a, "bool", .{ .object = rest });
                try out.append(a, .{ .object = wrapper });
            }
            return;
        }
    };
    try out.append(a, value);
}

/// A native clause, or an error when the clause is not one.
fn nativeConjunct(a: Allocator, value: std.json.Value) Error!Conjunct {
    if (value != .object) return error.UnsupportedContextPredicate;
    // `case_insensitive` term/prefix and fuzzy `term` queries are storage
    // clauses, not native equality.
    if (value.object.get("case_insensitive")) |ci| if (ci != .bool or ci.bool) return error.UnsupportedContextPredicate;
    inline for (.{ "fuzziness", "prefix_length" }) |name| if (value.object.get(name) != null) return error.UnsupportedContextPredicate;
    return parseConjunct(a, value);
}

fn isNativeTextClause(value: std.json.Value) bool {
    if (value != .object) return false;
    inline for (.{ "match", "match_phrase", "similar" }) |name| if (value.object.get(name) != null) return true;
    return false;
}

fn appendTreeNode(a: Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value, opts: ParseOptions, depth: usize, nodes: *usize) Error!void {
    nodes.* += 1;
    if (nodes.* > max_tree_nodes or depth > max_tree_depth) return error.ContextBudgetExceeded;
    if (value != .object) return error.UnsupportedContextPredicate;
    const o = value.object;
    // Already canonical (stored trees are re-validated through this path).
    if (opts.allow_identity) {
        if (o.get("row")) |row| {
            if (o.count() != 1 or row != .object) return error.InvalidContextSourcesConfig;
            try out.appendSlice(a, "{\"row\":");
            try appendCanonicalValue(a, out, row);
            try out.append(a, '}');
            return;
        }
    }
    if (o.get("match_all") != null and o.count() <= 2) return out.appendSlice(a, "{\"all\":true}");
    if (o.get("match_none") != null and o.count() <= 2) return out.appendSlice(a, "{\"none\":true}");
    if (o.get("conjuncts")) |items| {
        if (items != .array or items.array.items.len == 0) return error.UnsupportedContextPredicate;
        return appendTreeList(a, out, "and", items.array.items, null, opts, depth, nodes);
    }
    if (o.get("disjuncts")) |items| {
        if (items != .array or items.array.items.len == 0) return error.UnsupportedContextPredicate;
        const min: usize = if (o.get("min")) |m| @intCast(try uintField(m, 0, items.array.items.len)) else 1;
        return appendTreeList(a, out, "or", items.array.items, @max(min, 1), opts, depth, nodes);
    }
    const bool_body: ?std.json.ObjectMap = if (o.get("bool")) |b| (if (b == .object) b.object else return error.UnsupportedContextPredicate) else if (o.get("must") != null or o.get("should") != null or o.get("must_not") != null or (o.get("filter") != null and o.get("field") == null)) o else null;
    if (bool_body) |b| return appendBoolNode(a, out, b, opts, depth, nodes);
    if (nativeConjunct(a, value)) |c| {
        return appendConjunctJson(a, out, c);
    } else |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => if (isNativeTextClause(value)) return err,
    }
    return appendRowNode(a, out, value, opts);
}

fn appendTreeList(a: Allocator, out: *std.ArrayListUnmanaged(u8), op: []const u8, items: []const std.json.Value, min: ?usize, opts: ParseOptions, depth: usize, nodes: *usize) Error!void {
    try out.appendSlice(a, "{\"");
    try out.appendSlice(a, op);
    try out.appendSlice(a, "\":[");
    for (items, 0..) |item, i| {
        if (i != 0) try out.append(a, ',');
        try appendTreeNode(a, out, item, opts, depth + 1, nodes);
    }
    try out.append(a, ']');
    if (min) |m| try out.print(a, ",\"min\":{d}", .{m});
    try out.append(a, '}');
}

/// `bool` in filter context: `must` and `filter` are required; `should`
/// needs `minimum_should_match` members (at least one when nothing else is
/// required); `must_not` excludes. Mirrors the storage engine's semantics.
fn appendBoolNode(a: Allocator, out: *std.ArrayListUnmanaged(u8), b: std.json.ObjectMap, opts: ParseOptions, depth: usize, nodes: *usize) Error!void {
    var it = b.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const known = for ([_][]const u8{ "must", "filter", "should", "must_not", "minimum_should_match", "min_should", "boost" }) |k| {
            if (std.mem.eql(u8, k, key)) break true;
        } else false;
        if (!known) return error.UnsupportedContextPredicate;
    }
    const Clause = struct {
        fn items(v: ?std.json.Value) Error![]const std.json.Value {
            const value = v orelse return &.{};
            return switch (value) {
                .array => |array| array.items,
                .object => (&value)[0..1],
                else => error.UnsupportedContextPredicate,
            };
        }
        fn members(v: ?std.json.Value, comptime key: []const u8) Error![]const std.json.Value {
            // BooleanQuery wraps clauses in `{"conjuncts":[..]}`/`{"disjuncts":[..]}`.
            const value = v orelse return &.{};
            if (value == .object) if (value.object.get(key)) |inner| return items(inner);
            return items(value);
        }
    };
    var required = std.ArrayListUnmanaged(std.json.Value).empty;
    try required.appendSlice(a, try Clause.members(b.get("must"), "conjuncts"));
    try required.appendSlice(a, try Clause.items(b.get("filter")));
    const should = try Clause.members(b.get("should"), "disjuncts");
    const must_not = try Clause.members(b.get("must_not"), "disjuncts");
    const floor: usize = if (required.items.len == 0 and should.len > 0) 1 else 0;
    var min = floor;
    if (b.get("minimum_should_match") orelse b.get("min_should")) |m| min = @max(floor, @as(usize, @intCast(try uintField(m, 0, should.len))));
    if (b.get("should")) |sv| if (sv == .object) if (sv.object.get("min")) |m| {
        min = @max(floor, @as(usize, @intCast(try uintField(m, 0, should.len))));
    };
    var parts: usize = 0;
    try out.appendSlice(a, "{\"and\":[");
    for (required.items) |item| {
        if (parts != 0) try out.append(a, ',');
        parts += 1;
        try appendTreeNode(a, out, item, opts, depth + 1, nodes);
    }
    if (min > 0) {
        if (parts != 0) try out.append(a, ',');
        parts += 1;
        try appendTreeList(a, out, "or", should, min, opts, depth + 1, nodes);
    }
    if (must_not.len != 0) {
        if (parts != 0) try out.append(a, ',');
        parts += 1;
        try appendTreeList(a, out, "not", must_not, null, opts, depth + 1, nodes);
    }
    if (parts == 0) try out.appendSlice(a, "{\"all\":true}");
    try out.appendSlice(a, "]}");
}

/// Lower one storage-evaluated clause. `$source` bindings travel as
/// `row_binding_prefix` strings that must survive lowering as whole values.
fn appendRowNode(a: Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value, opts: ParseOptions) Error!void {
    const lowering = opts.lowering orelse return error.UnsupportedContextPredicate;
    var bindings = std.ArrayListUnmanaged([]const u8).empty;
    const placeheld = try replaceBindingsAlloc(a, value, &bindings);
    const lowered = lowering.lower_fn(lowering.ptr, a, placeheld) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.UnsupportedContextPredicate,
    };
    const row = parseContextValue(a, lowered) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.UnsupportedContextPredicate,
    };
    if (row != .object) return error.UnsupportedContextPredicate;
    var found = std.ArrayListUnmanaged([]const u8).empty;
    try collectRowBindings(a, row, &found);
    for (bindings.items) |pointer| {
        const survived = for (found.items) |f| {
            if (std.mem.eql(u8, f, pointer)) break true;
        } else false;
        // A binding the lowering transformed (case folding, escaping into a
        // pattern) cannot be substituted safely.
        if (!survived) return error.UnsupportedContextPredicate;
    }
    try out.appendSlice(a, "{\"row\":");
    try appendCanonicalValue(a, out, row);
    try out.append(a, '}');
}

fn replaceBindingsAlloc(a: Allocator, value: std.json.Value, bindings: *std.ArrayListUnmanaged([]const u8)) Error!std.json.Value {
    switch (value) {
        .object => |o| {
            if (try sourceBinding(a, value)) |pointer| {
                try bindings.append(a, pointer);
                return .{ .string = try std.mem.concat(a, u8, &.{ row_binding_prefix, pointer }) };
            }
            var copy: std.json.ObjectMap = .empty;
            var it = o.iterator();
            while (it.next()) |entry| try copy.put(a, entry.key_ptr.*, try replaceBindingsAlloc(a, entry.value_ptr.*, bindings));
            return .{ .object = copy };
        },
        .array => |array| {
            var copy = std.json.Array.init(a);
            for (array.items) |item| try copy.append(try replaceBindingsAlloc(a, item, bindings));
            return .{ .array = copy };
        },
        .string => |text| {
            if (std.mem.startsWith(u8, text, row_binding_prefix)) return error.UnsupportedContextPredicate;
            return value;
        },
        else => return value,
    }
}

fn collectRowBindings(a: Allocator, value: std.json.Value, out: *std.ArrayListUnmanaged([]const u8)) !void {
    switch (value) {
        .object => |o| {
            var it = o.iterator();
            while (it.next()) |entry| try collectRowBindings(a, entry.value_ptr.*, out);
        },
        .array => |array| for (array.items) |item| try collectRowBindings(a, item, out),
        .string => |text| if (std.mem.startsWith(u8, text, row_binding_prefix)) try out.append(a, text[row_binding_prefix.len..]),
        else => {},
    }
}

fn stringifyAlloc(a: Allocator, value: std.json.Value) ![]const u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    try appendCanonicalValue(a, &out, value);
    return out.items;
}

/// Malformed declarations can be ignored by topology discovery. A
/// transient allocation failure must abort the refresh so a missing
/// dependency cannot become part of a cached or committed catalog.
fn parseContextValue(a: Allocator, raw: []const u8) Error!std.json.Value {
    return std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidContextSourcesConfig,
    };
}

/// Field paths a canonical tree reads (native leaves and row filters).
fn collectTreeFields(a: Allocator, value: std.json.Value, in_row: bool, out: *std.ArrayListUnmanaged([]const u8)) !void {
    switch (value) {
        .object => |o| {
            var it = o.iterator();
            while (it.next()) |entry| {
                const key = entry.key_ptr.*;
                const child = entry.value_ptr.*;
                if (std.mem.eql(u8, key, "row")) {
                    try collectTreeFields(a, child, true, out);
                } else if ((std.mem.eql(u8, key, "field") or (in_row and std.mem.eql(u8, key, "path"))) and child == .string) {
                    try out.append(a, try pointerToFieldPath(a, child.string));
                } else try collectTreeFields(a, child, in_row, out);
            }
        },
        .array => |array| for (array.items) |item| try collectTreeFields(a, item, in_row, out),
        else => {},
    }
}

/// `/a/b` (JSON pointer) or `a.b` (dotted) to the dotted form.
fn pointerToFieldPath(a: Allocator, path: []const u8) ![]const u8 {
    if (path.len == 0 or path[0] != '/') return a.dupe(u8, path);
    var out = std.ArrayListUnmanaged(u8).empty;
    var it = std.mem.splitScalar(u8, path[1..], '/');
    var first = true;
    while (it.next()) |segment| {
        if (!first) try out.append(a, '.');
        first = false;
        var buf: [max_pointer_bytes]u8 = undefined;
        try out.appendSlice(a, unescapePointerToken(&buf, segment) orelse segment);
    }
    return out.items;
}

fn parseConjunct(a: Allocator, value: std.json.Value) Error!Conjunct {
    if (value != .object) return error.UnsupportedContextPredicate;
    if (value.object.get("min") != null or value.object.get("max") != null) return parseMinMaxRange(a, value.object);
    var field_name: ?[]const u8 = null;
    var conjunct = Conjunct{ .field = "", .op = .term };
    var seen_value = false;
    var seen_operator = false;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const field = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "field")) {
            if (field != .string or !validFieldPath(field.string)) return error.InvalidContextSourcesConfig;
            field_name = try a.dupe(u8, field.string);
            continue;
        }
        // Filter context has no scoring.
        if (std.mem.eql(u8, key, "boost") or std.mem.eql(u8, key, "case_insensitive")) continue;
        if (std.mem.eql(u8, key, "analyzer")) {
            // Live `match` evaluates rows with the pinned analyzer only.
            if (field != .string or !std.mem.eql(u8, field.string, match_analyzer)) return error.UnsupportedContextPredicate;
            continue;
        }
        if (std.mem.eql(u8, key, "operator")) {
            if (field != .string) return error.InvalidContextSourcesConfig;
            conjunct.match_operator = std.meta.stringToEnum(MatchOperator, field.string) orelse return error.InvalidContextSourcesConfig;
            seen_operator = true;
            continue;
        }
        const op: Conjunct.Op = if (std.mem.eql(u8, key, "match_phrase"))
            .phrase
        else if (std.mem.eql(u8, key, "phrase"))
            return error.UnsupportedContextPredicate
        else
            std.meta.stringToEnum(Conjunct.Op, key) orelse return error.UnsupportedContextPredicate;
        if (seen_value) return error.UnsupportedContextPredicate;
        seen_value = true;
        conjunct.op = op;
        switch (op) {
            .term, .prefix, .match, .phrase => {
                if (try sourceBinding(a, field)) |pointer| {
                    conjunct.source_pointer = pointer;
                } else {
                    const lit = (try canonicalScalarAlloc(a, field)) orelse return error.UnsupportedContextPredicate;
                    if (op != .term and lit[0] != '"') return error.UnsupportedContextPredicate;
                    const lits = try a.alloc([]const u8, 1);
                    lits[0] = lit;
                    conjunct.literals = lits;
                }
            },
            .terms => {
                if (try sourceBinding(a, field)) |pointer| {
                    conjunct.source_pointer = pointer;
                } else {
                    if (field != .array or field.array.items.len == 0 or field.array.items.len > max_set_values)
                        return error.UnsupportedContextPredicate;
                    var lits = std.ArrayListUnmanaged([]const u8).empty;
                    for (field.array.items) |item| {
                        const lit = (try canonicalScalarAlloc(a, item)) orelse return error.UnsupportedContextPredicate;
                        try lits.append(a, lit);
                    }
                    sortUniqueStrings(&lits);
                    conjunct.literals = lits.items;
                }
            },
            .range => {
                if (field != .object or field.object.count() == 0) return error.UnsupportedContextPredicate;
                var rit = field.object.iterator();
                while (rit.next()) |bound| {
                    const operand = try parseOperand(a, bound.value_ptr.*, true);
                    if (std.mem.eql(u8, bound.key_ptr.*, "gt")) {
                        conjunct.range.gt = operand;
                    } else if (std.mem.eql(u8, bound.key_ptr.*, "gte")) {
                        conjunct.range.gte = operand;
                    } else if (std.mem.eql(u8, bound.key_ptr.*, "lt")) {
                        conjunct.range.lt = operand;
                    } else if (std.mem.eql(u8, bound.key_ptr.*, "lte")) {
                        conjunct.range.lte = operand;
                    } else return error.UnsupportedContextPredicate;
                }
                if (conjunct.range.gt.present() and conjunct.range.gte.present()) return error.UnsupportedContextPredicate;
                if (conjunct.range.lt.present() and conjunct.range.lte.present()) return error.UnsupportedContextPredicate;
            },
            .similar => {
                if (field != .object) return error.UnsupportedContextPredicate;
                var seen_threshold = false;
                var sit = field.object.iterator();
                while (sit.next()) |opt| {
                    const v = opt.value_ptr.*;
                    const name = opt.key_ptr.*;
                    if (std.mem.eql(u8, name, "vector")) {
                        conjunct.source_pointer = (try sourceBinding(a, v)) orelse return error.UnsupportedContextPredicate;
                    } else if (std.mem.eql(u8, name, "threshold")) {
                        conjunct.similarity.threshold = switch (v) {
                            .float => |f| f,
                            .integer => |n| @floatFromInt(n),
                            else => return error.InvalidContextSourcesConfig,
                        };
                        seen_threshold = true;
                    } else if (std.mem.eql(u8, name, "metric")) {
                        if (v != .string) return error.InvalidContextSourcesConfig;
                        conjunct.similarity.metric = std.meta.stringToEnum(Metric, v.string) orelse return error.InvalidContextSourcesConfig;
                    } else if (std.mem.eql(u8, name, "dims")) {
                        conjunct.similarity.dims = @intCast(try uintField(v, 1, max_vector_dims));
                    } else if (std.mem.eql(u8, name, "model")) {
                        if (v != .string or v.string.len == 0 or v.string.len > max_pointer_bytes) return error.InvalidContextSourcesConfig;
                        conjunct.similarity.model = try a.dupe(u8, v.string);
                    } else return error.UnsupportedContextPredicate;
                }
                const s = conjunct.similarity;
                if (!seen_threshold or s.dims == 0 or s.model.len == 0 or conjunct.source_pointer.len == 0)
                    return error.InvalidContextSourcesConfig;
                if (s.metric == .cosine and (s.threshold < -1 or s.threshold > 1)) return error.InvalidContextSourcesConfig;
            },
        }
    }
    conjunct.field = field_name orelse return error.UnsupportedContextPredicate;
    if (!seen_value) return error.UnsupportedContextPredicate;
    if (seen_operator and conjunct.op != .match) return error.UnsupportedContextPredicate;
    return conjunct;
}

/// `numeric_range`/`term_range`: `min` (inclusive by default) and `max`
/// (exclusive by default), as the storage engine evaluates them.
fn parseMinMaxRange(a: Allocator, o: std.json.ObjectMap) Error!Conjunct {
    var conjunct = Conjunct{ .field = "", .op = .range };
    var inclusive_min = true;
    var inclusive_max = false;
    var min: ?Operand = null;
    var max: ?Operand = null;
    var it = o.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const v = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "field")) {
            if (v != .string or !validFieldPath(v.string)) return error.InvalidContextSourcesConfig;
            conjunct.field = try a.dupe(u8, v.string);
        } else if (std.mem.eql(u8, key, "min")) {
            min = try parseOperand(a, v, true);
        } else if (std.mem.eql(u8, key, "max")) {
            max = try parseOperand(a, v, true);
        } else if (std.mem.eql(u8, key, "inclusive_min")) {
            if (v != .bool) return error.InvalidContextSourcesConfig;
            inclusive_min = v.bool;
        } else if (std.mem.eql(u8, key, "inclusive_max")) {
            if (v != .bool) return error.InvalidContextSourcesConfig;
            inclusive_max = v.bool;
        } else if (!std.mem.eql(u8, key, "boost")) return error.UnsupportedContextPredicate;
    }
    if (conjunct.field.len == 0 or (min == null and max == null)) return error.UnsupportedContextPredicate;
    if (min) |m| {
        if (inclusive_min) conjunct.range.gte = m else conjunct.range.gt = m;
    }
    if (max) |m| {
        if (inclusive_max) conjunct.range.lte = m else conjunct.range.lt = m;
    }
    return conjunct;
}

fn sourceBinding(a: Allocator, value: std.json.Value) Error!?[]const u8 {
    if (value != .object) return null;
    const pointer = value.object.get("$source") orelse return null;
    if (value.object.count() != 1) return error.UnsupportedContextPredicate;
    if (pointer != .string or !validPointer(pointer.string)) return error.InvalidContextSourcesConfig;
    return try a.dupe(u8, pointer.string);
}

fn validName(name: []const u8) bool {
    if (name.len == 0 or name.len > max_name_bytes) return false;
    for (name) |c| switch (c) {
        'a'...'z', 'A'...'Z', '0'...'9', '_', '-', '.' => {},
        else => return false,
    };
    return true;
}

/// Virtual namespace exposing a row's generated artifacts to context sources:
/// `_artifacts.<artifact>[.<path>]` reads the named asset (parsed JSON or
/// text), chunk stream (array of chunk payloads), or document embedding
/// (vector). Admission rejects artifacts that depend on the consuming
/// enrichment, so a context source is always strictly downstream.
pub const artifacts_prefix = "_artifacts.";

/// Artifact named by a virtual `_artifacts.` field path, if any.
pub fn artifactOfField(path: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, path, artifacts_prefix)) return null;
    const rest = path[artifacts_prefix.len..];
    const end = std.mem.indexOfScalar(u8, rest, '.') orelse rest.len;
    return rest[0..end];
}

/// Field paths are dotted names. Other fields starting with `_` are reserved
/// for engine-owned metadata and rejected.
fn validFieldPath(path: []const u8) bool {
    if (path.len == 0 or path.len > max_pointer_bytes) return false;
    if (artifactOfField(path)) |artifact| return validName(artifact) and !std.mem.endsWith(u8, path, ".");
    if (path[0] == '_') return false;
    var segments = std.mem.splitScalar(u8, path, '.');
    while (segments.next()) |segment| if (segment.len == 0) return false;
    return true;
}

fn validPointer(pointer: []const u8) bool {
    return pointer.len > 1 and pointer.len <= max_pointer_bytes and pointer[0] == '/';
}

fn sortUniqueStrings(list: *std.ArrayListUnmanaged([]const u8)) void {
    std.mem.sort([]const u8, list.items, {}, struct {
        fn lt(_: void, l: []const u8, r: []const u8) bool {
            return std.mem.lessThan(u8, l, r);
        }
    }.lt);
    var w: usize = 0;
    for (list.items) |item| {
        if (w != 0 and std.mem.eql(u8, list.items[w - 1], item)) continue;
        list.items[w] = item;
        w += 1;
    }
    list.items.len = w;
}

pub fn parseDurationMs(text: []const u8) ?u64 {
    if (text.len < 2) return null;
    const Unit = struct { suffix: []const u8, ms: u64 };
    const units = [_]Unit{ .{ .suffix = "ms", .ms = 1 }, .{ .suffix = "s", .ms = 1000 }, .{ .suffix = "m", .ms = 60_000 }, .{ .suffix = "h", .ms = 3_600_000 } };
    for (units) |unit| {
        if (!std.mem.endsWith(u8, text, unit.suffix)) continue;
        const digits = text[0 .. text.len - unit.suffix.len];
        if (digits.len == 0) return null;
        for (digits) |c| if (c < '0' or c > '9') {
            // "ms" also ends with "s": let the loop try the next unit.
            if (unit.ms != 1000 or !std.mem.endsWith(u8, text, "ms")) return null;
            break;
        };
        const n = std.fmt.parseInt(u64, digits, 10) catch continue;
        return std.math.mul(u64, n, unit.ms) catch null;
    }
    return null;
}

fn formatDurationMs(buf: []u8, ms: u64) []const u8 {
    if (ms % 3_600_000 == 0) return std.fmt.bufPrint(buf, "{d}h", .{ms / 3_600_000}) catch unreachable;
    if (ms % 60_000 == 0) return std.fmt.bufPrint(buf, "{d}m", .{ms / 60_000}) catch unreachable;
    if (ms % 1000 == 0) return std.fmt.bufPrint(buf, "{d}s", .{ms / 1000}) catch unreachable;
    return std.fmt.bufPrint(buf, "{d}ms", .{ms}) catch unreachable;
}

/// Host hook that maps a public table name to its immutable identity. Hosts
/// return null for unknown or unauthorized tables (admission then fails), and
/// should map the enrichment's own table to its own identity.
pub const TableResolver = struct {
    ptr: *anyopaque,
    resolve_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table: []const u8) anyerror!?[]u8,

    pub fn resolve(self: TableResolver, alloc: Allocator, table: []const u8) !?[]u8 {
        return self.resolve_fn(self.ptr, alloc, table);
    }
};

/// Canonicalize public `context_sources` (and optional `refresh`) into the
/// stored form, resolving every named table through `resolver`. Without a
/// resolver, named tables stay unresolved and catalog admission rejects them;
/// unnamed sources target the enrichment's own table.
pub fn canonicalFromPublicAlloc(alloc: Allocator, sources_value: std.json.Value, refresh_value: ?std.json.Value, resolver: ?TableResolver, lowering: ?FilterLowering) ![]u8 {
    var config = try parsePublicValueWith(alloc, sources_value, refresh_value, .{ .lowering = lowering });
    defer config.deinit();
    try resolveTables(alloc, &config, resolver);
    return config.canonicalJsonAlloc(alloc);
}

/// Re-resolve table identities of an already stored declaration from table
/// names (restore, import, or a host re-validating a client-supplied stored
/// form). Client-provided identities are never trusted.
pub fn reresolveStoredAlloc(alloc: Allocator, stored: []const u8, resolver: ?TableResolver) ![]u8 {
    var config = try parseStoredJson(alloc, stored);
    defer config.deinit();
    for (config.sources) |*source| @constCast(source).table_id = "";
    try resolveTables(alloc, &config, resolver);
    return config.canonicalJsonAlloc(alloc);
}

fn resolveTables(alloc: Allocator, config: *Config, resolver: ?TableResolver) !void {
    const r = resolver orelse return;
    const a = config.arena.allocator();
    for (config.sources) |*source| {
        if (source.table.len == 0) continue;
        const id = (try r.resolve(alloc, source.table)) orelse return error.UnknownContextSourceTable;
        defer alloc.free(id);
        if (id.len == 0 or id.len > max_name_bytes) return error.UnknownContextSourceTable;
        @constCast(source).table_id = try a.dupe(u8, id);
    }
}

/// Distinct foreign table identities referenced by a declaration.
pub fn foreignTableIdsAlloc(alloc: Allocator, config: *const Config, own_table_id: []const u8) ![][]const u8 {
    var out = std.ArrayListUnmanaged([]const u8).empty;
    errdefer out.deinit(alloc);
    for (config.sources) |source| {
        if (source.table_id.len == 0 or std.mem.eql(u8, source.table_id, own_table_id)) continue;
        var seen = false;
        for (out.items) |id| if (std.mem.eql(u8, id, source.table_id)) {
            seen = true;
        };
        if (!seen) try out.append(alloc, source.table_id);
    }
    return try out.toOwnedSlice(alloc);
}

// ---------------------------------------------------------------------------
// Canonical scalars, pointers, projection
// ---------------------------------------------------------------------------

/// Canonical bytes for a JSON scalar. Integral floats collapse to integers so
/// `1` and `1.0` bind identically. Objects/arrays/null are not scalars.
pub fn canonicalScalarAlloc(alloc: Allocator, value: std.json.Value) Allocator.Error!?[]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    switch (value) {
        .string => |s| try appendJsonString(alloc, &out, s),
        .integer => |n| try out.print(alloc, "{d}", .{n}),
        .number_string => |s| {
            const f = std.fmt.parseFloat(f64, s) catch return null;
            // A valid JSON number can exceed the finite range of f64.
            // Retain that literal instead of emitting an invalid "inf".
            if (std.math.isFinite(f)) try appendCanonicalFloat(alloc, &out, f) else try out.appendSlice(alloc, s);
        },
        .float => |f| try appendCanonicalFloat(alloc, &out, f),
        .bool => |b| try out.appendSlice(alloc, if (b) "true" else "false"),
        else => return null,
    }
    return try out.toOwnedSlice(alloc);
}

fn appendCanonicalFloat(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), f: f64) !void {
    if (std.math.isFinite(f) and @floor(f) == f and @abs(f) < 9.007199254740992e15) {
        try out.print(alloc, "{d}", .{@as(i64, @intFromFloat(f))});
    } else {
        try out.print(alloc, "{e}", .{f});
    }
}

/// RFC 6901 JSON pointer lookup.
pub fn resolvePointer(root: std.json.Value, pointer: []const u8) ?std.json.Value {
    if (pointer.len == 0) return root;
    if (pointer[0] != '/') return null;
    var current = root;
    var tokens = std.mem.splitScalar(u8, pointer[1..], '/');
    var buf: [max_pointer_bytes]u8 = undefined;
    while (tokens.next()) |raw_token| {
        const token = unescapePointerToken(&buf, raw_token) orelse return null;
        switch (current) {
            .object => |object| current = object.get(token) orelse return null,
            .array => |array| {
                const index = std.fmt.parseInt(usize, token, 10) catch return null;
                if (index >= array.items.len) return null;
                current = array.items[index];
            },
            else => return null,
        }
    }
    return current;
}

fn unescapePointerToken(buf: []u8, token: []const u8) ?[]const u8 {
    if (std.mem.indexOfScalar(u8, token, '~') == null) return token;
    var w: usize = 0;
    var i: usize = 0;
    while (i < token.len) : (i += 1) {
        if (w >= buf.len) return null;
        if (token[i] == '~') {
            if (i + 1 >= token.len) return null;
            buf[w] = switch (token[i + 1]) {
                '0' => '~',
                '1' => '/',
                else => return null,
            };
            i += 1;
        } else buf[w] = token[i];
        w += 1;
    }
    return buf[0..w];
}

pub fn resolveFieldPath(root: std.json.Value, path: []const u8) ?std.json.Value {
    var current = root;
    var segments = std.mem.splitScalar(u8, path, '.');
    while (segments.next()) |segment| {
        if (current != .object) return null;
        current = current.object.get(segment) orelse return null;
    }
    return current;
}

/// Validate the whole input (including skipped values and duplicate keys)
/// once, then materialize only the paths used for this source. A storage
/// predicate can inspect the whole document, so keep the general parser for
/// those predicates, wide selections and non-object rows.
pub fn readRow(a: Allocator, source: *const Source, raw: []const u8) !std.json.Value {
    if (source.tree.len != 0 or source.read_fields.len == 0) return std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
    return readFields(a, raw, source.read_fields, .dotted);
}

/// Shadows need the exact nested projection both for serialization and
/// for tuple matching. Keep a single tree in the caller's row arena.
pub fn readShadowRow(a: Allocator, raw: []const u8, fields: []const []const u8) !?std.json.Value {
    const row = readFields(a, raw, fields, .tree) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    return if (row == .object) row else null;
}

const max_selective_fields = 8;
const Selection = enum { dotted, roots, tree };

fn readFullRow(a: Allocator, raw: []const u8, fields: []const []const u8, comptime mode: Selection) !std.json.Value {
    const row = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
    if (mode == .tree and row == .object) return projectTreeValue(a, row, fields);
    return row;
}

fn readFields(a: Allocator, raw: []const u8, fields: []const []const u8, comptime mode: Selection) !std.json.Value {
    const projector = @import("antfly-json");
    var roots: [max_selective_fields][]const u8 = undefined;
    var values: [roots.len]?[]const u8 = undefined;
    if (raw.len < 256 or fields.len > roots.len or
        !std.mem.startsWith(u8, std.mem.trimStart(u8, raw, " \t\r\n"), "{"))
        return readFullRow(a, raw, fields, mode);

    for (fields, 0..) |field, i| roots[i] = if (mode == .roots) field else field[0 .. std.mem.indexOfScalar(u8, field, '.') orelse field.len];
    try projector.objectFields(a, raw, roots[0..fields.len], values[0..fields.len]);
    var row = std.json.ObjectMap.empty;
    for (fields, roots[0..fields.len], values[0..fields.len]) |field, root, value| {
        const member = value orelse continue;
        // A selected parent already contains its descendants.
        if (root.len != field.len and resolveFieldPath(.{ .object = row }, field) != null) continue;
        const selected = if (root.len == field.len) member else (projector.rawAtPath(member, field[root.len + 1 ..], '.') catch
            return readFullRow(a, raw, fields, mode)) orelse continue;
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, selected, .{});
        if (root.len == field.len) try row.put(a, root, parsed) else try putFieldPath(a, &row, field, parsed);
    }
    return .{ .object = row };
}

/// Canonical projection of the consumed fields: an object with sorted keys
/// (fields are pre-sorted at admission), missing fields omitted, and values
/// serialized with sorted object keys at every depth. Two rows with equal
/// projections are equivalent inputs regardless of unconsumed fields.
pub fn projectAlloc(alloc: Allocator, row: std.json.Value, fields: []const []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendProjection(alloc, &out, row, fields);
    return try out.toOwnedSlice(alloc);
}

pub fn appendProjection(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), row: std.json.Value, fields: []const []const u8) !void {
    try out.append(alloc, '{');
    var first = true;
    for (fields) |field| {
        const value = resolveFieldPath(row, field) orelse continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, out, field);
        try out.append(alloc, ':');
        try appendCanonicalValue(alloc, out, value);
    }
    try out.append(alloc, '}');
}

/// Projection that keeps the nested structure of dotted paths, so the result
/// is itself a row on which the same paths resolve (shadows and notice rows
/// are re-evaluated as rows). Keys are sorted; missing paths are omitted.
pub fn projectTreeAlloc(alloc: Allocator, row: std.json.Value, fields: []const []const u8) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    return canonicalValueAlloc(alloc, try projectTreeValue(arena.allocator(), row, fields));
}

fn projectTreeValue(a: Allocator, row: std.json.Value, fields: []const []const u8) !std.json.Value {
    var root = std.json.ObjectMap.empty;
    for (fields) |field| {
        const value = resolveFieldPath(row, field) orelse continue;
        // An already inserted parent borrows its original subtree. Never
        // insert a second time into that borrowed map.
        if (std.mem.indexOfScalar(u8, field, '.') != null and resolveFieldPath(.{ .object = root }, field) != null) continue;
        try putFieldPath(a, &root, field, value);
    }
    return .{ .object = root };
}

pub fn canonicalValueAlloc(alloc: Allocator, value: std.json.Value) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendCanonicalValue(alloc, &out, value);
    return try out.toOwnedSlice(alloc);
}

/// Insert a resolved field using object-only dotted path semantics.
fn putFieldPath(a: Allocator, root: *std.json.ObjectMap, field: []const u8, value: std.json.Value) !void {
    var node = root;
    var segments = std.mem.splitScalar(u8, field, '.');
    var segment = segments.next().?;
    while (segments.next()) |next| {
        const slot = try node.getOrPut(a, segment);
        if (!slot.found_existing or slot.value_ptr.* != .object) slot.value_ptr.* = .{ .object = .empty };
        node = &slot.value_ptr.object;
        segment = next;
    }
    try node.put(a, segment, value);
}

pub fn appendCanonicalValue(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value) Allocator.Error!void {
    return appendCanonical(alloc, out, value, null);
}

/// While encoding a template, record just its substitutions. The ordinary
/// canonical writer has no binding checks. Offsets survive buffer growth
/// and the decoded pointers must outlive the temporary declaration DOM.
fn appendCanonical(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value, bindings: anytype) Allocator.Error!void {
    if (comptime @TypeOf(bindings) != @TypeOf(null)) {
        if (bindingPointer(value)) |pointer| {
            const start = out.items.len;
            try appendCanonicalValue(alloc, out, value);
            try bindings.append(alloc, .{ .start = start, .end = out.items.len, .pointer = try alloc.dupe(u8, pointer) });
            return;
        }
    }
    switch (value) {
        .null => try out.appendSlice(alloc, "null"),
        .object => |object| {
            const keys = try alloc.alloc([]const u8, object.count());
            defer alloc.free(keys);
            var it = object.iterator();
            var i: usize = 0;
            while (it.next()) |entry| : (i += 1) keys[i] = entry.key_ptr.*;
            std.mem.sort([]const u8, keys, {}, struct {
                fn lt(_: void, l: []const u8, r: []const u8) bool {
                    return std.mem.lessThan(u8, l, r);
                }
            }.lt);
            try out.append(alloc, '{');
            for (keys, 0..) |key, j| {
                if (j != 0) try out.append(alloc, ',');
                try appendJsonString(alloc, out, key);
                try out.append(alloc, ':');
                try appendCanonical(alloc, out, object.get(key).?, bindings);
            }
            try out.append(alloc, '}');
        },
        .array => |array| {
            try out.append(alloc, '[');
            for (array.items, 0..) |item, j| {
                if (j != 0) try out.append(alloc, ',');
                try appendCanonical(alloc, out, item, bindings);
            }
            try out.append(alloc, ']');
        },
        .string => |text| try appendJsonString(alloc, out, text),
        .integer => |n| try out.print(alloc, "{d}", .{n}),
        .float => |f| try appendCanonicalFloat(alloc, out, f),
        .bool => |b| try out.appendSlice(alloc, if (b) "true" else "false"),
        .number_string => {
            const scalar = (try canonicalScalarAlloc(alloc, value)).?;
            defer alloc.free(scalar);
            try out.appendSlice(alloc, scalar);
        },
    }
}

pub fn appendJsonString(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), s: []const u8) !void {
    var writer = std.Io.Writer.Allocating.fromArrayList(alloc, out);
    defer out.* = writer.toArrayList();
    std.json.Stringify.value(s, .{}, &writer.writer) catch return error.OutOfMemory;
}

fn hashField(h: *Sha256, bytes: []const u8) void {
    var len: [8]u8 = undefined;
    std.mem.writeInt(u64, &len, bytes.len, .little);
    h.update(&len);
    h.update(bytes);
}

// ---------------------------------------------------------------------------
// Binding (dependent side)
// ---------------------------------------------------------------------------

/// One context source bound against a dependent source document.
pub const Bound = struct {
    source: *const Source,
    spec: Digest,
    /// `document`: the referenced key, null when `key_from` is missing.
    key: ?[]const u8 = null,
    /// `graph`: start node.
    start: ?[]const u8 = null,
    /// `query`: one resolved value list per conjunct (canonical scalars);
    /// meaningful for equality conjuncts only.
    values: []const []const []const u8 = &.{},
    /// A missing/non-scalar binding makes the match set statically empty.
    unsatisfiable: bool = false,
    /// Subscription tuples this dependent must register before reading.
    tuples: []const Digest = &.{},
    /// Canonical identity of the bound query (spec plus resolved values).
    query_identity: Digest = @splat(0),
    /// Resolved residual parameters (`{"c":[...],"b":...}`), stored as the
    /// subscription value so invalidation can evaluate changed rows per
    /// dependent. Empty when the source has no residual predicate.
    residual: []const u8 = "",
    /// `similar`/`search`: query vector from the dependent row.
    query_vector: []const f32 = &.{},
    /// Cosine `similar` index: pivot query carried with every tuple.
    pivot: ?PivotQuery = null,
    /// `search`: query text.
    search_text: []const u8 = "",
    /// `search` with `request`: the bound `QueryRequest` JSON.
    search_request: []const u8 = "",
};

pub const Bindings = struct {
    arena: std.heap.ArenaAllocator,
    items: []const Bound,

    pub fn deinit(self: *Bindings) void {
        self.arena.deinit();
        self.* = undefined;
    }

    /// Identity of the values read from the dependent row. A live tuple
    /// set alone misses snapshot sources, residuals and traversal starts.
    pub fn digest(self: *const Bindings) Digest {
        var h = Sha256.init(.{});
        h.update("antfly:context-bindings:v1\x00");
        for (self.items) |bound| {
            h.update(&bound.spec);
            hashField(&h, bound.key orelse "");
            h.update(&bound.query_identity);
            h.update(&.{@intFromBool(bound.unsatisfiable)});
        }
        return h.finalResult();
    }

    /// Union of every tuple this document subscribes to before reading,
    /// sorted and unique. Residual values are borrowed from the bindings.
    pub fn allTuplesAlloc(self: *const Bindings, alloc: Allocator) ![]SubscriptionTuple {
        var list = std.ArrayListUnmanaged(SubscriptionTuple).empty;
        errdefer list.deinit(alloc);
        for (self.items) |item| for (item.tuples) |tuple| try list.append(alloc, .{ .spec = item.spec, .tuple = tuple, .residual = item.residual, .pivot = item.pivot });
        sortUniqueTuples(&list);
        return try list.toOwnedSlice(alloc);
    }
};

pub const SubscriptionTuple = struct {
    spec: Digest,
    tuple: Digest,
    /// Subscription value: the dependent's residual parameters (may be "").
    residual: []const u8 = "",
    /// Set on a pivot *carrier*: the dependency store replaces it with the
    /// dependent's pivot-distance blocks (`expandPivotTuplesAlloc`).
    pivot: ?PivotQuery = null,

    pub fn lessThan(_: void, l: SubscriptionTuple, r: SubscriptionTuple) bool {
        return switch (std.mem.order(u8, &l.spec, &r.spec)) {
            .lt => true,
            .gt => false,
            .eq => std.mem.lessThan(u8, &l.tuple, &r.tuple),
        };
    }

    pub fn eql(l: SubscriptionTuple, r: SubscriptionTuple) bool {
        return std.mem.eql(u8, &l.spec, &r.spec) and std.mem.eql(u8, &l.tuple, &r.tuple);
    }
};

/// Both inputs use the canonical order from sortUniqueTuples. The
/// pre-read registration keeps its permissive residual on equal keys.
/// The returned array borrows its inputs' residuals and pivot vectors.
pub fn unionTuplesAlloc(a: Allocator, registered: []const SubscriptionTuple, needed: []const SubscriptionTuple) ![]SubscriptionTuple {
    var list = try std.ArrayList(SubscriptionTuple).initCapacity(a, registered.len + needed.len);
    errdefer list.deinit(a);
    var rest = registered;
    for (needed) |t| {
        while (rest.len != 0 and SubscriptionTuple.lessThan({}, rest[0], t)) {
            list.appendAssumeCapacity(rest[0]);
            rest = rest[1..];
        }
        if (rest.len == 0 or !rest[0].eql(t)) list.appendAssumeCapacity(t);
    }
    list.appendSliceAssumeCapacity(rest);
    return list.toOwnedSlice(a);
}

/// Membership checks run in order over both sorted subscription sets.
pub const TupleCursor = struct {
    remaining: []const SubscriptionTuple,

    pub fn contains(self: *@This(), t: SubscriptionTuple) bool {
        while (self.remaining.len != 0 and SubscriptionTuple.lessThan({}, self.remaining[0], t))
            self.remaining = self.remaining[1..];
        return self.remaining.len != 0 and self.remaining[0].eql(t);
    }

    pub fn covers(registered: []const SubscriptionTuple, needed: []const SubscriptionTuple) bool {
        if (needed.len > registered.len) return false;
        var cursor = TupleCursor{ .remaining = registered };
        for (needed) |t| if (!cursor.contains(t)) return false;
        return true;
    }
};

pub fn sortUniqueTuples(list: *std.ArrayListUnmanaged(SubscriptionTuple)) void {
    std.mem.sort(SubscriptionTuple, list.items, {}, SubscriptionTuple.lessThan);
    var w: usize = 0;
    for (list.items) |item| {
        if (w != 0 and list.items[w - 1].eql(item)) continue;
        list.items[w] = item;
        w += 1;
    }
    list.items.len = w;
}

pub fn documentTuple(spec: Digest, key: []const u8) Digest {
    var h = Sha256.init(.{});
    hashField(&h, "doc");
    h.update(&spec);
    hashField(&h, key);
    var out: Digest = undefined;
    h.final(&out);
    return out;
}

/// Adjacency subscription of one graph node: any direct edge written or
/// deleted at this endpoint can change the traversal through it.
pub fn graphTuple(spec: Digest, node: []const u8) Digest {
    var h = Sha256.init(.{});
    hashField(&h, "graph");
    h.update(&spec);
    hashField(&h, node);
    var out: Digest = undefined;
    h.final(&out);
    return out;
}

// ---------------------------------------------------------------------------
// Range-aware (interval) subscriptions
// ---------------------------------------------------------------------------
//
// Values map to order-preserving 64-bit keys (numbers by IEEE order, strings
// by their first 8 bytes, booleans 0/1), tagged by type. A dependent's
// interval subscribes to a small canonical cover of dyadic blocks
// `(level, key >> level)`; a changed value touches exactly its 64 ancestor
// blocks plus the root. Matching blocks prove only that the value *may* lie in
// the interval (string keys truncate, open bounds are widened), so the exact
// per-subscriber residual test still decides. No row change fans out to
// dependents whose interval cannot contain it.

pub const max_interval_blocks: usize = 16;
const root_level: u8 = 64;

pub const OrderKey = struct { tag: u8, key: u64 };

pub fn orderKey(value: std.json.Value) ?OrderKey {
    return switch (value) {
        .integer => |n| floatKey(@floatFromInt(n)),
        .float => |f| floatKey(f),
        .number_string => |text| floatKey(std.fmt.parseFloat(f64, text) catch return null),
        .string => |text| blk: {
            var buf: [8]u8 = @splat(0);
            const n = @min(text.len, 8);
            @memcpy(buf[0..n], text[0..n]);
            break :blk .{ .tag = 's', .key = std.mem.readInt(u64, &buf, .big) };
        },
        .bool => |b| .{ .tag = 'b', .key = @intFromBool(b) },
        else => null,
    };
}

/// Range and order residuals compare the bytes of quoted JSON. Escapes
/// start with a backslash and the closing quote sorts after space and '!'.
/// Coarsen at those points so the key is monotone, with the exact comparison
/// left to the residual. Ordinary prefixes retain their persisted keys.
fn scalarKey(value: std.json.Value) ?OrderKey {
    if (value != .string) return orderKey(value);
    return stringScalarKey(value.string);
}

fn stringScalarKey(text: []const u8) OrderKey {
    var buf: [8]u8 = @splat(0);
    for (text[0..@min(text.len, buf.len)], 0..) |byte, i| {
        switch (byte) {
            ' ', '!' => break,
            0...0x1f, '"', '\\' => {
                buf[i] = '\\';
                break;
            },
            else => buf[i] = byte,
        }
    }
    return .{ .tag = 's', .key = std.mem.readInt(u64, &buf, .big) };
}

fn floatKey(value: f64) ?OrderKey {
    if (!std.math.isFinite(value)) return null;
    const f = if (value == 0) 0 else value;
    const bits: u64 = @bitCast(f);
    return .{ .tag = 'n', .key = if (bits >> 63 == 1) ~bits else bits | (@as(u64, 1) << 63) };
}

pub const Block = struct { level: u8, prefix: u64 };

/// Canonical dyadic cover of `[lo, hi]` with at most `max_interval_blocks`
/// blocks (coarsened by raising the minimum level when needed).
pub fn coverBlocks(out: *std.ArrayListUnmanaged(Block), a: Allocator, lo: u64, hi: u64) !void {
    return coverBlocksLimited(out, a, lo, hi, max_interval_blocks);
}

fn coverBlocksLimited(out: *std.ArrayListUnmanaged(Block), a: Allocator, lo: u64, hi: u64, limit: usize) !void {
    var floor: u7 = 0;
    while (true) : (floor += 1) {
        out.clearRetainingCapacity();
        const l0: u128 = lo >> @intCast(floor);
        const h0: u128 = hi >> @intCast(floor);
        const bits: u8 = 64 - @as(u8, floor);
        var l = l0;
        while (l <= h0) {
            var k: u8 = 0;
            while (k < bits) : (k += 1) {
                const size = @as(u128, 1) << @intCast(k + 1);
                if (l & (size - 1) != 0 or l + size - 1 > h0) break;
            }
            try out.append(a, .{ .level = k + floor, .prefix = @intCast(l >> @intCast(k)) });
            l += @as(u128, 1) << @intCast(k);
            if (out.items.len > limit) break;
        }
        if (out.items.len <= limit or floor == 63) return;
    }
}

fn blockTuple(base: Digest, tag: u8, block: Block) Digest {
    var h = Sha256.init(.{});
    hashField(&h, "interval");
    h.update(&base);
    if (block.level >= root_level) {
        hashField(&h, "root");
    } else {
        h.update(&.{ tag, block.level });
        var be: [8]u8 = undefined;
        std.mem.writeInt(u64, &be, block.prefix, .big);
        h.update(&be);
    }
    var out: Digest = undefined;
    h.final(&out);
    return out;
}

/// Field indexed by intervals: the first `range`/`prefix` conjunct, else the
/// top-N order field.
pub fn intervalField(source: *const Source) ?[]const u8 {
    for (source.conjuncts) |c| if (c.op == .range or c.op == .prefix) return c.field;
    if (source.order_by) |o| return o.field;
    return null;
}

fn intervalConjunct(source: *const Source) ?usize {
    for (source.conjuncts, 0..) |c, i| if (c.op == .range or c.op == .prefix) return i;
    return null;
}

/// A dependent's interval `[lo, hi]` (null = whole domain).
const Interval = ?struct { tag: u8, lo: u64, hi: u64, include_numbers: bool = false };

fn canonicalKey(canonical: []const u8) ?OrderKey {
    if (canonical.len >= 2 and canonical[0] == '"') return stringScalarKey(canonical[1 .. canonical.len - 1]);
    return floatKey(std.fmt.parseFloat(f64, canonical) catch return null);
}

fn rangeInterval(lower: ?[]const u8, upper: ?[]const u8) Interval {
    const lo = if (lower) |v| canonicalKey(v) else null;
    const hi = if (upper) |v| canonicalKey(v) else null;
    if (lower != null and lo == null) return null;
    if (upper != null and hi == null) return null;
    if (lo == null and hi == null) return null;
    if (lo != null and hi != null and lo.?.tag != hi.?.tag) return null;
    const tag = if (lo) |k| k.tag else hi.?.tag;
    const l = if (lo) |k| k.key else 0;
    const h = if (hi) |k| k.key else std.math.maxInt(u64);
    if (l > h) return .{ .tag = tag, .lo = 1, .hi = 0 };
    return .{ .tag = tag, .lo = l, .hi = h };
}

fn prefixInterval(prefix: []const u8) Interval {
    var lo: [8]u8 = @splat(0);
    var hi: [8]u8 = @splat(0xff);
    const n = @min(prefix.len, 8);
    @memcpy(lo[0..n], prefix[0..n]);
    @memcpy(hi[0..n], prefix[0..n]);
    return .{ .tag = 's', .lo = std.mem.readInt(u64, &lo, .big), .hi = std.mem.readInt(u64, &hi, .big) };
}

fn intervalTuplesAlloc(a: Allocator, bases: []const Digest, interval: Interval) ![]const Digest {
    var blocks = std.ArrayListUnmanaged(Block).empty;
    var tag: u8 = 0;
    if (interval) |iv| {
        if (iv.lo > iv.hi) return &.{};
        tag = iv.tag;
        try coverBlocksLimited(&blocks, a, iv.lo, iv.hi, if (iv.include_numbers) max_interval_blocks - 2 else max_interval_blocks);
    } else try blocks.append(a, .{ .level = root_level, .prefix = 0 });
    var out = std.ArrayListUnmanaged(Digest).empty;
    const include_numbers = interval != null and interval.?.include_numbers and blocks.items[0].level < root_level;
    try out.ensureTotalCapacity(a, bases.len * (blocks.items.len + @as(usize, if (include_numbers) 2 else 0)));
    for (bases) |base| {
        for (blocks.items) |block| out.appendAssumeCapacity(blockTuple(base, tag, block));
        if (include_numbers) {
            // All numbers precede strings. Each number already touches
            // exactly one of these two ancestors, including on older peers.
            out.appendAssumeCapacity(blockTuple(base, 'n', .{ .level = 63, .prefix = 0 }));
            out.appendAssumeCapacity(blockTuple(base, 'n', .{ .level = 63, .prefix = 1 }));
        }
    }
    std.mem.sort(Digest, out.items, {}, struct {
        fn lt(_: void, l: Digest, r: Digest) bool {
            return std.mem.lessThan(u8, &l, &r);
        }
    }.lt);
    return out.items;
}

/// Tuples for a top-N source once its boundary is known: a full result
/// subscribes only to values ranking at or above the boundary.
pub fn orderedTuplesAlloc(a: Allocator, bound: *const Bound, boundary: ?std.json.Value, full: bool) ![]const Digest {
    const source = bound.source;
    const order = source.order_by orelse return bound.tuples;
    if (bound.unsatisfiable) return &.{};
    if (intervalConjunct(source) != null) return bound.tuples;
    const bases = try equalityBasesAlloc(a, bound);
    var interval: Interval = null;
    // Booleans and non-scalars tie by document key. A value-only block
    // cannot narrow their boundary, so keep the equality root.
    if (full) if (boundary) |b| if (scalarKey(b)) |k| {
        if (k.tag != 'b') interval = .{
            .tag = k.tag,
            .lo = if (order.descending) k.key else 0,
            .hi = if (order.descending) std.math.maxInt(u64) else k.key,
            .include_numbers = k.tag == 's',
        };
    };
    return intervalTuplesAlloc(a, bases, interval);
}

fn equalityBasesAlloc(a: Allocator, bound: *const Bound) ![]const Digest {
    var sets = std.ArrayListUnmanaged([]const []const u8).empty;
    for (bound.source.conjuncts, bound.values) |c, set| if (c.isEquality()) try sets.append(a, set);
    return expandTuplesAlloc(a, bound.spec, sets.items, max_set_values);
}

/// Row-side interval tuples: every ancestor block of each value, plus root.
fn rowIntervalTuplesAlloc(a: Allocator, source: *const Source, bases: []const Digest, row: std.json.Value) !?[]Digest {
    const field = intervalField(source).?;
    var out = std.ArrayListUnmanaged(Digest).empty;
    for (bases) |base| try out.append(a, blockTuple(base, 0, .{ .level = root_level, .prefix = 0 }));
    const value = resolveFieldPath(row, field) orelse {
        // A missing value can never satisfy a range/prefix; for top-N it
        // sorts last and only matters while the result is not full (root).
        if (intervalConjunct(source) != null) return null;
        return out.items;
    };
    const items: []const std.json.Value = switch (value) {
        .array => |array| array.items,
        else => (&value)[0..1],
    };
    const prefix = if (intervalConjunct(source)) |j| source.conjuncts[j].op == .prefix else false;
    for (items) |item| {
        const raw = orderKey(item) orelse switch (item) {
            .number_string, .float => return error.ContextBudgetExceeded,
            else => continue,
        };
        try appendAncestors(a, &out, bases, raw, root_level);
        if (!prefix and item == .string) {
            // Keep raw ancestors for persisted subscriptions. Only emit
            // additional blocks below the first common ancestor.
            const scalar = stringScalarKey(item.string);
            const differing_bits = 64 - @clz(raw.key ^ scalar.key);
            if (differing_bits != 0) try appendAncestors(a, &out, bases, scalar, differing_bits);
        }
    }
    return out.items;
}

fn appendAncestors(a: Allocator, out: *std.ArrayListUnmanaged(Digest), bases: []const Digest, k: OrderKey, levels: u8) !void {
    const count = levels * bases.len;
    if (out.items.len + count > max_row_interval_tuples) return error.ContextBudgetExceeded;
    try out.ensureUnusedCapacity(a, count);
    for (bases) |base| {
        var level: u8 = 0;
        while (level < levels) : (level += 1)
            out.appendAssumeCapacity(blockTuple(base, k.tag, .{ .level = level, .prefix = k.key >> @intCast(level) }));
    }
}

// Text and vector residuals are indexed too, with the same recall rule: a
// dependent's tuples must be touched by every row that could satisfy its
// predicate, before or after the change.
//
// `match` (pinned analyzer): with `and`, every satisfying row contains each
// query token, so a dependent subscribes to one of them (the longest, which
// is usually the rarest); with `or`, to each query token (up to
// `max_match_tuples`, else the root). A row touches one tuple per distinct
// token of its field plus the root.
//
// `similar` (cosine): for unit vectors `cos(q, x) >= t` iff
// `|x - q| <= r = sqrt(2 - 2t)`, and by the triangle inequality every
// satisfying row has `|d(x, p) - d(q, p)| <= r` for any pivot `p`. Pivots are
// unit vectors stored per spec on the dependent side (append-only, taken
// from dependents' own queries, at most `max_pivots`). A dependent subscribes
// to the dyadic cover of `[d(q, p) - r, d(q, p) + r]` on its nearest pivot;
// the source side ships one *carrier* tuple per equality base with the
// row's vector in the notice, and the dependent side expands it into the
// row's distance blocks on every pivot. This is exact bucketing, not LSH: no
// satisfying row is ever missed, and the stored residual still decides.
// `dot` has no such bound and keeps the spec-wide tuple.

pub const max_match_tuples: usize = 64;
pub const max_pivots: usize = 8;
/// Distances in `[0, 2]` map to fixed-point keys with this many fraction bits.
pub const pivot_fraction_bits: u6 = 15;
const pivot_key_max: u64 = 2 << pivot_fraction_bits;
/// Widening for floating-point error in the distance bound.
const vector_epsilon: f64 = 1e-6;

pub const PivotQuery = struct {
    /// The dependent's normalized query vector.
    unit: []const f32,
    radius: f64,
};

const IndexKind = enum { equality, interval, ordered, tokens, vector };
const IndexPlan = struct { kind: IndexKind, conjunct: usize = 0 };

/// Which residual conjunct (if any) a source's subscriptions are indexed by.
fn indexPlan(source: *const Source) IndexPlan {
    if (intervalConjunct(source)) |i| return .{ .kind = .interval, .conjunct = i };
    if (source.order_by != null) return .{ .kind = .ordered };
    for (source.conjuncts, 0..) |c, i| if (c.op == .match or c.op == .phrase) return .{ .kind = .tokens, .conjunct = i };
    for (source.conjuncts, 0..) |c, i| if (c.op == .similar and c.similarity.metric == .cosine) return .{ .kind = .vector, .conjunct = i };
    return .{ .kind = .equality };
}

fn rootTuple(base: Digest) Digest {
    return blockTuple(base, 0, .{ .level = root_level, .prefix = 0 });
}

fn tokenTuple(base: Digest, token: []const u8) Digest {
    var h = Sha256.init(.{});
    hashField(&h, "token");
    h.update(&base);
    hashField(&h, token);
    var out: Digest = undefined;
    h.final(&out);
    return out;
}

fn sortDigests(list: []Digest) void {
    std.mem.sort(Digest, list, {}, struct {
        fn lt(_: void, l: Digest, r: Digest) bool {
            return std.mem.lessThan(u8, &l, &r);
        }
    }.lt);
}

fn tokenBoundTuplesAlloc(a: Allocator, bases: []const Digest, tokens: []const []const u8, op: MatchOperator) ![]const Digest {
    if (tokens.len == 0) return &.{};
    var out = std.ArrayListUnmanaged(Digest).empty;
    switch (op) {
        .@"and" => {
            var pick = tokens[0];
            for (tokens[1..]) |t| if (t.len > pick.len) {
                pick = t;
            };
            for (bases) |base| try out.append(a, tokenTuple(base, pick));
        },
        .@"or" => for (bases) |base| {
            if (tokens.len > max_match_tuples) {
                try out.append(a, rootTuple(base));
            } else for (tokens) |t| try out.append(a, tokenTuple(base, t));
        },
    }
    sortDigests(out.items);
    return out.items;
}

fn rowTokenTuplesAlloc(a: Allocator, c: Conjunct, bases: []const Digest, row: std.json.Value) !?[]Digest {
    const value = resolveFieldPath(row, c.field) orelse return null;
    var tokens = std.ArrayListUnmanaged([]const u8).empty;
    switch (value) {
        .string => |text| try tokens.appendSlice(a, try tokenizeAlloc(a, text)),
        .array => |array| for (array.items) |item| if (item == .string) try tokens.appendSlice(a, try tokenizeAlloc(a, item.string)),
        else => return null,
    }
    sortUniqueStrings(&tokens);
    // No token: the row can satisfy neither `and` nor `or`.
    if (tokens.items.len == 0) return null;
    var out = std.ArrayListUnmanaged(Digest).empty;
    for (bases) |base| {
        try out.append(a, rootTuple(base));
        for (tokens.items) |t| {
            try out.append(a, tokenTuple(base, t));
            if (out.items.len > max_row_interval_tuples) return error.ContextBudgetExceeded;
        }
    }
    return out.items;
}

fn unitVectorAlloc(a: Allocator, v: []const f32) !?[]f32 {
    var norm: f64 = 0;
    for (v) |x| norm += @as(f64, x) * x;
    if (v.len == 0 or norm == 0 or !std.math.isFinite(norm)) return null;
    const inv = 1 / @sqrt(norm);
    const out = try a.alloc(f32, v.len);
    for (v, out) |x, *o| o.* = @floatCast(@as(f64, x) * inv);
    return out;
}

fn cosineRadius(threshold: f64) f64 {
    return @sqrt(@max(0, 2 - 2 * threshold));
}

pub fn pivotDistance(x: []const f32, p: []const f32) f64 {
    var sum: f64 = 0;
    for (x, p) |xi, pi| {
        const d = @as(f64, xi) - pi;
        sum += d * d;
    }
    return @sqrt(sum);
}

fn pivotKey(d: f64) u64 {
    const scaled = @floor(@min(@max(d, 0), 2) * @as(f64, @floatFromInt(@as(u64, 1) << pivot_fraction_bits)));
    return @intFromFloat(scaled);
}

fn pivotTag(pivot: usize) u8 {
    return 0xc0 | @as(u8, @intCast(pivot));
}

/// A dependent's pivot blocks: the cover of its distance window around pivot
/// `pivot` (the carrier itself when the window spans every distance).
pub fn pivotBoundTuplesAlloc(a: Allocator, carrier: Digest, pivot: usize, distance: f64, radius: f64) ![]Digest {
    const widened = radius + vector_epsilon;
    var out = std.ArrayListUnmanaged(Digest).empty;
    if (distance - widened <= 0 and distance + widened >= 2) {
        try out.append(a, carrier);
        return out.items;
    }
    var blocks = std.ArrayListUnmanaged(Block).empty;
    try coverBlocks(&blocks, a, pivotKey(distance - widened), pivotKey(distance + widened));
    for (blocks.items) |block| try out.append(a, if (block.level >= root_level) carrier else blockTuple(carrier, pivotTag(pivot), block));
    return out.items;
}

/// Row side (applied by the dependent): the carrier plus the row's distance
/// blocks on every pivot.
pub fn pivotRowTuplesAlloc(a: Allocator, out: *std.ArrayListUnmanaged(Digest), carrier: Digest, pivots: []const []const f32, unit: []const f32) !void {
    for (pivots, 0..) |p, j| {
        if (p.len != unit.len) continue;
        const k = pivotKey(pivotDistance(unit, p));
        var level: u8 = 0;
        while (level < root_level and (pivot_key_max >> @intCast(level)) != 0) : (level += 1) {
            try out.append(a, blockTuple(carrier, pivotTag(j), .{ .level = level, .prefix = k >> @intCast(level) }));
        }
        // The first level whose block covers the whole domain.
        try out.append(a, blockTuple(carrier, pivotTag(j), .{ .level = level, .prefix = 0 }));
    }
}

/// Whether a source's subscriptions are pivot-indexed.
pub fn usesPivots(source: *const Source) bool {
    return indexPlan(source).kind == .vector;
}

/// The normalized vector a pivot-indexed source compares for `row`.
pub fn rowUnitVectorAlloc(a: Allocator, source: *const Source, row: std.json.Value) !?[]f32 {
    const plan = indexPlan(source);
    if (plan.kind != .vector) return null;
    const c = source.conjuncts[plan.conjunct];
    const vector = (try vectorAt(a, row, c.field, c.similarity.dims)) orelse return null;
    return unitVectorAlloc(a, vector);
}

fn rowVectorTuplesAlloc(a: Allocator, c: Conjunct, bases: []const Digest, row: std.json.Value) !?[]Digest {
    const vector = (try vectorAt(a, row, c.field, c.similarity.dims)) orelse return null;
    _ = (try unitVectorAlloc(a, vector)) orelse return null;
    const out = try a.alloc(Digest, bases.len);
    for (bases, out) |base, *o| o.* = rootTuple(base);
    return out;
}

pub const max_row_interval_tuples: usize = 4096;

fn queryTuple(spec: Digest, values: []const []const u8) Digest {
    var h = Sha256.init(.{});
    hashField(&h, "query");
    h.update(&spec);
    for (values) |value| hashField(&h, value);
    var out: Digest = undefined;
    h.final(&out);
    return out;
}

pub fn bindAlloc(alloc: Allocator, config: *const Config, source_doc: std.json.Value) Error!Bindings {
    return bindForKeyAlloc(alloc, config, "", source_doc);
}

/// Bind every source against the dependent document (`doc_key` is its key,
/// the default graph start). Missing optional bindings are not errors: they
/// render as empty. Snapshot sources bind their parameters but subscribe to
/// nothing.
pub fn bindForKeyAlloc(alloc: Allocator, config: *const Config, doc_key: []const u8, source_doc: std.json.Value) Error!Bindings {
    return bindSourcesAlloc(alloc, config.sources, &.{}, doc_key, source_doc, true);
}

/// Immutable declaration shared by a producer and its consumers. All
/// slices live in the pinned catalog, including the parsed source data.
/// The temporary JSON tree is released immediately after compilation.
pub const BindingPlan = struct {
    declaration: []const u8,
    sources: []const Source,
    specs: []const Digest,
    config_digest: Digest,
    /// Null requests the full row for opaque predicates or root bindings.
    input_roots: ?[]const []const u8 = null,

    pub fn compile(arena: *std.heap.ArenaAllocator, scratch: Allocator, declaration: []const u8) Error!*const BindingPlan {
        const a = arena.allocator();
        // The nested arena's pages belong to the outer plan. Retain only
        // the immutable slices, never an allocator pointing to the plan.
        const config = try parseStored(scratch, a, declaration);
        const specs = try a.alloc(Digest, config.sources.len);
        for (config.sources, specs) |source, *spec| spec.* = source.specDigest();
        const plan = try a.create(BindingPlan);
        plan.* = .{
            .declaration = declaration,
            .sources = config.sources,
            .specs = specs,
            .config_digest = config.digest(),
            .input_roots = try bindingRoots(a, config.sources),
        };
        return plan;
    }

    /// Preserve the entire first pointer component. Deeper components can
    /// index arrays or contain literal dots and RFC 6901 escape sequences.
    fn bindingRoots(a: Allocator, sources: []const Source) !?[]const []const u8 {
        var roots = std.ArrayListUnmanaged([]const u8).empty;
        for (sources) |source| {
            if (source.tree.len != 0) return null;
            if (source.search.request.len != 0) {
                for (source.search.bindings orelse return null) |binding| {
                    if (binding.pointer.len == 0 or !try addRoot(a, &roots, binding.pointer)) return null;
                }
            }
            for ([_][]const u8{ source.key_from, source.graph.start_from, source.search.text.pointer, source.search.vector_from }) |pointer| {
                if (!try addRoot(a, &roots, pointer)) return null;
            }
            for (source.conjuncts) |c| {
                if (!try addRoot(a, &roots, c.source_pointer)) return null;
                inline for (.{ "gt", "gte", "lt", "lte" }) |name| {
                    if (!try addRoot(a, &roots, @field(c.range, name).pointer)) return null;
                }
            }
        }
        return roots.items;
    }

    fn addRoot(a: Allocator, roots: *std.ArrayListUnmanaged([]const u8), pointer: []const u8) !bool {
        if (pointer.len == 0) return true;
        if (pointer[0] != '/') return false;
        var tokens = std.mem.splitScalar(u8, pointer[1..], '/');
        var buf: [max_pointer_bytes]u8 = undefined;
        const root = unescapePointerToken(&buf, tokens.next().?) orelse return false;
        for (roots.items) |name| if (std.mem.eql(u8, name, root)) return true;
        if (roots.items.len == max_selective_fields) return false;
        try roots.append(a, try a.dupe(u8, root));
        return true;
    }

    /// Both the producer and its receipt must bind the same typed values.
    /// Bindings own all resolved data, so drop the input before any host I/O.
    pub fn bindRaw(self: *const BindingPlan, alloc: Allocator, doc_key: []const u8, raw: []const u8, comptime subscriptions: bool) !Bindings {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const doc = if (self.input_roots) |roots| try readFields(a, raw, roots, .roots) else try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
        return bindSourcesAlloc(alloc, self.sources, self.specs, doc_key, doc, subscriptions);
    }

    pub fn bind(self: *const BindingPlan, alloc: Allocator, doc_key: []const u8, source_doc: std.json.Value) Error!Bindings {
        return bindSourcesAlloc(alloc, self.sources, self.specs, doc_key, source_doc, true);
    }

    /// Receipt readers need only the bound values, never the Cartesian
    /// product of subscription tuples or the referenced rows.
    pub fn bindingDigestAlloc(self: *const BindingPlan, alloc: Allocator, doc_key: []const u8, source_doc: std.json.Value) Error!Digest {
        var bindings = try bindSourcesAlloc(alloc, self.sources, self.specs, doc_key, source_doc, false);
        defer bindings.deinit();
        return bindings.digest();
    }
};

fn bindSourcesAlloc(alloc: Allocator, sources: []const Source, specs: []const Digest, doc_key: []const u8, source_doc: std.json.Value, comptime subscriptions: bool) Error!Bindings {
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    const items = try a.alloc(Bound, sources.len);
    for (sources, 0..) |*source, i| {
        var bound = Bound{ .source = source, .spec = if (specs.len == 0) source.specDigest() else specs[i] };
        switch (source.kind) {
            .document => {
                bound.key = try bindKey(a, source_doc, source.key_from);
                if (subscriptions) {
                    if (bound.key) |key| bound.tuples = try oneTuple(a, documentTuple(bound.spec, key));
                }
            },
            .graph => {
                // A filter binds like a query (values and residual), but the
                // traversal owns the subscriptions: its start, then every
                // node it visits and every row it reaches.
                if (source.conjuncts.len != 0 or source.tree.len != 0) try bindQuery(a, &bound, source_doc, subscriptions);
                bound.start = if (source.graph.start_from.len == 0)
                    (if (doc_key.len == 0) null else try a.dupe(u8, doc_key))
                else
                    try bindKey(a, source_doc, source.graph.start_from);
                bound.tuples = &.{};
                bound.pivot = null;
                if (bound.start) |start| {
                    if (subscriptions) bound.tuples = try oneTuple(a, graphTuple(bound.spec, start));
                    var h = Sha256.init(.{});
                    hashField(&h, &bound.query_identity);
                    hashField(&h, start);
                    h.final(&bound.query_identity);
                }
            },
            .query => try bindQuery(a, &bound, source_doc, subscriptions),
            .search => {
                const s = source.search;
                if (s.request.len != 0) {
                    bound.search_request = try bindRequest(a, s, source_doc, &bound.unsatisfiable);
                } else if (s.text.present()) {
                    const text = if (s.text.pointer.len != 0) resolvePointer(source_doc, s.text.pointer) else null;
                    bound.search_text = if (text) |t| (if (t == .string) try a.dupe(u8, t.string) else "") else if (s.text.literal.len != 0)
                        try literalString(a, s.text.literal)
                    else
                        "";
                    if (bound.search_text.len == 0) bound.unsatisfiable = true;
                } else {
                    bound.query_vector = (try vectorAt(a, source_doc, s.vector_from, 0)) orelse blk: {
                        bound.unsatisfiable = true;
                        break :blk &.{};
                    };
                }
                var h = Sha256.init(.{});
                h.update(&bound.spec);
                hashField(&h, bound.search_text);
                hashField(&h, bound.search_request);
                h.update(std.mem.sliceAsBytes(bound.query_vector));
                h.final(&bound.query_identity);
            },
        }
        if (!source.isLive()) bound.tuples = &.{};
        items[i] = bound;
    }
    return .{ .arena = arena, .items = items };
}

fn oneTuple(a: Allocator, digest: Digest) ![]const Digest {
    const out = try a.alloc(Digest, 1);
    out[0] = digest;
    return out;
}

fn bindKey(a: Allocator, doc: std.json.Value, pointer: []const u8) !?[]const u8 {
    const value = resolvePointer(doc, pointer) orelse return null;
    return switch (value) {
        .string => |s| if (s.len == 0) null else try a.dupe(u8, s),
        .integer, .float, .number_string => (try canonicalScalarAlloc(a, value)).?,
        else => null,
    };
}

fn literalString(a: Allocator, canonical: []const u8) ![]const u8 {
    const parsed = parseContextValue(a, canonical) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return "",
    };
    return if (parsed == .string) parsed.string else "";
}

fn vectorAt(a: Allocator, root: std.json.Value, pointer_or_field: []const u8, dims: u32) !?[]const f32 {
    const value = (if (pointer_or_field.len != 0 and pointer_or_field[0] == '/') resolvePointer(root, pointer_or_field) else resolveFieldPath(root, pointer_or_field)) orelse return null;
    if (value != .array or value.array.items.len == 0 or value.array.items.len > max_vector_dims) return null;
    if (dims != 0 and value.array.items.len != dims) return null;
    const out = try a.alloc(f32, value.array.items.len);
    for (value.array.items, out) |item, *o| o.* = switch (item) {
        .float => |f| @floatCast(f),
        .integer => |n| @floatFromInt(n),
        .number_string => |s| std.fmt.parseFloat(f32, s) catch return null,
        else => return null,
    };
    return out;
}

fn resolveOperand(a: Allocator, doc: std.json.Value, operand: Operand) !?[]const u8 {
    if (operand.literal.len != 0) return operand.literal;
    const value = resolvePointer(doc, operand.pointer) orelse return null;
    return try canonicalScalarAlloc(a, value);
}

fn bindQuery(a: Allocator, bound: *Bound, source_doc: std.json.Value, comptime subscriptions: bool) !void {
    const source = bound.source;
    const values = try a.alloc([]const []const u8, source.conjuncts.len);
    var residual = std.ArrayListUnmanaged(u8).empty;
    try residual.appendSlice(a, "{\"c\":[");
    var equality_sets = std.ArrayListUnmanaged([]const []const u8).empty;
    const plan = indexPlan(source);
    var index_tokens: []const []const u8 = &.{};
    var index_vector: ?[]const f32 = null;
    for (source.conjuncts, 0..) |c, j| {
        if (j != 0) try residual.append(a, ',');
        values[j] = &.{};
        switch (c.op) {
            .term, .terms => {
                try residual.appendSlice(a, "null");
                if (!c.isBound()) {
                    values[j] = c.literals;
                } else if (resolvePointer(source_doc, c.source_pointer)) |resolved| {
                    var list = std.ArrayListUnmanaged([]const u8).empty;
                    switch (resolved) {
                        .array => |array| if (c.op == .terms) {
                            if (array.items.len > max_set_values) return error.ContextBudgetExceeded;
                            for (array.items) |item| try list.append(a, (try canonicalScalarAlloc(a, item)) orelse return error.InvalidContextBinding);
                        },
                        .null => {},
                        else => try list.append(a, (try canonicalScalarAlloc(a, resolved)) orelse return error.InvalidContextBinding),
                    }
                    sortUniqueStrings(&list);
                    values[j] = list.items;
                }
                if (values[j].len == 0) bound.unsatisfiable = true;
                if (subscriptions) try equality_sets.append(a, values[j]);
            },
            .range => {
                try residual.append(a, '{');
                var first = true;
                inline for (.{ "gt", "gte", "lt", "lte" }) |name| {
                    const operand = @field(c.range, name);
                    if (operand.present()) {
                        const v = (try resolveOperand(a, source_doc, operand)) orelse blk: {
                            bound.unsatisfiable = true;
                            break :blk "null";
                        };
                        if (!first) try residual.append(a, ',');
                        first = false;
                        try residual.appendSlice(a, "\"" ++ name ++ "\":");
                        try residual.appendSlice(a, v);
                    }
                }
                try residual.append(a, '}');
            },
            .prefix => {
                const v = (try resolveOperand(a, source_doc, .{ .literal = if (c.literals.len != 0) c.literals[0] else "", .pointer = c.source_pointer })) orelse "null";
                if (v[0] != '"') bound.unsatisfiable = true;
                try residual.appendSlice(a, "{\"p\":");
                try residual.appendSlice(a, if (v[0] == '"') v else "\"\"");
                try residual.append(a, '}');
            },
            .match, .phrase => {
                const v = (try resolveOperand(a, source_doc, .{ .literal = if (c.literals.len != 0) c.literals[0] else "", .pointer = c.source_pointer })) orelse "null";
                const text = if (v[0] == '"') try literalString(a, v) else "";
                const tokens = if (c.op == .phrase) try tokenizeOrderedAlloc(a, text) else try tokenizeAlloc(a, text);
                if (tokens.len == 0) bound.unsatisfiable = true;
                if (plan.kind == .tokens and plan.conjunct == j) index_tokens = tokens;
                try residual.appendSlice(a, "{\"t\":[");
                for (tokens, 0..) |t, k| {
                    if (k != 0) try residual.append(a, ',');
                    try appendJsonString(a, &residual, t);
                }
                try residual.appendSlice(a, "]}");
            },
            .similar => {
                const vector = (try vectorAt(a, source_doc, c.source_pointer, c.similarity.dims)) orelse blk: {
                    bound.unsatisfiable = true;
                    break :blk &.{};
                };
                bound.query_vector = vector;
                if (plan.kind == .vector and plan.conjunct == j) index_vector = vector;
                try residual.appendSlice(a, "{\"v\":[");
                for (vector, 0..) |f, k| {
                    if (k != 0) try residual.append(a, ',');
                    try residual.print(a, "{d}", .{f});
                }
                try residual.appendSlice(a, "]}");
            },
        }
    }
    try residual.append(a, ']');
    if (source.tree.len != 0) {
        try residual.appendSlice(a, ",\"x\":");
        try residual.appendSlice(a, try bindTreeAlloc(a, source.tree, source_doc));
    }
    try residual.append(a, '}');
    bound.values = values;
    if (source.hasResidual()) bound.residual = residual.items;
    var h = Sha256.init(.{});
    hashField(&h, "query-identity");
    h.update(&bound.spec);
    for (values) |set| {
        for (set) |value| hashField(&h, value);
        hashField(&h, "|");
    }
    hashField(&h, bound.residual);
    h.final(&bound.query_identity);
    if (subscriptions and !bound.unsatisfiable) {
        const bases = try expandTuplesAlloc(a, bound.spec, equality_sets.items, max_set_values);
        if (plan.kind == .tokens) {
            const index_conjunct = source.conjuncts[plan.conjunct];
            // Every token of a phrase must occur, as with `and`.
            bound.tuples = try tokenBoundTuplesAlloc(a, bases, index_tokens, if (index_conjunct.op == .phrase) .@"and" else index_conjunct.match_operator);
        } else if (plan.kind == .vector) {
            // A zero (or missing) query vector has no cosine with anything.
            if (try unitVectorAlloc(a, index_vector orelse &.{})) |unit| {
                bound.pivot = .{ .unit = unit, .radius = cosineRadius(source.conjuncts[plan.conjunct].similarity.threshold) };
                const carriers = try a.alloc(Digest, bases.len);
                for (bases, carriers) |base, *c| c.* = rootTuple(base);
                sortDigests(carriers);
                bound.tuples = carriers;
            }
        } else if (intervalConjunct(source)) |j| {
            const c = source.conjuncts[j];
            const interval: Interval = switch (c.op) {
                .range => blk: {
                    var lower: ?[]const u8 = null;
                    var upper: ?[]const u8 = null;
                    if (c.range.gte.present()) lower = try resolveOperand(a, source_doc, c.range.gte);
                    if (c.range.gt.present()) lower = try resolveOperand(a, source_doc, c.range.gt);
                    if (c.range.lte.present()) upper = try resolveOperand(a, source_doc, c.range.lte);
                    if (c.range.lt.present()) upper = try resolveOperand(a, source_doc, c.range.lt);
                    break :blk rangeInterval(lower, upper);
                },
                .prefix => blk: {
                    const v = (try resolveOperand(a, source_doc, .{ .literal = if (c.literals.len != 0) c.literals[0] else "", .pointer = c.source_pointer })) orelse break :blk null;
                    break :blk prefixInterval(try literalString(a, v));
                },
                else => unreachable,
            };
            bound.tuples = try intervalTuplesAlloc(a, bases, interval);
        } else if (source.order_by != null) {
            // Before the boundary is known: the whole domain.
            bound.tuples = try intervalTuplesAlloc(a, bases, null);
        } else bound.tuples = bases;
    }
}

/// Cartesian product of the equality value sets (no sets: one spec-wide
/// tuple shared by every dependent of the source).
fn expandTuplesAlloc(a: Allocator, spec: Digest, values: []const []const []const u8, cap: usize) Error![]const Digest {
    var total: usize = 1;
    for (values) |set| {
        if (set.len == 0) return &.{};
        total = std.math.mul(usize, total, set.len) catch return error.ContextBudgetExceeded;
        if (total > cap) return error.ContextBudgetExceeded;
    }
    const out = try a.alloc(Digest, total);
    const cursor = try a.alloc(usize, values.len);
    defer a.free(cursor);
    @memset(cursor, 0);
    const scratch = try a.alloc([]const u8, values.len);
    defer a.free(scratch);
    for (out) |*digest| {
        for (values, 0..) |set, j| scratch[j] = set[cursor[j]];
        digest.* = queryTuple(spec, scratch);
        var j = values.len;
        while (j > 0) {
            j -= 1;
            cursor[j] += 1;
            if (cursor[j] < values[j].len) break;
            cursor[j] = 0;
        }
    }
    std.mem.sort(Digest, out, {}, struct {
        fn lt(_: void, l: Digest, r: Digest) bool {
            return std.mem.lessThan(u8, &l, &r);
        }
    }.lt);
    return out;
}

// ---------------------------------------------------------------------------
// Per-row predicate evaluation
// ---------------------------------------------------------------------------

/// Pinned simple analyzer: lowercase ASCII, split on ASCII non-alphanumerics
/// (non-ASCII bytes stay inside tokens), sorted unique.
pub fn tokenizeAlloc(a: Allocator, text: []const u8) ![]const []const u8 {
    var list = std.ArrayListUnmanaged([]const u8).empty;
    var start: ?usize = null;
    var i: usize = 0;
    while (i <= text.len) : (i += 1) {
        const word = i < text.len and (std.ascii.isAlphanumeric(text[i]) or text[i] >= 0x80);
        if (word) {
            if (start == null) start = i;
        } else if (start) |s| {
            const token = try a.alloc(u8, i - s);
            for (text[s..i], token) |c, *o| o.* = std.ascii.toLower(c);
            try list.append(a, token);
            start = null;
        }
    }
    sortUniqueStrings(&list);
    return list.items;
}

/// Pinned analyzer without deduplication, in text order (phrases).
pub fn tokenizeOrderedAlloc(a: Allocator, text: []const u8) ![]const []const u8 {
    var list = std.ArrayListUnmanaged([]const u8).empty;
    var start: ?usize = null;
    var i: usize = 0;
    while (i <= text.len) : (i += 1) {
        const word = i < text.len and (std.ascii.isAlphanumeric(text[i]) or text[i] >= 0x80);
        if (word) {
            if (start == null) start = i;
        } else if (start) |st| {
            const token = try a.alloc(u8, i - st);
            for (text[st..i], token) |ch, *o| o.* = std.ascii.toLower(ch);
            try list.append(a, token);
            start = null;
        }
    }
    return list.items;
}

fn phraseMatches(a: Allocator, value: std.json.Value, query: []const std.json.Value) !bool {
    if (query.len == 0) return false;
    const texts: []const std.json.Value = switch (value) {
        .array => |array| array.items,
        else => (&value)[0..1],
    };
    for (texts) |item| {
        if (item != .string) continue;
        const tokens = try tokenizeOrderedAlloc(a, item.string);
        if (tokens.len < query.len) continue;
        var start: usize = 0;
        while (start + query.len <= tokens.len) : (start += 1) {
            const hit = for (query, 0..) |q, k| {
                if (q != .string or !std.mem.eql(u8, q.string, tokens[start + k])) break false;
            } else true;
            if (hit) return true;
        }
    }
    return false;
}

/// Storage-engine evaluation of a lowered row filter on one row (projection).
pub const RowFilter = struct {
    ptr: ?*anyopaque = null,
    matches_fn: *const fn (ptr: ?*anyopaque, alloc: Allocator, filter: std.json.Value, key: []const u8, row: std.json.Value) anyerror!bool,
};

/// Substitute a dependent's `$source` values into a canonical tree. A clause
/// whose binding is missing can never match and becomes `{"none":true}`.
fn bindTreeAlloc(a: Allocator, tree: []const u8, source_doc: std.json.Value) ![]const u8 {
    const value = try parseContextValue(a, tree);
    const bound = try bindTreeNode(a, value, source_doc);
    return stringifyAlloc(a, bound);
}

fn bindTreeNode(a: Allocator, node: std.json.Value, source_doc: std.json.Value) !std.json.Value {
    switch (node) {
        .array => |array| {
            var copy = std.json.Array.init(a);
            for (array.items) |item| try copy.append(try bindTreeNode(a, item, source_doc));
            return .{ .array = copy };
        },
        .object => |o| {
            if (o.get("field") != null or o.get("row") != null) {
                var missing = false;
                const bound = try substituteBindings(a, node, source_doc, &missing);
                if (missing) {
                    var none: std.json.ObjectMap = .empty;
                    try none.put(a, "none", .{ .bool = true });
                    return .{ .object = none };
                }
                return bound;
            }
            var copy: std.json.ObjectMap = .empty;
            var it = o.iterator();
            while (it.next()) |entry| try copy.put(a, entry.key_ptr.*, try bindTreeNode(a, entry.value_ptr.*, source_doc));
            return .{ .object = copy };
        },
        else => return node,
    }
}

fn bindingPointer(value: std.json.Value) ?[]const u8 {
    switch (value) {
        .object => |o| if (o.count() == 1) {
            const pointer = o.get("$source") orelse return null;
            if (pointer == .string) return pointer.string;
        },
        .string => |text| if (std.mem.startsWith(u8, text, row_binding_prefix)) return text[row_binding_prefix.len..],
        else => {},
    }
    return null;
}

fn bindingValue(source_doc: std.json.Value, pointer: []const u8, missing: *bool) std.json.Value {
    const resolved: std.json.Value = resolvePointer(source_doc, pointer) orelse .null;
    if (resolved == .null) missing.* = true;
    return resolved;
}

fn bindRequest(a: Allocator, search: SearchSpec, doc: std.json.Value, missing: *bool) Error![]const u8 {
    const bindings = search.bindings orelse {
        // Also support callers that construct a SearchSpec directly.
        const template = try parseContextValue(a, search.request);
        return stringifyAlloc(a, try substituteBindings(a, template, doc, missing));
    };
    // The bound source already pins the declaration. Constant requests
    // borrow it directly. For templates only the replacements need encoding.
    if (bindings.len == 0) return search.request;
    var out = std.ArrayListUnmanaged(u8).empty;
    var offset: usize = 0;
    for (bindings) |binding| {
        try out.appendSlice(a, search.request[offset..binding.start]);
        try appendCanonicalValue(a, &out, bindingValue(doc, binding.pointer, missing));
        offset = binding.end;
    }
    try out.appendSlice(a, search.request[offset..]);
    return out.items;
}

fn substituteBindings(a: Allocator, value: std.json.Value, source_doc: std.json.Value, missing: *bool) !std.json.Value {
    if (bindingPointer(value)) |pointer| return bindingValue(source_doc, pointer, missing);
    switch (value) {
        .object => |o| {
            var copy: std.json.ObjectMap = .empty;
            var it = o.iterator();
            while (it.next()) |entry| try copy.put(a, entry.key_ptr.*, try substituteBindings(a, entry.value_ptr.*, source_doc, missing));
            return .{ .object = copy };
        },
        .array => |array| {
            var copy = std.json.Array.init(a);
            for (array.items) |item| try copy.append(try substituteBindings(a, item, source_doc, missing));
            return .{ .array = copy };
        },
        else => return value,
    }
}

pub fn evalTreeNode(a: Allocator, node: std.json.Value, key: []const u8, row: std.json.Value, row_filter: ?RowFilter) anyerror!bool {
    if (node != .object) return error.InvalidContextBinding;
    const o = node.object;
    if (o.get("and")) |items| {
        for (items.array.items) |item| if (!try evalTreeNode(a, item, key, row, row_filter)) return false;
        return true;
    }
    if (o.get("or")) |items| {
        const min: usize = if (o.get("min")) |m| @intCast(m.integer) else 1;
        var hits: usize = 0;
        for (items.array.items) |item| {
            if (try evalTreeNode(a, item, key, row, row_filter)) hits += 1;
            if (hits >= min) return true;
        }
        return false;
    }
    if (o.get("not")) |items| {
        for (items.array.items) |item| if (try evalTreeNode(a, item, key, row, row_filter)) return false;
        return true;
    }
    if (o.get("all") != null) return true;
    if (o.get("none") != null) return false;
    if (o.get("row")) |filter| {
        const rf = row_filter orelse return error.ContextRowFilterUnavailable;
        return rf.matches_fn(rf.ptr, a, filter, key, row);
    }
    return leafMatches(a, o, row);
}

/// A bound native clause (literal operands) against one row.
fn leafMatches(a: Allocator, o: std.json.ObjectMap, row: std.json.Value) !bool {
    const field = o.get("field") orelse return error.InvalidContextBinding;
    if (field != .string) return error.InvalidContextBinding;
    const value = resolveFieldPath(row, field.string) orelse return false;
    if (o.get("term")) |t| {
        const canonical = (try canonicalScalarAlloc(a, t)) orelse return false;
        return valueInSet(value, &.{canonical});
    }
    if (o.get("terms")) |t| {
        if (t != .array) return false;
        var set = std.ArrayListUnmanaged([]const u8).empty;
        for (t.array.items) |item| if (try canonicalScalarAlloc(a, item)) |c| try set.append(a, c);
        sortUniqueStrings(&set);
        return valueInSet(value, set.items);
    }
    if (o.get("range")) |r| {
        if (r != .object) return false;
        return rangeMatches(a, r.object, value);
    }
    if (o.get("prefix")) |p| return p == .string and anyString(value, p.string, startsWith);
    if (o.get("match")) |m| {
        if (m != .string) return false;
        const op: MatchOperator = if (o.get("operator")) |v| (if (v == .string) std.meta.stringToEnum(MatchOperator, v.string) orelse .@"and" else .@"and") else .@"and";
        const tokens = try tokenizeAlloc(a, m.string);
        const query = try a.alloc(std.json.Value, tokens.len);
        for (tokens, query) |t, *q| q.* = .{ .string = t };
        return matchTokens(a, value, query, op);
    }
    if (o.get("match_phrase")) |m| {
        if (m != .string) return false;
        const tokens = try tokenizeOrderedAlloc(a, m.string);
        const query = try a.alloc(std.json.Value, tokens.len);
        for (tokens, query) |t, *q| q.* = .{ .string = t };
        return phraseMatches(a, value, query);
    }
    if (o.get("similar")) |sim| {
        if (sim != .object) return false;
        const v = sim.object.get("vector") orelse return false;
        if (v != .array) return false;
        const vector = try a.alloc(f32, v.array.items.len);
        for (v.array.items, vector) |item, *x| x.* = switch (item) {
            .float => |f| @floatCast(f),
            .integer => |n| @floatFromInt(n),
            else => return false,
        };
        const number = struct {
            fn get(x: ?std.json.Value) f64 {
                const n = x orelse return 0;
                return switch (n) {
                    .float => |f| f,
                    .integer => |i| @floatFromInt(i),
                    else => 0,
                };
            }
        };
        const metric: Metric = if (sim.object.get("metric")) |m| (if (m == .string) std.meta.stringToEnum(Metric, m.string) orelse .cosine else .cosine) else .cosine;
        const threshold = number.get(sim.object.get("threshold"));
        const c = Conjunct{ .field = field.string, .op = .similar, .similarity = .{ .threshold = threshold, .metric = metric, .dims = @intFromFloat(number.get(sim.object.get("dims"))) } };
        const score = (try similarityScore(a, c, vector, row)) orelse return false;
        return score >= threshold;
    }
    return error.InvalidContextBinding;
}

/// Equality conjuncts of a bound query against a row.
fn equalityMatches(bound: *const Bound, row: std.json.Value) bool {
    if (bound.unsatisfiable) return false;
    for (bound.source.conjuncts, bound.values) |c, set| {
        if (!c.isEquality()) continue;
        const value = resolveFieldPath(row, c.field) orelse return false;
        if (!valueInSet(value, set)) return false;
    }
    return true;
}

/// Full predicate of a bound query (equality and residual, no top-N bound).
pub fn rowMatches(alloc: Allocator, bound: *const Bound, row: std.json.Value) !bool {
    return rowMatchesKeyed(alloc, bound, "", row, null);
}

pub fn rowMatchesKeyed(alloc: Allocator, bound: *const Bound, key: []const u8, row: std.json.Value, row_filter: ?RowFilter) !bool {
    if (!equalityMatches(bound, row)) return false;
    if (bound.residual.len == 0) return true;
    return residualMatches(alloc, bound.source, bound.residual, key, row, false, row_filter);
}

/// Score of `similar` for a row (null when the row has no comparable vector).
pub fn similarityScore(alloc: Allocator, conjunct: Conjunct, query: []const f32, row: std.json.Value) !?f64 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const vector = (try vectorAt(arena.allocator(), row, conjunct.field, conjunct.similarity.dims)) orelse return null;
    if (vector.len != query.len) return null;
    var dot: f64 = 0;
    var na: f64 = 0;
    var nb: f64 = 0;
    for (vector, query) |x, y| {
        dot += @as(f64, x) * y;
        na += @as(f64, x) * x;
        nb += @as(f64, y) * y;
    }
    return switch (conjunct.similarity.metric) {
        .dot => dot,
        .cosine => if (na == 0 or nb == 0) null else dot / (@sqrt(na) * @sqrt(nb)),
    };
}

/// Evaluate a dependent's residual parameters (its subscription value) on
/// one row. With `check_boundary`, a full top-N result additionally requires
/// the row to rank at or above the recorded boundary (ties by key).
/// Whether `row` satisfies a bound filter in full: equality conjuncts
/// against their resolved values, then the residual (other conjuncts and the
/// predicate tree). Used where no indexed subscription prefiltered the row
/// (a traversal's reached rows).
pub fn filterMatches(alloc: Allocator, bound: *const Bound, key: []const u8, row: std.json.Value, row_filter: ?RowFilter) !bool {
    const source = bound.source;
    if (bound.unsatisfiable) return false;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    for (source.conjuncts, 0..) |c, j| {
        if (!c.isEquality()) continue;
        const allowed = if (j < bound.values.len) bound.values[j] else return false;
        const value = resolveFieldPath(row, c.field) orelse return false;
        const candidates: []const std.json.Value = if (value == .array) value.array.items else &.{value};
        const hit = outer: for (candidates) |candidate| {
            const canonical = (try canonicalScalarAlloc(a, candidate)) orelse continue;
            for (allowed) |v| if (std.mem.eql(u8, v, canonical)) break :outer true;
        } else false;
        if (!hit) return false;
    }
    return residualMatches(alloc, source, bound.residual, key, row, false, row_filter);
}

pub fn residualMatches(alloc: Allocator, source: *const Source, residual_json: []const u8, key: []const u8, row: std.json.Value, check_boundary: bool, row_filter: ?RowFilter) !bool {
    if (residual_json.len == 0) return true;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, residual_json, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return true,
    };
    if (parsed != .object) return true;
    if (parsed.object.get("c")) |entries| if (entries == .array) {
        if (entries.array.items.len == source.conjuncts.len) for (source.conjuncts, entries.array.items) |c, entry| {
            if (c.isEquality() or entry != .object) continue;
            const value = resolveFieldPath(row, c.field) orelse return false;
            const ok = switch (c.op) {
                .range => try rangeMatches(a, entry.object, value),
                .prefix => blk: {
                    const p = entry.object.get("p") orelse break :blk false;
                    break :blk p == .string and anyString(value, p.string, startsWith);
                },
                .match => blk: {
                    const tokens = entry.object.get("t") orelse break :blk false;
                    if (tokens != .array) break :blk false;
                    break :blk try matchTokens(a, value, tokens.array.items, c.match_operator);
                },
                .phrase => blk: {
                    const tokens = entry.object.get("t") orelse break :blk false;
                    if (tokens != .array) break :blk false;
                    break :blk try phraseMatches(a, value, tokens.array.items);
                },
                .similar => blk: {
                    const v = entry.object.get("v") orelse break :blk false;
                    if (v != .array) break :blk false;
                    const query = try a.alloc(f32, v.array.items.len);
                    for (v.array.items, query) |item, *o| o.* = switch (item) {
                        .float => |f| @floatCast(f),
                        .integer => |n| @floatFromInt(n),
                        else => 0,
                    };
                    const score = (try similarityScore(a, c, query, row)) orelse break :blk false;
                    break :blk score >= c.similarity.threshold;
                },
                .term, .terms => unreachable,
            };
            if (!ok) return false;
        };
    };
    if (parsed.object.get("x")) |tree| {
        if (tree != .array) return false;
        for (tree.array.items) |node| if (!try evalTreeNode(a, node, key, row, row_filter)) return false;
    }
    if (!check_boundary) return true;
    const order = source.order_by orelse return true;
    const boundary = parsed.object.get("b") orelse return true;
    if (boundary != .object) return true;
    const full = boundary.object.get("full") orelse return true;
    if (full != .bool or !full.bool) return true;
    const bv = boundary.object.get("v") orelse return true;
    const bk = boundary.object.get("k") orelse return true;
    if (bk != .string) return true;
    const rv = resolveFieldPath(row, order.field);
    const candidate = try OrderValue.fromValue(a, rv);
    return candidate.compare(key, try OrderValue.fromValue(a, bv), bk.string, order.descending) != .gt;
}

fn startsWith(haystack: []const u8, needle: []const u8) bool {
    return std.mem.startsWith(u8, haystack, needle);
}

fn anyString(value: std.json.Value, arg: []const u8, comptime pred: fn ([]const u8, []const u8) bool) bool {
    switch (value) {
        .string => |s| return pred(s, arg),
        .array => |array| {
            for (array.items) |item| if (item == .string and pred(item.string, arg)) return true;
            return false;
        },
        else => return false,
    }
}

fn matchTokens(a: Allocator, value: std.json.Value, query: []const std.json.Value, op: MatchOperator) !bool {
    var row_tokens = std.ArrayListUnmanaged([]const u8).empty;
    switch (value) {
        .string => |s| try row_tokens.appendSlice(a, try tokenizeAlloc(a, s)),
        .array => |array| for (array.items) |item| if (item == .string) try row_tokens.appendSlice(a, try tokenizeAlloc(a, item.string)),
        else => return false,
    }
    var hits: usize = 0;
    for (query) |q| {
        if (q != .string) continue;
        for (row_tokens.items) |t| if (std.mem.eql(u8, t, q.string)) {
            hits += 1;
            break;
        };
    }
    return switch (op) {
        .@"and" => hits == query.len and query.len != 0,
        .@"or" => hits != 0,
    };
}

fn scalarOrder(a: Allocator, lhs: std.json.Value, rhs: std.json.Value) !?std.math.Order {
    const l = (try canonicalScalarAlloc(a, lhs)) orelse return null;
    const r = (try canonicalScalarAlloc(a, rhs)) orelse return null;
    const l_string = l[0] == '"';
    const r_string = r[0] == '"';
    if (l_string != r_string) return null;
    if (l_string) return std.mem.order(u8, l, r);
    const lf = std.fmt.parseFloat(f64, l) catch return null;
    const rf = std.fmt.parseFloat(f64, r) catch return null;
    return std.math.order(lf, rf);
}

fn rangeMatches(a: Allocator, bounds: std.json.ObjectMap, value: std.json.Value) !bool {
    const items: []const std.json.Value = switch (value) {
        .array => |array| array.items,
        else => (&value)[0..1],
    };
    for (items) |item| {
        var ok = true;
        var it = bounds.iterator();
        while (it.next()) |entry| {
            const order = (try scalarOrder(a, item, entry.value_ptr.*)) orelse {
                ok = false;
                break;
            };
            const name = entry.key_ptr.*;
            const pass = if (std.mem.eql(u8, name, "gt")) order == .gt else if (std.mem.eql(u8, name, "gte")) order != .lt else if (std.mem.eql(u8, name, "lt")) order == .lt else order != .gt;
            if (!pass) {
                ok = false;
                break;
            }
        }
        if (ok) return true;
    }
    return false;
}

/// Prepare the sort scalar once per candidate. String ordering uses canonical
/// JSON bytes (including escapes) and numbers compare as f64. Mixed
/// classes need a total order for both selection and invalidation. Numbers
/// precede strings, then other values, then nulls in either direction.
/// Within a class the document key breaks ties.
pub const OrderValue = struct {
    json: []const u8,
    number: ?f64,

    pub fn init(raw: []const u8) OrderValue {
        return .{ .json = raw, .number = switch (raw[0]) {
            '-', '0'...'9' => std.fmt.parseFloat(f64, raw) catch null,
            else => null,
        } };
    }

    const Kind = enum { number, string, other, missing };

    fn kind(self: OrderValue) Kind {
        return if (self.number != null) .number else switch (self.json[0]) {
            '"' => .string,
            'n' => .missing,
            else => .other,
        };
    }

    pub fn compare(l: OrderValue, key: []const u8, r: OrderValue, other_key: []const u8, descending: bool) std.math.Order {
        const left = l.kind();
        const right = r.kind();
        if (left != right) return std.math.order(@backingInt(left), @backingInt(right));
        const by_value = switch (left) {
            .number => std.math.order(l.number.?, r.number.?),
            .string => std.mem.order(u8, l.json, r.json),
            .other, .missing => std.math.Order.eq,
        };
        if (by_value != .eq) return if (descending) by_value.invert() else by_value;
        return std.mem.order(u8, key, other_key);
    }

    pub fn fromValue(a: Allocator, value: ?std.json.Value) !OrderValue {
        if (value == null or value.? == .null) return init("null");
        const scalar = (try canonicalScalarAlloc(a, value.?)) orelse return init("{}");
        return init(scalar);
    }
};

/// Record a top-N boundary (the last member) in a dependent's residual.
pub fn withBoundaryAlloc(alloc: Allocator, residual: []const u8, boundary_value: ?std.json.Value, boundary_key: []const u8, full: bool) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    if (residual.len > 2 and residual[residual.len - 1] == '}') {
        try out.appendSlice(alloc, residual[0 .. residual.len - 1]);
        try out.append(alloc, ',');
    } else try out.appendSlice(alloc, "{\"c\":[],");
    try out.print(alloc, "\"b\":{{\"full\":{},\"k\":", .{full});
    try appendJsonString(alloc, &out, boundary_key);
    try out.appendSlice(alloc, ",\"v\":");
    if (boundary_value) |v| try appendCanonicalValue(alloc, &out, v) else try out.appendSlice(alloc, "null");
    try out.appendSlice(alloc, "}}");
    return try out.toOwnedSlice(alloc);
}

fn valueInSet(value: std.json.Value, set: []const []const u8) bool {
    var buf: [256]u8 = undefined;
    switch (value) {
        .array => |array| {
            for (array.items) |item| if (scalarInSet(&buf, item, set)) return true;
            return false;
        },
        else => return scalarInSet(&buf, value, set),
    }
}

fn scalarInSet(buf: []u8, value: std.json.Value, set: []const []const u8) bool {
    var fba = std.heap.FixedBufferAllocator.init(buf);
    const scalar = (canonicalScalarAlloc(fba.allocator(), value) catch return slowScalarInSet(value, set)) orelse return false;
    for (set) |candidate| if (std.mem.eql(u8, candidate, scalar)) return true;
    return false;
}

fn slowScalarInSet(value: std.json.Value, set: []const []const u8) bool {
    const scalar = (canonicalScalarAlloc(std.heap.page_allocator, value) catch return false) orelse return false;
    defer std.heap.page_allocator.free(scalar);
    for (set) |candidate| if (std.mem.eql(u8, candidate, scalar)) return true;
    return false;
}

// ---------------------------------------------------------------------------
// Change side: which subscriptions does an input row change touch?
// ---------------------------------------------------------------------------

/// Tuples of a candidate row over the equality conjuncts of a query source:
/// for every equality conjunct, the row values that could satisfy *some*
/// dependent binding (any value for bound conjuncts, only matching literals
/// for literal ones). Residual conjuncts are evaluated per subscriber.
pub const RowTuples = union(enum) {
    /// Row matches no dependent (a literal conjunct failed or a field is missing).
    none,
    tuples: []Digest,
    /// Expansion exceeded `max_row_tuples`: notify every subscriber.
    all,

    pub fn deinit(self: *RowTuples, alloc: Allocator) void {
        switch (self.*) {
            .tuples => |t| alloc.free(t),
            else => {},
        }
        self.* = .none;
    }
};

pub fn rowTuplesAlloc(alloc: Allocator, source: *const Source, spec: Digest, row: std.json.Value) !RowTuples {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var sets = std.ArrayListUnmanaged([]const []const u8).empty;
    for (source.conjuncts) |c| {
        if (!c.isEquality()) continue;
        const value = resolveFieldPath(row, c.field) orelse return .none;
        var list = std.ArrayListUnmanaged([]const u8).empty;
        const items: []const std.json.Value = switch (value) {
            .array => |array| array.items,
            else => (&value)[0..1],
        };
        for (items) |item| {
            const scalar = (try canonicalScalarAlloc(a, item)) orelse continue;
            if (!c.isBound()) {
                var hit = false;
                for (c.literals) |lit| if (std.mem.eql(u8, lit, scalar)) {
                    hit = true;
                };
                if (!hit) continue;
            }
            try list.append(a, scalar);
        }
        sortUniqueStrings(&list);
        if (list.items.len == 0) return .none;
        try sets.append(a, list.items);
    }
    const expanded = expandTuplesAlloc(a, spec, sets.items, max_row_tuples) catch |err| switch (err) {
        error.ContextBudgetExceeded => return .all,
        else => |e| return e,
    };
    const plan = indexPlan(source);
    if (plan.kind != .equality) {
        const indexed = switch (plan.kind) {
            .interval, .ordered => rowIntervalTuplesAlloc(a, source, expanded, row),
            .tokens => rowTokenTuplesAlloc(a, source.conjuncts[plan.conjunct], expanded, row),
            .vector => rowVectorTuplesAlloc(a, source.conjuncts[plan.conjunct], expanded, row),
            .equality => unreachable,
        };
        const interval = (indexed catch |err| switch (err) {
            error.ContextBudgetExceeded => return .all,
            else => |e| return e,
        }) orelse return .none;
        std.mem.sort(Digest, interval, {}, struct {
            fn lt(_: void, l: Digest, r: Digest) bool {
                return std.mem.lessThan(u8, &l, &r);
            }
        }.lt);
        var w: usize = 0;
        for (interval) |d| {
            if (w != 0 and std.mem.eql(u8, &interval[w - 1], &d)) continue;
            interval[w] = d;
            w += 1;
        }
        return .{ .tuples = try alloc.dupe(Digest, interval[0..w]) };
    }
    return .{ .tuples = try alloc.dupe(Digest, expanded) };
}

pub const ChangeKind = enum {
    member_added,
    member_removed,
    member_changed,
    document_created,
    document_deleted,
    document_changed,
    edge_changed,

    pub fn jsonName(self: ChangeKind) []const u8 {
        return @tagName(self);
    }
};

pub const TouchedTuple = struct {
    tuple: Digest,
    change: ChangeKind,
};

pub const Touched = struct {
    /// Every subscriber of the source must be notified (row expansion overflow).
    all: bool = false,
    all_change: ChangeKind = .member_changed,
    tuples: []TouchedTuple = &.{},

    pub fn deinit(self: *Touched, alloc: Allocator) void {
        alloc.free(self.tuples);
        self.* = .{};
    }
};

/// Compute the subscription tuples a single input row change touches, given
/// its previous and next values (null when absent). Changes that keep the row
/// in the same tuple with an identical projection of relevant fields touch
/// nothing: irrelevant field updates never invalidate. Residual predicates
/// and top-N boundaries are not decided here (they depend on each
/// subscriber's parameters); a touched tuple is filtered per subscriber.
pub fn touchedTuplesAlloc(
    alloc: Allocator,
    source: *const Source,
    key: []const u8,
    previous: ?std.json.Value,
    next: ?std.json.Value,
) !Touched {
    if (!source.isLive() or source.kind == .search) return .{};
    const spec = source.specDigest();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const old_projection: ?[]u8 = if (previous) |row| try projectTreeAlloc(a, row, source.relevant_fields) else null;
    const new_projection: ?[]u8 = if (next) |row| try projectTreeAlloc(a, row, source.relevant_fields) else null;
    const projection_equal = old_projection != null and new_projection != null and
        std.mem.eql(u8, old_projection.?, new_projection.?);

    var out = std.ArrayListUnmanaged(TouchedTuple).empty;
    errdefer out.deinit(alloc);
    switch (source.kind) {
        .search => unreachable,
        .document, .graph => {
            if (previous == null and next == null) return .{};
            if (projection_equal) return .{};
            const change: ChangeKind = if (previous == null) .document_created else if (next == null) .document_deleted else .document_changed;
            try out.append(alloc, .{ .tuple = documentTuple(spec, key), .change = change });
        },
        .query => {
            var old_tuples: RowTuples = if (previous) |row| try rowTuplesAlloc(a, source, spec, row) else .none;
            var new_tuples: RowTuples = if (next) |row| try rowTuplesAlloc(a, source, spec, row) else .none;
            if (old_tuples == .all or new_tuples == .all) {
                const change: ChangeKind = if (old_tuples == .none) .member_added else if (new_tuples == .none) .member_removed else .member_changed;
                return .{ .all = true, .all_change = change };
            }
            const old_list: []const Digest = if (old_tuples == .tuples) old_tuples.tuples else &.{};
            const new_list: []const Digest = if (new_tuples == .tuples) new_tuples.tuples else &.{};
            var i: usize = 0;
            var j: usize = 0;
            while (i < old_list.len or j < new_list.len) {
                const take_old = j >= new_list.len or (i < old_list.len and std.mem.lessThan(u8, &old_list[i], &new_list[j]));
                const take_new = i >= old_list.len or (j < new_list.len and std.mem.lessThan(u8, &new_list[j], &old_list[i]));
                if (take_old) {
                    try out.append(alloc, .{ .tuple = old_list[i], .change = .member_removed });
                    i += 1;
                } else if (take_new) {
                    try out.append(alloc, .{ .tuple = new_list[j], .change = .member_added });
                    j += 1;
                } else {
                    if (!projection_equal) try out.append(alloc, .{ .tuple = old_list[i], .change = .member_changed });
                    i += 1;
                    j += 1;
                }
            }
            old_tuples.deinit(a);
            new_tuples.deinit(a);
        },
    }
    return .{ .tuples = try out.toOwnedSlice(alloc) };
}

/// Whether a notice about one row is relevant to one subscriber, given the
/// subscriber's residual parameters and the row's previous/next relevant
/// projections (`null`/empty when absent).
pub fn subscriberRelevant(alloc: Allocator, source: *const Source, residual: []const u8, key: []const u8, previous: ?std.json.Value, next: ?std.json.Value, row_filter: ?RowFilter) !bool {
    if (residual.len == 0 or !source.hasResidual()) return true;
    for ([_]?std.json.Value{ previous, next }) |candidate| {
        const row = candidate orelse continue;
        // Without the storage evaluator a row filter cannot be decided here:
        // notifying is the recall-safe answer.
        const hit = residualMatches(alloc, source, residual, key, row, true, row_filter) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => true,
        };
        if (hit) return true;
    }
    return false;
}

// ---------------------------------------------------------------------------
// Resolved context, rendering, fingerprints
// ---------------------------------------------------------------------------

/// One input actually consumed. `revision` is the content digest of the
/// projected values, an engine-neutral revision that is stable across
/// replicas and identical for equivalent inputs.
pub const ConsumedInput = struct {
    key: []const u8,
    projection: []const u8,
    /// Extra member fields rendered before `value` (graph path, rank, ...),
    /// e.g. `"depth":1,"edge_type":"cites"`.
    extra: []const u8 = "",
    /// Optional evidence for authorization. Rendering and projection revisions
    /// use only the projected values and their member metadata.
    row_digest: ?Digest = null,

    pub fn revision(self: ConsumedInput) Digest {
        var h = Sha256.init(.{});
        hashField(&h, self.key);
        hashField(&h, self.projection);
        var out: Digest = undefined;
        h.final(&out);
        return out;
    }
};

pub const ResolvedSource = struct {
    bound: *const Bound,
    /// Members sorted by key unless `ordered`; for `document` at most one.
    members: []const ConsumedInput,
    /// Members are in their declared order (top-N, graph depth, search rank).
    ordered: bool = false,
    /// `document`: whether the referenced document existed.
    present: bool = false,
    /// Opaque reader frontier position for the source table/shard(s).
    frontier: []const u8 = "",
};

pub const Rendered = struct {
    /// `{"organization":{...}|null,"policies":{"count":n,"members":[...]}}`.
    json: []u8,
    fingerprint: Digest,
    bytes: u64,

    pub fn deinit(self: *Rendered, alloc: Allocator) void {
        alloc.free(self.json);
        self.* = undefined;
    }
};

/// Canonically render resolved context and enforce declared budgets. Callers
/// pass at most `max_documents + 1` members so overflow is detected rather
/// than silently truncated (ordered top-N is truncated by declaration).
pub fn renderAlloc(alloc: Allocator, resolved: []const ResolvedSource) Error!Rendered {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    for (resolved, 0..) |item, i| {
        const source = item.bound.source;
        if (i != 0) try out.append(alloc, ',');
        try appendJsonString(alloc, &out, source.name);
        try out.append(alloc, ':');
        const start = out.items.len;
        switch (source.kind) {
            .document => {
                if (!item.present or item.members.len == 0) {
                    if (source.required) return error.RequiredContextMissing;
                    try out.appendSlice(alloc, "null");
                } else {
                    const member = item.members[0];
                    try out.appendSlice(alloc, "{\"key\":");
                    try appendJsonString(alloc, &out, member.key);
                    try out.appendSlice(alloc, ",\"value\":");
                    try out.appendSlice(alloc, member.projection);
                    try out.append(alloc, '}');
                }
            },
            .query, .graph, .search => {
                if (item.members.len > source.max_documents) return error.ContextBudgetExceeded;
                try out.print(alloc, "{{\"count\":{d},\"members\":[", .{item.members.len});
                var previous: ?[]const u8 = null;
                for (item.members, 0..) |member, j| {
                    if (!item.ordered) {
                        if (previous) |p| if (!std.mem.lessThan(u8, p, member.key)) return error.InvalidContextBinding;
                        previous = member.key;
                    }
                    if (j != 0) try out.append(alloc, ',');
                    try out.appendSlice(alloc, "{\"key\":");
                    try appendJsonString(alloc, &out, member.key);
                    if (member.extra.len != 0) {
                        try out.append(alloc, ',');
                        try out.appendSlice(alloc, member.extra);
                    }
                    try out.appendSlice(alloc, ",\"value\":");
                    try out.appendSlice(alloc, member.projection);
                    try out.append(alloc, '}');
                }
                try out.appendSlice(alloc, "]");
                if (!source.isLive()) try out.appendSlice(alloc, ",\"tracking\":\"snapshot\"");
                try out.append(alloc, '}');
            },
        }
        if (out.items.len - start > source.max_bytes) return error.ContextBudgetExceeded;
    }
    try out.append(alloc, '}');
    var fingerprint: Digest = undefined;
    Sha256.hash(out.items, &fingerprint, .{});
    const bytes = out.items.len;
    return .{ .json = try out.toOwnedSlice(alloc), .fingerprint = fingerprint, .bytes = bytes };
}

/// The documented producer input contract appended to rendered source text:
/// a marker line carrying the fingerprint, then `{"context":{...}}`.
pub fn producerBlockAlloc(alloc: Allocator, rendered: *const Rendered) ![]u8 {
    return std.fmt.allocPrint(alloc, "[context sha256:{x}]\n{{\"context\":{s}}}", .{ &rendered.fingerprint, rendered.json });
}

pub fn digestHex(digest: Digest) [Sha256.digest_length * 2]u8 {
    return std.fmt.bytesToHex(digest, .lower);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

const issue_example =
    \\{
    \\  "organization": {
    \\    "document": {"table": "organizations", "key_from": "/organization_id"},
    \\    "fields": ["voice", "guidance"],
    \\    "required": true
    \\  },
    \\  "policies": {
    \\    "query": {
    \\      "table": "policies",
    \\      "filter_query": {"conjuncts": [
    \\        {"field": "tenant_id", "term": {"$source": "/tenant_id"}},
    \\        {"field": "organization_id", "term": {"$source": "/organization_id"}},
    \\        {"field": "locale", "term": {"$source": "/locale"}},
    \\        {"field": "status", "term": "approved"}
    \\      ]}
    \\    },
    \\    "fields": ["policy_id", "revision", "payload"],
    \\    "max_documents": 500,
    \\    "max_bytes": 1048576,
    \\    "overflow": "error"
    \\  }
    \\}
;

fn parseTestConfig(alloc: Allocator) !Config {
    return parsePublicJson(alloc, issue_example, "{\"mode\":\"background\",\"debounce\":\"2s\"}");
}

fn parseValue(arena: Allocator, raw: []const u8) !std.json.Value {
    return (try std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}));
}

test "context request projection matches dispatch from decoded members" {
    const a = testing.allocator;
    for ([_][]const u8{
        "{}",
        "{\"\\u0063ypher\":{\"sql\":{}}}",
        "{\"s\\u0071l\":{\"parameters\":[{\"graph_queries\":true}]}}",
        "{\"graph_queries\":null}",
        "{\"graph\":{},\"retrievers\":null}",
        "{\"graph_queries\":[{}],\"embeddings\":{\"x\":[1,0]}}",
    }) |raw| {
        const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        const projected = try boundRequestShape(a, raw);
        try testing.expectEqual(try requestShape(a, raw, false), projected);
        try testing.expectEqual(cypherRequestValue(parsed.value.object), projected.cypher);
        try testing.expectEqual(sqlRequestValue(parsed.value.object), projected.sql);
        try testing.expectEqual(graphOnlyRequestValue(parsed.value.object), projected.graph_only);
    }
    try testing.expectError(error.InvalidContextSourcesConfig, boundRequestShape(a, "{\"sql\":{},\"s\\u0071l\":{}}"));
    try testing.expect(!cypherRequest(a, "{\"cypher\":{},\"q\":[1,]}"));
    var empty = std.heap.FixedBufferAllocator.init(&.{});
    const vector = try boundRequestShape(empty.allocator(), "{\"embeddings\":{\"x\":[1,0]},\"graph\":{}}");
    try testing.expect(!vector.graph_only);
    const Case = struct {
        fn run(alloc: Allocator) !void {
            const shape = try boundRequestShape(alloc, "{\"gr\\u0061ph\":[{\"nodes\":[]}]}");
            try testing.expect(shape.graph_only);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Case.run, .{});
}

test "context sources parse, canonicalize, and round trip through stored form" {
    const alloc = testing.allocator;
    var config = try parseTestConfig(alloc);
    defer config.deinit();
    try testing.expectEqual(@as(usize, 2), config.sources.len);
    try testing.expectEqualStrings("organization", config.sources[0].name);
    try testing.expectEqual(SourceKind.document, config.sources[0].kind);
    try testing.expect(config.sources[0].required);
    try testing.expectEqualStrings("guidance", config.sources[0].fields[0]);
    const policies = config.find("policies").?;
    try testing.expectEqual(@as(usize, 4), policies.conjuncts.len);
    // Conjuncts are canonicalized by field name.
    try testing.expectEqualStrings("locale", policies.conjuncts[0].field);
    try testing.expectEqualStrings("status", policies.conjuncts[2].field);
    try testing.expectEqualStrings("tenant_id", policies.conjuncts[3].field);
    try testing.expectEqualStrings("\"approved\"", policies.conjuncts[2].literals[0]);
    try testing.expectEqual(@as(u64, 2000), config.refresh.debounce_ms);

    const stored = try config.canonicalJsonAlloc(alloc);
    defer alloc.free(stored);
    var reparsed = try parseStoredJson(alloc, stored);
    defer reparsed.deinit();
    const again = try reparsed.canonicalJsonAlloc(alloc);
    defer alloc.free(again);
    try testing.expectEqualStrings(stored, again);
    try testing.expectEqualSlices(u8, &config.digest(), &reparsed.digest());

    // Reordered declaration has an identical identity.
    var reordered = try parsePublicJson(alloc,
        \\{"policies":{"fields":["revision","payload","policy_id"],"max_documents":500,"query":{"table":"policies","filter_query":{"conjuncts":[
        \\ {"field":"status","term":"approved"},{"field":"locale","term":{"$source":"/locale"}},
        \\ {"field":"organization_id","term":{"$source":"/organization_id"}},{"field":"tenant_id","term":{"$source":"/tenant_id"}}]}}},
        \\ "organization":{"required":true,"fields":["guidance","voice"],"document":{"key_from":"/organization_id","table":"organizations"}}}
    , "{\"debounce\":\"2000ms\"}");
    defer reordered.deinit();
    try testing.expectEqualSlices(u8, &config.digest(), &reordered.digest());

    const public = try config.publicRefreshJsonAlloc(alloc);
    defer alloc.free(public);
    try testing.expectEqualStrings("{\"mode\":\"background\",\"debounce\":\"2s\"}", public);
}

test "context sources reject unsupported predicates and malformed declarations" {
    const alloc = testing.allocator;
    const bad = [_][]const u8{
        "{}",
        "{\"a\":{\"document\":{\"key_from\":\"/k\"}}}", // no fields
        "{\"a\":{\"document\":{\"key_from\":\"k\"},\"fields\":[\"x\"]}}", // bad pointer
        "{\"a\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"_artifacts\"]}}", // reserved field
        "{\"a\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"x\",\"x\"]}}",
        "{\"a\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"x\"],\"max_documents\":3}}",
        "{\"a\":{\"query\":{\"filter_query\":{\"field\":\"f\",\"term\":\"v\"}},\"fields\":[\"x\"],\"required\":true}}",
        "{\"a\":{\"query\":{\"filter_query\":{\"field\":\"f\",\"fuzzy\":\"x\"}},\"fields\":[\"x\"]}}",
        "{\"a\":{\"query\":{\"filter_query\":{\"disjuncts\":[]}},\"fields\":[\"x\"]}}",
        "{\"a\":{\"query\":{\"filter_query\":{\"conjuncts\":[{\"field\":\"f\",\"terms\":{\"$source\":\"/a\"}},{\"field\":\"g\",\"terms\":{\"$source\":\"/b\"}}]}},\"fields\":[\"x\"]}}",
        "{\"a\":{\"query\":{\"filter_query\":{\"field\":\"f\",\"term\":{\"$source\":\"/a\",\"x\":1}}},\"fields\":[\"x\"]}}",
        "{\"a\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"x\"],\"overflow\":\"truncate\"}}",
        "{\"a\":{\"document\":{\"key_from\":\"/k\",\"table_id\":\"7\"},\"fields\":[\"x\"]}}", // identity is engine-owned
        "{\"bad name\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"x\"]}}",
    };
    for (bad) |raw| {
        if (parsePublicJson(alloc, raw, "")) |parsed| {
            var config = parsed;
            config.deinit();
            std.debug.print("unexpectedly admitted: {s}\n", .{raw});
            return error.TestUnexpectedResult;
        } else |_| {}
    }
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc, "{\"a\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"x\"]}}", "{\"mode\":\"eventually\"}"));
}

test "bindings resolve typed source values and subscription tuples" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var config = try parseTestConfig(alloc);
    defer config.deinit();
    const doc = try parseValue(arena.allocator(), "{\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\"}");
    var bindings = try bindAlloc(alloc, &config, doc);
    defer bindings.deinit();
    const org = bindings.items[0];
    try testing.expectEqualStrings("org-1", org.key.?);
    try testing.expectEqual(@as(usize, 1), org.tuples.len);
    const policies = bindings.items[1];
    try testing.expect(!policies.unsatisfiable);
    try testing.expectEqual(@as(usize, 1), policies.tuples.len);

    // The policy row's own tuple equals the dependent's subscription tuple.
    const row = try parseValue(arena.allocator(), "{\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"approved\",\"payload\":\"p\"}");
    try testing.expect((try rowMatches(alloc, &policies, row)));
    var row_tuples = try rowTuplesAlloc(alloc, policies.source, policies.spec, row);
    defer row_tuples.deinit(alloc);
    try testing.expectEqualSlices(u8, &policies.tuples[0], &row_tuples.tuples[0]);

    // A draft row matches no dependent; another organization's row has a different tuple.
    const draft = try parseValue(arena.allocator(), "{\"tenant_id\":\"t1\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"draft\"}");
    try testing.expect(!(try rowMatches(alloc, &policies, draft)));
    var draft_tuples = try rowTuplesAlloc(alloc, policies.source, policies.spec, draft);
    defer draft_tuples.deinit(alloc);
    try testing.expect(draft_tuples == .none);
    const other = try parseValue(arena.allocator(), "{\"tenant_id\":\"t2\",\"organization_id\":\"org-1\",\"locale\":\"en-GB\",\"status\":\"approved\"}");
    var other_tuples = try rowTuplesAlloc(alloc, policies.source, policies.spec, other);
    defer other_tuples.deinit(alloc);
    try testing.expect(!std.mem.eql(u8, &policies.tuples[0], &other_tuples.tuples[0]));

    // Missing bindings: empty query, absent document key, no subscriptions.
    const sparse = try parseValue(arena.allocator(), "{\"tenant_id\":\"t1\"}");
    var unbound = try bindAlloc(alloc, &config, sparse);
    defer unbound.deinit();
    try testing.expect(unbound.items[0].key == null);
    try testing.expect(unbound.items[1].unsatisfiable);
    const all = try unbound.allTuplesAlloc(alloc);
    defer alloc.free(all);
    try testing.expectEqual(@as(usize, 0), all.len);
}

test "context receipt bindings match producer values across live and snapshot sources" {
    const a = testing.allocator;
    var config = try parsePublicJson(a,
        \\{"org":{"document":{"key_from":"/org"},"fields":["voice"]},
        \\ "policies":{"query":{"filter_query":{"conjuncts":[
        \\     {"field":"locale","terms":{"$source":"/langs"}},
        \\     {"field":"n","range":{"gte":{"$source":"/since"}}}]}},"fields":["title"]},
        \\ "cites":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"edge_types":["cites"],"max_depth":2,"max_fanout":5}}}},"fields":["title"],"max_documents":20},
        \\ "related":{"query":{"vector":{"$source":"/v"},"vector_index":"dense","k":5},"fields":["title"]}}
    , "");
    defer config.deinit();
    const stored = try config.canonicalJsonAlloc(a);
    defer a.free(stored);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try BindingPlan.compile(&arena, a, stored);
    try testing.expectEqual(config.digest(), plan.config_digest);
    var first: Digest = undefined;
    for ([_][]const u8{
        "{\"org\":\"a\",\"langs\":[\"en\",\"fr\"],\"since\":1,\"v\":[0.1,0.2]}",
        "{\"org\":\"a\",\"langs\":[\"fr\",\"en\",\"fr\"],\"since\":1,\"v\":[0.1,0.2],\"note\":42}",
        "{\"org\":\"b\",\"langs\":[\"en\",\"fr\"],\"since\":1,\"v\":[0.1,0.2]}",
        "{\"org\":\"a\",\"langs\":[\"en\"],\"since\":1,\"v\":[0.1,0.2]}",
        "{\"org\":\"a\",\"langs\":[\"en\",\"fr\"],\"since\":2,\"v\":[0.1,0.2]}",
        "{\"org\":\"a\",\"langs\":[\"en\",\"fr\"],\"since\":1,\"v\":[0.2,0.1]}",
        "{}",
    }, 0..) |raw, i| {
        const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        var producer = try bindForKeyAlloc(a, &config, "doc", parsed.value);
        defer producer.deinit();
        var pinned = try plan.bind(a, "doc", parsed.value);
        defer pinned.deinit();
        const digest = try plan.bindingDigestAlloc(a, "doc", parsed.value);
        const padded = try std.mem.concat(a, u8, &.{ &@as([256]u8, @splat(' ')), raw });
        defer a.free(padded);
        var compact = try plan.bindRaw(a, "doc", padded, false);
        defer compact.deinit();
        try testing.expectEqual(digest, compact.digest());
        try testing.expectEqual(pinned.digest(), digest);
        try testing.expectEqual(producer.digest(), digest);
        if (i == 0) first = digest;
        try testing.expectEqual(i < 2, std.mem.eql(u8, &first, &digest));
        const other = try plan.bindingDigestAlloc(a, "another", parsed.value);
        try testing.expect(!std.mem.eql(u8, &other, &digest));
    }
}

test "context request binding preserves canonical bytes, missing inputs and receipt digests" {
    const a = testing.allocator;
    var config = try parsePublicJson(a,
        \\{"s":{"query":{"sql":{"statement":"SELECT _id FROM orgs WHERE k = $1",
        \\ "parameters":[{"$source":"/a~1b.c/0/~0id"},"$source:/param",{"$source":"/param"},true,1.5,
        \\ {"$source":"/literal","also":"$source:/param"}]},"limit":4},"fields":["body"]}}
    , "");
    defer config.deinit();
    const stored = try config.canonicalJsonAlloc(a);
    defer a.free(stored);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try BindingPlan.compile(&arena, a, stored);
    try testing.expectEqual(2, plan.input_roots.?.len);
    var reference = plan.sources[0];
    reference.search.bindings = null;
    for ([_][]const u8{
        "{\"\\u0061/b.c\":[{\"~id\":\"o:\\\"1\"}],\"param\":{\"z\":2,\"a\":[2.0,\"$source:/leave\"]}}",
        "{\"a/b.c\":[{\"~id\":\"o:1\"}],\"param\":null}",
        "{\"param\":42}",
    }, 0..) |raw, i| {
        const full = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer full.deinit();
        var expected = try bindSourcesAlloc(a, &.{reference}, &.{}, "key", full.value, true);
        defer expected.deinit();
        const row = try std.mem.concat(a, u8, &.{ &@as([256]u8, @splat(' ')), raw });
        defer a.free(row);
        inline for (.{ true, false }) |subscriptions| {
            var got = try plan.bindRaw(a, "key", row, subscriptions);
            defer got.deinit();
            try testing.expectEqual(i != 0, got.items[0].unsatisfiable);
            try testing.expectEqualStrings(expected.items[0].search_request, got.items[0].search_request);
            try testing.expectEqual(expected.digest(), got.digest());
        }
    }
    var root = try parsePublicJson(a,
        \\{"s":{"query":{"sql":{"statement":"SELECT _id FROM orgs","parameters":[{"$source":""}]}},"fields":["body"]}}
    , "");
    defer root.deinit();
    const all = try BindingPlan.compile(&arena, a, try root.canonicalJsonAlloc(arena.allocator()));
    try testing.expect(all.input_roots == null);
    var got = try all.bindRaw(a, "key", "{\"x\":1}", true);
    defer got.deinit();
    try testing.expect(std.mem.indexOf(u8, got.items[0].search_request, "\"parameters\":[{\"x\":1}]") != null);
}

test "context constant requests reuse the declaration and skip unrelated document fields" {
    const a = testing.allocator;
    const declaration = "{\"s\":{\"query\":{\"full_text_search\":{\"match\":\"" ++ &@as([16384]u8, @splat('a')) ++ "\"},\"limit\":4},\"fields\":[\"body\"]}}";
    var config = try parsePublicJson(a, declaration, "");
    defer config.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try BindingPlan.compile(&arena, a, try config.canonicalJsonAlloc(arena.allocator()));
    const raw = "{\"unrelated\":\"" ++ &@as([32768]u8, @splat('x')) ++ "\"}";
    var bytes: [8192]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&bytes);
    var bound = try plan.bindRaw(scratch.allocator(), "key", raw, false);
    defer bound.deinit();
    try testing.expect(bound.items[0].search_request.ptr == plan.sources[0].search.request.ptr);
    try testing.expectEqualStrings(config.sources[0].search.request, bound.items[0].search_request);
}

test "context projections validate skipped values and preserve exact field semantics" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const pad = &@as([256]u8, @splat(' '));
    const fields = &[_][]const u8{ "a.b", "a.c", "absent", "arr.0", "n", "obj", "obj.x", "z" };
    const source = Source{ .name = "q", .kind = .query, .fields = fields, .read_fields = fields };
    for ([_][]const u8{
        pad ++ "{\"a\":{\"ignore\":[],\"b\":1.0,\"c\":false},\"arr\":[1],\"n\":null,\"obj\":{\"y\":2,\"x\":3},\"z\":\"\\n\"}",
        pad ++ "{\"\\u0061\":{\"b\":1.2e5,\"c\":true},\"z\":\"\\\\\"}",
        pad ++ "{\"a\":{\"\\u0062\":1,\"c\":\"\\u00e9\"},\"z\":-0.0}",
        pad ++ "{\"a\":null,\"obj\":1,\"arr\":{\"0\":\"zero\"}}",
        pad ++ "[{\"a\":{\"b\":1}}]",
    }) |raw| {
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
        const selected = try readRow(a, &source, raw);
        try testing.expectEqualStrings(try projectAlloc(a, parsed, fields), try projectAlloc(a, selected, fields));
    }
    try testing.expectError(error.DuplicateField, readRow(a, &source, pad ++ "{\"ignore\":{\"d\":0,\"\\u0064\":1}}"));
    try testing.expectError(error.DuplicateField, readRow(a, &source, pad ++ "{\"z\":0,\"\\u007a\":1}"));
    if (readRow(a, &source, pad ++ "{\"a\":{\"b\":1},\"ignore\":[1,]}")) |_| return error.ExpectedInvalidJson else |err| {
        try testing.expect(err == error.SyntaxError or err == error.UnexpectedToken);
    }
}

test "context receipt projection preserves escaped pointer roots and array indexes" {
    const a = testing.allocator;
    var config = try parsePublicJson(a,
        \\{"d":{"document":{"key_from":"/a~1b.c/0/~0id"},"fields":["title"]},
        \\ "q":{"query":{"filter_query":{"conjuncts":[{"field":"org","terms":{"$source":"/orgs"}},{"field":"n","range":{"gte":{"$source":"/a~1b.c/0/min"}}}]}},"fields":["title"]}}
    , "");
    defer config.deinit();
    const stored = try config.canonicalJsonAlloc(a);
    defer a.free(stored);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try BindingPlan.compile(&arena, a, stored);
    try testing.expectEqual(@as(usize, 2), plan.input_roots.?.len);
    const raw = "{\"\\u0061/b.c\":[{\"~id\":\"doc1\",\"min\":1}],\"orgs\":[\"b\",\"a\"],\"other\":\"" ++ &@as([512]u8, @splat('x')) ++ "\"}";
    var full = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer full.deinit();
    var expected = try plan.bind(a, "doc", full.value);
    defer expected.deinit();
    var producer = try plan.bindRaw(a, "doc", raw, true);
    defer producer.deinit();
    var receipt = try plan.bindRaw(a, "doc", raw, false);
    defer receipt.deinit();
    try testing.expectEqualStrings("doc1", producer.items[0].key.?);
    try testing.expectEqual(expected.digest(), producer.digest());
    try testing.expectEqual(expected.digest(), receipt.digest());
    for (expected.items, producer.items) |want, got| {
        try testing.expectEqualSlices(Digest, want.tuples, got.tuples);
        try testing.expectEqualStrings(want.residual, got.residual);
    }
    try testing.expectError(error.DuplicateField, plan.bindRaw(a, "doc", &@as([256]u8, @splat(' ')) ++ "{\"ignored\":{\"x\":1,\"x\":2}}", true));
}

test "set membership bindings expand one tuple per bound value" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var config = try parsePublicJson(alloc,
        \\{"terms":{"query":{"filter_query":{"conjuncts":[{"field":"locale","terms":{"$source":"/locales"}},{"field":"kind","terms":["glossary","style"]}]}},"fields":["text"]}}
    , "");
    defer config.deinit();
    const doc = try parseValue(arena.allocator(), "{\"locales\":[\"en-GB\",\"fr-FR\",\"en-GB\"]}");
    var bindings = try bindAlloc(alloc, &config, doc);
    defer bindings.deinit();
    // 2 distinct locales x 2 literal kinds.
    try testing.expectEqual(@as(usize, 4), bindings.items[0].tuples.len);
    const row = try parseValue(arena.allocator(), "{\"locale\":\"fr-FR\",\"kind\":[\"style\",\"other\"],\"text\":\"t\"}");
    try testing.expect((try rowMatches(alloc, &bindings.items[0], row)));
    var tuples = try rowTuplesAlloc(alloc, bindings.items[0].source, bindings.items[0].spec, row);
    defer tuples.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), tuples.tuples.len);
    var found = false;
    for (bindings.items[0].tuples) |t| {
        if (std.mem.eql(u8, &t, &tuples.tuples[0])) found = true;
    }
    try testing.expect(found);
}

test "touched tuples ignore irrelevant updates and report membership transitions" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var config = try parseTestConfig(alloc);
    defer config.deinit();
    const policies = config.find("policies").?;
    const approved = try parseValue(a, "{\"tenant_id\":\"t1\",\"organization_id\":\"o\",\"locale\":\"en-GB\",\"status\":\"approved\",\"payload\":\"v1\",\"note\":\"x\"}");
    const approved_note = try parseValue(a, "{\"tenant_id\":\"t1\",\"organization_id\":\"o\",\"locale\":\"en-GB\",\"status\":\"approved\",\"payload\":\"v1\",\"note\":\"y\"}");
    const approved_v2 = try parseValue(a, "{\"tenant_id\":\"t1\",\"organization_id\":\"o\",\"locale\":\"en-GB\",\"status\":\"approved\",\"payload\":\"v2\"}");
    const withdrawn = try parseValue(a, "{\"tenant_id\":\"t1\",\"organization_id\":\"o\",\"locale\":\"en-GB\",\"status\":\"withdrawn\",\"payload\":\"v2\"}");

    var irrelevant = try touchedTuplesAlloc(alloc, policies, "p1", approved, approved_note);
    defer irrelevant.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), irrelevant.tuples.len);

    var changed = try touchedTuplesAlloc(alloc, policies, "p1", approved, approved_v2);
    defer changed.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), changed.tuples.len);
    try testing.expectEqual(ChangeKind.member_changed, changed.tuples[0].change);

    var left = try touchedTuplesAlloc(alloc, policies, "p1", approved_v2, withdrawn);
    defer left.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), left.tuples.len);
    try testing.expectEqual(ChangeKind.member_removed, left.tuples[0].change);

    var inserted = try touchedTuplesAlloc(alloc, policies, "p2", null, approved);
    defer inserted.deinit(alloc);
    try testing.expectEqual(ChangeKind.member_added, inserted.tuples[0].change);

    var deleted = try touchedTuplesAlloc(alloc, policies, "p2", approved, null);
    defer deleted.deinit(alloc);
    try testing.expectEqual(ChangeKind.member_removed, deleted.tuples[0].change);

    var never = try touchedTuplesAlloc(alloc, policies, "p3", null, withdrawn);
    defer never.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), never.tuples.len);

    // Document sources: creation of a missing optional reference is a touch.
    const org = config.find("organization").?;
    const org_row = try parseValue(a, "{\"voice\":\"warm\",\"guidance\":\"g\",\"logo\":\"a.png\"}");
    const org_logo = try parseValue(a, "{\"voice\":\"warm\",\"guidance\":\"g\",\"logo\":\"b.png\"}");
    var created = try touchedTuplesAlloc(alloc, org, "org-1", null, org_row);
    defer created.deinit(alloc);
    try testing.expectEqual(ChangeKind.document_created, created.tuples[0].change);
    try testing.expectEqualSlices(u8, &documentTuple(org.specDigest(), "org-1"), &created.tuples[0].tuple);
    var logo = try touchedTuplesAlloc(alloc, org, "org-1", org_row, org_logo);
    defer logo.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), logo.tuples.len);
}

test "rendering is canonical, fingerprinted, and enforces budgets explicitly" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var config = try parsePublicJson(alloc,
        \\{"org":{"document":{"key_from":"/org"},"fields":["voice"],"required":true},
        \\ "rules":{"query":{"filter_query":{"field":"org","term":{"$source":"/org"}}},"fields":["text"],"max_documents":2,"max_bytes":200}}
    , "");
    defer config.deinit();
    var bindings = try bindAlloc(alloc, &config, try parseValue(a, "{\"org\":\"o1\"}"));
    defer bindings.deinit();
    const org_proj = try projectAlloc(a, try parseValue(a, "{\"voice\":{\"b\":1,\"a\":[1.0,\"x\"]},\"ignored\":true}"), config.sources[0].fields);
    try testing.expectEqualStrings("{\"voice\":{\"a\":[1,\"x\"],\"b\":1}}", org_proj);
    const members = [_]ConsumedInput{ .{ .key = "r1", .projection = "{\"text\":\"a\"}" }, .{ .key = "r2", .projection = "{\"text\":\"b\"}" } };
    var rendered = try renderAlloc(alloc, &.{
        .{ .bound = &bindings.items[0], .members = &.{.{ .key = "o1", .projection = org_proj }}, .present = true },
        .{ .bound = &bindings.items[1], .members = &members },
    });
    defer rendered.deinit(alloc);
    try testing.expectEqualStrings(
        "{\"org\":{\"key\":\"o1\",\"value\":{\"voice\":{\"a\":[1,\"x\"],\"b\":1}}},\"rules\":{\"count\":2,\"members\":[{\"key\":\"r1\",\"value\":{\"text\":\"a\"}},{\"key\":\"r2\",\"value\":{\"text\":\"b\"}}]}}",
        rendered.json,
    );
    var again = try renderAlloc(alloc, &.{
        .{ .bound = &bindings.items[0], .members = &.{.{ .key = "o1", .projection = org_proj }}, .present = true },
        .{ .bound = &bindings.items[1], .members = &members },
    });
    defer again.deinit(alloc);
    try testing.expectEqualSlices(u8, &rendered.fingerprint, &again.fingerprint);
    const block = try producerBlockAlloc(alloc, &rendered);
    defer alloc.free(block);
    try testing.expect(std.mem.startsWith(u8, block, "[context sha256:"));

    // Empty result is complete and distinct from a missing optional document.
    var empty = try renderAlloc(alloc, &.{
        .{ .bound = &bindings.items[0], .members = &.{.{ .key = "o1", .projection = org_proj }}, .present = true },
        .{ .bound = &bindings.items[1], .members = &.{} },
    });
    defer empty.deinit(alloc);
    try testing.expect(std.mem.endsWith(u8, empty.json, "\"rules\":{\"count\":0,\"members\":[]}}"));

    // Required missing document and member/byte overflow fail explicitly.
    try testing.expectError(error.RequiredContextMissing, renderAlloc(alloc, &.{.{ .bound = &bindings.items[0], .members = &.{}, .present = false }}));
    const three = [_]ConsumedInput{ .{ .key = "r1", .projection = "{}" }, .{ .key = "r2", .projection = "{}" }, .{ .key = "r3", .projection = "{}" } };
    try testing.expectError(error.ContextBudgetExceeded, renderAlloc(alloc, &.{.{ .bound = &bindings.items[1], .members = &three }}));
    const filler: [300]u8 = @splat('x');
    const big = [_]ConsumedInput{.{ .key = "r1", .projection = "{\"text\":\"" ++ filler ++ "\"}" }};
    try testing.expectError(error.ContextBudgetExceeded, renderAlloc(alloc, &.{.{ .bound = &bindings.items[1], .members = &big }}));
    // Unordered members are a caller bug, not silently reordered output.
    const unordered = [_]ConsumedInput{ .{ .key = "r2", .projection = "{}" }, .{ .key = "r1", .projection = "{}" } };
    try testing.expectError(error.InvalidContextBinding, renderAlloc(alloc, &.{.{ .bound = &bindings.items[1], .members = &unordered }}));
}

test "table names resolve to immutable identities and client identities are not trusted" {
    const alloc = testing.allocator;
    const Map = struct {
        fn resolve(_: *anyopaque, a: Allocator, table: []const u8) anyerror!?[]u8 {
            if (std.mem.eql(u8, table, "policies")) return try a.dupe(u8, "tbl-42");
            return null;
        }
    };
    var dummy: u8 = 0;
    const resolver = TableResolver{ .ptr = &dummy, .resolve_fn = Map.resolve };
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const public = try parseValue(arena.allocator(), "{\"p\":{\"query\":{\"table\":\"policies\",\"filter_query\":{\"field\":\"org\",\"term\":{\"$source\":\"/org\"}}},\"fields\":[\"text\"]}}");
    const stored = try canonicalFromPublicAlloc(alloc, public, null, resolver, null);
    defer alloc.free(stored);
    try testing.expect(std.mem.indexOf(u8, stored, "\"table_id\":\"tbl-42\"") != null);
    // A forged identity in a stored form is replaced by re-resolution.
    const forged = try std.mem.replaceOwned(u8, alloc, stored, "tbl-42", "tbl-evil");
    defer alloc.free(forged);
    const fixed = try reresolveStoredAlloc(alloc, forged, resolver);
    defer alloc.free(fixed);
    try testing.expectEqualStrings(stored, fixed);
    const unknown = try parseValue(arena.allocator(), "{\"p\":{\"document\":{\"table\":\"nope\",\"key_from\":\"/k\"},\"fields\":[\"x\"]}}");
    try testing.expectError(error.UnknownContextSourceTable, canonicalFromPublicAlloc(alloc, unknown, null, resolver, null));
    var config = try parseStoredJson(alloc, stored);
    defer config.deinit();
    const foreign = try foreignTableIdsAlloc(alloc, &config, "tbl-1");
    defer alloc.free(foreign);
    try testing.expectEqual(@as(usize, 1), foreign.len);
}

test "duration parsing" {
    try testing.expectEqual(@as(?u64, 2000), parseDurationMs("2s"));
    try testing.expectEqual(@as(?u64, 250), parseDurationMs("250ms"));
    try testing.expectEqual(@as(?u64, 120_000), parseDurationMs("2m"));
    try testing.expectEqual(@as(?u64, 3_600_000), parseDurationMs("1h"));
    try testing.expectEqual(@as(?u64, null), parseDurationMs("s"));
    try testing.expectEqual(@as(?u64, null), parseDurationMs("2x"));
    try testing.expectEqual(@as(?u64, null), parseDurationMs("-2s"));
}

fn bindTest(alloc: Allocator, config: *const Config, raw: []const u8) !Bindings {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    return bindForKeyAlloc(alloc, config, "dep", try parseValue(arena.allocator(), raw));
}

test "range, prefix, and filter-mode match are residual per-row predicates" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var config = try parsePublicJson(alloc,
        \\{"recent":{"query":{"filter_query":{"conjuncts":[
        \\  {"field":"org","term":{"$source":"/org"}},
        \\  {"field":"published","range":{"gte":{"$source":"/since"},"lt":"2027-01-01"}},
        \\  {"field":"sku","prefix":"EU-"},
        \\  {"field":"body","match":{"$source":"/topic"},"operator":"and"}]}},
        \\ "fields":["title"]}}
    , "");
    defer config.deinit();
    const source = &config.sources[0];
    try testing.expect(source.hasResidual());
    try testing.expectEqualStrings("body", source.relevant_fields[0]);
    var bindings = try bindTest(alloc, &config, "{\"org\":\"o1\",\"since\":\"2026-06-01\",\"topic\":\"Solar Panels\"}");
    defer bindings.deinit();
    const bound = &bindings.items[0];
    try testing.expect(bound.tuples.len >= 1 and bound.tuples.len <= max_interval_blocks);
    const hit = try parseValue(a, "{\"org\":\"o1\",\"published\":\"2026-07-04\",\"sku\":\"EU-12\",\"body\":\"New solar panels, cheaper.\",\"title\":\"t\"}");
    try testing.expect(try rowMatches(alloc, bound, hit));
    for ([_][]const u8{
        "{\"org\":\"o1\",\"published\":\"2026-05-04\",\"sku\":\"EU-12\",\"body\":\"solar panels\"}",
        "{\"org\":\"o1\",\"published\":\"2027-02-01\",\"sku\":\"EU-12\",\"body\":\"solar panels\"}",
        "{\"org\":\"o1\",\"published\":\"2026-07-04\",\"sku\":\"US-12\",\"body\":\"solar panels\"}",
        "{\"org\":\"o1\",\"published\":\"2026-07-04\",\"sku\":\"EU-12\",\"body\":\"solar only\"}",
    }) |raw| try testing.expect(!try rowMatches(alloc, bound, try parseValue(a, raw)));
    // Subscriber relevance: a change entirely outside the window is ignored,
    // moving into or out of the window is relevant.
    const outside_a = try parseValue(a, "{\"published\":\"2025-01-01\",\"sku\":\"EU-1\",\"body\":\"solar panels\"}");
    const outside_b = try parseValue(a, "{\"published\":\"2025-02-01\",\"sku\":\"EU-1\",\"body\":\"solar panels\"}");
    try testing.expect(!try subscriberRelevant(alloc, source, bound.residual, "k", outside_a, outside_b, null));
    try testing.expect(try subscriberRelevant(alloc, source, bound.residual, "k", outside_a, hit, null));
    try testing.expect(try subscriberRelevant(alloc, source, bound.residual, "k", hit, null, null));
    // Residual-field changes are relevant to touched tuples; unprojected ones are not.
    var touched = try touchedTuplesAlloc(alloc, source, "k", hit, try parseValue(a, "{\"org\":\"o1\",\"published\":\"2026-07-05\",\"sku\":\"EU-12\",\"body\":\"New solar panels, cheaper.\",\"title\":\"t\"}"));
    defer touched.deinit(alloc);
    try testing.expect(touched.tuples.len >= 1);
    var ignored = try touchedTuplesAlloc(alloc, source, "k", hit, try parseValue(a, "{\"org\":\"o1\",\"published\":\"2026-07-04\",\"sku\":\"EU-12\",\"body\":\"New solar panels, cheaper.\",\"title\":\"t\",\"x\":1}"));
    defer ignored.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), ignored.tuples.len);
}

test "similarity threshold is an exact per-row predicate over pinned vectors" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var config = try parsePublicJson(alloc,
        \\{"near":{"query":{"filter_query":{"conjuncts":[{"field":"kind","term":"faq"},
        \\  {"field":"vec","similar":{"vector":{"$source":"/vec"},"threshold":0.9,"dims":3,"model":"m@1"}}]}},"fields":["q"]}}
    , "");
    defer config.deinit();
    var bindings = try bindTest(alloc, &config, "{\"vec\":[1,0,0]}");
    defer bindings.deinit();
    const bound = &bindings.items[0];
    try testing.expect(try rowMatches(alloc, bound, try parseValue(a, "{\"kind\":\"faq\",\"vec\":[0.99,0.05,0]}")));
    try testing.expect(!try rowMatches(alloc, bound, try parseValue(a, "{\"kind\":\"faq\",\"vec\":[0,1,0]}")));
    try testing.expect(!try rowMatches(alloc, bound, try parseValue(a, "{\"kind\":\"faq\",\"vec\":[1,0]}")));
    // A model change is a declaration change.
    var other = try parsePublicJson(alloc,
        \\{"near":{"query":{"filter_query":{"conjuncts":[{"field":"kind","term":"faq"},
        \\  {"field":"vec","similar":{"vector":{"$source":"/vec"},"threshold":0.9,"dims":3,"model":"m@2"}}]}},"fields":["q"]}}
    , "");
    defer other.deinit();
    try testing.expect(!std.mem.eql(u8, &config.digest(), &other.digest()));
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc,
        \\{"n":{"query":{"filter_query":{"field":"v","similar":{"vector":{"$source":"/v"},"threshold":2,"dims":3,"model":"m"}}},"fields":["q"]}}
    , ""));
}

test "ordered top-N relevance follows the recorded boundary" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var config = try parsePublicJson(alloc,
        \\{"latest":{"query":{"filter_query":{"field":"org","term":{"$source":"/org"}},"order_by":{"field":"at","order":"desc"}},"fields":["title"],"max_documents":2}}
    , "");
    defer config.deinit();
    const source = &config.sources[0];
    var bindings = try bindTest(alloc, &config, "{\"org\":\"o\"}");
    defer bindings.deinit();
    const residual = try withBoundaryAlloc(alloc, bindings.items[0].residual, std.json.Value{ .integer = 50 }, "k5", true);
    defer alloc.free(residual);
    const older = try parseValue(a, "{\"org\":\"o\",\"at\":10}");
    const older2 = try parseValue(a, "{\"org\":\"o\",\"at\":11}");
    const newer = try parseValue(a, "{\"org\":\"o\",\"at\":90}");
    try testing.expect(!try subscriberRelevant(alloc, source, residual, "k9", older, older2, null));
    try testing.expect(try subscriberRelevant(alloc, source, residual, "k9", null, newer, null));
    try testing.expect(try subscriberRelevant(alloc, source, residual, "k1", newer, older, null));
    // Not yet full: every match is relevant.
    const partial = try withBoundaryAlloc(alloc, bindings.items[0].residual, std.json.Value{ .integer = 50 }, "k5", false);
    defer alloc.free(partial);
    try testing.expect(try subscriberRelevant(alloc, source, partial, "k9", older, older2, null));
}

test "graph and ranked query sources bind and validate" {
    const alloc = testing.allocator;
    var config = try parsePublicJson(alloc,
        \\{"cites":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"edge_types":["cites"],"max_depth":2,"max_fanout":5}}}},"fields":["title"],"max_documents":20},
        \\ "similar_docs":{"query":{"vector":{"$source":"/embedding"},"vector_index":"dense","k":5},"fields":["title"],"refresh_interval":"1h"}}
    , "");
    defer config.deinit();
    var bindings = try bindTest(alloc, &config, "{\"embedding\":[0.1,0.2]}");
    defer bindings.deinit();
    const cites = bindings.items[0];
    try testing.expectEqualStrings("dep", cites.start.?);
    try testing.expectEqualSlices(u8, &graphTuple(cites.spec, "dep"), &cites.tuples[0]);
    const search = bindings.items[1];
    try testing.expectEqual(@as(usize, 0), search.tuples.len);
    try testing.expectEqual(@as(usize, 2), search.query_vector.len);
    try testing.expect(config.hasSnapshot());
    try testing.expectEqual(@as(u64, 3_600_000), config.snapshotRefreshMs());
    const stored = try config.canonicalJsonAlloc(alloc);
    defer alloc.free(stored);
    var again = try parseStoredJson(alloc, stored);
    defer again.deinit();
    try testing.expectEqualSlices(u8, &config.digest(), &again.digest());
    // A ranking clause makes a query a snapshot; asserting live is refused,
    // the internal kind is not public grammar, and a live top-N `order_by`
    // has no meaning under relevance ranking. Depth and fanout are bounded.
    var ranked = try parsePublicJson(alloc,
        \\{"s":{"query":{"text":"solar","text_field":"body","k":5},"fields":["t"]}}
    , "");
    defer ranked.deinit();
    try testing.expectEqual(SourceKind.search, ranked.sources[0].kind);
    try testing.expectEqual(Tracking.snapshot, ranked.sources[0].tracking);
    try testing.expectError(error.ContextSourceRequiresSnapshot, parsePublicJson(alloc,
        \\{"s":{"query":{"text":"solar","text_field":"body","k":5},"fields":["t"],"tracking":"live"}}
    , ""));
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc,
        \\{"s":{"search":{"text":"solar","text_field":"body","k":5},"fields":["t"]}}
    , ""));
    // Without `text_field`, text searches every text field, as on `/query`.
    var bare = try parsePublicJson(alloc,
        \\{"s":{"query":{"text":"solar","k":5},"fields":["t"]}}
    , "");
    defer bare.deinit();
    try testing.expectEqualStrings("_all", bare.sources[0].search.text_field);
    // The retriever-shaped request is the same grammar as `/query`; its
    // structured `query` filters, and it is a snapshot.
    var retrievers = try parsePublicJson(alloc,
        \\{"s":{"query":{"table":"docs","retrievers":{"body":{"text":{"query":{"match":{"field":"body","text":{"$source":"/q"}}}}}},
        \\ "query":{"bool":{"filter":[{"term":{"field":"kind","value":"faq"}}]}},"limit":3},"fields":["t"]}}
    , "");
    defer retrievers.deinit();
    try testing.expectEqual(SourceKind.search, retrievers.sources[0].kind);
    try testing.expectEqual(Tracking.snapshot, retrievers.sources[0].tracking);
    try testing.expect(std.mem.indexOf(u8, retrievers.sources[0].search.request, "\"retrievers\"") != null);
    try testing.expectEqual(@as(u32, 3), retrievers.sources[0].search.k);
    // A structured `query` alone is the live membership filter.
    var live = try parsePublicJson(alloc,
        \\{"s":{"query":{"query":{"bool":{"filter":[{"field":"k","term":"v"}]}}},"fields":["t"]}}
    , "");
    defer live.deinit();
    try testing.expectEqual(SourceKind.query, live.sources[0].kind);
    try testing.expectEqual(Tracking.live, live.sources[0].tracking);
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc,
        \\{"s":{"query":{"query":{"field":"k","term":"v"},"filter_query":{"field":"k","term":"v"}},"fields":["t"]}}
    , ""));
    try testing.expectError(error.UnsupportedContextPredicate, parsePublicJson(alloc,
        \\{"s":{"query":{"full_text_search":{"query":"x"},"order_by":{"field":"at"}},"fields":["t"]}}
    , ""));
    // A filter stays live unless declared a snapshot.
    var filter = try parsePublicJson(alloc,
        \\{"f":{"query":{"filter_query":{"field":"k","term":"v"}},"fields":["t"],"tracking":"snapshot"}}
    , "");
    defer filter.deinit();
    try testing.expectEqual(SourceKind.query, filter.sources[0].kind);
    try testing.expectEqual(Tracking.snapshot, filter.sources[0].tracking);
    // The response summary names what made each source a snapshot.
    const summary_value = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"live":{"query":{"filter_query":{"field":"k","term":"v"}},"fields":["t"]},
        \\ "ranked":{"query":{"semantic_search":"x","indexes":["e"]},"fields":["t"]},
        \\ "pinned":{"query":{"filter_query":{"field":"k","term":"v"}},"fields":["t"],"tracking":"snapshot"},
        \\ "org":{"document":{"key_from":"/o"},"fields":["t"]}}
    , .{});
    defer summary_value.deinit();
    const summary = try trackingSummaryJsonAlloc(alloc, summary_value.value);
    defer alloc.free(summary);
    try testing.expectEqualStrings(
        \\{"live":{"kind":"query","tracking":"live"},"ranked":{"kind":"query","tracking":"snapshot","reason":"semantic_search"},"pinned":{"kind":"query","tracking":"snapshot","reason":"declared"},"org":{"kind":"document","tracking":"live"}}
    , summary);
    // A plain bounded traversal is tracked live; anything the walk cannot
    // follow exactly (depth past the live bound, edge filters or weights,
    // result limits, other graph operations) runs in the query engine as a
    // snapshot, and asserting live on it is refused.
    var walk = try parsePublicJson(alloc,
        \\{"g":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"start":{"keys":[{"$source":"/owner"}]},"edge_types":["cites"],"max_depth":2}}},"filter_query":{"field":"status","term":"published"}},"fields":["t"],"tracking":"live"}}
    , "");
    defer walk.deinit();
    try testing.expectEqual(SourceKind.graph, walk.sources[0].kind);
    try testing.expectEqualStrings("/owner", walk.sources[0].graph.start_from);
    try testing.expectEqual(@as(u8, 2), walk.sources[0].graph.depth);
    try testing.expectEqual(@as(usize, 1), walk.sources[0].conjuncts.len);
    // The filter survives the stored round trip.
    const walk_stored = try walk.canonicalJsonAlloc(alloc);
    defer alloc.free(walk_stored);
    var walk_again = try parseStoredJson(alloc, walk_stored);
    defer walk_again.deinit();
    try testing.expectEqualSlices(u8, &walk.digest(), &walk_again.digest());
    try testing.expectEqual(@as(usize, 1), walk_again.sources[0].conjuncts.len);
    var deep = try parsePublicJson(alloc,
        \\{"g":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"max_depth":4}}}},"fields":["t"]}}
    , "");
    defer deep.deinit();
    try testing.expectEqual(SourceKind.search, deep.sources[0].kind);
    try testing.expectError(error.ContextSourceRequiresSnapshot, parsePublicJson(alloc,
        \\{"g":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{"edge_filter":{"types":["x"]}}}}},"fields":["t"],"tracking":"live"}}
    , ""));
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc,
        \\{"g":{"graph":{"graph_index":"refs"},"fields":["t"]}}
    , ""));
    try testing.expectError(error.UnsupportedContextPredicate, parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"disjuncts":[]}},"fields":["t"]}}
    , ""));
}

test "cypher query sources are snapshots with bound parameters" {
    const alloc = testing.allocator;
    var config = try parsePublicJson(alloc,
        \\{"c":{"query":{"table":"orgs","cypher":{"graph":"social","query":"MATCH (p:Person {key: $k})-[:WORKS_AT]->(o:Org) RETURN o","parameters":{"k":{"$source":"/person"}}},"limit":5},"fields":["title"]}}
    , "");
    defer config.deinit();
    const source = config.sources[0];
    try testing.expectEqual(SourceKind.search, source.kind);
    try testing.expectEqual(Tracking.snapshot, source.tracking);
    try testing.expectEqual(@as(u32, 5), source.search.k);
    try testing.expect(cypherRequest(alloc, source.search.request));
    try testing.expect(!graphOnlyRequest(alloc, source.search.request));
    var bindings = try bindTest(alloc, &config, "{\"person\":\"p:1\"}");
    defer bindings.deinit();
    try testing.expect(std.mem.indexOf(u8, bindings.items[0].search_request, "\"k\":\"p:1\"") != null);
    const stored = try config.canonicalJsonAlloc(alloc);
    defer alloc.free(stored);
    var again = try parseStoredJson(alloc, stored);
    defer again.deinit();
    try testing.expectEqualSlices(u8, &config.digest(), &again.digest());
    // The tracking summary names the clause.
    const summary_value = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"c":{"query":{"cypher":{"graph":"g","query":"MATCH (n) RETURN n"}},"fields":["t"]}}
    , .{});
    defer summary_value.deinit();
    const summary = try trackingSummaryJsonAlloc(alloc, summary_value.value);
    defer alloc.free(summary);
    try testing.expectEqualStrings(
        \\{"c":{"kind":"query","tracking":"snapshot","reason":"cypher"}}
    , summary);
    // Live tracking cannot follow a statement; nothing but a limit may sit
    // beside it; the spec needs a graph and a statement and nothing unknown.
    try testing.expectError(error.ContextSourceRequiresSnapshot, parsePublicJson(alloc,
        \\{"c":{"query":{"cypher":{"graph":"g","query":"MATCH (n) RETURN n"}},"fields":["t"],"tracking":"live"}}
    , ""));
    try testing.expectError(error.UnsupportedContextPredicate, parsePublicJson(alloc,
        \\{"c":{"query":{"cypher":{"graph":"g","query":"MATCH (n) RETURN n"},"filter_query":{"field":"k","term":"v"}},"fields":["t"]}}
    , ""));
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc,
        \\{"c":{"query":{"cypher":{"query":"MATCH (n) RETURN n"}},"fields":["t"]}}
    , ""));
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc,
        \\{"c":{"query":{"cypher":{"graph":"g","query":"MATCH (n) RETURN n","mode":"write"}},"fields":["t"]}}
    , ""));
}

test "cypher result members are the source table's nodes, in order, once" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const result =
        \\{"wire_version":1,"columns":["o","p","n"],"rows":[
        \\ [{"type":"node","value":{"identity":{"table":"orgs","key":"o:2"},"labels":["Org"],"properties":{}}},
        \\  {"type":"path","value":{"nodes":[{"type":"node","value":{"identity":{"table":"people","key":"p:1"},"labels":[],"properties":{}}},{"type":"node","value":{"identity":{"table":"orgs","key":"o:1"},"labels":[],"properties":{}}}],"relationships":[]}},
        \\  {"type":"integer","value":"3"}],
        \\ [{"type":"node","value":{"identity":{"table":"orgs","key":"o:2"},"labels":["Org"],"properties":{}}},
        \\  {"type":"list","value":[{"type":"node","value":{"identity":{"table":"orgs","key":"o:3"},"labels":[],"properties":{}}}]},null]]}
    ;
    const keys = try cypherResultKeysAlloc(arena.allocator(), result, "orgs", 10);
    try testing.expectEqual(@as(usize, 3), keys.len);
    try testing.expectEqualStrings("o:2", keys[0]);
    try testing.expectEqualStrings("o:1", keys[1]);
    try testing.expectEqualStrings("o:3", keys[2]);
    const capped = try cypherResultKeysAlloc(arena.allocator(), result, "orgs", 1);
    try testing.expectEqual(@as(usize, 1), capped.len);
    const people = try cypherResultKeysAlloc(arena.allocator(), result, "people", 10);
    try testing.expectEqualStrings("p:1", people[0]);
}

test "statement artifact inputs require the declared source and exact signed projection" {
    const a = testing.allocator;
    const request =
        \\{"sql":{"statement":"SELECT _id FROM docs","_antfly_execution_grant_v1":{"principal":"basic:one","signature":"test","artifact_source":"srv:7","artifact_names":["summary"],"artifact_fields":["_artifacts.summary.label","title"]}}}
    ;
    const declared: StatementProjection = .{ .table_id = "srv:7", .names = &.{"summary"}, .fields = &.{ "_artifacts.summary.label", "title" } };
    try testing.expect(try requiresStatementEvidence(a, request, declared));
    var changed = declared;
    changed.table_id = "srv:8";
    try testing.expectError(error.StoredDestinationAuthorizationInvalid, requiresStatementEvidence(a, request, changed));
    changed = declared;
    changed.fields = &.{ "_artifacts.summary", "title" };
    try testing.expectError(error.StoredDestinationAuthorizationInvalid, requiresStatementEvidence(a, request, changed));
    changed = declared;
    changed.names = &.{"other"};
    try testing.expectError(error.StoredDestinationAuthorizationInvalid, requiresStatementEvidence(a, request, changed));
    try testing.expectError(error.StoredDestinationAuthorizationInvalid, requiresStatementEvidence(a,
        \\{"sql":{"statement":"SELECT _id FROM docs","_antfly_execution_grant_v1":{"principal":"basic:one","signature":"test"}}}
    , declared));
    try testing.expectError(error.StoredDestinationAuthorizationMissing, requiresStatementEvidence(a,
        \\{"sql":{"statement":"SELECT _id FROM docs"}}
    , declared));
    try testing.expect(!try requiresStatementEvidence(a,
        \\{"sql":{"statement":"SELECT _id FROM docs","_antfly_execution_grant_v1":{"principal":"service:auth-disabled","signature":"auth-disabled"}}}
    , declared));
    try testing.expect(!validStatementArtifactNames(&.{ "summary", "summary" }));
    try testing.expect(!validStatementArtifactNames(&.{ "summary", "detail" }));
    try testing.expect(!validStatementArtifactNames(&.{"summary.title"}));
}

test "sql query sources are snapshots whose members come from the _id column" {
    const alloc = testing.allocator;
    var config = try parsePublicJson(alloc,
        \\{"s":{"query":{"table":"orgs","sql":{"statement":"SELECT o._id FROM orgs o JOIN people p ON p.org = o.org WHERE p._id = $1","parameters":[{"$source":"/person"}]},"limit":5},"fields":["title"]}}
    , "");
    defer config.deinit();
    const source = config.sources[0];
    try testing.expectEqual(SourceKind.search, source.kind);
    try testing.expectEqual(Tracking.snapshot, source.tracking);
    try testing.expectEqual(@as(u32, 5), source.search.k);
    try testing.expect(sqlRequest(alloc, source.search.request));
    var bindings = try bindTest(alloc, &config, "{\"person\":\"p:1\"}");
    defer bindings.deinit();
    try testing.expect(std.mem.indexOf(u8, bindings.items[0].search_request, "\"parameters\":[\"p:1\"]") != null);
    const summary_value = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"s":{"query":{"sql":{"statement":"SELECT _id FROM t"},"limit":5},"fields":["t"]}}
    , .{});
    defer summary_value.deinit();
    const summary = try trackingSummaryJsonAlloc(alloc, summary_value.value);
    defer alloc.free(summary);
    try testing.expectEqualStrings(
        \\{"s":{"kind":"query","tracking":"snapshot","reason":"sql"}}
    , summary);
    try testing.expectError(error.ContextSourceRequiresSnapshot, parsePublicJson(alloc,
        \\{"s":{"query":{"sql":{"statement":"SELECT _id FROM t"}},"fields":["t"],"tracking":"live"}}
    , ""));
    try testing.expectError(error.UnsupportedContextPredicate, parsePublicJson(alloc,
        \\{"s":{"query":{"sql":{"statement":"SELECT _id FROM t"},"filter_query":{"field":"k","term":"v"}},"fields":["t"]}}
    , ""));
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc,
        \\{"s":{"query":{"sql":{"statement":"SELECT _id FROM t","parameters":{"a":1}}},"fields":["t"]}}
    , ""));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const keys = try sqlResultKeysAlloc(arena.allocator(),
        \\{"columns":[{"name":"title","type":"text"},{"name":"_id","type":"text"}],"rows":[["A","o:2"],["B","o:1"],["A","o:2"],["C",null]]}
    , 10);
    try testing.expectEqual(@as(usize, 2), keys.len);
    try testing.expectEqualStrings("o:2", keys[0]);
    try testing.expectEqualStrings("o:1", keys[1]);
    try testing.expectEqual(@as(usize, 1), (try sqlResultKeysAlloc(arena.allocator(),
        \\{"columns":["_id"],"rows":[["a"],["b"]]}
    , 1)).len);
    try testing.expectError(error.ContextSqlResultWithoutId, sqlResultKeysAlloc(arena.allocator(),
        \\{"columns":[{"name":"title"}],"rows":[["A"]]}
    , 10));
}

test "pinned analyzer tokenizes deterministically" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const tokens = try tokenizeAlloc(arena.allocator(), "Solar-Panels, SOLAR café!");
    try testing.expectEqual(@as(usize, 3), tokens.len);
    try testing.expectEqualStrings("café", tokens[0]);
    try testing.expectEqualStrings("panels", tokens[1]);
    try testing.expectEqualStrings("solar", tokens[2]);
}

test "artifact virtual fields are admitted and recorded per source" {
    const alloc = testing.allocator;
    var config = try parsePublicJson(alloc,
        \\{"labels":{"query":{"filter_query":{"conjuncts":[{"field":"org","term":{"$source":"/org"}},{"field":"_artifacts.classify.label","term":"policy"},
        \\  {"field":"_artifacts.emb","similar":{"vector":{"$source":"/v"},"threshold":0.8,"dims":2,"model":"m"}}]}},"fields":["title","_artifacts.summary"]},
        \\ "g":{"query":{"graph_queries":{"g":{"index":"kg","traverse":{"include_generated":true}}}},"fields":["title"]}}
    , "");
    defer config.deinit();
    const labels = config.find("labels").?;
    try testing.expectEqual(@as(usize, 3), labels.artifact_names.len);
    try testing.expectEqualStrings("classify", labels.artifact_names[0]);
    try testing.expectEqualStrings("emb", labels.artifact_names[1]);
    try testing.expectEqualStrings("summary", labels.artifact_names[2]);
    try testing.expect(config.readsGenerated());
    try testing.expectEqualStrings("summary", artifactOfField("_artifacts.summary").?);
    try testing.expect(artifactOfField("title") == null);
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc, "{\"a\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"_embeddings\"]}}", ""));
    try testing.expectError(error.InvalidContextSourcesConfig, parsePublicJson(alloc, "{\"a\":{\"document\":{\"key_from\":\"/k\"},\"fields\":[\"_artifacts.\"]}}", ""));
}

test "tree projection keeps nested paths resolvable" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const row = try parseValue(arena.allocator(), "{\"_artifacts\":{\"c\":{\"label\":\"x\",\"n\":1},\"s\":\"t\"},\"a\":{\"b\":2},\"z\":3}");
    const tree = try projectTreeAlloc(alloc, row, &.{ "_artifacts.c.label", "a.b", "missing" });
    defer alloc.free(tree);
    try testing.expectEqualStrings("{\"_artifacts\":{\"c\":{\"label\":\"x\"}},\"a\":{\"b\":2}}", tree);
    const again = try parseValue(arena.allocator(), tree);
    try testing.expectEqualStrings("x", resolveFieldPath(again, "_artifacts.c.label").?.string);
}

test "interval subscriptions touch only dependents whose range can contain a value" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var config = try parsePublicJson(alloc,
        \\{"w":{"query":{"filter_query":{"field":"at","range":{"gte":{"$source":"/lo"},"lt":{"$source":"/hi"}}}},"fields":["t"],"max_documents":50}}
    , "");
    defer config.deinit();
    var narrow = try bindTest(alloc, &config, "{\"lo\":100,\"hi\":200}");
    defer narrow.deinit();
    var wide = try bindTest(alloc, &config, "{\"lo\":-1e9,\"hi\":1e9}");
    defer wide.deinit();
    try testing.expect(narrow.items[0].tuples.len >= 1 and narrow.items[0].tuples.len <= max_interval_blocks);
    const source = &config.sources[0];
    const spec = source.specDigest();
    const Hit = struct {
        fn any(sub: []const Digest, row: []const Digest) bool {
            for (sub) |s1| for (row) |r| if (std.mem.eql(u8, &s1, &r)) return true;
            return false;
        }
    };
    for ([_]struct { v: []const u8, narrow: bool, wide: bool }{
        .{ .v = "{\"at\":150}", .narrow = true, .wide = true },
        .{ .v = "{\"at\":100}", .narrow = true, .wide = true },
        .{ .v = "{\"at\":5000}", .narrow = false, .wide = true },
        .{ .v = "{\"at\":-7}", .narrow = false, .wide = true },
        .{ .v = "{\"at\":\"150\"}", .narrow = false, .wide = false },
    }) |case| {
        var row = try rowTuplesAlloc(alloc, source, spec, try parseValue(a, case.v));
        defer row.deinit(alloc);
        const tuples: []const Digest = if (row == .tuples) row.tuples else &.{};
        try testing.expectEqual(case.narrow, Hit.any(narrow.items[0].tuples, tuples));
        try testing.expectEqual(case.wide, Hit.any(wide.items[0].tuples, tuples));
    }
    // Missing field never matches a range.
    var missing = try rowTuplesAlloc(alloc, source, spec, try parseValue(a, "{}"));
    defer missing.deinit(alloc);
    try testing.expect(missing == .none);

    // Prefix and top-N boundaries use the same index.
    var prefixed = try parsePublicJson(alloc,
        \\{"p":{"query":{"filter_query":{"field":"sku","prefix":{"$source":"/p"}}},"fields":["t"]}}
    , "");
    defer prefixed.deinit();
    var pb = try bindTest(alloc, &prefixed, "{\"p\":\"EU-\"}");
    defer pb.deinit();
    for ([_]struct { v: []const u8, hit: bool }{ .{ .v = "{\"sku\":\"EU-12\"}", .hit = true }, .{ .v = "{\"sku\":\"US-12\"}", .hit = false } }) |case| {
        var row = try rowTuplesAlloc(alloc, &prefixed.sources[0], prefixed.sources[0].specDigest(), try parseValue(a, case.v));
        defer row.deinit(alloc);
        try testing.expectEqual(case.hit, Hit.any(pb.items[0].tuples, row.tuples));
    }
    var ordered = try parsePublicJson(alloc,
        \\{"top":{"query":{"filter_query":{"field":"org","term":{"$source":"/org"}},"order_by":{"field":"at","order":"desc"}},"fields":["t"],"max_documents":2}}
    , "");
    defer ordered.deinit();
    var ob = try bindTest(alloc, &ordered, "{\"org\":\"o\"}");
    defer ob.deinit();
    const boundary_tuples = try orderedTuplesAlloc(a, &ob.items[0], std.json.Value{ .integer = 50 }, true);
    for ([_]struct { v: []const u8, hit: bool }{ .{ .v = "{\"org\":\"o\",\"at\":90}", .hit = true }, .{ .v = "{\"org\":\"o\",\"at\":10}", .hit = false }, .{ .v = "{\"org\":\"x\",\"at\":90}", .hit = false } }) |case| {
        var row = try rowTuplesAlloc(alloc, &ordered.sources[0], ordered.sources[0].specDigest(), try parseValue(a, case.v));
        defer row.deinit(alloc);
        const tuples: []const Digest = if (row == .tuples) row.tuples else &.{};
        try testing.expectEqual(case.hit, Hit.any(boundary_tuples, tuples));
    }
    // Not full yet: every member of the tuple is relevant (root).
    const open_tuples = try orderedTuplesAlloc(a, &ob.items[0], std.json.Value{ .integer = 50 }, false);
    var low = try rowTuplesAlloc(alloc, &ordered.sources[0], ordered.sources[0].specDigest(), try parseValue(a, "{\"org\":\"o\",\"at\":10}"));
    defer low.deinit(alloc);
    try testing.expect(Hit.any(open_tuples, low.tuples));
}

test "every qualifying ordered value reaches its subscriber even with escapes and mixed JSON types" {
    const alloc = testing.allocator;
    var config = try parsePublicJson(alloc,
        \\{"top":{"query":{"filter_query":{"field":"org","term":"o"},"order_by":{"field":"at","order":"asc"}},"fields":["t"],"max_documents":1}}
    , "");
    defer config.deinit();
    var bindings = try bindTest(alloc, &config, "{}");
    defer bindings.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var bound = bindings.items[0];
    var source = bound.source.*;
    bound.source = &source;
    const values = [_]std.json.Value{ .{ .string = "\n" }, .{ .string = "A" }, .{ .string = "A " }, .{ .string = "A\"" }, .{ .string = "z" }, .{ .integer = -1 }, .{ .float = 2.5 }, .{ .bool = false }, .{ .bool = true }, .{ .object = .empty }, .null };
    for ([_]bool{ false, true }) |descending| {
        source.order_by.?.descending = descending;
        bound.spec = source.specDigest();
        for (values) |boundary| {
            const tuples = try orderedTuplesAlloc(a, &bound, boundary, true);
            const residual = try withBoundaryAlloc(a, bound.residual, boundary, "k", true);
            for (values) |value| {
                var row = std.json.Value{ .object = .empty };
                try row.object.put(a, "org", .{ .string = "o" });
                try row.object.put(a, "at", value);
                if (!try subscriberRelevant(a, bound.source, residual, "a", null, row, null)) continue;
                var touched = try rowTuplesAlloc(alloc, bound.source, bound.spec, row);
                defer touched.deinit(alloc);
                if (touched == .all) continue;
                const hit = found: for (tuples) |tuple| {
                    for (touched.tuples) |t| if (std.mem.eql(u8, &tuple, &t)) break :found true;
                } else false;
                try testing.expect(hit);
            }
        }
    }
}

test "dyadic cover is exact and bounded" {
    const alloc = testing.allocator;
    var blocks = std.ArrayListUnmanaged(Block).empty;
    defer blocks.deinit(alloc);
    try coverBlocks(&blocks, alloc, 4, 11);
    try testing.expectEqual(@as(usize, 2), blocks.items.len); // [4,7] [8,11]
    try coverBlocks(&blocks, alloc, 0, std.math.maxInt(u64));
    try testing.expectEqual(@as(usize, 1), blocks.items.len);
    try testing.expectEqual(@as(u8, 64), blocks.items[0].level);
    try coverBlocks(&blocks, alloc, 3, 1 << 40);
    try testing.expect(blocks.items.len <= max_interval_blocks);
    for (blocks.items) |b| try testing.expect(b.level <= 64);
}

fn anyTupleShared(sub: []const Digest, row: []const Digest) bool {
    for (sub) |s1| for (row) |r| if (std.mem.eql(u8, &s1, &r)) return true;
    return false;
}

test "match subscriptions are token-indexed and never miss a satisfying row" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ "and", "or" }) |op| {
        const raw = try std.fmt.allocPrint(a,
            \\{{"m":{{"query":{{"filter_query":{{"field":"body","match":{{"$source":"/topic"}},"operator":"{s}"}}}},"fields":["t"]}}}}
        , .{op});
        var config = try parsePublicJson(alloc, raw, "");
        defer config.deinit();
        const source = &config.sources[0];
        const spec = source.specDigest();
        var solar = try bindTest(alloc, &config, "{\"topic\":\"solar panels\"}");
        defer solar.deinit();
        var wind = try bindTest(alloc, &config, "{\"topic\":\"wind\"}");
        defer wind.deinit();
        const is_and = std.mem.eql(u8, op, "and");
        try testing.expectEqual(@as(usize, if (is_and) 1 else 2), solar.items[0].tuples.len);
        for ([_]struct { v: []const u8, solar_and: bool, solar_or: bool, wind: bool }{
            .{ .v = "{\"body\":\"Cheap SOLAR panels today\"}", .solar_and = true, .solar_or = true, .wind = false },
            .{ .v = "{\"body\":\"solar only\"}", .solar_and = false, .solar_or = true, .wind = false },
            .{ .v = "{\"body\":[\"wind farms\",\"and panels\"]}", .solar_and = true, .solar_or = true, .wind = true },
            .{ .v = "{\"body\":\"tidal\"}", .solar_and = false, .solar_or = false, .wind = false },
        }) |case| {
            var row = try rowTuplesAlloc(alloc, source, spec, try parseValue(a, case.v));
            defer row.deinit(alloc);
            const tuples: []const Digest = if (row == .tuples) row.tuples else &.{};
            // `and` subscribes to its longest token ("panels"): a row with that
            // token is a candidate, the residual decides the rest.
            try testing.expectEqual(if (is_and) case.solar_and else case.solar_or, anyTupleShared(solar.items[0].tuples, tuples));
            try testing.expectEqual(case.wind, anyTupleShared(wind.items[0].tuples, tuples));
            // Recall: whenever the predicate holds, a tuple is shared.
            if (try rowMatches(alloc, &solar.items[0], try parseValue(a, case.v))) try testing.expect(anyTupleShared(solar.items[0].tuples, tuples));
        }
        var missing = try rowTuplesAlloc(alloc, source, spec, try parseValue(a, "{\"body\":42}"));
        defer missing.deinit(alloc);
        try testing.expect(missing == .none);
    }
}

test "cosine similarity subscriptions bucket by pivot distance with exact recall" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const random = prng.random();
    const dims = 256;
    // Clustered high-dimensional data, as real embeddings are.
    var centers: [6][dims]f64 = undefined;
    for (&centers) |*c| for (c) |*x| {
        x.* = random.floatNorm(f64);
    };
    const Gen = struct {
        fn near(r: std.Random, c: []const f64, spread: f64, out: []f64) void {
            for (out, c) |*o, ci| o.* = ci + spread * r.floatNorm(f64);
        }
    };
    for ([_]f64{ 0.5, 0.8, 0.95 }) |threshold| {
        const raw = try std.fmt.allocPrint(a,
            \\{{"n":{{"query":{{"filter_query":{{"field":"vec","similar":{{"vector":{{"$source":"/vec"}},"threshold":{d},"dims":{d},"model":"m"}}}}}},"fields":["q"]}}}}
        , .{ threshold, dims });
        var config = try parsePublicJson(alloc, raw, "");
        defer config.deinit();
        const source = &config.sources[0];
        const spec = source.specDigest();
        try testing.expect(usesPivots(source));
        var pivots = std.ArrayListUnmanaged([]const f32).empty;
        var pruned: usize = 0;
        var non_matching: usize = 0;
        for (0..30) |qi| {
            var q: [dims]f64 = undefined;
            Gen.near(random, &centers[qi % centers.len], 0.3, &q);
            var bound = try bindTest(alloc, &config, try std.json.Stringify.valueAlloc(a, .{ .vec = q }, .{}));
            defer bound.deinit();
            const pq = bound.items[0].pivot.?;
            try testing.expectEqual(@as(usize, 1), bound.items[0].tuples.len);
            const carrier = bound.items[0].tuples[0];
            // Store-side choice: nearest pivot, appending while room remains.
            var best: ?usize = null;
            var best_d: f64 = 3;
            for (pivots.items, 0..) |p, j| {
                const d = pivotDistance(pq.unit, p);
                if (d < best_d) {
                    best = j;
                    best_d = d;
                }
            }
            if ((best == null or best_d > pq.radius) and pivots.items.len < max_pivots) {
                try pivots.append(a, try a.dupe(f32, pq.unit));
                best = pivots.items.len - 1;
                best_d = 0;
            }
            const sub = try pivotBoundTuplesAlloc(a, carrier, best.?, best_d, pq.radius);
            try testing.expect(sub.len <= max_interval_blocks);
            for (0..30) |ri| {
                var x: [dims]f64 = undefined;
                Gen.near(random, &centers[(qi + ri) % centers.len], random.float(f64) * 0.6, &x);
                const row_value = try parseValue(a, try std.json.Stringify.valueAlloc(a, .{ .vec = x }, .{}));
                var row = try rowTuplesAlloc(alloc, source, spec, row_value);
                defer row.deinit(alloc);
                try testing.expect(row == .tuples and row.tuples.len == 1);
                var expanded = std.ArrayListUnmanaged(Digest).empty;
                try expanded.append(a, row.tuples[0]);
                try pivotRowTuplesAlloc(a, &expanded, row.tuples[0], pivots.items, (try rowUnitVectorAlloc(a, source, row_value)).?);
                const shared = anyTupleShared(sub, expanded.items);
                if (try rowMatches(alloc, &bound.items[0], row_value)) {
                    try testing.expect(shared);
                } else {
                    non_matching += 1;
                    if (!shared) pruned += 1;
                }
            }
        }
        // Most non-matching rows reach no subscriber at all.
        try testing.expect(pruned * 2 > non_matching);
    }
    // `dot` has no norm bound: spec-wide tuple, filtered per subscriber.
    var dot = try parsePublicJson(alloc,
        \\{"n":{"query":{"filter_query":{"field":"vec","similar":{"vector":{"$source":"/vec"},"threshold":0.5,"metric":"dot","dims":2,"model":"m"}}},"fields":["q"]}}
    , "");
    defer dot.deinit();
    try testing.expect(!usesPivots(&dot.sources[0]));
    var db = try bindTest(alloc, &dot, "{\"vec\":[1,0]}");
    defer db.deinit();
    var far = try rowTuplesAlloc(alloc, &dot.sources[0], dot.sources[0].specDigest(), try parseValue(a, "{\"vec\":[-5,3]}"));
    defer far.deinit(alloc);
    try testing.expect(anyTupleShared(db.items[0].tuples, far.tuples));
}

test "antfly filter_query shape: bool trees, ranges, phrases, and storage row filters" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    // Fake lowering/evaluator standing in for the API and storage engine:
    // `wildcard` lowers to a storage-shaped `{"wildcard":{"path","pattern"}}`
    // and the evaluator does suffix-`*` matching.
    const Fake = struct {
        fn lower(_: ?*anyopaque, la: Allocator, v: std.json.Value) anyerror![]u8 {
            const pattern = v.object.get("wildcard") orelse return error.UnsupportedQueryRequest;
            const field = v.object.get("field").?.string;
            var out = std.ArrayListUnmanaged(u8).empty;
            try out.appendSlice(la, "{\"wildcard\":{\"path\":");
            try appendJsonString(la, &out, field);
            try out.appendSlice(la, ",\"pattern\":");
            try appendCanonicalValue(la, &out, pattern);
            try out.appendSlice(la, "}}");
            return out.items;
        }
        fn matches(_: ?*anyopaque, ma: Allocator, filter: std.json.Value, _: []const u8, row: std.json.Value) anyerror!bool {
            _ = ma;
            const w = filter.object.get("wildcard").?.object;
            const value = resolveFieldPath(row, w.get("path").?.string) orelse return false;
            if (value != .string) return false;
            const pattern = w.get("pattern").?.string;
            const stem = if (std.mem.endsWith(u8, pattern, "*")) pattern[0 .. pattern.len - 1] else pattern;
            return std.mem.startsWith(u8, value.string, stem);
        }
    };
    const lowering = FilterLowering{ .lower_fn = Fake.lower };
    const row_filter = RowFilter{ .matches_fn = Fake.matches };
    const declaration =
        \\{"q":{"query":{"filter_query":{"bool":{
        \\  "filter":[{"field":"org","term":{"$source":"/org"}},{"field":"n","min":10,"max":20}],
        \\  "should":[{"field":"body","match_phrase":"solar panel"},{"field":"sku","wildcard":{"$source":"/sku"}}],
        \\  "must_not":[{"field":"state","term":"archived"}],"minimum_should_match":1}}},"fields":["t"]}}
    ;
    var sources = try std.json.parseFromSlice(std.json.Value, alloc, declaration, .{});
    defer sources.deinit();
    // Without the API's lowering, storage-evaluated clauses are rejected.
    try testing.expectError(error.UnsupportedContextPredicate, parsePublicValueWith(alloc, sources.value, null, .{}));
    var config = try parsePublicValueWith(alloc, sources.value, null, .{ .lowering = lowering });
    defer config.deinit();
    const source = &config.sources[0];
    // Top-level conjunction members index; the rest is a residual tree.
    try testing.expectEqual(@as(usize, 2), source.conjuncts.len);
    try testing.expect(source.tree.len != 0);
    for ([_][]const u8{ "body", "sku", "state", "n" }) |f| {
        const found = for (source.relevant_fields) |r| {
            if (std.mem.eql(u8, r, f)) break true;
        } else false;
        try testing.expect(found);
    }
    // Stored form round trips without the lowering hook.
    const stored = try config.canonicalJsonAlloc(alloc);
    defer alloc.free(stored);
    var reparsed = try parseStoredJson(alloc, stored);
    defer reparsed.deinit();
    try testing.expectEqualSlices(u8, &config.digest(), &reparsed.digest());
    // The public form keeps the declaration's own shape.
    const public = try config.publicSourcesJsonAlloc(alloc);
    defer alloc.free(public);
    try testing.expect(std.mem.indexOf(u8, public, "match_phrase") != null and std.mem.indexOf(u8, public, "\"row\"") == null);

    var bindings = try bindTest(alloc, &reparsed, "{\"org\":\"o\",\"sku\":\"EU-*\"}");
    defer bindings.deinit();
    const bound = &bindings.items[0];
    for ([_]struct { row: []const u8, want: bool }{
        .{ .row = "{\"org\":\"o\",\"n\":15,\"body\":\"a solar panel here\"}", .want = true },
        .{ .row = "{\"org\":\"o\",\"n\":15,\"body\":\"panel solar\",\"sku\":\"EU-1\"}", .want = true },
        .{ .row = "{\"org\":\"o\",\"n\":15,\"body\":\"panel solar\",\"sku\":\"US-1\"}", .want = false },
        .{ .row = "{\"org\":\"o\",\"n\":20,\"body\":\"solar panel\"}", .want = false },
        .{ .row = "{\"org\":\"o\",\"n\":10,\"body\":\"solar panel\",\"state\":\"archived\"}", .want = false },
        .{ .row = "{\"org\":\"x\",\"n\":15,\"body\":\"solar panel\"}", .want = false },
    }) |case| {
        try testing.expectEqual(case.want, try rowMatchesKeyed(alloc, bound, "k", try parseValue(a, case.row), row_filter));
    }
    // Without the storage evaluator: resolution refuses, relevance notifies.
    try testing.expectError(error.ContextRowFilterUnavailable, rowMatchesKeyed(alloc, bound, "k", try parseValue(a, "{\"org\":\"o\",\"n\":15,\"body\":\"x\",\"sku\":\"US-1\"}"), null));
    try testing.expect(try subscriberRelevant(alloc, source, bound.residual, "k", try parseValue(a, "{\"org\":\"o\",\"n\":15,\"body\":\"x\",\"sku\":\"US-1\"}"), null, null));

    // Disjunctions of native clauses need no storage evaluator at all.
    var native = try parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"disjuncts":[{"field":"a","term":1},{"field":"b","prefix":"x"}],"min":1}},"fields":["t"]}}
    , "");
    defer native.deinit();
    var nb = try bindTest(alloc, &native, "{}");
    defer nb.deinit();
    try testing.expect(try rowMatches(alloc, &nb.items[0], try parseValue(a, "{\"b\":\"xy\"}")));
    try testing.expect(!try rowMatches(alloc, &nb.items[0], try parseValue(a, "{\"a\":2,\"b\":\"y\"}")));
    // Corpus-relative text queries stay snapshot-only.
    try testing.expectError(error.UnsupportedContextPredicate, parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"query":"title:solar"}},"fields":["t"]}}
    , ""));
    try testing.expectError(error.UnsupportedContextPredicate, parsePublicJson(alloc,
        \\{"q":{"query":{"filter_query":{"field":"t","match":"x","analyzer":"standard"}},"fields":["t"]}}
    , ""));
}

// ---------------------------------------------------------------------------
// Cross-table cycle admission
// ---------------------------------------------------------------------------

/// One enrichment declaration of some table, for cross-table checks.
pub const DeclaredEnrichment = struct {
    table_id: []const u8,
    name: []const u8,
    /// Upstream artifact stream (`source_artifact_name`), "" when none.
    source_artifact: []const u8 = "",
    /// Canonical stored context sources, "" when none.
    context_sources_json: []const u8 = "",
};

/// Traverse the generated-input graph once per declaration. A
/// producer can be read by many fields and many other producers. Counting
/// those visits as a cycle would silently drop valid inbound dependencies.
const DeclarationGraph = struct {
    const Key = struct { table: []const u8, name: []const u8 };
    const KeyContext = struct {
        pub fn hash(_: @This(), key: Key) u64 {
            return std.hash.Wyhash.hash(std.hash.Wyhash.hash(0, key.table), key.name);
        }

        pub fn eql(_: @This(), l: Key, r: Key) bool {
            return std.mem.eql(u8, l.table, r.table) and std.mem.eql(u8, l.name, r.name);
        }
    };
    const Node = struct {
        declaration: *const DeclaredEnrichment,
        same_name: ?usize = null,
        queued_by: ?usize = null,
        order: usize = 0,
        low: usize = 0,
        active: bool = false,
        cyclic: bool = false,
    };
    const Frame = struct { id: usize, edge_start: usize };

    nodes: []Node,
    names: std.HashMapUnmanaged(Key, usize, KeyContext, 80) = .empty,
    pending: std.ArrayListUnmanaged(usize) = .empty,
    active: std.ArrayListUnmanaged(usize) = .empty,
    frames: std.ArrayListUnmanaged(Frame) = .empty,
    serial: usize = 0,
    unavailable: std.StringHashMapUnmanaged(void) = .empty,

    /// Overlay all replacements at once. Even a new leaf can remove an
    /// existing dependency. Keep same-name entries elsewhere in the catalog.
    fn init(a: Allocator, declared: []const DeclaredEnrichment, candidates: []const DeclaredEnrichment) !DeclarationGraph {
        var graph = DeclarationGraph{ .nodes = try a.alloc(Node, declared.len + candidates.len) };
        for (graph.nodes, 0..) |*node, i| {
            const existing = i < declared.len;
            const d = if (existing) &declared[i] else &candidates[i - declared.len];
            node.* = .{ .declaration = d };
            if (existing and d.source_artifact.len == 0 and d.context_sources_json.len == 0) continue;
            const slot = try graph.names.getOrPut(a, .{ .table = d.table_id, .name = d.name });
            if (slot.found_existing and existing) node.same_name = slot.value_ptr.*;
            slot.value_ptr.* = i;
        }
        return graph;
    }

    fn read(self: *DeclarationGraph, a: Allocator, from: usize, table: []const u8, name: []const u8) !void {
        var next = self.names.get(.{ .table = table, .name = name });
        while (next) |to| {
            const node = &self.nodes[to];
            if (node.queued_by == from) return;
            node.queued_by = from;
            if (to == from) node.cyclic = true else try self.pending.append(a, to);
            next = node.same_name;
        }
    }

    fn enter(self: *DeclarationGraph, a: Allocator, scratch: *std.heap.ArenaAllocator, id: usize) !void {
        const node = &self.nodes[id];
        self.serial += 1;
        node.order = self.serial;
        node.low = self.serial;
        node.active = true;
        try self.active.append(a, id);
        try self.frames.append(a, .{ .id = id, .edge_start = self.pending.items.len });
        const d = node.declaration;
        if (d.source_artifact.len != 0) try self.read(a, id, d.table_id, d.source_artifact);
        if (d.context_sources_json.len == 0) return;

        // Only node indices survive expansion. Reuse the parse storage
        // across declarations even when the caller uses a request arena.
        _ = scratch.reset(.retain_capacity);
        var config = parseStoredJson(scratch.allocator(), d.context_sources_json) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return,
        };
        defer config.deinit();
        for (config.sources) |source| {
            const target = if (source.table_id.len == 0) d.table_id else source.table_id;
            // A failed namespace open hides both its generated inputs and
            // the source on which a new inbound route must be installed.
            // Only block admissions whose reachable graph uses that table.
            if (self.unavailable.count() != 0 and self.unavailable.contains(target)) return error.ContextSourceTableUnavailable;
            for (source.artifact_names) |name| try self.read(a, id, target, name);
        }
    }

    /// Iterative Tarjan traversal. Only a self-edge or membership in a
    /// nontrivial strongly connected component marks a producer cyclic.
    /// Deep catalogs cannot exhaust the call stack.
    fn visit(self: *DeclarationGraph, a: Allocator, scratch: *std.heap.ArenaAllocator, root: usize) !void {
        if (self.nodes[root].order != 0) return;
        try self.enter(a, scratch, root);
        while (self.frames.last()) |frame| {
            const node = &self.nodes[frame.id];
            if (self.pending.items.len > frame.edge_start) {
                const child = self.pending.pop().?;
                const other = &self.nodes[child];
                if (other.order == 0) {
                    try self.enter(a, scratch, child);
                } else if (other.active) {
                    node.low = @min(node.low, other.order);
                }
                continue;
            }
            _ = self.frames.pop();
            if (self.frames.last()) |parent| {
                const p = &self.nodes[parent.id];
                p.low = @min(p.low, node.low);
            }
            if (node.low == node.order) {
                const cyclic = self.active.getLast() != frame.id;
                while (self.active.pop()) |id| {
                    self.nodes[id].active = false;
                    if (cyclic) self.nodes[id].cyclic = true;
                    if (id == frame.id) break;
                }
            }
        }
    }
};

/// Check only the candidate and its reachable generated inputs.
pub fn rejectCrossTableCycle(alloc: Allocator, declared: []const DeclaredEnrichment, owner_table_id: []const u8, candidate_name: []const u8, candidate_json: []const u8, candidate_source_artifact: []const u8) !void {
    if (candidate_json.len == 0 and candidate_source_artifact.len == 0) return;
    return rejectCrossTableCycles(alloc, declared, &.{.{
        .table_id = owner_table_id,
        .name = candidate_name,
        .context_sources_json = candidate_json,
        .source_artifact = candidate_source_artifact,
    }}, .empty);
}

/// Validate one catalog change in dependency order, before publishing any
/// producer. Each reachable declaration is expanded at most once.
pub fn rejectCrossTableCycles(
    alloc: Allocator,
    declared: []const DeclaredEnrichment,
    candidates: []const DeclaredEnrichment,
    unavailable: std.StringHashMapUnmanaged(void),
) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    var graph = try DeclarationGraph.init(arena.allocator(), declared, candidates);
    graph.unavailable = unavailable;
    for (candidates, declared.len..) |d, i| {
        if (d.source_artifact.len == 0 and d.context_sources_json.len == 0) continue;
        if (candidates.len > 1 and graph.names.get(.{ .table = d.table_id, .name = d.name }).? != i) continue;
        try graph.visit(arena.allocator(), &scratch, i);
        if (graph.nodes[i].cyclic) return error.ContextSourceFeedbackCycle;
    }
}

/// Two simultaneous admissions can each pass against a catalog missing
/// the other. Filter cycle members in one pass over the resulting snapshot.
pub fn acyclicDeclarationsAlloc(alloc: Allocator, declared: []const DeclaredEnrichment) ![]DeclaredEnrichment {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = arena.allocator();
    var graph = try DeclarationGraph.init(a, declared, &.{});
    var count: usize = 0;
    for (declared, 0..) |d, i| {
        if (d.context_sources_json.len != 0 or d.source_artifact.len != 0) try graph.visit(a, &scratch, i);
        if (!graph.nodes[i].cyclic) count += 1;
    }
    const out = try alloc.alloc(DeclaredEnrichment, count);
    var pos: usize = 0;
    for (declared, graph.nodes) |d, node| {
        if (node.cyclic) {
            std.log.warn("context declaration on a generated-input cycle ignored table={s} enrichment={s}", .{ d.table_id, d.name });
            continue;
        }
        out[pos] = d;
        pos += 1;
    }
    return out;
}

/// Whether a stored declaration (of an enrichment on `consumer_identity`)
/// reads `_artifacts.<artifact>` of rows in `input_identity`: the edge a
/// transitive impact walk follows from a regenerated artifact into another
/// table's consumers. Own-table sources (empty identity) read the consumer's
/// own table.
pub fn declarationReadsArtifact(alloc: Allocator, stored_json: []const u8, consumer_identity: []const u8, input_identity: []const u8, artifact: []const u8) bool {
    if (stored_json.len == 0) return false;
    var config = parseStoredJson(alloc, stored_json) catch return false;
    defer config.deinit();
    for (config.sources) |source| {
        const target = if (source.table_id.len == 0) consumer_identity else source.table_id;
        if (!std.mem.eql(u8, target, input_identity)) continue;
        for (source.artifact_names) |name| if (std.mem.eql(u8, name, artifact)) return true;
    }
    return false;
}

test "impact follows declarations that read another table's artifact" {
    const alloc = testing.allocator;
    var config = try parsePublicJson(alloc,
        \\{"briefs":{"query":{"filter_query":{"field":"org","term":{"$source":"/org"}}},"fields":["_artifacts.brief"]}}
    , "");
    defer config.deinit();
    @constCast(&config.sources[0]).table_id = "srv:2";
    const stored = try config.canonicalJsonAlloc(alloc);
    defer alloc.free(stored);
    try testing.expect(declarationReadsArtifact(alloc, stored, "srv:9", "srv:2", "brief"));
    try testing.expect(!declarationReadsArtifact(alloc, stored, "srv:9", "srv:2", "summary"));
    try testing.expect(!declarationReadsArtifact(alloc, stored, "srv:9", "srv:3", "brief"));
}

/// Index one catalog snapshot for a sweep over many tables. A persistent
/// cache owns only inbound declarations. A single sweep can borrow the
/// snapshot. Each config is released before parsing the next.
pub const InboundIndex = struct {
    by_table: std.StringHashMapUnmanaged(std.ArrayListUnmanaged(DeclaredEnrichment)) = .empty,

    pub fn build(arena: Allocator, scratch: Allocator, declared: []const DeclaredEnrichment, comptime storage: enum { borrow, copy }) !InboundIndex {
        var index = InboundIndex{};
        for (declared) |d| {
            if (d.context_sources_json.len == 0) continue;
            var config = parseStoredJson(scratch, d.context_sources_json) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => continue,
            };
            defer config.deinit();
            var retained: ?DeclaredEnrichment = null;
            for (config.sources, 0..) |source, i| {
                const target = source.table_id;
                if (target.len == 0 or std.mem.eql(u8, target, d.table_id)) continue;
                // At most max_sources per declaration. Repeat references
                // to one table still produce just one inbound binding.
                for (config.sources[0..i]) |prev| {
                    if (std.mem.eql(u8, prev.table_id, target)) break;
                } else {
                    const slot = try index.by_table.getOrPut(arena, target);
                    if (!slot.found_existing) {
                        slot.key_ptr.* = try arena.dupe(u8, target);
                        slot.value_ptr.* = .empty;
                    }
                    // A multi-table producer shares a single owned copy.
                    if (retained == null) retained = switch (storage) {
                        .borrow => d,
                        .copy => .{
                            .table_id = try arena.dupe(u8, d.table_id),
                            .name = try arena.dupe(u8, d.name),
                            .source_artifact = try arena.dupe(u8, d.source_artifact),
                            .context_sources_json = try arena.dupe(u8, d.context_sources_json),
                        },
                    };
                    try slot.value_ptr.append(arena, retained.?);
                }
            }
        }
        return index;
    }

    pub fn get(self: *const InboundIndex, table_id: []const u8) []const DeclaredEnrichment {
        return (self.by_table.get(table_id) orelse return &.{}).items;
    }
};

/// Inbound declarations of `table_id`: other tables' enrichments whose live
/// context sources read it (the source-side notice specs).
pub fn inboundDeclarationsAlloc(alloc: Allocator, declared: []const DeclaredEnrichment, table_id: []const u8) ![]DeclaredEnrichment {
    var out = std.ArrayListUnmanaged(DeclaredEnrichment).empty;
    errdefer out.deinit(alloc);
    for (declared) |d| {
        if (d.context_sources_json.len == 0 or std.mem.eql(u8, d.table_id, table_id)) continue;
        var config = parseStoredJson(alloc, d.context_sources_json) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => continue,
        };
        defer config.deinit();
        for (config.sources) |source| {
            if (std.mem.eql(u8, source.table_id, table_id)) {
                try out.append(alloc, d);
                break;
            }
        }
    }
    return out.toOwnedSlice(alloc);
}

test "context topology cannot drop an inbound dependency on allocation failure" {
    const alloc = testing.allocator;
    var config = try parsePublicJson(alloc,
        \\{"first":{"document":{"key_from":"/org"},"fields":["voice"]},"second":{"document":{"key_from":"/peer"},"fields":["_artifacts.brief"]}}
    , "");
    defer config.deinit();
    for (config.sources) |*source| @constCast(source).table_id = "srv:1";
    const stored = try config.canonicalJsonAlloc(alloc);
    defer alloc.free(stored);
    const declared = [_]DeclaredEnrichment{.{ .table_id = "srv:2", .name = "summary", .context_sources_json = stored }};
    const Case = struct {
        fn run(a: Allocator, declarations: []const DeclaredEnrichment) !void {
            const inbound = try inboundDeclarationsAlloc(a, declarations, "srv:1");
            defer a.free(inbound);
            try testing.expectEqual(@as(usize, 1), inbound.len);
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const index = try InboundIndex.build(arena.allocator(), a, declarations, .copy);
            const matches = index.get("srv:1");
            try testing.expectEqual(@as(usize, 1), matches.len);
            try testing.expectEqualStrings(inbound[0].name, matches[0].name);
            try testing.expect(matches[0].context_sources_json.ptr != declarations[0].context_sources_json.ptr);
            try testing.expectEqual(@as(usize, 0), index.get("srv:2").len);
            try rejectCrossTableCycle(a, declarations, "srv:2", "other", "", declarations[0].name);
            const live = try acyclicDeclarationsAlloc(a, declarations);
            defer a.free(live);
            try testing.expectEqual(declarations.len, live.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Case.run, .{@as([]const DeclaredEnrichment, &declared)});
}

test "context topology bounds scratch for many independent declarations" {
    const alloc = testing.allocator;
    var data = std.heap.ArenaAllocator.init(alloc);
    defer data.deinit();
    const declarations = try data.allocator().alloc(DeclaredEnrichment, 512);
    for (declarations, 0..) |*d, i| d.* = .{
        .table_id = "t",
        .name = try std.fmt.allocPrint(data.allocator(), "d{d}", .{i}),
        .source_artifact = "leaf",
    };
    // The host computes topology in a short-lived arena. Retaining a copy
    // of every other declaration for each root would need over 16 MiB.
    const buf = try alloc.alloc(u8, 512 * 1024);
    defer alloc.free(buf);
    var bounded = std.heap.FixedBufferAllocator.init(buf);
    var scratch = std.heap.ArenaAllocator.init(bounded.allocator());
    defer scratch.deinit();
    const live = try acyclicDeclarationsAlloc(scratch.allocator(), declarations);
    try testing.expectEqual(declarations.len, live.len);
}

test "shared generated inputs do not turn a wide acyclic catalog into a cycle" {
    const alloc = testing.allocator;
    var data = std.heap.ArenaAllocator.init(alloc);
    defer data.deinit();
    const a = data.allocator();
    const Reads = struct {
        fn of(arena: Allocator, target: []const u8, count: usize, prefix: []const u8, fields: usize) ![]const u8 {
            var raw = std.ArrayListUnmanaged(u8).empty;
            try raw.appendSlice(arena, "{\"sources\":{");
            for (0..count) |i| {
                if (i != 0) try raw.append(arena, ',');
                try raw.print(arena, "\"src{d}\":{{\"document\":{{\"table_id\":\"{s}\",\"key_from\":\"/doc{d}\"}},\"fields\":[", .{ i, target, i });
                for (0..fields) |j| {
                    if (j != 0) try raw.append(arena, ',');
                    try raw.print(arena, "\"_artifacts.{s}{d}\"", .{ prefix, j });
                }
                try raw.appendSlice(arena, "]}");
            }
            try raw.appendSlice(arena, "}}");
            return raw.items;
        }
    };
    // A reads sixteen producers on B. Each reads the same forty artifacts
    // from sixteen documents on C. No producer reads anything back from A.
    const middle = try Reads.of(a, "srv:3", 16, "leaf", 40);
    var declared: [17]DeclaredEnrichment = undefined;
    for (declared[0..16], 0..) |*d, i| d.* = .{
        .table_id = "srv:2",
        .name = try std.fmt.allocPrint(a, "m{d}", .{i}),
        .context_sources_json = middle,
    };
    const root = try Reads.of(a, "srv:2", 1, "m", 16);
    declared[16] = .{ .table_id = "srv:1", .name = "root", .context_sources_json = root };
    const live = try acyclicDeclarationsAlloc(alloc, &declared);
    defer alloc.free(live);
    try testing.expectEqual(declared.len, live.len);
    try rejectCrossTableCycle(alloc, declared[0..16], "srv:1", "root", root, "");
}

test "context topology keeps chains feeding a cycle and filters only its members" {
    const alloc = testing.allocator;
    var data = std.heap.ArenaAllocator.init(alloc);
    defer data.deinit();
    const a = data.allocator();
    const n = 10_002;
    const declared = try a.alloc(DeclaredEnrichment, n);
    for (declared, 0..) |*d, i| d.* = .{
        .table_id = "t",
        .name = try std.fmt.allocPrint(a, "d{d}", .{i}),
        .source_artifact = try std.fmt.allocPrint(a, "d{d}", .{i + 1}),
    };
    try rejectCrossTableCycle(alloc, declared, "t", "d0", "", "d1");
    declared[n - 1].source_artifact = declared[n - 2].name;
    const live = try acyclicDeclarationsAlloc(alloc, declared);
    defer alloc.free(live);
    try testing.expectEqual(n - 2, live.len);
    try testing.expectEqualStrings(declared[n - 3].name, live[live.len - 1].name);
    try rejectCrossTableCycle(alloc, declared, "t", "d0", "", "d1");
    try testing.expectError(error.ContextSourceFeedbackCycle, rejectCrossTableCycle(alloc, declared, "t", declared[n - 1].name, "", "d0"));
    try testing.expectError(error.ContextSourceFeedbackCycle, rejectCrossTableCycle(alloc, declared, "t", "d0", "", "d0"));
}

test "cross-table generated-input cycles are rejected" {
    const alloc = testing.allocator;
    const reads = struct {
        fn of(a: Allocator, table: []const u8, artifact: []const u8) ![]u8 {
            const raw = try std.fmt.allocPrint(a, "{{\"x\":{{\"query\":{{\"table\":\"t\",\"filter_query\":{{\"field\":\"k\",\"term\":\"v\"}}}},\"fields\":[\"_artifacts.{s}\"]}}}}", .{artifact});
            defer a.free(raw);
            var value = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
            defer value.deinit();
            var config = try parsePublicValue(a, value.value, null, false);
            defer config.deinit();
            @constCast(&config.sources[0]).table_id = table;
            return config.canonicalJsonAlloc(a);
        }
    };
    const a_reads_b = try reads.of(alloc, "srv:2", "beta");
    defer alloc.free(a_reads_b);
    const b_reads_a = try reads.of(alloc, "srv:1", "alpha");
    defer alloc.free(b_reads_a);
    const declared = [_]DeclaredEnrichment{.{ .table_id = "srv:2", .name = "beta", .context_sources_json = b_reads_a }};
    // alpha (table 1) reads beta (table 2), which reads alpha: rejected.
    try testing.expectError(error.ContextSourceFeedbackCycle, rejectCrossTableCycle(alloc, &declared, "srv:1", "alpha", a_reads_b, ""));
    // Reading an upstream that does not depend on the candidate is fine.
    try rejectCrossTableCycle(alloc, &declared, "srv:1", "gamma", a_reads_b, "");
    // A derived enrichment with no sources of its own closes the loop
    // through its source artifact.
    const with_input = [_]DeclaredEnrichment{ declared[0], .{ .table_id = "srv:1", .name = "alpha_input", .context_sources_json = a_reads_b } };
    try testing.expectError(error.ContextSourceFeedbackCycle, rejectCrossTableCycle(alloc, &with_input, "srv:1", "alpha", "", "alpha_input"));
    // Both changes arrive in one nested index. Neither candidate on its
    // own closes a loop through the existing declaration.
    const batch = [_]DeclaredEnrichment{
        with_input[1],
        .{ .table_id = "srv:1", .name = "alpha", .source_artifact = "alpha_input" },
    };
    try testing.expectError(error.ContextSourceFeedbackCycle, rejectCrossTableCycles(alloc, &declared, &batch, .empty));
    // Follow alpha_input to the missing beta, but leave unrelated catalogs
    // and a batch replacing alpha_input with a leaf usable.
    var unavailable = std.StringHashMapUnmanaged(void).empty;
    defer unavailable.deinit(alloc);
    try unavailable.put(alloc, "srv:2", {});
    try testing.expectError(error.ContextSourceTableUnavailable, rejectCrossTableCycles(alloc, with_input[1..], batch[1..], unavailable));
    try rejectCrossTableCycles(alloc, with_input[1..], &.{.{ .table_id = "srv:3", .name = "other", .source_artifact = "leaf" }}, unavailable);
    // Replacing the intermediate with a leaf breaks the old feedback path.
    try rejectCrossTableCycles(alloc, &with_input, &.{
        batch[1],
        .{ .table_id = "srv:1", .name = "alpha_input" },
    }, unavailable);
    // A loop two concurrent declarations formed is dropped from topology.
    const looped = [_]DeclaredEnrichment{ declared[0], .{ .table_id = "srv:1", .name = "alpha", .context_sources_json = a_reads_b }, .{ .table_id = "srv:1", .name = "plain" } };
    const acyclic = try acyclicDeclarationsAlloc(alloc, &looped);
    defer alloc.free(acyclic);
    try testing.expectEqual(@as(usize, 1), acyclic.len);
    try testing.expectEqualStrings("plain", acyclic[0].name);
    const inbound = try inboundDeclarationsAlloc(alloc, &declared, "srv:1");
    defer alloc.free(inbound);
    try testing.expectEqual(@as(usize, 1), inbound.len);
}
