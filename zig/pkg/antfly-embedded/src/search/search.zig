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

//! High-level search API.
//!
//! Ties together text analysis, query construction, scoring, and result retrieval.
//! Users interact with SearchQuery/SearchResult instead of raw WANDScorer/PostingsIterator.
//!
//! Example:
//!   const result = try search.execute(alloc, snap, .{
//!       .query = .{ .match = .{ .field = "title", .text = "running dogs" } },
//!       .k = 10,
//!   });

const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const Allocator = std.mem.Allocator;
const platform_atomic = @import("antfly_platform").atomic;
const analysis_mod = @import("analysis.zig");
const index_mod = @import("../index.zig");
const scorer_mod = @import("scorer.zig");
pub const SearchDiagnostics = scorer_mod.SearchDiagnostics;
const query_mod = @import("query.zig");
const aggregation_mod = @import("aggregation.zig");
const roaring = @import("../encoding/roaring.zig");
const typed_dv = @import("../section/typed_doc_values.zig");
const segment_mod = @import("../segment.zig");
const inverted = @import("../section/inverted.zig");
const fusion_mod = @import("fusion.zig");
const geo_mod = @import("geo.zig");
const hbc_mod = @import("../storage/hbc_adapter.zig");
const graph_query = @import("../graph/query.zig");
const graph_mod = @import("../graph/graph.zig");
const distributed_stats_mod = @import("distributed_stats.zig");

pub const GeoPoint = geo_mod.GeoPoint;
pub const TotalHitsRelation = scorer_mod.TotalHitsRelation;

// ============================================================================
// Search request / result types
// ============================================================================

pub const AggType = union(enum) {
    stats: void,
    histogram: struct { interval: f64 },
    terms: struct { top_k: u32 },
    date_histogram: struct { interval: aggregation_mod.DateInterval },
    range: struct { ranges: []const aggregation_mod.RangeSpec },
    geo_distance: struct { center: geo_mod.GeoPoint, ranges: []const aggregation_mod.GeoDistanceRange },
    geohash_grid: struct { precision: u8, top_k: u32 = 100 },
};

pub const AggSpec = struct {
    name: []const u8,
    field: []const u8,
    agg_type: AggType,
    sub_aggs: []const AggSpec = &.{},
};

pub const AggResult = union(enum) {
    stats: aggregation_mod.StatsAgg,
    histogram: HistogramResult,
    terms: []const aggregation_mod.TermsFacet.FacetEntry,
    date_histogram: DateHistogramResult,
    range: []const aggregation_mod.RangeBucket,
    geo_distance: []const aggregation_mod.GeoDistanceBand,
    geohash_grid: []const aggregation_mod.GeohashGridAgg.GridEntry,
};

pub const HistogramResult = struct {
    keys: []i64,
    counts: []u64,
};

pub const DateHistogramResult = struct {
    keys: []i128,
    counts: []u64,
};

pub const BucketKey = union(enum) {
    int: i64,
    uint: u64,
    timestamp: i128,
    range_idx: u32,
    string: []const u8,
};

pub const BucketSubResult = struct {
    bucket_key: BucketKey,
    aggs: []const NamedAggResult,
};

pub const NamedAggResult = struct {
    name: []const u8,
    result: AggResult,
    sub_results: ?[]const BucketSubResult = null,
};

pub const SortSpec = struct {
    field: []const u8,
    order: enum { asc, desc } = .desc,
};

pub const SearchCursor = struct {
    score: f32,
    doc_id: u32,
};

/// Reference to an HBC vector index, passed by the caller into the search layer.
pub const HBCIndexRef = struct {
    name: []const u8,
    index: *hbc_mod.HBCIndex,
};

pub const NamedGraphQuery = struct {
    name: []const u8,
    query: graph_query.GraphQuery,
    graph_index: *graph_mod.GraphIndex,
};

pub const NamedGraphResult = struct {
    name: []const u8,
    result: graph_query.GraphQueryResult,
};

pub const DocNumPredicate = struct {
    ptr: *anyopaque,
    allows: *const fn (*anyopaque, u32) anyerror!bool,
};
pub const SearchRequest = struct {
    tie_rank: ?scorer_mod.TieRank = null,
    control: query_mod.ExecutionControl = .{},
    query: SearchQuery,
    k: u32 = 10,
    offset: u32 = 0,
    include_stored: bool = true,
    aggregations: []const AggSpec = &.{},
    sort: ?SortSpec = null,
    search_after: ?SearchCursor = null,
    hbc_indexes: []const HBCIndexRef = &.{},
    graph_queries: []const NamedGraphQuery = &.{},
    distributed_text_stats: []const distributed_stats_mod.TextFieldStats = &.{},
    filter_doc_bitmap: ?*const roaring.RoaringBitmap = null,
    exclude_doc_bitmap: ?*const roaring.RoaringBitmap = null,
    filter_doc_nums: []const u32 = &.{},
    doc_num_predicate: ?DocNumPredicate = null,
    filter_doc_nums_positive: bool = false,
    exclude_doc_nums: []const u32 = &.{},
    /// Private coordinator hint, valid only for score top-K. Equal scores
    /// cannot be pruned because local document numbers do not encode global ties.
    minimum_competitive_score: ?f32 = null,
    /// Borrowed from the same pinned publication; all scoring tasks join before
    /// this metadata-only preparation can be released.
    text_navigation_plan: ?*const TextNavigationPlan = null,
    bm25_config: inverted.BM25Config = .{},
    diagnostics: ?*scorer_mod.SearchDiagnostics = null,
};

pub const SearchQuery = union(enum) {
    match_none: void,
    match: MatchQuery,
    phrase: PhraseQuery,
    term_phrase: TermPhraseQuery,
    multi_phrase: MultiPhraseQuery,
    term: TermQuery,
    fuzzy: FuzzyQuery,
    numeric_range: NumericRangeQuery,
    date_range: DateRangeQuery,
    doc_id: DocIdQuery,
    doc_num: DocNumQuery,
    bool_field: BoolFieldQuery,
    geo_distance: GeoDistanceQuery,
    geo_bbox: GeoBBoxQuery,
    term_range: TermRangeQuery,
    ip_range: IPRangeQuery,
    geo_shape: GeoShapeQuery,
    prefix: PrefixQuery,
    wildcard: WildcardQuery,
    regexp: RegexpQuery,
    bool_query: BoolQuery,
    match_all: void,
    knn: KNNQuery,
    hybrid: HybridQuery,
};

/// KNN vector search query. Returns scored results from an HBC vector index.
pub const KNNQuery = struct {
    index_name: []const u8,
    vector: []const f32,
    k: u32 = 10,
};

/// Hybrid search: fuses BM25 text results with KNN vector results.
pub const HybridQuery = struct {
    text_query: TextQueryRef,
    knn: KNNQuery,
    fusion_config: fusion_mod.FusionConfig = .{},
};

/// Reference to a text sub-query for hybrid search (avoids self-referential union).
pub const TextQueryRef = union(enum) {
    match_none: void,
    match: MatchQuery,
    phrase: PhraseQuery,
    term_phrase: TermPhraseQuery,
    multi_phrase: MultiPhraseQuery,
    term: TermQuery,
    fuzzy: FuzzyQuery,
    numeric_range: NumericRangeQuery,
    date_range: DateRangeQuery,
    doc_id: DocIdQuery,
    bool_field: BoolFieldQuery,
    geo_distance: GeoDistanceQuery,
    geo_bbox: GeoBBoxQuery,
    term_range: TermRangeQuery,
    ip_range: IPRangeQuery,
    geo_shape: GeoShapeQuery,
    prefix: PrefixQuery,
    wildcard: WildcardQuery,
    regexp: RegexpQuery,
    bool_query: BoolQuery,
};

/// Analyzes text and performs multi-term BM25 search.
pub const MatchQuery = struct {
    field: []const u8,
    text: []const u8,
    analyzer: ?*const analysis_mod.Analyzer = null,
    /// Borrowed from the query arena when the clause was analyzed during lowering.
    analyzed_tokens: ?[]const analysis_mod.Token = null,
    boost: f32 = 1.0,
};

/// Exact term match with BM25 scoring (no analysis).
pub const TermQuery = struct {
    field: []const u8,
    term: []const u8,
    boost: f32 = 1.0,
};

pub const FuzzyQuery = struct {
    field: []const u8,
    term: []const u8,
    max_edits: u8 = 1,
    prefix_len: u8 = 0,
    auto_fuzzy: bool = false,
    boost: f32 = 1.0,
};

pub const TermPhraseQuery = struct {
    field: []const u8,
    terms: []const []const u8,
    max_edits: u8 = 0,
    auto_fuzzy: bool = false,
    boost: f32 = 1.0,
};

pub const MultiPhraseQuery = struct {
    field: []const u8,
    terms: []const []const []const u8,
    max_edits: u8 = 0,
    auto_fuzzy: bool = false,
    boost: f32 = 1.0,
};

pub const NumericRangeQuery = struct {
    field: []const u8,
    exact_bounds: ?query_mod.RangeFilter.ExactBounds = null,
    /// Borrowed structured range for exact residual evaluation after postings.
    stored_standard_range: ?*const std.json.Value = null,
    min: ?f64 = null,
    max: ?f64 = null,
    inclusive_min: bool = true,
    inclusive_max: bool = false,
    boost: f32 = 1.0,
};

pub const DateRangeQuery = struct {
    field: []const u8,
    start_ns: ?i128 = null,
    end_ns: ?i128 = null,
    inclusive_start: bool = true,
    inclusive_end: bool = false,
    boost: f32 = 1.0,
};

pub const DocIdQuery = struct {
    ids: []const []const u8,
    boost: f32 = 1.0,
};

pub const DocNumQuery = struct {
    ids: []const u32,
    bitmap: ?*const roaring.RoaringBitmap = null,
    producer: ?query_mod.DocNumProducer = null,
    boost: f32 = 1.0,

    fn filter(self: DocNumQuery) query_mod.Filter {
        return .{ .doc_num = query_mod.DocNumFilter.init(self.ids, self.bitmap, self.producer) };
    }
};

pub const BoolFieldQuery = struct {
    field: []const u8,
    value: bool,
    boost: f32 = 1.0,
};

pub const GeoDistanceQuery = struct {
    field: []const u8,
    center: geo_mod.GeoPoint,
    radius_meters: f64,
    boost: f32 = 1.0,
};

pub const GeoBBoxQuery = struct {
    field: []const u8,
    min_lat: f64,
    min_lon: f64,
    max_lat: f64,
    max_lon: f64,
    boost: f32 = 1.0,
};

pub const TermRangeQuery = struct {
    field: []const u8,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    inclusive_min: bool = true,
    inclusive_max: bool = false,
    boost: f32 = 1.0,
};

pub const IPRangeQuery = struct {
    field: []const u8,
    cidr: []const u8,
    boost: f32 = 1.0,
};

pub const GeoShapeRelation = enum {
    intersects,
    within,
    contains,
};

pub const GeoShapeQuery = struct {
    field: []const u8,
    relation: GeoShapeRelation = .intersects,
    polygons: []const []const geo_mod.GeoPoint,
    boost: f32 = 1.0,
};

/// Analyzed phrase match over positional term vectors.
pub const PhraseQuery = struct {
    field: []const u8,
    text: []const u8,
    analyzer: ?*const analysis_mod.Analyzer = null,
    /// Borrowed from the query arena when the clause was analyzed during lowering.
    analyzed_tokens: ?[]const analysis_mod.Token = null,
    max_edits: u8 = 0,
    auto_fuzzy: bool = false,
    boost: f32 = 1.0,
};

/// Prefix query executed via the term dictionary.
pub const PrefixQuery = struct {
    field: []const u8,
    prefix: []const u8,
    /// Optional materialized prefix field. Execution uses an exact lookup when
    /// the field exists in a segment and transparently falls back to the source
    /// dictionary for older segments.
    indexed_field: ?[]const u8 = null,
    boost: f32 = 1.0,
};

/// Wildcard query executed via FST-backed regexp expansion.
pub const WildcardQuery = struct {
    field: []const u8,
    pattern: []const u8,
    boost: f32 = 1.0,
};

/// Regexp query executed via FST automaton traversal.
pub const RegexpQuery = struct {
    field: []const u8,
    pattern: []const u8,
    boost: f32 = 1.0,
};

/// Boolean composition of sub-queries.
pub const BoolQuery = struct {
    must: []const SearchQuery = &.{},
    should: []const SearchQuery = &.{},
    must_not: []const SearchQuery = &.{},
    min_should: u32 = 0,
    pure_should_optional: bool = false,
    boost: f32 = 1.0,
};

pub const SearchResult = struct {
    alloc: Allocator,
    hits: []ScoredHit,
    total_hits: u32,
    total_hits_relation: TotalHitsRelation = .exact,
    aggregations: []NamedAggResult = &.{},
    cursor: ?SearchCursor = null,
    graph_results: []NamedGraphResult = &.{},

    pub fn deinit(self: *SearchResult) void {
        for (self.hits) |*hit| {
            freeStoredHit(self.alloc, hit);
            freeIndexScores(self.alloc, hit.index_scores);
        }
        self.alloc.free(self.hits);
        freeAggResults(self.alloc, self.aggregations);
        for (self.graph_results) |*gr| {
            var r = gr.result;
            r.deinit(self.alloc);
        }
        if (self.graph_results.len > 0) self.alloc.free(self.graph_results);
    }
};

fn freeStoredHit(allocator: Allocator, hit: *const ScoredHit) void {
    if (hit.stored_data) |body| allocator.free(body.ptr[0 .. body.len + hit.stored_id_bytes]);
}

fn freeStoredBodies(allocator: Allocator, hits: []ScoredHit) void {
    for (hits) |*hit| {
        freeStoredHit(allocator, hit);
        hit.stored_data = null;
        hit.stored_id_bytes = 0;
        hit.id = null;
    }
}

/// Sort only temporary references, leaving score/vector/fusion order intact.
/// Normal revision-4 writers assign stored blocks in document-number order.
/// One decoded block serves neighboring hits; output bodies remain owned.
fn populateStoredHits(allocator: Allocator, snapshot: *const index_mod.IndexSnapshot, hits: []ScoredHit, diagnostics: ?*scorer_mod.SearchDiagnostics) !void {
    if (hits.len == 0) return;
    var single = [_]usize{0};
    const order = if (hits.len == 1) &single else try allocator.alloc(usize, hits.len);
    defer if (hits.len > 1) allocator.free(order);
    for (order, 0..) |*slot, i| slot.* = i;
    stable_sort.sort(usize, order, hits, struct {
        fn lessThan(context: []ScoredHit, left: usize, right: usize) bool {
            return context[left].doc_id < context[right].doc_id;
        }
    }.lessThan);
    var cursor = segment_mod.SegmentReader.StoredDocCursor.init(allocator);
    defer cursor.deinit();
    defer if (diagnostics) |diag| {
        diag.stored_block_decodes +|= cursor.decode_count;
    };
    errdefer freeStoredBodies(allocator, hits);
    for (order) |position| {
        const hit = &hits[position];
        if (try snapshot.storedDocWithCursor(&cursor, hit.doc_id)) |stored| {
            const id_length = if (cursor.reader.?.native != null) stored.id.len else 0;
            const allocation = try allocator.alloc(u8, try std.math.add(usize, stored.data.len, id_length));
            const body = allocation[0..stored.data.len];
            @memcpy(body, stored.data);
            if (id_length != 0) @memcpy(allocation[body.len..], stored.id);
            hit.id = if (id_length != 0) allocation[body.len..] else stored.id;
            hit.stored_data = body;
            hit.stored_id_bytes = id_length;
            if (diagnostics) |diag| {
                diag.stored_body_copies +|= 1;
                diag.stored_body_bytes +|= body.len;
            }
        }
    }
}

fn freeIndexScores(alloc: Allocator, scores: []fusion_mod.IndexScore) void {
    for (scores) |score| alloc.free(score.index_name);
    if (scores.len > 0) alloc.free(scores);
}

fn cloneIndexScores(alloc: Allocator, scores: []const fusion_mod.IndexScore) ![]fusion_mod.IndexScore {
    if (scores.len == 0) return &.{};
    const cloned = try alloc.alloc(fusion_mod.IndexScore, scores.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |score| alloc.free(score.index_name);
        alloc.free(cloned);
    }
    for (scores, 0..) |score, i| {
        cloned[i] = .{
            .index_name = try alloc.dupe(u8, score.index_name),
            .score = score.score,
        };
        initialized += 1;
    }
    return cloned;
}

fn freeAggResults(alloc: Allocator, aggs: []const NamedAggResult) void {
    for (aggs) |agg| {
        switch (agg.result) {
            .histogram => |h| {
                alloc.free(h.keys);
                alloc.free(h.counts);
            },
            .date_histogram => |dh| {
                alloc.free(dh.keys);
                alloc.free(dh.counts);
            },
            .terms => |entries| alloc.free(entries),
            .range => |r| alloc.free(r),
            .geo_distance => |g| alloc.free(g),
            .geohash_grid => |entries| alloc.free(entries),
            .stats => {},
        }
        if (agg.sub_results) |subs| {
            for (subs) |sub| {
                freeAggResults(alloc, sub.aggs);
            }
            alloc.free(subs);
        }
    }
    if (aggs.len > 0) alloc.free(aggs);
}

pub const ScoredHit = struct {
    doc_id: u32,
    score: f32,
    id: ?[]const u8,
    stored_data: ?[]u8,
    // Native identities share the body allocation as a trailing owned slice.
    stored_id_bytes: usize = 0,
    index_scores: []fusion_mod.IndexScore = &.{},
};

// ============================================================================
// Execute
// ============================================================================

/// Compute the effective k to request from the scorer. When cursor pagination is
/// active, we need to retrieve enough results to skip past the cursor position.
fn effectiveK(request: SearchRequest, snap: *const index_mod.IndexSnapshot) u32 {
    if (request.search_after != null) {
        // Retrieve all matching results so cursor filtering works correctly
        return snap.liveDocCount();
    }
    return request.k + request.offset;
}

pub const TestExecutionProbe = struct {
    ctx: *anyopaque,
    entered: *const fn (*anyopaque) anyerror!void,
};
pub threadlocal var test_execution_probe: ?TestExecutionProbe = null;

/// Execute a search request against an index snapshot.
pub fn execute(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    unprepared: SearchRequest,
) !SearchResult {
    var programs = query_mod.PatternPrograms.init(alloc, 2 * 1024 * 1024);
    defer programs.deinit();
    var request = unprepared;
    if (request.control.pattern_programs == null) request.control.pattern_programs = &programs;
    if (@import("builtin").is_test) if (test_execution_probe) |probe| {
        try probe.entered(probe.ctx);
    };

    // Pure patterns have constant scores and a dedicated bounded bitmap
    // collector. Cursor/preparation metadata must not route them through the
    // general Boolean arena; mixed Boolean trees still use streaming lowering.
    const pure_pattern = switch (request.query) {
        .prefix, .wildcard, .regexp, .fuzzy => true,
        else => false,
    };
    var result = if (!pure_pattern and request.sort == null and (request.search_after != null or request.minimum_competitive_score != null or request.text_navigation_plan != null) and request.aggregations.len == 0 and canStreamBool(request.query, 0))
        (try executeStreamingTextBool(alloc, snap, if (request.query == .bool_query) request.query.bool_query else .{ .should = &.{request.query}, .min_should = 1, .pure_should_optional = true }, request, .{})).?
    else if (request.sort != null)
        try executeSort(alloc, snap, request)
    else switch (request.query) {
        .match_none => try executeMatchNone(alloc, request),
        .match => |mq| try executeMatch(alloc, snap, mq, request),
        .phrase => |pq| try executePhrase(alloc, snap, pq, request),
        .term_phrase => |pq| try executeTermPhrase(alloc, snap, pq, request),
        .multi_phrase => |pq| try executeMultiPhrase(alloc, snap, pq, request),
        .term => |tq| try executeTerm(alloc, snap, tq, request),
        .fuzzy => |fq| try executeFuzzy(alloc, snap, fq, request),
        .numeric_range => |rq| try executeNumericRange(alloc, snap, rq, request),
        .date_range => |rq| try executeDateRange(alloc, snap, rq, request),
        .doc_id => |dq| try executeDocID(alloc, snap, dq, request),
        .doc_num => |dq| try executeDocNum(alloc, snap, dq, request),
        .bool_field => |bq| try executeBoolField(alloc, snap, bq, request),
        .geo_distance => |gq| try executeGeoDistance(alloc, snap, gq, request),
        .geo_bbox => |gq| try executeGeoBBox(alloc, snap, gq, request),
        .term_range => |rq| try executeTermRange(alloc, snap, rq, request),
        .ip_range => |iq| try executeIPRange(alloc, snap, iq, request),
        .geo_shape => |gq| try executeGeoShape(alloc, snap, gq, request),
        .prefix => |pq| try executePrefix(alloc, snap, pq, request),
        .wildcard => |wq| try executeWildcard(alloc, snap, wq, request),
        .regexp => |rq| try executeRegexp(alloc, snap, rq, request),
        .match_all => try executeMatchAll(alloc, snap, request),
        .bool_query => |bq| try executeBool(alloc, snap, bq, request),
        .knn => |kq| try executeKNN(alloc, snap, kq, request),
        .hybrid => |hq| try executeHybrid(alloc, snap, hq, request),
    };
    errdefer result.deinit();

    if (request.graph_queries.len > 0) {
        try executeGraphSearches(alloc, &result, request);
    }

    return result;
}

/// Exact snapshot count with at most one segment's filter bitmap in memory.
/// Callers must separately prove that no primary visibility/residual check is owed.
pub fn countMatches(alloc: Allocator, snap: *const index_mod.IndexSnapshot, query: SearchQuery) !u32 {
    return countMatchesPreparedWithControl(alloc, snap, query, null, .{});
}
pub fn countMatchesPrepared(alloc: Allocator, snap: *const index_mod.IndexSnapshot, query: SearchQuery, prepared: ?*const TextNavigationPlan) !u32 {
    return countMatchesPreparedWithControl(alloc, snap, query, prepared, .{});
}
pub fn countMatchesWithControl(alloc: Allocator, snap: *const index_mod.IndexSnapshot, query: SearchQuery, control: query_mod.ExecutionControl) !u32 {
    return countMatchesPreparedWithControl(alloc, snap, query, null, control);
}
pub fn countMatchesPreparedWithControl(alloc: Allocator, snap: *const index_mod.IndexSnapshot, query: SearchQuery, prepared: ?*const TextNavigationPlan, unprepared: query_mod.ExecutionControl) !u32 {
    var result = try executeCountCandidateWindow(alloc, snap, query, .{
        .control = unprepared,
        .prepared = prepared,
        .materialize = false,
    });
    defer result.deinit();
    return result.total_hits;
}

pub fn executeCountCandidates(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    query: SearchQuery,
) !SearchResult {
    return executeCountCandidatesWithControl(alloc, snap, query, .{});
}

pub fn executeCountCandidatesWithControl(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    query: SearchQuery,
    unprepared: query_mod.ExecutionControl,
) !SearchResult {
    return executeCountCandidateWindow(alloc, snap, query, .{ .control = unprepared });
}

pub const CountCandidateOptions = struct {
    control: query_mod.ExecutionControl = .{},
    prepared: ?*const TextNavigationPlan = null,
    predicate: ?DocNumPredicate = null,
    limit: u32 = std.math.maxInt(u32),
    /// Disable only after proving that no grouping or visibility check is owed.
    materialize: bool = true,
};

/// Own one segment of live matches at a time. Storage predicates and
/// tie resolution may re-enter storage, so consume documents only after
/// releasing the segment lease and deletion lock.
const LiveFilterScan = struct {
    snap: *const index_mod.IndexSnapshot,
    filter: query_mod.Filter,
    control: query_mod.ExecutionControl,
    predicate: ?DocNumPredicate,
    index: usize = 0,
    offset: u32 = 0,
    end: u32 = 0,
    matches: ?roaring.RoaringBitmap = null,
    iterator: roaring.Iterator = undefined,
    visited: usize = 0,

    fn init(snap: *const index_mod.IndexSnapshot, filter: query_mod.Filter, control: query_mod.ExecutionControl, predicate: ?DocNumPredicate) @This() {
        return .{ .snap = snap, .filter = filter.withControl(control), .control = control, .predicate = predicate };
    }

    fn deinit(self: *@This()) void {
        if (self.matches) |*matches| matches.deinit();
        self.matches = null;
    }

    fn nextSegment(self: *@This(), scratch: Allocator) !bool {
        self.deinit();
        while (self.index < self.snap.segments.len) {
            try self.control.check();
            const i = self.index;
            self.index += 1;
            const physical = &self.snap.segments[i];
            self.offset = self.end;
            self.end = std.math.add(u32, self.offset, physical.reader.doc_count) catch return error.CountOverflow;
            if (physical.liveDocCount() == 0) continue;
            self.matches = try query_mod.liveSegmentMatches(scratch, self.snap, self.filter, i, self.offset);
            self.iterator = self.matches.?.iterator();
            return true;
        }
        try self.control.check();
        return false;
    }

    fn nextDoc(self: *@This()) !?u32 {
        while (self.iterator.next()) |id| {
            if (self.visited % 256 == 0) try self.control.check();
            self.visited += 1;
            const doc = self.offset + id;
            if (self.predicate) |p| if (!try p.allows(p.ptr, doc)) continue;
            return doc;
        }
        return null;
    }
};

/// A compressed, predicate-filtered window. Callers that need a physical
/// presence check can release the posting scan permit before touching storage.
pub const CountWindow = struct {
    docs: roaring.RoaringBitmap,
    total_hits: u32,
    total_hits_relation: TotalHitsRelation = .exact,

    pub fn deinit(self: *@This()) void {
        self.docs.deinit();
    }
};

pub fn collectCountWindow(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    query: SearchQuery,
    options: CountCandidateOptions,
) !CountWindow {
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    var programs = query_mod.PatternPrograms.init(scratch, 2 * 1024 * 1024);
    defer programs.deinit();
    var control = options.control;
    if (control.pattern_programs == null) control.pattern_programs = &programs;
    try control.check();
    var arena = std.heap.ArenaAllocator.init(scratch);
    defer arena.deinit();
    const prepared = if (options.prepared) |plan| if (plan.stats.count == snap.scoringDocCount()) plan else null else null;
    const filter = try searchQueryToFilterWithPreparation(arena.allocator(), query, prepared);
    var docs = roaring.RoaringBitmap.init(scratch);
    errdefer docs.deinit();
    if (!options.materialize and options.predicate == null and options.limit == std.math.maxInt(u32)) {
        const count = std.math.cast(u32, try snap.countFilter(scratch, filter.withControl(control))) orelse return error.CountOverflow;
        return .{ .docs = docs, .total_hits = count };
    }

    var scan = LiveFilterScan.init(snap, filter, control, options.predicate);
    defer scan.deinit();
    // IDs are strictly increasing across segments. Append a tile at a
    // time so a dense window needs one container lookup per tile.
    var batch: [256]u32 = undefined;
    var used: usize = 0;
    var count: u32 = 0;
    var exhausted = true;
    segments: while (try scan.nextSegment(scratch)) {
        while (try scan.nextDoc()) |doc| {
            // Only an additional eligible match proves truncation.
            if (count == options.limit) {
                exhausted = false;
                break :segments;
            }
            if (options.materialize) {
                batch[used] = doc;
                used += 1;
                if (used == batch.len) {
                    try docs.addSortedAscending(&batch);
                    used = 0;
                }
            }
            count += 1;
        }
    }
    try control.check();
    if (used != 0) try docs.addSortedAscending(batch[0..used]);
    return .{ .docs = docs, .total_hits = count, .total_hits_relation = if (exhausted) .exact else .gte };
}

/// Scan one live segment at a time. Bound retained identities by the admitted
/// window and allocate scored hits just once, after applying key predicates.
pub fn executeCountCandidateWindow(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    query: SearchQuery,
    options: CountCandidateOptions,
) !SearchResult {
    var window = try collectCountWindow(alloc, snap, query, options);
    defer window.deinit();
    const hits = try alloc.alloc(ScoredHit, if (options.materialize) window.total_hits else 0);
    errdefer alloc.free(hits);
    var it = window.docs.iterator();
    for (hits, 0..) |*hit, i| {
        if (i % 256 == 0) try options.control.check();
        hit.* = .{ .doc_id = it.next().?, .score = 0, .id = null, .stored_data = null };
    }
    return .{ .alloc = alloc, .hits = hits, .total_hits = window.total_hits, .total_hits_relation = window.total_hits_relation };
}

fn executeGraphSearches(alloc: Allocator, result: *SearchResult, request: SearchRequest) !void {
    var graph_results = try alloc.alloc(NamedGraphResult, request.graph_queries.len);
    errdefer alloc.free(graph_results);

    for (request.graph_queries, 0..) |gs, i| {
        // Resolve start node keys
        const resolved_keys = switch (gs.query.start_nodes) {
            .keys => |k| k,
            .identities => |identities| blk: {
                const keys = try alloc.alloc([]const u8, identities.len);
                errdefer alloc.free(keys);
                for (identities, 0..) |identity, identity_index| {
                    if (identity.table != null) return error.UnsupportedQueryRequest;
                    keys[identity_index] = identity.key;
                }
                break :blk keys;
            },
            .result_ref => |ref| blk: {
                // Extract doc IDs from search hits as keys
                _ = ref;
                var key_list = std.ArrayListUnmanaged([]const u8).empty;
                defer key_list.deinit(alloc);
                for (result.hits) |hit| {
                    if (hit.id) |id| {
                        try key_list.append(alloc, id);
                    }
                }
                break :blk try alloc.dupe([]const u8, key_list.items);
            },
        };

        var engine = graph_query.GraphQueryEngine{ .alloc = alloc };
        graph_results[i] = .{
            .name = gs.name,
            .result = try engine.execute(gs.graph_index, gs.query, resolved_keys),
        };

        // Free resolved keys if they were allocated from result_ref
        switch (gs.query.start_nodes) {
            .result_ref => alloc.free(resolved_keys),
            .identities => alloc.free(resolved_keys),
            .keys => {},
        }
    }

    result.graph_results = graph_results;
}

const QueryTextAnalysis = struct {
    tokens: []const analysis_mod.Token,
    owned: ?[]analysis_mod.Token = null,

    fn init(alloc: Allocator, query: anytype) !QueryTextAnalysis {
        if (query.analyzed_tokens) |tokens| return .{ .tokens = tokens };
        const analyzer = query.analyzer orelse &analysis_mod.default_analyzer;
        const tokens = try analyzer.analyze(alloc, query.text);
        return .{ .tokens = tokens, .owned = tokens };
    }

    fn deinit(self: QueryTextAnalysis, alloc: Allocator) void {
        if (self.owned) |tokens| analysis_mod.Analyzer.freeTokens(alloc, tokens);
    }
};

fn executeMatch(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    mq: MatchQuery,
    request: SearchRequest,
) !SearchResult {
    if (preferParallelText(snap) and mq.boost == 1) if (try executeStreamingTextBool(alloc, snap, .{ .should = &.{.{ .match = mq }} }, request, .{})) |result| return result;
    if (requestHasDocNumConstraints(request) or request.tie_rank != null) {
        if (try executeSimpleTextBool(alloc, snap, .{ .should = &.{.{ .match = mq }} }, request)) |result| return result;
        if (try executeStreamingTextBool(alloc, snap, .{ .should = &.{.{ .match = mq }} }, request, .{})) |result| return result;
    }
    const analyzed = try QueryTextAnalysis.init(alloc, mq);
    defer analyzed.deinit(alloc);
    const tokens = analyzed.tokens;

    if (tokens.len == 0) {
        return .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
    }

    // Extract unique terms
    var term_list = std.ArrayListUnmanaged([]const u8).empty;
    defer term_list.deinit(alloc);
    for (tokens) |tok| {
        var found = false;
        for (term_list.items) |existing| {
            if (std.mem.eql(u8, existing, tok.term)) {
                found = true;
                break;
            }
        }
        if (!found) try term_list.append(alloc, tok.term);
    }

    const results = try searchSnapshotTerms(alloc, snap, mq.field, term_list.items, request);
    defer alloc.free(results.hits);
    if (mq.boost != 1.0) {
        for (results.hits) |*hit| hit.score *= mq.boost;
    }

    return buildResult(alloc, snap, results.hits, results.total_count, results.total_relation, request);
}

fn executeTerm(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    tq: TermQuery,
    request: SearchRequest,
) !SearchResult {
    if (preferParallelText(snap) and tq.boost == 1) if (try executeStreamingTextBool(alloc, snap, .{ .should = &.{.{ .term = tq }} }, request, .{})) |result| return result;
    if (requestHasDocNumConstraints(request) or request.tie_rank != null) {
        if (try executeSimpleTextBool(alloc, snap, .{ .should = &.{.{ .term = tq }} }, request)) |result| return result;
    }
    const results = try searchSnapshotTerms(alloc, snap, tq.field, &.{tq.term}, request);
    defer alloc.free(results.hits);
    if (tq.boost != 1.0) {
        for (results.hits) |*hit| hit.score *= tq.boost;
    }

    return buildResult(alloc, snap, results.hits, results.total_count, results.total_relation, request);
}

fn searchSnapshotTerms(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    field: []const u8,
    terms: []const []const u8,
    request: SearchRequest,
) !scorer_mod.SearchResults {
    const stats = matchingFieldStats(request.distributed_text_stats, field, terms);
    const k = if (requestHasDocNumConstraints(request)) @as(u32, @intCast(@min(snap.liveDocCount(), std.math.maxInt(u32)))) else effectiveK(request, snap);
    if (request.diagnostics) |diagnostics| {
        if (stats == null) {
            return snap.searchWithConfigDiagnostics(
                alloc,
                field,
                terms,
                k,
                request.bm25_config,
                diagnostics,
            );
        }
    }
    return snap.searchWithOverrideAndConfig(
        alloc,
        field,
        terms,
        k,
        stats,
        request.bm25_config,
    );
}

fn matchingFieldStats(
    items: []const distributed_stats_mod.TextFieldStats,
    field: []const u8,
    terms: []const []const u8,
) ?distributed_stats_mod.TextFieldStats {
    for (items) |item| {
        if (!std.mem.eql(u8, item.field, field)) continue;
        for (terms) |term| {
            if (item.termDocFreq(term) == null) return null;
        }
        return item;
    }
    return null;
}

fn buildPhraseFilter(alloc: Allocator, query: PhraseQuery) !?query_mod.Filter {
    const analyzed = try QueryTextAnalysis.init(alloc, query);
    defer analyzed.deinit(alloc);
    return buildPhraseFilterFromTokens(alloc, query.field, analyzed.tokens, query.max_edits, query.auto_fuzzy);
}

fn buildPhraseFilterFromTokens(alloc: Allocator, field: []const u8, tokens: []const analysis_mod.Token, max_edits: u8, auto_fuzzy: bool) !?query_mod.Filter {
    if (tokens.len == 0) return null;

    var distinct_positions: usize = 0;
    var saw_alternatives = false;
    var last_position: ?u32 = null;
    for (tokens) |tok| {
        if (last_position == null or tok.position != last_position.?) {
            distinct_positions += 1;
            last_position = tok.position;
        } else {
            saw_alternatives = true;
        }
    }

    if (saw_alternatives) {
        var grouped_terms = try alloc.alloc([]const []const u8, distinct_positions);
        var groups_initialized: usize = 0;
        errdefer {
            for (grouped_terms[0..groups_initialized]) |group| {
                for (group) |term| alloc.free(term);
                alloc.free(group);
            }
            alloc.free(grouped_terms);
        }

        var slop: u32 = 0;
        var group_start: usize = 0;
        var group_idx: usize = 0;
        var prev_position: ?u32 = null;
        while (group_start < tokens.len) {
            const position = tokens[group_start].position;
            var group_end = group_start + 1;
            while (group_end < tokens.len and tokens[group_end].position == position) : (group_end += 1) {}

            const group = try alloc.alloc([]const u8, group_end - group_start);
            var group_initialized: usize = 0;
            errdefer {
                for (group[0..group_initialized]) |term| alloc.free(term);
                alloc.free(group);
            }
            for (tokens[group_start..group_end], 0..) |tok, i| {
                group[i] = try alloc.dupe(u8, tok.term);
                group_initialized = i + 1;
            }
            grouped_terms[group_idx] = group;
            groups_initialized = group_idx + 1;
            if (prev_position) |prev| {
                if (position > prev + 1) slop += position - prev - 1;
            }
            prev_position = position;
            group_idx += 1;
            group_start = group_end;
        }

        return .{ .multi_phrase = .{
            .field = field,
            .term_alternatives = grouped_terms,
            .slop = slop,
            .max_edits = max_edits,
            .auto_fuzzy = auto_fuzzy,
        } };
    }

    var terms = try alloc.alloc([]const u8, tokens.len);
    var initialized: usize = 0;
    errdefer {
        for (terms[0..initialized]) |term| alloc.free(term);
        alloc.free(terms);
    }

    var slop: u32 = 0;
    var prev_position: ?u32 = null;
    for (tokens, 0..) |tok, i| {
        terms[i] = try alloc.dupe(u8, tok.term);
        initialized = i + 1;
        if (prev_position) |prev| {
            if (tok.position > prev + 1) slop += tok.position - prev - 1;
        }
        prev_position = tok.position;
    }

    return .{ .phrase = .{
        .field = field,
        .terms = terms,
        .slop = slop,
        .max_edits = max_edits,
        .auto_fuzzy = auto_fuzzy,
    } };
}

fn freePhraseFilterTerms(alloc: Allocator, filter: query_mod.Filter) void {
    switch (filter) {
        .phrase => |pf| {
            for (pf.terms) |term| alloc.free(term);
            alloc.free(pf.terms);
        },
        .multi_phrase => |pf| {
            for (pf.term_alternatives) |position| {
                for (position) |term| alloc.free(term);
                alloc.free(position);
            }
            alloc.free(pf.term_alternatives);
        },
        else => {},
    }
}

// Constrain deferred producers before they acquire source values, not merely
// their resulting bitmap. The caller owns the small scratch clause arrays.
fn filterWithDocNumConstraints(filter: query_mod.Filter, request: SearchRequest, must: *[2]query_mod.Filter, excluded: *[2]query_mod.Filter, stages: *[2]query_mod.Filter) query_mod.Filter {
    if (!requestHasDocNumConstraints(request)) return filter;
    var n: usize = 0;
    var x: usize = 0;
    if (request.filter_doc_bitmap) |bitmap| {
        must[n] = .{ .doc_num = .{ .doc_nums = &.{}, .bitmap = bitmap } };
        n += 1;
    }
    if (request.filter_doc_nums_positive) {
        must[n] = .{ .doc_num = query_mod.DocNumFilter.init(request.filter_doc_nums, null, null) };
        n += 1;
    }
    if (request.exclude_doc_bitmap) |bitmap| {
        excluded[x] = .{ .doc_num = .{ .doc_nums = &.{}, .bitmap = bitmap } };
        x += 1;
    }
    if (request.exclude_doc_nums.len != 0) {
        excluded[x] = .{ .doc_num = query_mod.DocNumFilter.init(request.exclude_doc_nums, null, null) };
        x += 1;
    }
    // External predicates need a global identity and run outside segment leases.
    if (n == 0 and x == 0) return filter;
    stages[0] = .{ .bool_filter = .{
        .must = if (n == 0) &.{.{ .match_all = {} }} else must[0..n],
        .should = &.{},
        .must_not = excluded[0..x],
    } };
    // A match_all baseline cannot further narrow the native domain.
    if (filter == .match_all) return stages[0];
    stages[1] = filter;
    return .{ .bool_filter = .{ .must = stages, .should = &.{}, .must_not = &.{} } };
}

fn executeFilterQuery(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    unscoped_filter: query_mod.Filter,
    request: SearchRequest,
    boost: f32,
) !SearchResult {
    var required: [2]query_mod.Filter = undefined;
    var stages: [2]query_mod.Filter = undefined;
    var excluded: [2]query_mod.Filter = undefined;
    const filter = filterWithDocNumConstraints(unscoped_filter, request, &required, &excluded, &stages);
    if (request.tie_rank == null and request.aggregations.len == 0 and request.doc_num_predicate == null) {
        // The filter already includes all numeric constraints.
        // Count each leased segment directly and seek only its requested page.
        // Complete producer facts never become a copied/rebased global bitmap.
        const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
        var scored = std.ArrayListUnmanaged(scorer_mod.ScoredHit).empty;
        defer scored.deinit(scratch);
        var skip = request.offset;
        const keep = if (request.minimum_competitive_score != null and boost < request.minimum_competitive_score.?) 0 else request.k;
        var total: usize = 0;
        var offset: u32 = 0;
        for (snap.segments, 0..) |_, index| {
            try request.control.check();
            var lease = try snap.leaseSegment(index);
            defer lease.deinit();
            const segment = lease.entry;
            const end = try std.math.add(u32, offset, segment.reader.doc_count);
            var matches = try query_mod.SegmentMembership.execute(scratch, filter.withControl(request.control), segment, offset);
            defer matches.deinit();
            // Capture deletions once; no deletion lock is held while output
            // allocation, producer work or cancellation callbacks can run.
            var deleted = try segment.cloneDeleted(scratch);
            defer if (deleted) |*d| d.deinit();
            const removed = if (deleted) |*d| matches.bitmap().intersectionCardinality(d) else 0;
            const live = matches.cardinality() - removed;
            total = try std.math.add(usize, total, live);
            var iterator = matches.bitmap().liveIterator(if (deleted) |*d| d else null, segment.reader.doc_count);
            var scan_page = scored.items.len < keep;
            if (request.search_after) |cursor| {
                if (boost == cursor.score) {
                    if (cursor.doc_id >= end -| 1) scan_page = false else if (cursor.doc_id >= offset) iterator.seek(cursor.doc_id - offset + 1);
                } else scan_page = scan_page and boost < cursor.score;
            } else if (skip >= live) {
                skip -= @intCast(live);
                scan_page = false;
            }
            var visited: usize = 0;
            while (scan_page and scored.items.len < keep) {
                const local = try iterator.nextWithControl(request.control) orelse break;
                if (visited % 256 == 0) try request.control.check();
                visited += 1;
                if (skip != 0) {
                    skip -= 1;
                    continue;
                }
                try scored.append(scratch, .{ .doc_id = try std.math.add(u32, offset, local), .score = boost });
            }
            offset = end;
        }
        var bounded = afterDocNumConstraints(request);
        bounded.offset = 0;
        bounded.search_after = null;
        return buildResult(alloc, snap, scored.items, std.math.cast(u32, total) orelse return error.CountOverflow, .exact, bounded);
    }
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    var scan = LiveFilterScan.init(snap, filter, request.control, request.doc_num_predicate);
    defer scan.deinit();
    var bounded = afterDocNumConstraints(request);
    if (request.aggregations.len != 0 or request.tie_rank == null) {
        // In physical order only the selected page needs scores. An exact
        // total still requires visiting every match when a predicate applies.
        // Aggregations consume the complete eligible set, including prior pages.
        const page_only = request.aggregations.len == 0;
        var scored = std.ArrayListUnmanaged(scorer_mod.ScoredHit).empty;
        defer scored.deinit(scratch);
        var total: u32 = 0;
        var skip = request.offset;
        while (try scan.nextSegment(scratch)) {
            if (!page_only and scan.predicate == null) try scored.ensureUnusedCapacity(scratch, scan.matches.?.cardinality());
            while (try scan.nextDoc()) |doc| {
                total += 1;
                if (page_only) {
                    if (scored.items.len >= request.k) continue;
                    if (request.minimum_competitive_score) |floor| if (boost < floor) continue;
                    if (request.search_after) |cursor| {
                        if (boost > cursor.score or (boost == cursor.score and doc <= cursor.doc_id)) continue;
                    }
                    if (skip != 0) {
                        skip -= 1;
                        continue;
                    }
                }
                try scored.append(scratch, .{ .doc_id = doc, .score = boost });
            }
        }
        if (page_only) {
            bounded.offset = 0;
            bounded.search_after = null;
        }
        return buildResult(alloc, snap, scored.items, total, .exact, bounded);
    }

    // A native key predicate can discard the first K matches. Admit each
    // identity once, before top-K selection in public order.
    var collector: FastTopK = .{
        .alloc = scratch,
        .k = @min(snap.liveDocCount(), request.k +| request.offset),
        .tie_rank = request.tie_rank,
        .after = request.search_after,
        .minimum_competitive_score = request.minimum_competitive_score,
    };
    defer collector.deinit();
    while (try scan.nextSegment(scratch)) {
        while (try scan.nextDoc()) |doc| try collector.collect(doc, boost);
    }
    const hits = try collector.finishBorrowed();
    try request.control.check();
    bounded.search_after = null;
    bounded.tie_rank = null;
    return buildResult(alloc, snap, hits, collector.total_count, .exact, bounded);
}

/// Exact positional verification plus bounded Tantivy-compatible phrase BM25
/// top-k. Phrase frequency is the number of positional matches and phrase IDF
/// is the sum of every constituent term's IDF (including repeated terms).
// Exact phrases use positional frequency, with IDF summed once per
// position, even when the same word is repeated. The stream binder
// represents these positions as singleton groups. Never mix statistics
// from two corpora or assign a score to a filter-only multi-phrase.
const PhraseWeights = struct { idf: f32, average: f32 };

fn exactPhraseWeights(
    overrides: []const distributed_stats_mod.TextFieldStats,
    field: []const u8,
    positions: anytype,
) ?PhraseWeights {
    fields: for (overrides) |stats| {
        if (!std.mem.eql(u8, field, stats.field)) continue;
        var idf: f32 = 0;
        for (positions) |pos| {
            const term = if (@TypeOf(pos) == []const u8) pos else if (pos.len == 1) pos[0] else return null;
            const df = stats.termDocFreq(term) orelse continue :fields;
            if (df == 0 or stats.global_doc_count == 0) return .{ .idf = 0, .average = 0 };
            idf += inverted.bm25Idf(stats.global_doc_count, df);
        }
        return .{ .idf = idf, .average = stats.avgDocLen() };
    }
    return null;
}

fn executeScoredPhraseFilter(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    phrase_filter: query_mod.PhraseFilter,
    request: SearchRequest,
    boost: f32,
) !SearchResult {
    const weights = exactPhraseWeights(request.distributed_text_stats, phrase_filter.field, phrase_filter.terms);
    if (phrase_filter.auto_fuzzy or
        phrase_filter.max_edits > 0 or
        phrase_filter.slop != 0 or
        request.aggregations.len != 0 or
        (request.distributed_text_stats.len != 0 and weights == null))
    {
        return executeFilterQuery(alloc, snap, .{ .phrase = phrase_filter }, request, boost);
    }

    var phrase_idf_sum: f32 = 0;
    if (weights) |w| {
        if (w.idf == 0) return .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
        phrase_idf_sum = w.idf;
    } else {
        const scoring_doc_count = snap.scoringDocCount();
        var frequency_stack: [16]u32 = undefined;
        const frequencies = if (phrase_filter.terms.len <= frequency_stack.len) frequency_stack[0..phrase_filter.terms.len] else try alloc.alloc(u32, phrase_filter.terms.len);
        defer if (phrase_filter.terms.len > frequency_stack.len) alloc.free(frequencies);
        try snap.termDocFreqs(alloc, phrase_filter.field, phrase_filter.terms, frequencies);
        for (frequencies) |df| {
            if (df == 0) return .{ .alloc = alloc, .hits = try alloc.alloc(ScoredHit, 0), .total_hits = 0 };
            phrase_idf_sum += inverted.bm25Idf(scoring_doc_count, df);
        }
    }

    var collector = FastTopK{
        .tie_rank = request.tie_rank,
        .alloc = alloc,
        .k = effectiveK(request, snap),
        .doc_num_predicate = request.doc_num_predicate,
        .filter_doc_bitmap = request.filter_doc_bitmap,
        .exclude_doc_bitmap = request.exclude_doc_bitmap,
        .filter_doc_nums = request.filter_doc_nums,
        .filter_doc_nums_positive = request.filter_doc_nums_positive,
        .exclude_doc_nums = request.exclude_doc_nums,
    };
    defer collector.deinit();

    const avg_dl = if (weights) |w| w.average else snap.textAvgDocLen(phrase_filter.field);
    if (request.diagnostics) |diag| diag.segments_considered +|= @intCast(snap.segments.len);
    var doc_offset: u32 = 0;
    for (snap.segments, 0..) |_, segment_idx| {
        var selected_segment = try snap.leaseSegment(segment_idx);
        defer selected_segment.deinit();
        const segment = selected_segment.entry;
        const segment_offset = doc_offset;
        doc_offset += segment.reader.doc_count;

        var inv_reader = (try segment.reader.invertedIndexScoped(alloc, phrase_filter.field)) orelse continue;
        defer inv_reader.deinit();
        segment.shared.lockDeletionShared();
        defer segment.shared.unlockDeletionShared();
        const PhraseScoreState = struct {
            iter: inverted.PostingsIterator,
            current: ?inverted.PostingsIterator.Hit = null,
            doc_freq: u32,
        };
        const states = try alloc.alloc(PhraseScoreState, phrase_filter.terms.len);
        var initialized: usize = 0;
        defer {
            for (states[0..initialized]) |*state| state.iter.deinit();
            alloc.free(states);
        }
        var missing_term = false;
        var lead_index: usize = 0;
        for (phrase_filter.terms, 0..) |term, i| {
            const lookup = (try inv_reader.lookup(term)) orelse {
                missing_term = true;
                break;
            };
            states[i] = .{
                .iter = try lookup.iterator(alloc),
                .doc_freq = lookup.docFreq(),
            };
            states[i].current = try states[i].iter.advanceToDeferredPositions(0);
            initialized = i + 1;
            if (states[i].current == null) {
                missing_term = true;
                break;
            }
            if (states[i].doc_freq < states[lead_index].doc_freq) lead_index = i;
        }
        if (missing_term) continue;
        if (request.diagnostics) |diag| {
            diag.segments_searched +|= 1;
            diag.postings_iterators_opened +|= @intCast(states.len);
        }

        segment_candidates: while (states[lead_index].current != null) {
            var local_doc_id = states[lead_index].current.?.doc_id;
            var needs_realign = false;
            for (states, 0..) |*state, state_index| {
                if (state_index == lead_index) continue;
                if (state.current.?.doc_id < local_doc_id) {
                    state.current = try state.iter.advanceToDeferredPositions(local_doc_id);
                    if (state.current == null) break :segment_candidates;
                }
                if (state.current.?.doc_id > local_doc_id) {
                    local_doc_id = state.current.?.doc_id;
                    needs_realign = true;
                }
            }
            if (needs_realign) {
                states[lead_index].current = try states[lead_index].iter.advanceToDeferredPositions(local_doc_id);
                continue;
            }
            if (request.diagnostics) |diag| diag.phrase_candidates_verified +|= 1;
            // The approximation is now a true document conjunction. Decode
            // positions only for this shared candidate; documents skipped
            // while realigning advanced over their position records without
            // unpacking the deltas.
            const use_packed_two_term = states.len == 2 and
                states[0].iter.canTakeDeferredPackedPositions() and
                states[1].iter.canTakeDeferredPackedPositions();
            const phrase_frequency = if (use_packed_two_term) blk: {
                const first = try states[0].iter.takeDeferredPackedPositions();
                const second = try states[1].iter.takeDeferredPackedPositions();
                if (request.diagnostics) |diag| diag.phrase_position_records_decoded +|= 2;
                break :blk try exactTwoTermPackedPhraseFrequency(first, second);
            } else blk: {
                for (states) |*state| {
                    state.current = try state.iter.decodeDeferredPositions();
                    if (request.diagnostics) |diag| diag.phrase_position_records_decoded +|= 1;
                }
                break :blk exactPhraseFrequency(states);
            };
            const deleted = if (segment.shared.deleted) |deleted_docs| deleted_docs.contains(local_doc_id) else false;
            if (phrase_frequency > 0 and !deleted) {
                const score = inverted.bm25ScoreWithIdf(
                    phrase_frequency,
                    states[0].current.?.norm,
                    avg_dl,
                    phrase_idf_sum,
                    request.bm25_config,
                );
                try collector.collect(segment_offset + local_doc_id, score * boost);
                if (request.diagnostics) |diag| diag.phrase_matches_scored +|= 1;
            }
            if (local_doc_id == std.math.maxInt(u32)) break;
            states[lead_index].current = try states[lead_index].iter.advanceToDeferredPositions(local_doc_id + 1);
        }
    }

    const scored = try collector.finish();
    defer alloc.free(scored);
    return try buildResult(alloc, snap, scored, collector.total_count, .exact, request);
}

fn exactPhraseFrequency(states: anytype) u32 {
    if (states.len == 0 or states[0].current == null) return 0;
    var frequency: u32 = 0;
    for (states[0].current.?.positions) |start_position| {
        var matches = true;
        for (states[1..], 1..) |state, term_offset| {
            const expected = start_position +| @as(u32, @intCast(term_offset));
            if (!query_mod.positionWithinSlopForScoring(state.current.?.positions, expected, 0)) {
                matches = false;
                break;
            }
        }
        if (matches) frequency +|= 1;
    }
    return frequency;
}

fn exactTwoTermPackedPhraseFrequency(
    first: inverted.PackedPositionView,
    second: inverted.PackedPositionView,
) !u32 {
    var first_cursor = try first.cursor();
    var second_cursor = try second.cursor();
    var first_position = try first_cursor.next();
    var second_position = try second_cursor.next();
    var frequency: u32 = 0;
    while (first_position != null and second_position != null) {
        const expected = first_position.? +| 1;
        if (second_position.? < expected) {
            second_position = try second_cursor.next();
        } else if (second_position.? > expected) {
            first_position = try first_cursor.next();
        } else {
            frequency +|= 1;
            first_position = try first_cursor.next();
            second_position = try second_cursor.next();
        }
    }
    return frequency;
}

fn executePhrase(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    pq: PhraseQuery,
    request: SearchRequest,
) !SearchResult {
    const filter = (try buildPhraseFilter(alloc, pq)) orelse {
        return .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
    };
    defer freePhraseFilterTerms(alloc, filter);
    return switch (filter) {
        .phrase => |phrase_filter| executeScoredPhraseFilter(alloc, snap, phrase_filter, request, pq.boost),
        else => executeFilterQuery(alloc, snap, filter, request, pq.boost),
    };
}

fn executeTermPhrase(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    pq: TermPhraseQuery,
    request: SearchRequest,
) !SearchResult {
    if (pq.terms.len == 0) {
        return .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
    }
    return executeScoredPhraseFilter(alloc, snap, .{
        .field = pq.field,
        .terms = pq.terms,
        .slop = 0,
        .max_edits = pq.max_edits,
        .auto_fuzzy = pq.auto_fuzzy,
    }, request, pq.boost);
}

fn executeMultiPhrase(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    pq: MultiPhraseQuery,
    request: SearchRequest,
) !SearchResult {
    if (pq.terms.len == 0) {
        return .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
    }
    return executeFilterQuery(alloc, snap, .{ .multi_phrase = .{
        .field = pq.field,
        .term_alternatives = pq.terms,
        .slop = 0,
        .max_edits = pq.max_edits,
        .auto_fuzzy = pq.auto_fuzzy,
    } }, request, pq.boost);
}

fn executePrefix(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    pq: PrefixQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .prefix = .{
        .field = pq.field,
        .prefix = pq.prefix,
        .indexed_field = pq.indexed_field,
    } }, request, pq.boost);
}

fn executeFuzzy(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    fq: FuzzyQuery,
    request: SearchRequest,
) !SearchResult {
    const effective_edits: u8 = if (fq.auto_fuzzy)
        (if (fq.term.len > 5) 2 else if (fq.term.len > 2) 1 else 0)
    else
        fq.max_edits;
    return executeFilterQuery(alloc, snap, .{ .fuzzy = .{
        .field = fq.field,
        .term = fq.term,
        .max_edits = effective_edits,
        .prefix_len = fq.prefix_len,
    } }, request, fq.boost);
}

fn nativeNumericRange(rq: NumericRangeQuery) !query_mod.Filter {
    if (rq.stored_standard_range != null and rq.exact_bounds == null) return error.UnsupportedQueryRequest;
    return .{ .range = .{
        .field = rq.field,
        .min_val = rq.min,
        .max_val = rq.max,
        .exact_bounds = rq.exact_bounds,
        .inclusive_min = rq.inclusive_min,
        .inclusive_max = rq.inclusive_max,
    } };
}

fn executeNumericRange(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    rq: NumericRangeQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, try nativeNumericRange(rq), request, rq.boost);
}

fn executeDateRange(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    rq: DateRangeQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .date_range = .{
        .field = rq.field,
        .start_ns = rq.start_ns,
        .end_ns = rq.end_ns,
        .inclusive_start = rq.inclusive_start,
        .inclusive_end = rq.inclusive_end,
    } }, request, rq.boost);
}

fn executeDocID(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    dq: DocIdQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .doc_id = .{ .doc_ids = dq.ids } }, request, dq.boost);
}

fn executeDocNum(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    dq: DocNumQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, dq.filter(), request, dq.boost);
}

fn executeBoolField(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    bq: BoolFieldQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .bool_field = .{
        .field = bq.field,
        .value = bq.value,
    } }, request, bq.boost);
}

fn executeGeoDistance(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    gq: GeoDistanceQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .geo_distance = .{
        .field = gq.field,
        .center = gq.center,
        .radius_meters = gq.radius_meters,
    } }, request, gq.boost);
}

fn executeGeoBBox(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    gq: GeoBBoxQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .geo_bbox = .{
        .field = gq.field,
        .min_lat = gq.min_lat,
        .min_lon = gq.min_lon,
        .max_lat = gq.max_lat,
        .max_lon = gq.max_lon,
    } }, request, gq.boost);
}

fn executeTermRange(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    rq: TermRangeQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .term_range = .{
        .field = rq.field,
        .min = rq.min,
        .max = rq.max,
        .inclusive_min = rq.inclusive_min,
        .inclusive_max = rq.inclusive_max,
    } }, request, rq.boost);
}

fn executeIPRange(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    iq: IPRangeQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .ip_range = .{
        .field = iq.field,
        .cidr = iq.cidr,
    } }, request, iq.boost);
}

fn executeGeoShape(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    gq: GeoShapeQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .geo_shape = .{
        .field = gq.field,
        .relation = geoShapeFilterRelation(gq.relation),
        .polygons = gq.polygons,
    } }, request, gq.boost);
}

fn geoShapeFilterRelation(relation: GeoShapeRelation) query_mod.GeoShapeRelation {
    return switch (relation) {
        .intersects => .intersects,
        .within => .within,
        .contains => .contains,
    };
}

fn executeWildcard(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    wq: WildcardQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .wildcard = .{
        .field = wq.field,
        .pattern = wq.pattern,
    } }, request, wq.boost);
}

fn executeRegexp(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    rq: RegexpQuery,
    request: SearchRequest,
) !SearchResult {
    return executeFilterQuery(alloc, snap, .{ .regexp = .{
        .field = rq.field,
        .pattern = rq.pattern,
    } }, request, rq.boost);
}

fn executeMatchAll(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    request: SearchRequest,
) !SearchResult {
    var result = try executeFilterQuery(alloc, snap, .{ .match_all = {} }, request, 1.0);
    // Preserve the existing match_all response contract.
    result.cursor = null;
    return result;
}

fn executeMatchNone(
    alloc: Allocator,
    request: SearchRequest,
) !SearchResult {
    _ = request;
    return .{
        .alloc = alloc,
        .hits = try alloc.alloc(ScoredHit, 0),
        .total_hits = 0,
    };
}

const ScoreMap = std.AutoHashMapUnmanaged(u32, f32);

fn executeQueryAllScored(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    query: SearchQuery,
    request: SearchRequest,
) ![]scorer_mod.ScoredHit {
    var sub_request = request;
    sub_request.query = query;
    sub_request.k = snap.liveDocCount();
    sub_request.offset = 0;
    sub_request.include_stored = false;
    sub_request.aggregations = &.{};
    sub_request.sort = null;
    sub_request.search_after = null;
    // This clause supplies every score to its parent. Neither the final
    // threshold nor tie order applies until clause scores are combined.
    sub_request.minimum_competitive_score = null;
    sub_request.tie_rank = null;
    sub_request.graph_queries = &.{};

    var result = try execute(alloc, snap, sub_request);
    defer result.deinit();

    var scored = try alloc.alloc(scorer_mod.ScoredHit, result.hits.len);
    errdefer alloc.free(scored);
    for (result.hits, 0..) |hit, i| {
        scored[i] = .{
            .doc_id = hit.doc_id,
            .score = hit.score,
        };
    }
    return scored;
}

fn scoreMapFromHits(alloc: Allocator, hits: []const scorer_mod.ScoredHit) !ScoreMap {
    var map: ScoreMap = .{};
    errdefer map.deinit(alloc);
    for (hits) |hit| {
        const entry = try map.getOrPut(alloc, hit.doc_id);
        if (entry.found_existing) {
            entry.value_ptr.* += hit.score;
        } else {
            entry.value_ptr.* = hit.score;
        }
    }
    return map;
}

fn buildBaselineScoreMap(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    request: SearchRequest,
    score: f32,
) !ScoreMap {
    // Apply both native representations before allocating any scores. A
    // selective parent filter can cover a tiny part of a large snapshot.
    var required: [2]query_mod.Filter = undefined;
    var stages: [2]query_mod.Filter = undefined;
    var excluded: [2]query_mod.Filter = undefined;
    const filter = filterWithDocNumConstraints(.{ .match_all = {} }, request, &required, &excluded, &stages);
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    var map: ScoreMap = .{};
    errdefer map.deinit(alloc);
    var scan = LiveFilterScan.init(snap, filter, request.control, request.doc_num_predicate);
    defer scan.deinit();
    while (try scan.nextSegment(scratch)) {
        if (scan.predicate == null) {
            try map.ensureUnusedCapacity(alloc, @intCast(scan.matches.?.cardinality()));
            while (try scan.nextDoc()) |doc| map.putAssumeCapacity(doc, score);
        } else {
            while (try scan.nextDoc()) |doc| try map.put(alloc, doc, score);
        }
    }
    return map;
}

fn addScoresFromHits(alloc: Allocator, map: *ScoreMap, hits: []const scorer_mod.ScoredHit) !void {
    for (hits) |hit| {
        const entry = try map.getOrPut(alloc, hit.doc_id);
        if (entry.found_existing) {
            entry.value_ptr.* += hit.score;
        } else {
            entry.value_ptr.* = hit.score;
        }
    }
}

fn intersectScoresWithHits(alloc: Allocator, map: *ScoreMap, hits: []const scorer_mod.ScoredHit) !void {
    var other = try scoreMapFromHits(alloc, hits);
    defer other.deinit(alloc);

    var to_remove = std.ArrayListUnmanaged(u32).empty;
    defer to_remove.deinit(alloc);

    var it = map.iterator();
    while (it.next()) |entry| {
        if (other.get(entry.key_ptr.*)) |score| {
            entry.value_ptr.* += score;
        } else {
            try to_remove.append(alloc, entry.key_ptr.*);
        }
    }

    for (to_remove.items) |doc_id| {
        _ = map.remove(doc_id);
    }
}

fn addOptionalScoresFromHits(alloc: Allocator, map: *ScoreMap, hits: []const scorer_mod.ScoredHit) !void {
    var other = try scoreMapFromHits(alloc, hits);
    defer other.deinit(alloc);

    var it = map.iterator();
    while (it.next()) |entry| {
        if (other.get(entry.key_ptr.*)) |score| {
            entry.value_ptr.* += score;
        }
    }
}

fn subtractScoresFromHits(alloc: Allocator, map: *ScoreMap, hits: []const scorer_mod.ScoredHit) !void {
    var other = try scoreMapFromHits(alloc, hits);
    defer other.deinit(alloc);

    var to_remove = std.ArrayListUnmanaged(u32).empty;
    defer to_remove.deinit(alloc);

    var it = map.iterator();
    while (it.next()) |entry| {
        if (other.contains(entry.key_ptr.*)) {
            try to_remove.append(alloc, entry.key_ptr.*);
        }
    }

    for (to_remove.items) |doc_id| {
        _ = map.remove(doc_id);
    }
}

fn requestHasDocNumConstraints(request: SearchRequest) bool {
    return request.doc_num_predicate != null or request.filter_doc_bitmap != null or request.exclude_doc_bitmap != null or request.filter_doc_nums_positive or request.exclude_doc_nums.len > 0;
}

fn afterDocNumConstraints(request: SearchRequest) SearchRequest {
    var next = request;
    next.doc_num_predicate = null;
    next.filter_doc_bitmap = null;
    next.exclude_doc_bitmap = null;
    next.filter_doc_nums = &.{};
    next.filter_doc_nums_positive = false;
    next.exclude_doc_nums = &.{};
    return next;
}

fn requestAllowsDocNum(request: SearchRequest, doc_id: u32) !bool {
    if (request.doc_num_predicate) |predicate| if (!try predicate.allows(predicate.ptr, doc_id)) return false;
    if (request.filter_doc_bitmap) |bitmap| if (!bitmap.contains(doc_id)) return false;
    if (request.exclude_doc_bitmap) |bitmap| if (bitmap.contains(doc_id)) return false;
    if (request.filter_doc_nums_positive and !containsSortedU32(request.filter_doc_nums, doc_id)) return false;
    if (containsSortedU32(request.exclude_doc_nums, doc_id)) return false;
    return true;
}

fn applyDocNumConstraintsToScoreMap(
    alloc: Allocator,
    map: *ScoreMap,
    request: SearchRequest,
) !void {
    if (!requestHasDocNumConstraints(request)) return;

    var to_remove = std.ArrayListUnmanaged(u32).empty;
    defer to_remove.deinit(alloc);

    var it = map.iterator();
    while (it.next()) |entry| {
        if (!try requestAllowsDocNum(request, entry.key_ptr.*)) {
            try to_remove.append(alloc, entry.key_ptr.*);
        }
    }
    for (to_remove.items) |doc_id| {
        _ = map.remove(doc_id);
    }
}

fn scoreMapToSortedHits(alloc: Allocator, map: ScoreMap, boost: f32) ![]scorer_mod.ScoredHit {
    var hits = try alloc.alloc(scorer_mod.ScoredHit, map.count());
    errdefer alloc.free(hits);

    var i: usize = 0;
    var it = map.iterator();
    while (it.next()) |entry| : (i += 1) {
        hits[i] = .{
            .doc_id = entry.key_ptr.*,
            .score = entry.value_ptr.* * boost,
        };
    }

    stable_sort.sort(scorer_mod.ScoredHit, hits, {}, struct {
        fn cmp(_: void, a: scorer_mod.ScoredHit, b: scorer_mod.ScoredHit) bool {
            if (a.score == b.score) return a.doc_id < b.doc_id;
            return a.score > b.score;
        }
    }.cmp);

    return hits;
}

const SimpleTextTerm = struct {
    field: []const u8,
    term: []const u8,
    boost: f32,
};

const FastTermState = struct {
    iter: inverted.PostingsIterator,
    current: ?inverted.PostingsIterator.Hit = null,
    doc_freq: u32,
    idf: f32,
    boost: f32,
    block_max: ?inverted.BlockMaxInfo,
    chunk_size: u32,
    block_cursor: ?inverted.PostingsIterator.BlockCursor = null,
    exhausted: bool = false,

    pub fn deinit(self: *FastTermState) void {
        self.iter.deinit();
    }

    fn next(self: *FastTermState) !void {
        self.current = try self.iter.next();
        self.exhausted = self.current == null;
    }

    fn advanceTo(self: *FastTermState, target: u32) !void {
        if (self.exhausted or self.current.?.doc_id >= target) return;
        self.current = try self.iter.advanceTo(target);
        self.exhausted = self.current == null;
    }
};

const ProducerConstraints = struct {
    include: ?query_mod.DocNumProducer = null,
    exclude: ?query_mod.DocNumProducer = null,
    fn present(self: @This()) bool {
        return self.include != null or self.exclude != null;
    }
};

const FastTopK = struct {
    // Exact bounded score tags extend batching across tile boundaries.
    // Collisions discard a hint; they never authorize a rank comparison.
    recent_scores: [128]?u32 = @splat(null),
    tie_rank: ?scorer_mod.TieRank = null,
    alloc: Allocator,
    k: u32,
    filter_doc_bitmap: ?*const roaring.RoaringBitmap = null,
    exclude_doc_bitmap: ?*const roaring.RoaringBitmap = null,
    filter_doc_nums: []const u32 = &.{},
    doc_num_predicate: ?DocNumPredicate = null,
    filter_doc_nums_positive: bool = false,
    exclude_doc_nums: []const u32 = &.{},
    hits: std.ArrayListUnmanaged(scorer_mod.ScoredHit) = .empty,
    total_count: u32 = 0,
    after: ?SearchCursor = null,
    after_hit: ?scorer_mod.ScoredHit = null,
    pruned: bool = false,
    minimum_competitive_score: ?f32 = null,
    producers: ProducerConstraints = .{},
    segment_offset: u32 = 0,
    segment_count: u32 = 0,
    pending: [64]scorer_mod.ScoredHit = undefined,
    pending_count: usize = 0,
    include_local: ?roaring.BorrowedBitmap = null,
    exclude_local: ?roaring.BorrowedBitmap = null,
    pins_checked: bool = false,

    fn releasePins(self: *FastTopK) void {
        if (self.include_local) |*pin| pin.deinit();
        if (self.exclude_local) |*pin| pin.deinit();
        self.include_local = null;
        self.exclude_local = null;
        self.pins_checked = false;
    }
    fn pinProducers(self: *FastTopK) !void {
        if (self.pins_checked) return;
        if (complete(self.producers.include) == null) if (self.producers.include) |producer| {
            if (producer.borrow) |borrow| self.include_local = try borrow(producer.ptr, self.segment_offset, self.segment_count);
        };
        if (complete(self.producers.exclude) == null) if (self.producers.exclude) |producer| {
            if (producer.borrow) |borrow| self.exclude_local = try borrow(producer.ptr, self.segment_offset, self.segment_count);
        };
        self.pins_checked = true;
    }

    fn complete(producer: ?query_mod.DocNumProducer) ?*const roaring.RoaringBitmap {
        const value = producer orelse return null;
        const get = value.materialized orelse return null;
        return get(value.ptr);
    }
    fn nextAllowed(self: *const FastTopK, gate: *CandidateGate, first: u32) u64 {
        const candidate = gate.listTarget(first) orelse return 0x1_0000_0000;
        var includes: [2]*const roaring.RoaringBitmap = undefined;
        var excludes: [2]*const roaring.RoaringBitmap = undefined;
        var ni: usize = 0;
        var ne: usize = 0;
        for ([_]?*const roaring.RoaringBitmap{ self.filter_doc_bitmap, complete(self.producers.include) }) |maybe| if (maybe) |bitmap| {
            includes[ni] = bitmap;
            ni += 1;
        };
        for ([_]?*const roaring.RoaringBitmap{ self.exclude_doc_bitmap, complete(self.producers.exclude) }) |maybe| if (maybe) |bitmap| {
            excludes[ne] = bitmap;
            ne += 1;
        };
        if (ni == 0 and ne == 0) return candidate;
        // A bitmap may advance further. The posting loop seeks to that bound
        // and consults the gate again before scoring.
        const target = roaring.RoaringBitmap.candidateLowerBound(candidate, gate.end, includes[0..ni], excludes[0..ne]);
        return if (target == gate.end) 0x1_0000_0000 else target;
    }

    fn beginSegment(self: *FastTopK, offset: u32, count: u32) !void {
        try self.flushPending();
        self.releasePins();
        self.segment_offset = offset;
        self.segment_count = count;
    }
    fn flushPending(self: *FastTopK) !void {
        if (self.pending_count == 0) return;
        try self.pinProducers();
        const include_global = complete(self.producers.include);
        const exclude_global = complete(self.producers.exclude);
        const need_include = self.producers.include != null and include_global == null and self.include_local == null;
        const need_exclude = self.producers.exclude != null and exclude_global == null and self.exclude_local == null;
        var candidates = roaring.RoaringBitmap.init(self.alloc);
        defer candidates.deinit();
        if (need_include or need_exclude) for (self.pending[0..self.pending_count]) |hit| try candidates.add(hit.doc_id - self.segment_offset);
        var include = if (need_include) try self.producers.include.?.produce(self.producers.include.?.ptr, self.alloc, self.segment_offset, self.segment_count, &candidates) else null;
        defer if (include) |*bitmap| bitmap.deinit();
        var exclude = if (need_exclude) try self.producers.exclude.?.produce(self.producers.exclude.?.ptr, self.alloc, self.segment_offset, self.segment_count, &candidates) else null;
        defer if (exclude) |*bitmap| bitmap.deinit();
        var admitted: usize = 0;
        for (self.pending[0..self.pending_count]) |hit| {
            const local_id = hit.doc_id - self.segment_offset;
            if (self.include_local) |pin| if (!pin.bitmap.contains(local_id)) continue;
            if (self.exclude_local) |pin| if (pin.bitmap.contains(local_id)) continue;
            if (include_global) |bitmap| if (!bitmap.contains(hit.doc_id)) continue;
            if (exclude_global) |bitmap| if (bitmap.contains(hit.doc_id)) continue;
            if (include) |*bitmap| if (!bitmap.contains(local_id)) continue;
            if (exclude) |*bitmap| if (bitmap.contains(local_id)) continue;
            self.pending[admitted] = hit;
            admitted += 1;
        }
        // Scores rejected by the current heap/floor/cursor need no map reads.
        // Deferring a cutoff until the next bounded tile is conservative.
        var competitive: [64]scorer_mod.ScoredHit = undefined;
        var positions: [64]usize = undefined;
        var count: usize = 0;
        for (self.pending[0..admitted], 0..) |hit, i| {
            if (self.k == 0) continue;
            if (self.minimum_competitive_score) |floor| if (hit.score < floor) continue;
            if (self.hits.items.len >= self.k and hit.score < self.hits.items[0].score) continue;
            if (self.after) |cursor| if (hit.score > cursor.score) continue;
            competitive[count] = hit;
            positions[count] = i;
            count += 1;
        }
        // Batch repeated score classes. Unique scores need no identity work
        // unless a later heap/cursor comparison actually encounters a tie.
        var score_slots: [128]?usize = @splat(null);
        var repeated: [64]bool = @splat(false);
        for (competitive[0..count], 0..) |hit, i| {
            const bits: u32 = if (hit.score == 0) 0 else @bitCast(hit.score);
            var slot: usize = (bits *% 0x9e3779b1) >> 25;
            if (self.recent_scores[slot]) |prior| {
                if (prior == bits) repeated[i] = true;
            }
            self.recent_scores[slot] = bits;
            while (score_slots[slot]) |prior| {
                if (competitive[prior].score == hit.score) {
                    repeated[prior] = true;
                    repeated[i] = true;
                    break;
                }
                slot = (slot + 1) % score_slots.len;
            } else score_slots[slot] = i;
        }
        var tied: [64]scorer_mod.ScoredHit = undefined;
        var tied_positions: [64]usize = undefined;
        var tied_count: usize = 0;
        for (competitive[0..count], repeated[0..count], 0..) |hit, tie, i| if (tie) {
            tied[tied_count] = hit;
            tied_positions[tied_count] = positions[i];
            tied_count += 1;
        };
        try scorer_mod.prepareHits(self.alloc, tied[0..tied_count], self.tie_rank);
        for (tied[0..tied_count], tied_positions[0..tied_count]) |hit, i| self.pending[i] = hit;
        for (self.pending[0..admitted]) |hit| try self.collectAdmitted(hit);
        self.pending_count = 0;
    }

    pub fn deinit(self: *FastTopK) void {
        self.releasePins();
        self.hits.deinit(self.alloc);
    }

    pub fn collect(self: *FastTopK, doc_id: u32, score: f32) !void {
        if (!try self.allows(doc_id)) return;
        const hit = scorer_mod.ScoredHit{ .doc_id = doc_id, .score = score };
        if (self.producers.present() or (if (self.tie_rank) |rank| rank.resolve_many != null else false)) {
            self.pending[self.pending_count] = hit;
            self.pending_count += 1;
            if (self.pending_count == self.pending.len) try self.flushPending();
            return;
        }
        try self.collectAdmitted(hit);
    }
    fn collectAdmitted(self: *FastTopK, hit: scorer_mod.ScoredHit) !void {
        self.total_count += 1;
        if (self.k == 0) return;
        if (self.minimum_competitive_score) |floor| if (hit.score < floor) return;
        var candidate = hit;
        if (self.after) |cursor| {
            if (self.after_hit == null) self.after_hit = .{ .doc_id = cursor.doc_id, .score = cursor.score };
            // Cursor score comparisons usually need no relocated identity at all.
            if (cursor.score == hit.score) {
                self.after_hit = try scorer_mod.prepareHit(self.alloc, self.after_hit.?, self.tie_rank);
                candidate = try scorer_mod.prepareHit(self.alloc, hit, self.tie_rank);
            }
            if (!scorer_mod.betterWithRank(self.after_hit.?, candidate, self.tie_rank)) return;
        }
        try scorer_mod.offerLazyTopKWithRank(self.alloc, &self.hits, self.k, candidate, self.tie_rank);
    }

    fn allows(self: *const FastTopK, doc_id: u32) !bool {
        if (self.doc_num_predicate) |predicate| if (!try predicate.allows(predicate.ptr, doc_id)) return false;
        if (self.filter_doc_bitmap) |bitmap| if (!bitmap.contains(doc_id)) return false;
        if (self.exclude_doc_bitmap) |bitmap| if (bitmap.contains(doc_id)) return false;
        if (self.filter_doc_nums_positive and !containsSortedU32(self.filter_doc_nums, doc_id)) return false;
        if (containsSortedU32(self.exclude_doc_nums, doc_id)) return false;
        return true;
    }

    fn finish(self: *FastTopK) ![]scorer_mod.ScoredHit {
        return self.alloc.dupe(scorer_mod.ScoredHit, try self.finishBorrowed());
    }

    fn finishBorrowed(self: *FastTopK) ![]const scorer_mod.ScoredHit {
        try self.flushPending();
        if (self.minimum_competitive_score == null and self.k > 0 and self.hits.items.len < self.k) self.pruned = false;
        try scorer_mod.prepareHits(self.alloc, self.hits.items, self.tie_rank);
        scorer_mod.sortScoredHitsWithRank(self.hits.items, self.tie_rank);
        return self.hits.items;
    }

    fn minCompetitiveScore(self: *const FastTopK) f32 {
        if (self.k == 0 or self.hits.items.len < self.k) return 0;
        return self.hits.items[0].score;
    }

    fn worstCompetitiveDocId(self: *const FastTopK) ?u32 {
        if (self.k == 0 or self.hits.items.len < self.k) return null;
        // Physical block boundaries cannot exclude equal-score logical ties.
        return if (self.tie_rank != null) std.math.maxInt(u32) else self.hits.items[0].doc_id;
    }
};

fn containsSortedU32(items: []const u32, value: u32) bool {
    return std.sort.binarySearch(u32, items, value, compareU32) != null;
}

fn compareU32(expected: u32, item: u32) std.math.Order {
    return std.math.order(expected, item);
}

// Flattening a match with multiple distinct terms changes its OR membership
// and the parent's minimum_should_match cardinality. Keep it as a child node.
fn singleAnalyzedTerm(tokens: []const analysis_mod.Token) bool {
    if (tokens.len == 0) return false;
    for (tokens[1..]) |token| if (!std.mem.eql(u8, tokens[0].term, token.term)) return false;
    return true;
}

fn appendSimpleTextTerms(alloc: Allocator, out: *std.ArrayListUnmanaged(SimpleTextTerm), query: SearchQuery) !bool {
    switch (query) {
        .term => |tq| {
            try out.append(alloc, .{ .field = tq.field, .term = tq.term, .boost = tq.boost });
            return true;
        },
        .match => |mq| {
            const analyzed = try QueryTextAnalysis.init(alloc, mq);
            defer analyzed.deinit(alloc);
            const tokens = analyzed.tokens;
            if (!singleAnalyzedTerm(tokens)) return false;

            for (tokens, 0..) |tok, i| {
                var duplicate = false;
                for (tokens[0..i]) |prev| {
                    if (std.mem.eql(u8, prev.term, tok.term)) {
                        duplicate = true;
                        break;
                    }
                }
                if (duplicate) continue;
                try out.append(alloc, .{
                    .field = mq.field,
                    .term = try alloc.dupe(u8, tok.term),
                    .boost = mq.boost,
                });
            }
            return true;
        },
        else => return false,
    }
}

fn simpleTermsField(terms: []const SimpleTextTerm, current: ?[]const u8) ?[]const u8 {
    var field = current;
    for (terms) |term| {
        if (field) |existing| {
            if (!std.mem.eql(u8, existing, term.field)) return null;
        } else {
            field = term.field;
        }
    }
    return field;
}

fn initFastTermStates(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    inv_reader: anytype,
    field: []const u8,
    terms: []const SimpleTextTerm,
    require_all_terms: bool,
    scoring_stats: ?distributed_stats_mod.TextFieldStats,
) !?[]FastTermState {
    var states = std.ArrayListUnmanaged(FastTermState).empty;
    var success = false;
    defer if (!success) {
        for (states.items) |*state| state.deinit();
        states.deinit(alloc);
    };
    const scoring_doc_count = if (scoring_stats) |stats| stats.global_doc_count else snap.scoringDocCount();

    // Reject impossible conjunctions before reading corpus-wide scoring metadata.
    // Retain lookups so accepted terms do not repeat dictionary navigation.
    const lookups = try alloc.alloc(?inverted.LookupResult, terms.len);
    defer alloc.free(lookups);
    for (terms, lookups) |term, *lookup| {
        lookup.* = try inv_reader.lookup(term.term);
        if (require_all_terms and lookup.* == null) return null;
    }
    const names = try alloc.alloc([]const u8, terms.len);
    defer alloc.free(names);
    const frequencies = try alloc.alloc(u32, terms.len);
    defer alloc.free(frequencies);
    var present: usize = 0;
    for (terms, lookups) |term, found| if (found != null) {
        names[present] = term.term;
        present += 1;
    };
    if (scoring_stats) |stats| {
        for (names[0..present], frequencies[0..present]) |name, *frequency| frequency.* = stats.termDocFreq(name) orelse return error.InvalidArgument;
    } else if (present != 0) try snap.termDocFreqs(alloc, field, names[0..present], frequencies[0..present]);
    var frequency_index: usize = 0;
    for (terms, lookups) |term, found| {
        const lookup_result = found orelse {
            if (require_all_terms) return null;
            continue;
        };
        const df = frequencies[frequency_index];
        frequency_index += 1;
        if (df == 0) {
            if (require_all_terms) return null;
            continue;
        }
        var iter = try lookup_result.iterator(alloc);
        // Simple boolean scoring uses frequency and norm only. Avoid walking
        // position varints just as the WAND scorer does for ranking-only term
        // queries.
        iter.decode_positions = false;
        var state = FastTermState{
            .iter = iter,
            .doc_freq = df,
            .idf = inverted.bm25Idf(scoring_doc_count, df),
            .boost = term.boost,
            .block_max = switch (lookup_result) {
                .postings => |postings| postings.block_max,
                .one_hit => null,
            },
            .chunk_size = switch (lookup_result) {
                .postings => |postings| postings.scoringChunkSize(),
                .one_hit => 0,
            },
        };
        states.append(alloc, state) catch |err| {
            state.deinit();
            return err;
        };
    }

    if (require_all_terms and states.items.len != terms.len) return null;
    const out = try states.toOwnedSlice(alloc);
    success = true;
    var initialized = false;
    defer if (!initialized) deinitFastTermStates(alloc, out);
    for (out) |*state| {
        try state.next();
        if (state.exhausted and require_all_terms) return null;
    }
    initialized = true;
    return out;
}

fn deinitFastTermStates(alloc: Allocator, states: []FastTermState) void {
    for (states) |*state| state.deinit();
    alloc.free(states);
}

fn scoreFastTerm(
    state: FastTermState,
    hit: inverted.PostingsIterator.Hit,
    global_doc_count: u32,
    avg_dl: f32,
    bm25_config: inverted.BM25Config,
) f32 {
    return inverted.bm25Score(hit.freq, hit.norm, global_doc_count, state.doc_freq, avg_dl, bm25_config) * state.boost;
}

fn isSegmentDocDeleted(seg: *const index_mod.SegmentEntry, doc_id: u32) bool {
    // The segment-scoring callers hold the shared deletion lock for the whole
    // postings walk, avoiding a lock/unlock for every candidate document.
    if (seg.shared.deleted) |deleted| return deleted.contains(doc_id);
    return false;
}

fn isProhibited(states: []FastTermState, doc_id: u32) !bool {
    for (states) |*state| {
        try state.advanceTo(doc_id);
        if (!state.exhausted and state.current.?.doc_id == doc_id) return true;
    }
    return false;
}

fn collectOptionalScores(
    states: []FastTermState,
    doc_id: u32,
    global_doc_count: u32,
    avg_dl: f32,
    bm25_config: inverted.BM25Config,
) !struct { count: u32, score: f32 } {
    var count: u32 = 0;
    var score: f32 = 0;
    for (states) |*state| {
        try state.advanceTo(doc_id);
        if (!state.exhausted and state.current.?.doc_id == doc_id) {
            count += 1;
            score += scoreFastTerm(state.*, state.current.?, global_doc_count, avg_dl, bm25_config);
        }
    }
    return .{ .count = count, .score = score };
}

/// Per-range state: segment plans can run out of document order, and parallel
/// workers may visit disjoint ranges of the same segment.
const CandidateGate = struct {
    remaining: ?[]const u32,
    end: u64,

    fn init(collector: *const FastTopK, end: u64) CandidateGate {
        return .{ .remaining = if (collector.filter_doc_nums_positive) collector.filter_doc_nums else null, .end = end };
    }

    fn listTarget(self: *CandidateGate, first: u32) ?u32 {
        if (first >= self.end) return null;
        var ids = self.remaining orelse return first;
        if (ids.len != 0 and ids[0] < first) {
            // Consecutive eligible hits cost one cursor step. Seek across a
            // long posting gap or directly to the start of a later range.
            ids = ids[1..];
            if (ids.len != 0 and ids[0] < first)
                ids = ids[std.sort.lowerBound(u32, ids, first, compareU32)..];
            self.remaining = ids;
        }
        return if (ids.len != 0 and ids[0] < self.end) ids[0] else null;
    }
};

fn collectFastShouldSegment(
    collector: *FastTopK,
    seg: *const index_mod.SegmentEntry,
    should_states: []FastTermState,
    must_not_states: []FastTermState,
    min_should: u32,
    doc_offset: u32,
    global_doc_count: u32,
    avg_dl: f32,
    bm25_config: inverted.BM25Config,
    boost: f32,
) !void {
    var gate = CandidateGate.init(collector, @as(u64, doc_offset) + seg.reader.doc_count);
    while (true) {
        var min_doc: ?u32 = null;
        for (should_states) |state| {
            if (state.exhausted) continue;
            const doc_id = state.current.?.doc_id;
            if (min_doc == null or doc_id < min_doc.?) min_doc = doc_id;
        }
        const doc_id = min_doc orelse break;
        const admitted64 = collector.nextAllowed(&gate, doc_offset + doc_id);
        if (admitted64 >= gate.end) break;
        const admitted: u32 = @intCast(admitted64);
        if (admitted > doc_offset + doc_id) {
            for (should_states) |*state| if (!state.exhausted) {
                try state.advanceTo(admitted - doc_offset);
            };
            continue;
        }

        var should_count: u32 = 0;
        var score: f32 = 0;
        for (should_states) |*state| {
            if (state.exhausted or state.current.?.doc_id != doc_id) continue;
            should_count += 1;
            score += scoreFastTerm(state.*, state.current.?, global_doc_count, avg_dl, bm25_config);
            try state.next();
        }

        if (should_count >= min_should and
            !isSegmentDocDeleted(seg, doc_id) and
            !(try isProhibited(must_not_states, doc_id)))
        {
            try collector.collect(doc_offset + doc_id, score * boost);
        }
    }
}

/// Scan common conjunction blocks using compact metadata only. Rejected
/// blocks never decode their postings payload; all term iterators are loaded
/// together only when their summed BM25 ceiling can enter the current top-k.
fn skipNonCompetitiveConjunctionBlocks(
    collector: *FastTopK,
    must_states: []FastTermState,
    current_doc: u32,
    doc_offset: u32,
    avg_dl: f32,
    bm25_config: inverted.BM25Config,
    boost: f32,
    diagnostics: ?*scorer_mod.SearchDiagnostics,
) !bool {
    const threshold = collector.minCompetitiveScore();
    const worst_doc_id = collector.worstCompetitiveDocId() orelse return false;
    if (threshold <= 0 or must_states.len == 0) return false;

    for (must_states) |*state| {
        if (!state.iter.doc_range_aligned) {
            return skipNonCompetitiveConjunctionPostingBlocks(
                collector,
                must_states,
                current_doc,
                doc_offset,
                avg_dl,
                bm25_config,
                boost,
                diagnostics,
            );
        }
    }

    var chunk_size: u32 = 0;
    for (must_states) |*state| {
        if (state.block_max == null or state.chunk_size == 0) return false;
        if (chunk_size == 0) chunk_size = state.chunk_size else if (state.chunk_size != chunk_size) return false;
        state.block_cursor = state.iter.currentBlockCursor() orelse return false;
    }

    var rejected_blocks: u64 = 0;
    var current_block = true;
    while (true) {
        // Sparse terms need not store metadata for every logical block. Seek
        // the metadata cursors to the next block present in every required
        // term; a block absent from one term cannot contain a conjunction.
        var candidate_chunk: u32 = 0;
        for (must_states) |state| candidate_chunk = @max(candidate_chunk, state.block_cursor.?.chunk_id);
        while (true) {
            var candidate_changed = false;
            for (must_states) |*state| {
                while (state.block_cursor.?.chunk_id < candidate_chunk) {
                    if (!try state.iter.advanceBlockCursor(&state.block_cursor.?)) {
                        state.block_cursor = null;
                        for (must_states) |*other| {
                            other.current = null;
                            other.exhausted = true;
                        }
                        collector.pruned = true;
                        if (diagnostics) |diag| diag.boolean_chunks_skipped +|= rejected_blocks;
                        return true;
                    }
                }
                if (state.block_cursor.?.chunk_id > candidate_chunk) {
                    candidate_chunk = state.block_cursor.?.chunk_id;
                    candidate_changed = true;
                }
            }
            if (!candidate_changed) break;
        }

        var bound: f32 = 0;
        for (must_states) |state| {
            const cursor = state.block_cursor.?;
            bound += state.iter.blockCursorImpactWithIdf(
                state.block_max.?,
                cursor,
                avg_dl,
                state.idf,
                bm25_config,
            ) * state.boost * boost;
        }
        // Within the current block, monotonic conjunction iteration proves
        // every remaining match is at or after current_doc. For later blocks,
        // the aligned logical block start is the conservative tie boundary.
        const earliest_candidate = if (current_block)
            @as(u64, doc_offset) + current_doc
        else
            @as(u64, doc_offset) + @as(u64, candidate_chunk) * chunk_size;
        const competitive = bound > threshold or
            (bound == threshold and earliest_candidate < worst_doc_id);
        if (competitive) {
            if (rejected_blocks == 0) return false;
            for (must_states) |*state| {
                state.current = try state.iter.loadBlockCursor(state.block_cursor.?);
                state.exhausted = state.current == null;
            }
            collector.pruned = true;
            if (diagnostics) |diag| diag.boolean_chunks_skipped +|= rejected_blocks;
            return true;
        }

        rejected_blocks +|= 1;
        current_block = false;
        for (must_states) |*state| {
            if (!try state.iter.advanceBlockCursor(&state.block_cursor.?)) {
                state.block_cursor = null;
                for (must_states) |*other| {
                    other.current = null;
                    other.exhausted = true;
                }
                collector.pruned = true;
                if (diagnostics) |diag| diag.boolean_chunks_skipped +|= rejected_blocks;
                return true;
            }
        }
    }
}

/// v28 posting-count blocks are not aligned by a shared logical chunk ID.
/// Intersect their conservative [min_doc,max_doc] ranges instead. Blocks whose
/// ranges cannot overlap are skipped without payload decode; overlapping block
/// ceilings can be summed exactly as in the v27 aligned path.
fn skipNonCompetitiveConjunctionPostingBlocks(
    collector: *FastTopK,
    must_states: []FastTermState,
    current_doc: u32,
    doc_offset: u32,
    avg_dl: f32,
    bm25_config: inverted.BM25Config,
    boost: f32,
    diagnostics: ?*scorer_mod.SearchDiagnostics,
) !bool {
    for (must_states) |*state| {
        if (state.block_max == null) return false;
        state.block_cursor = state.iter.currentBlockCursor() orelse return false;
    }

    var rejected_blocks: u64 = 0;
    while (true) {
        var overlap_start: u32 = 0;
        var overlap_end: u32 = std.math.maxInt(u32);
        for (must_states) |state| {
            const cursor = state.block_cursor.?;
            overlap_start = @max(overlap_start, cursor.min_doc);
            overlap_end = @min(overlap_end, cursor.max_doc);
        }

        if (overlap_start > overlap_end) {
            var advanced = false;
            for (must_states) |*state| {
                if (state.block_cursor.?.max_doc >= overlap_start) continue;
                rejected_blocks +|= 1;
                if (!try state.iter.advanceBlockCursor(&state.block_cursor.?)) {
                    for (must_states) |*other| {
                        other.current = null;
                        other.exhausted = true;
                    }
                    collector.pruned = true;
                    if (diagnostics) |diag| diag.boolean_chunks_skipped +|= rejected_blocks;
                    return true;
                }
                advanced = true;
            }
            if (!advanced) return error.InvalidData;
            continue;
        }

        var bound: f32 = 0;
        for (must_states) |state| {
            bound += state.iter.blockCursorImpactWithIdf(
                state.block_max.?,
                state.block_cursor.?,
                avg_dl,
                state.idf,
                bm25_config,
            ) * state.boost * boost;
        }
        const earliest_candidate = @as(u64, doc_offset) + @max(current_doc, overlap_start);
        const threshold = collector.minCompetitiveScore();
        const worst_doc_id = collector.worstCompetitiveDocId() orelse return false;
        const competitive = bound > threshold or
            (bound == threshold and earliest_candidate < worst_doc_id);
        if (competitive) {
            if (rejected_blocks == 0) return false;
            const target = @max(current_doc, overlap_start);
            for (must_states) |*state| {
                state.current = try state.iter.loadBlockCursor(state.block_cursor.?);
                state.exhausted = state.current == null;
                if (!state.exhausted) try state.advanceTo(target);
            }
            collector.pruned = true;
            if (diagnostics) |diag| diag.boolean_chunks_skipped +|= rejected_blocks;
            return true;
        }

        // No conjunction in the overlapping range can enter top-k. Advancing
        // every block that ends at the overlap boundary makes progress while
        // retaining longer blocks that may overlap a later range.
        for (must_states) |*state| {
            if (state.block_cursor.?.max_doc != overlap_end) continue;
            rejected_blocks +|= 1;
            if (!try state.iter.advanceBlockCursor(&state.block_cursor.?)) {
                for (must_states) |*other| {
                    other.current = null;
                    other.exhausted = true;
                }
                collector.pruned = true;
                if (diagnostics) |diag| diag.boolean_chunks_skipped +|= rejected_blocks;
                return true;
            }
        }
    }
}

fn collectFastMustSegment(
    collector: *FastTopK,
    seg: *const index_mod.SegmentEntry,
    must_states: []FastTermState,
    should_states: []FastTermState,
    must_not_states: []FastTermState,
    min_should: u32,
    doc_offset: u32,
    global_doc_count: u32,
    avg_dl: f32,
    bm25_config: inverted.BM25Config,
    boost: f32,
    allow_block_pruning: bool,
    diagnostics: ?*scorer_mod.SearchDiagnostics,
) !void {
    var lead_idx: usize = 0;
    for (must_states[1..], 1..) |state, i| {
        if (state.doc_freq < must_states[lead_idx].doc_freq) lead_idx = i;
    }

    var gate = CandidateGate.init(collector, @as(u64, doc_offset) + seg.reader.doc_count);
    while (!must_states[lead_idx].exhausted) {
        const admitted64 = collector.nextAllowed(&gate, doc_offset + must_states[lead_idx].current.?.doc_id);
        if (admitted64 >= gate.end) return;
        const admitted: u32 = @intCast(admitted64);
        if (admitted > doc_offset + must_states[lead_idx].current.?.doc_id) {
            try must_states[lead_idx].advanceTo(admitted - doc_offset);
            continue;
        }
        const target = must_states[lead_idx].current.?.doc_id;
        var next_target = target;
        for (must_states, 0..) |*state, i| {
            if (i == lead_idx) continue;
            try state.advanceTo(target);
            if (state.exhausted) return;
            next_target = @max(next_target, state.current.?.doc_id);
        }
        if (next_target > target) {
            // Alignment may land beyond the current eligible ID.
            try must_states[lead_idx].advanceTo(next_target);
            continue;
        }

        if (allow_block_pruning and try skipNonCompetitiveConjunctionBlocks(
            collector,
            must_states,
            target,
            doc_offset,
            avg_dl,
            bm25_config,
            boost,
            diagnostics,
        )) continue;

        var score: f32 = 0;
        for (must_states) |state| {
            score += scoreFastTerm(state, state.current.?, global_doc_count, avg_dl, bm25_config);
        }

        const optional = try collectOptionalScores(should_states, target, global_doc_count, avg_dl, bm25_config);
        score += optional.score;

        if (optional.count >= min_should and
            !isSegmentDocDeleted(seg, target) and
            !(try isProhibited(must_not_states, target)))
        {
            try collector.collect(doc_offset + target, score * boost);
        }

        try must_states[lead_idx].next();
    }
}

/// Feed bounded batches into membership before raising the global WAND cutoff.
/// A pending batch only delays the cutoff; it can never prune a competitive hit.
fn collectFilteredWandSegment(alloc: Allocator, seg: *const index_mod.SegmentEntry, inv_reader: anytype, terms: []const SimpleTextTerm, frequencies: []const u32, offset: u32, request: SearchRequest, collector: *FastTopK, gate: CandidateGate, doc_count: u32, avg_dl: f32, bound_table: ?*const inverted.BM25BoundTable) !void {
    var wand = scorer_mod.WANDScorer.init(alloc, collector.k, doc_count, avg_dl, request.bm25_config);
    defer wand.deinit();
    if (bound_table) |table| wand.setBoundTable(table);
    for (terms, frequencies) |term, frequency| {
        const lookup = (try inv_reader.lookup(term.term)) orelse continue;
        const iter = try lookup.iterator(alloc);
        try wand.addTerm(iter, frequency, switch (lookup) {
            .postings => |p| p.block_max,
            .one_hit => null,
        }, switch (lookup) {
            .postings => |p| p.scoringChunkSize(),
            .one_hit => 1024,
        }, offset);
    }
    const Collector = struct {
        base: *FastTopK,
        segment: *const index_mod.SegmentEntry,
        offset: u32,
        gate: CandidateGate,
        control: query_mod.ExecutionControl,
        pub fn checkActive(self: *@This()) !void {
            try self.control.check();
        }
        pub fn nextCandidate(self: *@This(), first: u32) u64 {
            return self.base.nextAllowed(&self.gate, first);
        }
        pub fn topKLimit(self: *@This()) u32 {
            return self.base.k;
        }
        pub fn minCompetitiveScore(self: *@This()) f32 {
            return self.base.minCompetitiveScore();
        }
        pub fn worstCompetitiveDocId(self: *@This()) ?u32 {
            return self.base.worstCompetitiveDocId();
        }
        pub fn markLowerBound(self: *@This()) void {
            self.base.pruned = true;
        }
        pub fn collect(self: *@This(), hit: scorer_mod.ScoredHit) !void {
            if (!isSegmentDocDeleted(self.segment, hit.doc_id - self.offset)) try self.base.collect(hit.doc_id, hit.score);
        }
    };
    var live: Collector = .{ .base = collector, .segment = seg, .offset = offset, .gate = gate, .control = request.control };
    seg.shared.lockDeletionShared();
    defer seg.shared.unlockDeletionShared();
    try wand.executeInto(&live);
    try collector.flushPending();
    if (request.diagnostics) |diag| {
        diag.segments_searched +|= 1;
        diag.addWand(&wand);
    }
}

/// Query-wide statistics and segment planning are shared with unfiltered WAND.
fn collectFilteredWandQuery(alloc: Allocator, snap: *const index_mod.IndexSnapshot, field: []const u8, terms: []const SimpleTextTerm, request: SearchRequest, collector: *FastTopK, doc_count: u32, avg_dl: f32, scoring_stats: ?distributed_stats_mod.TextFieldStats) !void {
    const names = try alloc.alloc([]const u8, terms.len);
    defer alloc.free(names);
    const frequencies = try alloc.alloc(u32, terms.len);
    defer alloc.free(frequencies);
    for (terms, names) |term, *name| name.* = term.term;
    if (scoring_stats) |stats| {
        for (names, frequencies) |name, *frequency| frequency.* = stats.termDocFreq(name) orelse return error.InvalidArgument;
    } else try snap.termDocFreqs(alloc, field, names, frequencies);
    const bound_table = try snap.bm25BoundTable(avg_dl, request.bm25_config);
    const plans = try snap.planTextSegments(alloc, field, names, frequencies, doc_count, avg_dl, request.bm25_config);
    defer alloc.free(plans);
    if (request.diagnostics) |diag| diag.segments_considered +|= @intCast(plans.len);
    for (plans) |plan| {
        // Publish the preceding batch before observing the global cutoff.
        try collector.flushPending();
        const threshold = collector.minCompetitiveScore();
        if (threshold > 0 and plan.score_upper_bound < threshold) {
            collector.pruned = true;
            if (request.diagnostics) |diag| diag.segments_pruned +|= 1;
            continue;
        }
        var gate = CandidateGate.init(collector, @as(u64, plan.doc_offset) + snap.segments[plan.segment_idx].reader.doc_count);
        if (gate.listTarget(plan.doc_offset) == null) continue;
        var selected_segment = try snap.leaseSegment(plan.segment_idx);
        defer selected_segment.deinit();
        const seg = selected_segment.entry;
        try collector.beginSegment(plan.doc_offset, seg.reader.doc_count);
        seg.beginAccess();
        defer seg.endAccess();
        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, field)) orelse continue;
        defer inv_reader.deinit();
        try collectFilteredWandSegment(alloc, seg, inv_reader, terms, frequencies, plan.doc_offset, request, collector, gate, doc_count, avg_dl, bound_table);
    }
}

fn executeSimpleTextBool(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    bq: BoolQuery,
    request: SearchRequest,
) !?SearchResult {
    return executeSimpleTextBoolWithProducers(alloc, snap, bq, request, .{});
}

fn executeSimpleTextBoolWithProducers(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    bq: BoolQuery,
    request: SearchRequest,
    producers: ProducerConstraints,
) !?SearchResult {
    if (request.aggregations.len != 0 or
        request.search_after != null)
    {
        return null;
    }

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const arena_alloc = arena.allocator();

    var must_terms = std.ArrayListUnmanaged(SimpleTextTerm).empty;
    var should_terms = std.ArrayListUnmanaged(SimpleTextTerm).empty;
    var must_not_terms = std.ArrayListUnmanaged(SimpleTextTerm).empty;

    for (bq.must) |sub_query| {
        if (!(try appendSimpleTextTerms(arena_alloc, &must_terms, sub_query))) return null;
    }
    for (bq.should) |sub_query| {
        if (!(try appendSimpleTextTerms(arena_alloc, &should_terms, sub_query))) return null;
    }
    for (bq.must_not) |sub_query| {
        if (!(try appendSimpleTextTerms(arena_alloc, &must_not_terms, sub_query))) return null;
    }

    if (must_terms.items.len == 0 and should_terms.items.len == 0) return null;

    var field: ?[]const u8 = null;
    if (must_terms.items.len > 0) field = simpleTermsField(must_terms.items, field) orelse return null;
    if (should_terms.items.len > 0) field = simpleTermsField(should_terms.items, field) orelse return null;
    if (must_not_terms.items.len > 0) field = simpleTermsField(must_not_terms.items, field) orelse return null;
    const text_field = field orelse return null;
    const live_doc_count = snap.liveDocCount();
    if (live_doc_count == 0) return .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
    var term_names: std.ArrayListUnmanaged([]const u8) = .empty;
    for ([_][]const SimpleTextTerm{ must_terms.items, should_terms.items, must_not_terms.items }) |terms| for (terms) |term| try term_names.append(arena_alloc, term.term);
    const scoring_stats = matchingFieldStats(request.distributed_text_stats, text_field, term_names.items);
    const scoring_doc_count = if (scoring_stats) |stats| stats.global_doc_count else snap.scoringDocCount();

    const effective_min_should: u32 = if (should_terms.items.len > 0 and
        bq.min_should == 0 and
        must_terms.items.len == 0 and
        !bq.pure_should_optional) 1 else bq.min_should;
    if (effective_min_should > should_terms.items.len) {
        return .{ .alloc = alloc, .hits = try alloc.alloc(ScoredHit, 0), .total_hits = 0 };
    }
    // Optional pure-should queries require a zero-score candidate baseline.
    // The all-hit path builds that baseline from the already-resolved positive
    // document constraint, avoiding a full-index scan when a filter supplied it.
    if (bq.pure_should_optional and must_terms.items.len == 0) return null;

    // A pure, minimum-one disjunction is exactly the query shape handled by
    // the production Block-Max WAND scorer. Unconstrained requests use the
    // snapshot helper; constrained requests use its shared segment scorer below.
    // Prohibited, minimum-N, and per-term-boosted shapes retain boolean iterators.
    if (must_terms.items.len == 0 and
        must_not_terms.items.len == 0 and
        effective_min_should == 1 and
        !requestHasDocNumConstraints(request) and !producers.present() and request.tie_rank == null)
    {
        var wand_compatible = true;
        for (should_terms.items) |term| {
            if (term.boost != 1.0) {
                wand_compatible = false;
                break;
            }
        }
        if (wand_compatible) {
            const terms = try arena_alloc.alloc([]const u8, should_terms.items.len);
            for (should_terms.items, 0..) |term, i| terms[i] = term.term;
            const results = if (scoring_stats) |stats|
                try snap.searchWithOverrideAndConfig(alloc, text_field, terms, effectiveK(request, snap), stats, request.bm25_config)
            else if (request.diagnostics) |diagnostics|
                try snap.searchWithConfigDiagnostics(alloc, text_field, terms, effectiveK(request, snap), request.bm25_config, diagnostics)
            else
                try snap.searchWithConfig(alloc, text_field, terms, effectiveK(request, snap), request.bm25_config);
            defer alloc.free(results.hits);
            if (bq.boost != 1.0) {
                for (results.hits) |*hit| hit.score *= bq.boost;
            }
            return try buildResult(alloc, snap, results.hits, results.total_count, results.total_relation, request);
        }
    }

    var collector = FastTopK{
        .tie_rank = request.tie_rank,
        .alloc = alloc,
        .k = effectiveK(request, snap),
        .producers = producers,
        .doc_num_predicate = request.doc_num_predicate,
        .filter_doc_bitmap = request.filter_doc_bitmap,
        .exclude_doc_bitmap = request.exclude_doc_bitmap,
        .filter_doc_nums = request.filter_doc_nums,
        .filter_doc_nums_positive = request.filter_doc_nums_positive,
        .exclude_doc_nums = request.exclude_doc_nums,
    };
    defer collector.deinit();

    const avg_dl = if (scoring_stats) |stats| stats.avgDocLen() else snap.textAvgDocLen(text_field);
    var allow_must_block_pruning = must_terms.items.len > 0 and
        should_terms.items.len == 0 and
        must_not_terms.items.len == 0 and
        bq.boost > 0;
    if (allow_must_block_pruning) {
        for (must_terms.items) |term| {
            if (term.boost <= 0) {
                allow_must_block_pruning = false;
                break;
            }
        }
    }
    var filtered_wand = must_terms.items.len == 0 and must_not_terms.items.len == 0 and effective_min_should == 1 and bq.boost == 1 and
        (producers.present() or requestHasDocNumConstraints(request) or request.tie_rank != null);
    for (should_terms.items) |term| if (term.boost != 1) {
        filtered_wand = false;
        break;
    };
    if (filtered_wand) {
        try collectFilteredWandQuery(alloc, snap, text_field, should_terms.items, request, &collector, scoring_doc_count, avg_dl, scoring_stats);
    } else {
        if (request.diagnostics) |diag| diag.segments_considered +|= @intCast(snap.segments.len);
        var doc_offset: u32 = 0;
        for (snap.segments, 0..) |_, segment_idx| {
            var selected_segment = try snap.leaseSegment(segment_idx);
            defer selected_segment.deinit();
            const seg = selected_segment.entry;
            const segment_doc_offset = doc_offset;
            doc_offset += seg.reader.doc_count;

            try collector.beginSegment(segment_doc_offset, seg.reader.doc_count);
            var inv_reader = (try seg.reader.invertedIndexScoped(alloc, text_field)) orelse continue;
            defer inv_reader.deinit();
            {
                const maybe_must_states = try initFastTermStates(alloc, snap, inv_reader, text_field, must_terms.items, true, scoring_stats);
                const must_states = maybe_must_states orelse continue;
                defer deinitFastTermStates(alloc, must_states);

                const maybe_should_states = try initFastTermStates(alloc, snap, inv_reader, text_field, should_terms.items, false, scoring_stats);
                var should_states: []FastTermState = &[_]FastTermState{};
                if (maybe_should_states) |states| should_states = states;
                defer if (maybe_should_states) |states| deinitFastTermStates(alloc, states);

                const maybe_must_not_states = try initFastTermStates(alloc, snap, inv_reader, text_field, must_not_terms.items, false, scoring_stats);
                var must_not_states: []FastTermState = &[_]FastTermState{};
                if (maybe_must_not_states) |states| must_not_states = states;
                defer if (maybe_must_not_states) |states| deinitFastTermStates(alloc, states);
                if (request.diagnostics) |diag| {
                    diag.segments_searched +|= 1;
                    diag.postings_iterators_opened +|= @intCast(must_states.len + should_states.len + must_not_states.len);
                }

                seg.shared.lockDeletionShared();
                defer seg.shared.unlockDeletionShared();
                if (must_terms.items.len > 0) {
                    try collectFastMustSegment(&collector, seg, must_states, should_states, must_not_states, effective_min_should, segment_doc_offset, scoring_doc_count, avg_dl, request.bm25_config, bq.boost, allow_must_block_pruning, request.diagnostics);
                } else if (should_states.len > 0) {
                    try collectFastShouldSegment(&collector, seg, should_states, must_not_states, effective_min_should, segment_doc_offset, scoring_doc_count, avg_dl, request.bm25_config, bq.boost);
                }
            }
        }
    }

    const scored = try collector.finish();
    defer alloc.free(scored);
    if (request.diagnostics) |diag| diag.boolean_candidates_scored +|= collector.total_count;
    return try buildResult(alloc, snap, scored, collector.total_count, if (collector.pruned) .gte else .exact, request);
}

/// Per-segment monotone scorer tree. Each clause owns only its current posting;
/// Boolean nodes retain current child hits instead of all-hit arrays/score maps.
const StreamingBoolNode = struct {
    const Hit = struct { doc: u32, score: f32 };
    kind: enum { none, all, term, boolean, bitmap, phrase } = .none,
    segment: *const index_mod.SegmentEntry,
    steps: usize = 0,
    group_optional: bool = false,
    term: ?FastTermState = null,
    prepared_term: ?struct { lookup: inverted.LookupResult, frequency: u32, idf: f32 } = null,
    term_started: bool = false,
    scorer: inverted.BM25TermScorer = undefined,
    legacy_norm: bool = false,
    positions: bool = false,
    positions_decoded: bool = false,
    segment_upper: f32 = std.math.inf(f32),
    summary: ?index_mod.IndexSnapshot.TextTermSummary = null,
    phrase_groups: []const []const *StreamingBoolNode = &.{},
    phrase_scored: bool = false,
    phrase_slop: u32 = 0,
    phrase_idf: f32 = 0,
    diagnostics: ?*SearchDiagnostics = null,
    average: f32 = 0,
    config: inverted.BM25Config = .{},
    bitmap: ?*const roaring.RoaringBitmap = null,
    pattern_pin: ?query_mod.PatternMembership.Pin = null,
    bitmap_local: bool = false,
    offset: u32 = 0,
    count: u32 = 0,
    must: []const *StreamingBoolNode = &.{},
    should: []const *StreamingBoolNode = &.{},
    must_not: []const *StreamingBoolNode = &.{},
    minimum: u32 = 0,
    pivots: []u32 = &.{},
    baseline: ?f32 = null,
    boost: f32 = 1,
    current: ?Hit = null,
    exhausted: bool = false,
    verified: ?bool = null,
    requires_positions: bool = false,

    fn check(self: *@This()) !void {
        if (self.steps % 256 == 0) if (self.segment.query_source) |source| try source.checkReadContext();
        self.steps +%= 1;
    }

    const PostingBound = struct { frequency: u32, norm: u32, last: u32 };
    /// Position decoding is unnecessary for these authenticated posting limits.
    fn postingBound(self: *@This(), first: u32) !PostingBound {
        const state = &self.term.?;
        const empty: PostingBound = .{ .frequency = 0, .norm = 0, .last = self.count - 1 };
        if (!self.term_started) return .{ .frequency = std.math.maxInt(u32), .norm = 0, .last = self.count - 1 };
        const posting = state.current orelse return empty;
        if (posting.doc_id > first) return .{ .frequency = 0, .norm = 0, .last = posting.doc_id - 1 };
        const unbounded: PostingBound = .{ .frequency = std.math.maxInt(u32), .norm = 0, .last = self.count - 1 };
        const blocks = state.block_max orelse return unbounded;
        var cursor = state.block_cursor orelse state.iter.currentBlockCursor() orelse return unbounded;
        while (cursor.max_doc < first) {
            try self.check();
            if (!try state.iter.advanceBlockCursor(&cursor)) return empty;
        }
        state.block_cursor = cursor;
        if (cursor.min_doc > first) return .{ .frequency = 0, .norm = 0, .last = cursor.min_doc - 1 };
        const limits = blocks.frequencyNormAtOrdinal(cursor.ordinal) orelse return unbounded;
        return .{ .frequency = limits.frequency, .norm = limits.norm, .last = @min(self.count - 1, cursor.max_doc) };
    }

    const Bound = struct { upper: f32, last: u32 };
    /// A ceiling valid through the earliest child block boundary. Unsupported
    /// signed subtrees disable pruning rather than borrowing another field's
    /// statistics. Addition follows the scorer's clause/group order.
    fn bound(self: *@This(), first: u32) anyerror!Bound {
        try self.check();
        var result: Bound = .{ .upper = std.math.inf(f32), .last = self.count - 1 };
        if (self.boost < 0) return result;
        switch (self.kind) {
            .none => result.upper = 0,
            .all => result.upper = 1,
            .bitmap => result.upper = self.boost,
            .phrase => {
                if (!self.phrase_scored) {
                    result.upper = self.boost;
                } else if (validStreamingBounds(self.config, self.average) and self.phrase_idf >= 0) {
                    var frequency: u32 = std.math.maxInt(u32);
                    var norm: u32 = 0;
                    for (self.phrase_groups, 0..) |group, i| {
                        // Scored exact phrases have one term per position.
                        const limit = try group[0].postingBound(first);
                        result.last = @min(result.last, limit.last);
                        if (limit.frequency == 0) frequency = 0;
                        if (i == 0) {
                            frequency = limit.frequency;
                            norm = limit.norm;
                        }
                    }
                    // Phrase frequency counts starts in the first term. Other
                    // terms bound presence/range only: stacked duplicate starts
                    // need not have distinct occurrences in every later term.
                    result.upper = if (frequency == 0) 0 else inverted.bm25ScoreWithIdf(frequency, norm, self.average, self.phrase_idf, self.config) * self.boost;
                }
            },
            .term => {
                const state = &self.term.?;
                if (state.idf < 0 or self.config.k1 < 0 or !std.math.isFinite(self.config.k1) or self.config.b < 0 or self.config.b > 1 or !std.math.isFinite(self.config.b) or !(self.average > 0)) return result;
                if (!self.term_started) return result;
                const posting = state.current orelse {
                    result.upper = 0;
                    return result;
                };
                if (posting.doc_id > first) return .{ .upper = 0, .last = posting.doc_id - 1 };
                const blocks = state.block_max orelse return result;
                var cursor = state.block_cursor orelse state.iter.currentBlockCursor() orelse return result;
                // Walk authenticated block metadata without decoding rejected
                // posting payloads. A later seek loads only the competitive block.
                while (cursor.max_doc < first) {
                    try self.check();
                    if (!try state.iter.advanceBlockCursor(&cursor)) {
                        result.upper = 0;
                        return result;
                    }
                }
                state.block_cursor = cursor;
                if (cursor.min_doc > first) return .{ .upper = 0, .last = cursor.min_doc - 1 };
                result.last = @min(result.last, cursor.max_doc);
                result.upper = state.iter.blockCursorImpactWithIdf(blocks, cursor, self.average, state.idf, self.config) * self.boost;
            },
            .boolean => {
                result.upper = self.baseline orelse 0;
                for (self.must) |child| {
                    const value = try child.bound(first);
                    result.upper += value.upper;
                    result.last = @min(result.last, value.last);
                }
                var optional: f32 = 0;
                for (self.should) |child| {
                    const value = try child.bound(first);
                    if (self.group_optional) optional += @max(0, value.upper) else result.upper += @max(0, value.upper);
                    result.last = @min(result.last, value.last);
                }
                if (self.group_optional) result.upper += optional;
                result.upper *= self.boost;
            },
        }
        // Cover legacy/precomputed BM25 and final multiplication rounding.
        if (std.math.isFinite(result.upper) and result.upper > 0) result.upper = std.math.nextAfter(f32, result.upper * 1.000001, std.math.inf(f32));
        return result;
    }

    fn segmentBound(self: *@This()) anyerror!f32 {
        try self.check();
        if (self.boost < 0) return std.math.inf(f32);
        var upper: f32 = switch (self.kind) {
            .none => 0,
            .all => 1,
            .bitmap => self.boost,
            .term, .phrase => self.segment_upper,
            .boolean => blk: {
                var sum: f32 = self.baseline orelse 0;
                for (self.must) |child| sum += try child.segmentBound();
                var optional: f32 = 0;
                for (self.should) |child| {
                    const value = @max(0, try child.segmentBound());
                    if (self.group_optional) optional += value else sum += value;
                }
                if (self.group_optional) sum += optional;
                break :blk sum * self.boost;
            },
        };
        if (!std.math.isFinite(upper)) return std.math.inf(f32);
        if (upper > 0) upper = std.math.nextAfter(f32, upper * 1.000001, std.math.inf(f32));
        return upper;
    }

    /// The approximation keeps only posting heads. Positions are unpacked only
    /// after every phrase position has a term at the same document. Alternative
    /// terms keep independent iterators, so repeated terms/positions are exact.
    fn phraseFrequency(self: *@This(), doc: u32) !u32 {
        if (self.diagnostics) |diagnostics| diagnostics.phrase_candidates_verified +|= 1;
        if (self.phrase_scored and self.phrase_groups.len == 2) {
            const first = self.phrase_groups[0][0];
            const second = self.phrase_groups[1][0];
            if (first.term.?.iter.canTakeDeferredPackedPositions() and second.term.?.iter.canTakeDeferredPackedPositions()) {
                const left = try first.term.?.iter.takeDeferredPackedPositions();
                const right = try second.term.?.iter.takeDeferredPackedPositions();
                first.positions_decoded = true;
                second.positions_decoded = true;
                if (self.diagnostics) |diagnostics| diagnostics.phrase_position_records_decoded +|= 2;
                return exactTwoTermPackedPhraseFrequency(left, right);
            }
        }
        for (self.phrase_groups) |group| for (group) |term| {
            if (term.current == null or term.current.?.doc != doc or term.positions_decoded) continue;
            term.term.?.current = try term.term.?.iter.decodeDeferredPositions();
            term.positions_decoded = true;
            if (self.diagnostics) |diagnostics| diagnostics.phrase_position_records_decoded +|= 1;
        };
        var frequency: u32 = 0;
        for (self.phrase_groups[0]) |first| {
            if (first.current == null or first.current.?.doc != doc) continue;
            for (first.term.?.current.?.positions) |start| {
                var matches = true;
                for (self.phrase_groups[1..], 1..) |group, offset| {
                    const expected = start +| @as(u32, @intCast(offset));
                    var found = false;
                    for (group) |term| {
                        if (term.current == null or term.current.?.doc != doc) continue;
                        if (query_mod.positionWithinSlopForScoring(term.term.?.current.?.positions, expected, self.phrase_slop)) {
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        matches = false;
                        break;
                    }
                }
                if (matches) {
                    if (!self.phrase_scored) return 1;
                    frequency +|= 1;
                }
            }
        }
        return frequency;
    }

    // Approximation is independent of verification. A selective sibling or
    // native bitmap can advance every positional head before any positions are read.
    fn shouldCandidate(self: *@This(), first: u32) anyerror!?u32 {
        var target = first;
        while (true) {
            var live: usize = 0;
            for (self.should) |child| if (try child.approximate(target)) |hit| {
                self.pivots[live] = hit.doc;
                live += 1;
            };
            const required = @max(self.minimum, 1);
            if (live < required) return null;
            var minimum = self.pivots[0];
            var maximum = minimum;
            for (self.pivots[1..live]) |doc| {
                minimum = @min(minimum, doc);
                maximum = @max(maximum, doc);
            }
            const pivot = if (required == 1) minimum else if (required == live) maximum else blk: {
                stable_sort.ids(u32, self.pivots[0..live]);
                break :blk self.pivots[required - 1];
            };
            if (minimum == pivot) return pivot;
            target = pivot;
        }
    }
    fn approximate(self: *@This(), first: u32) anyerror!?Hit {
        if (self.exhausted) return null;
        if (self.current) |hit| if (hit.doc >= first) return hit;
        self.verified = null;
        var target = first;
        while (target < self.count) {
            try self.check();
            const hit: ?Hit = switch (self.kind) {
                .none => null,
                .all => .{ .doc = target, .score = 1 },
                .bitmap => blk: {
                    var iterator = self.bitmap.?.iterator();
                    const origin = if (self.bitmap_local) 0 else self.offset;
                    const global = iterator.seekTo(origin + target) orelse break :blk null;
                    if (@as(u64, global) >= @as(u64, origin) + self.count) break :blk null;
                    break :blk .{ .doc = global - origin, .score = self.boost };
                },
                .term => blk: {
                    const state = &self.term.?;
                    if (!self.term_started) {
                        state.current = if (self.positions) try state.iter.advanceToDeferredPositions(target) else try state.iter.advanceTo(target);
                        state.exhausted = state.current == null;
                        self.term_started = true;
                    } else if (self.positions) {
                        if (!state.exhausted and state.current.?.doc_id < target) {
                            state.current = try state.iter.advanceToDeferredPositions(target);
                            state.exhausted = state.current == null;
                            self.positions_decoded = false;
                        }
                    } else try state.advanceTo(target);
                    state.block_cursor = null;
                    const posting = state.current orelse break :blk null;
                    const score = if (self.legacy_norm) inverted.bm25ScoreWithIdf(posting.freq, posting.norm, self.average, state.idf, self.config) else self.scorer.score(posting.freq, posting.norm);
                    break :blk .{ .doc = posting.doc_id, .score = score * self.boost };
                },
                .phrase, .boolean => blk: {
                    if (self.must.len != 0) {
                        var aligned = false;
                        while (!aligned) {
                            aligned = true;
                            for (self.must) |child| {
                                const candidate = (try child.approximate(target)) orelse break :blk null;
                                if (candidate.doc > target) {
                                    target = candidate.doc;
                                    aligned = false;
                                }
                            }
                        }
                    }
                    if (self.kind == .boolean and (self.minimum > 0 or (self.must.len == 0 and self.baseline == null))) {
                        const next = (try self.shouldCandidate(target)) orelse break :blk null;
                        if (next > target and self.must.len != 0) {
                            target = next;
                            continue;
                        }
                        target = next;
                    }
                    break :blk .{ .doc = target, .score = 0 };
                },
            };
            self.current = hit;
            self.exhausted = hit == null;
            return hit;
        }
        self.current = null;
        self.exhausted = true;
        return null;
    }
    fn verify(self: *@This()) anyerror!bool {
        if (self.verified) |matched| return matched;
        const hit = self.current orelse return false;
        self.verified = false;
        switch (self.kind) {
            .none => return false,
            .all, .bitmap, .term => {},
            .phrase => {
                const frequency = try self.phraseFrequency(hit.doc);
                if (frequency == 0) return false;
                const score = if (self.phrase_scored) inverted.bm25ScoreWithIdf(frequency, self.phrase_groups[0][0].term.?.current.?.norm, self.average, self.phrase_idf, self.config) else 1;
                self.current.?.score = score * self.boost;
                if (self.diagnostics) |diagnostics| diagnostics.phrase_matches_scored +|= 1;
            },
            .boolean => {
                // Cheap exact clauses can reject an approximation before any
                // positional verification. Score addition retains clause order.
                for (self.must) |child| if (!child.requires_positions and !try child.verify()) return false;
                for (self.must_not) |child| if (!child.requires_positions) {
                    if (try child.approximate(hit.doc)) |candidate| if (candidate.doc == hit.doc and try child.verify()) return false;
                };
                var score: f32 = self.baseline orelse 0;
                for (self.must) |child| {
                    if (!try child.verify()) return false;
                    score += child.current.?.score;
                }
                var matching: u32 = 0;
                var optional: f32 = 0;
                for (self.should) |child| if (try child.approximate(hit.doc)) |candidate| {
                    if (candidate.doc == hit.doc and try child.verify()) {
                        matching += 1;
                        if (self.group_optional) optional += child.current.?.score else score += child.current.?.score;
                    }
                };
                if (matching < self.minimum) return false;
                if (self.group_optional) score += optional;
                for (self.must_not) |child| if (child.requires_positions) {
                    if (try child.approximate(hit.doc)) |candidate| if (candidate.doc == hit.doc and try child.verify()) return false;
                };
                self.current.?.score = score * self.boost;
            },
        }
        self.verified = true;
        return true;
    }
    fn seek(self: *@This(), first: u32) anyerror!?Hit {
        var next = first;
        while (try self.approximate(next)) |hit| {
            if (try self.verify()) return self.current;
            if (hit.doc == std.math.maxInt(u32)) break;
            next = hit.doc + 1;
        }
        return null;
    }
};

/// The same whole-term matcher used by dictionary execution, exposed to
/// metadata planners. It owns its automaton and borrows only query syntax.
pub const TermPattern = struct {
    const Regex = @import("regex.zig");
    const Levenshtein = @import("levenshtein.zig").LevenshteinAutomaton;
    const Wildcard = @import("wildcard.zig");
    a: Allocator,
    budget: @import("../sql/memory_budget.zig"),
    allocation_failed: bool = false,
    filter: query_mod.Filter = .{ .match_none = {} },
    prefix: []const u8 = "",
    wildcard: ?Wildcard.SearchPlan = null,
    regex: ?Regex.RegexAutomaton = null,
    fuzzy: ?Levenshtein = null,
    impossible: bool = false,
    pub fn create(a: Allocator, query: SearchQuery) !*TermPattern {
        const self = try a.create(TermPattern);
        self.* = .{ .a = a, .budget = .{ .backing = a, .limit = 2 * 1024 * 1024 } };
        errdefer self.deinit();
        const bounded = self.allocator();
        self.filter = try searchQueryToFilterArena(bounded, query);
        switch (self.filter) {
            .prefix => |q| self.prefix = q.prefix,
            .wildcard => |q| {
                self.wildcard = try Wildcard.searchPlanAlloc(bounded, q.pattern);
                self.prefix = self.wildcard.?.literal_prefix;
            },
            .regexp => |q| self.regex = Regex.compile(bounded, q.pattern) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => {
                    self.impossible = true;
                    return self;
                },
            },
            .fuzzy => |q| {
                if (q.prefix_len > q.term.len) self.impossible = true else self.prefix = q.term[0..q.prefix_len];
                self.fuzzy = .{ .term = q.term, .max_distance = q.max_edits, .alloc = bounded };
            },
            else => return error.InvalidArgument,
        }
        return self;
    }
    pub fn field(self: *const TermPattern) []const u8 {
        return switch (self.filter) {
            inline .prefix, .wildcard, .regexp, .fuzzy => |q| q.field,
            else => unreachable,
        };
    }
    pub fn deinit(self: *TermPattern) void {
        if (self.wildcard) |*plan| plan.deinit(self.allocator());
        if (self.regex) |*regex| regex.deinit();
        if (self.fuzzy) |*fuzzy| fuzzy.deinit();
        std.debug.assert(self.budget.live == 0);
        self.a.destroy(self);
    }
    /// FST automata encode allocation failure as a dead state. Track that
    /// independently: a failed expansion must never become an absence proof.
    pub fn matches(self: *TermPattern, term: []const u8) !bool {
        if (self.allocation_failed) return error.OutOfMemory;
        if (self.impossible or !std.mem.startsWith(u8, term, self.prefix)) return false;
        const matched = switch (self.filter) {
            .prefix => true,
            .wildcard => |q| Wildcard.match(q.pattern, term),
            .regexp, .fuzzy => blk: {
                const automaton = if (self.regex) |*regex| regex.automaton() else self.fuzzy.?.automaton();
                var state = automaton.start();
                for (term) |byte| {
                    state = automaton.accept(state, byte);
                    if (!automaton.canMatch(state)) break :blk false;
                }
                break :blk automaton.isMatch(state);
            },
            else => unreachable,
        };
        if (self.allocation_failed) return error.OutOfMemory;
        return matched;
    }
    /// Return a viable prefix strictly after this term, skipping dead dictionary
    /// subtrees. null proves exhaustion; the caller owns the returned key.
    pub fn seekAfter(self: *TermPattern, a: Allocator, term: []const u8) !?[]u8 {
        if (self.allocation_failed) return error.OutOfMemory;
        if (self.impossible) return null;
        const automaton = if (self.regex) |*regex| regex.automaton() else if (self.fuzzy) |*fuzzy| fuzzy.automaton() else return error.InvalidArgument;
        const states = try a.alloc(usize, term.len + 1);
        defer a.free(states);
        states[0] = automaton.start();
        if (self.allocation_failed) return error.OutOfMemory;
        var length: usize = 0;
        while (length < term.len) : (length += 1) {
            states[length + 1] = try self.checkedAccept(automaton, states[length], term[length]);
            if (!automaton.canMatch(states[length + 1])) break;
        }
        if (length == term.len) {
            for (0..256) |byte| if (automaton.canMatch(try self.checkedAccept(automaton, states[length], @intCast(byte)))) {
                const next = try a.alloc(u8, length + 1);
                @memcpy(next[0..length], term);
                next[length] = @intCast(byte);
                return next;
            };
        } else length += 1;
        while (length != 0) {
            length -= 1;
            for (@as(usize, term[length]) + 1..256) |byte| if (automaton.canMatch(try self.checkedAccept(automaton, states[length], @intCast(byte)))) {
                const next = try a.alloc(u8, length + 1);
                @memcpy(next[0..length], term[0..length]);
                next[length] = @intCast(byte);
                return next;
            };
        }
        return null;
    }
    fn checkedAccept(self: *TermPattern, automaton: anytype, state: usize, byte: u8) !usize {
        const next = automaton.accept(state, byte);
        if (self.allocation_failed) return error.OutOfMemory;
        return next;
    }
    fn allocator(self: *TermPattern) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = allocate, .resize = resize, .remap = remap, .free = free } };
    }
    fn allocate(raw: *anyopaque, length: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *TermPattern = @ptrCast(@alignCast(raw));
        return self.budget.allocator().rawAlloc(length, alignment, ra) orelse {
            self.allocation_failed = true;
            return null;
        };
    }
    fn resize(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, length: usize, ra: usize) bool {
        return @as(*TermPattern, @ptrCast(@alignCast(raw))).budget.allocator().rawResize(bytes, alignment, length, ra);
    }
    fn remap(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, length: usize, ra: usize) ?[*]u8 {
        return @as(*TermPattern, @ptrCast(@alignCast(raw))).budget.allocator().rawRemap(bytes, alignment, length, ra);
    }
    fn free(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        @as(*TermPattern, @ptrCast(@alignCast(raw))).budget.allocator().rawFree(bytes, alignment, ra);
    }
};

test "external lake metadata navigation automaton seeks never skip matching byte terms" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var terms: std.ArrayList([]const u8) = .empty;
    const alphabet = [_]u8{ 0, 'a', 'b', 'c', 255 };
    try terms.append(arena.allocator(), "");
    for (alphabet) |x| {
        try terms.append(arena.allocator(), try arena.allocator().dupe(u8, &.{x}));
        for (alphabet) |y| {
            try terms.append(arena.allocator(), try arena.allocator().dupe(u8, &.{ x, y }));
            for (alphabet) |z| try terms.append(arena.allocator(), try arena.allocator().dupe(u8, &.{ x, y, z }));
        }
    }
    @import("../storage/sort_strings.zig").sort(terms.items);
    for ([_]SearchQuery{ .{ .regexp = .{ .field = "body", .pattern = "a.*b" } }, .{ .regexp = .{ .field = "body", .pattern = "(ab|bc)" } }, .{ .regexp = .{ .field = "body", .pattern = "[^a]*" } }, .{ .fuzzy = .{ .field = "body", .term = "ab", .max_edits = 1 } } }) |query| {
        const matcher = try TermPattern.create(a, query);
        defer matcher.deinit();
        for (terms.items, 0..) |term, i| {
            const seek = try matcher.seekAfter(a, term);
            defer if (seek) |key| a.free(key);
            if (seek) |key| try std.testing.expect(std.mem.order(u8, key, term) == .gt);
            for (terms.items[i + 1 ..]) |later| if (try matcher.matches(later)) {
                try std.testing.expect(seek != null);
                try std.testing.expect(std.mem.order(u8, later, seek.?) != .lt);
            };
        }
    }
}

test "external lake metadata navigation pattern allocation failures never prove absence" {
    const a = std.testing.allocator;
    for ([_]SearchQuery{ .{ .regexp = .{ .field = "body", .pattern = "ra[a-z]+" } }, .{ .fuzzy = .{ .field = "body", .term = "raze" } } }) |query| {
        var failure = std.testing.FailingAllocator.init(a, .{});
        const matcher = try TermPattern.create(failure.allocator(), query);
        defer matcher.deinit();
        failure.fail_index = failure.alloc_index;
        failure.resize_fail_index = failure.resize_index;
        try std.testing.expectError(error.OutOfMemory, matcher.matches("rare"));
    }
}

/// Metadata-only planning shares analysis and Boolean lowering with scoring.
/// It owns no segment inventory, payload decoder, or source lease.
pub const TextNavigationPlan = struct {
    pub const Statistics = struct {
        ptr: *anyopaque,
        count: u32,
        average: *const fn (*anyopaque, []const u8) f32,
        frequencies: *const fn (*anyopaque, Allocator, []const u8, []const []const u8, []u32) anyerror!void,
        /// null means incomplete expansion. An empty slice proves absence.
        patterns: ?*const fn (*anyopaque, Allocator, SearchQuery) anyerror!?[]const TermQuery = null,
        range_patterns: bool = false,
    };
    pub const Summaries = struct {
        ptr: *anyopaque,
        read: *const fn (*anyopaque, []const u8, []const u8, f32, inverted.BM25Config) anyerror!index_mod.IndexSnapshot.TextTermSummary,
        pattern: ?*const fn (*anyopaque, SearchQuery) anyerror!RangeBound = null,
        score: ?*const fn (*anyopaque, []const u8, []const u8, f32, inverted.BM25Config, f32, bool) anyerror!?f32 = null,
    };
    a: Allocator,
    arena: std.heap.ArenaAllocator,
    stats: StreamingBoolStats = undefined,
    root: *const LoweredText = undefined,
    constrained_root: *const LoweredText = undefined,
    query: SearchQuery,
    scoring_query: SearchQuery = undefined,
    scoring_root: *const LoweredText = undefined,
    scoring_constrained_root: *const LoweredText = undefined,
    membership: query_mod.Filter = undefined,
    config: inverted.BM25Config,

    pub fn create(a: Allocator, query: SearchQuery, source: Statistics, config: inverted.BM25Config) !?*TextNavigationPlan {
        return initialize(a, query, source, config, true);
    }
    /// Analysis, membership and scoring preparation do not require a finite
    /// routing bound. Baselines and physical ordering retain complete admission.
    pub fn prepare(a: Allocator, query: SearchQuery, source: Statistics, config: inverted.BM25Config) !?*TextNavigationPlan {
        return initialize(a, query, source, config, false);
    }
    fn initialize(a: Allocator, query: SearchQuery, source: Statistics, config: inverted.BM25Config, routed: bool) !?*TextNavigationPlan {
        if (!canStreamBool(query, 0)) return null;
        const self = try a.create(TextNavigationPlan);
        self.* = .{ .a = a, .arena = .init(a), .config = config, .query = query };
        errdefer self.deinit();
        const scratch = self.arena.allocator();
        self.stats = .{ .a = scratch, .metadata = source, .count = source.count };
        try self.stats.collect(query);
        var lowerer: LoweredText.Lowerer = .{ .a = scratch, .stats = &self.stats, .constrained = false };
        self.root = try lowerer.lower(query);
        lowerer.constrained = true;
        self.constrained_root = try lowerer.lower(query);
        if (routed and (!restricted(self.root, source.range_patterns) or !restricted(self.constrained_root, source.range_patterns))) {
            self.deinit();
            return null;
        }
        // Match the scorer's wrapper exactly: it affects legacy normalization
        // and f32 addition order even when membership is unchanged.
        const children = try scratch.alloc(SearchQuery, 1);
        children[0] = query;
        self.scoring_query = if (query == .bool_query) query else .{ .bool_query = .{ .should = children, .min_should = 1, .pure_should_optional = true } };
        lowerer.constrained = false;
        self.scoring_root = try lowerer.lower(self.scoring_query);
        lowerer.constrained = true;
        self.scoring_constrained_root = try lowerer.lower(self.scoring_query);
        try self.stats.load();
        self.membership = try searchQueryToFilterArena(scratch, query);
        return self;
    }
    pub fn deinit(self: *TextNavigationPlan) void {
        const a = self.a;
        self.arena.deinit();
        a.destroy(self);
    }
    /// Read immutable prepared global frequencies without metadata I/O. Serving
    /// windows use this after preparation; unknown terms must never fall back
    /// to a window-local DF and silently change scores.
    pub fn preparedFrequencies(self: *const TextNavigationPlan, field: []const u8, terms: []const []const u8, out: []u32) !void {
        if (terms.len != out.len) return error.InvalidArgument;
        const prepared = self.stats.fields.get(field) orelse return error.UnpreparedTextTerm;
        for (terms, out) |term, *value| value.* = (prepared.frequencies.get(term) orelse return error.UnpreparedTextTerm).value;
    }
    // Only borrow lowered syntax when the actual scorer query is identical.
    // Predicate wrapping or other semantic changes keep ordinary lowering.
    fn sameQuery(l: SearchQuery, r: SearchQuery) bool {
        if (std.meta.activeTag(l) != std.meta.activeTag(r)) return false;
        return switch (l) {
            .bool_query => |left| blk: {
                const right = r.bool_query;
                if (left.min_should != right.min_should or left.pure_should_optional != right.pure_should_optional or left.boost != right.boost) break :blk false;
                for ([_][]const SearchQuery{ left.must, left.should, left.must_not }, [_][]const SearchQuery{ right.must, right.should, right.must_not }) |ls, rs| {
                    if (ls.len != rs.len) break :blk false;
                    for (ls, rs) |lc, rc| if (!sameQuery(lc, rc)) break :blk false;
                }
                break :blk true;
            },
            inline .term, .match, .phrase, .term_phrase, .multi_phrase, .prefix, .wildcard, .regexp, .fuzzy => |value, tag| std.meta.eql(value, @field(r, @tagName(tag))),
            .match_none, .match_all => true,
            else => false,
        };
    }
    fn scoringRoot(self: *const TextNavigationPlan, query: SearchQuery, constrained: bool) ?*const LoweredText {
        if (!sameQuery(query, self.scoring_query)) return null;
        return if (constrained) self.scoring_constrained_root else self.scoring_root;
    }
    // A baseline can match documents absent from every positive term.
    fn restricted(node: *const LoweredText, range_patterns: bool) bool {
        switch (node.kind) {
            .all, .bitmap => return false,
            .filter => return node.pattern_terms != null or range_patterns,
            .none, .term, .phrase => return true,
            .boolean => {
                for (node.must) |child| if (restricted(child, range_patterns)) return true;
                if (node.baseline != null or node.minimum == 0) return false;
                var unrestricted: usize = 0;
                for (node.should) |child| unrestricted += @intFromBool(!restricted(child, range_patterns));
                return unrestricted < node.minimum;
            },
        }
    }
    pub const RangeBound = struct { upper: f32, possible: bool, exact: bool = false };
    /// Exact membership counts for a single positive term (including one-token
    /// analyzed matches and equivalent wrappers). The caller proves that no
    /// private visibility mask, residual predicate, or accepted overlay applies.
    pub fn exactMetadataCount(self: *const TextNavigationPlan) ?u32 {
        var node = self.root;
        while (true) switch (node.kind) {
            .none => return 0,
            .term => {
                const term = node.term.?;
                return (self.stats.fields.get(term.field) orelse return null).frequencies.get(term.term).?.value;
            },
            .boolean => {
                if (node.must_not.len != 0) return null;
                if (node.must.len == 1 and node.should.len == 0 and node.minimum == 0) node = node.must[0] else if (node.must.len == 0 and node.should.len == 1 and node.minimum == 1) node = node.should[0] else return null;
            },
            else => return null,
        };
    }
    /// Conservative membership ceiling for optional driver costing, never an
    /// exact count or a pruning proof. Exclusions cannot increase cardinality.
    pub fn candidateUpperBound(self: *const TextNavigationPlan) u32 {
        return self.nodeCandidateUpperBound(self.root);
    }
    fn nodeCandidateUpperBound(self: *const TextNavigationPlan, node: *const LoweredText) u32 {
        const count = self.stats.count;
        return switch (node.kind) {
            .none => 0,
            .all, .bitmap => count,
            .term => blk: {
                const term = node.term.?;
                const field = self.stats.fields.get(term.field) orelse break :blk count;
                break :blk @min(count, (field.frequencies.get(term.term) orelse break :blk count).value);
            },
            .filter => blk: {
                const terms = node.pattern_terms orelse break :blk count;
                var sum: u64 = 0;
                for (terms) |term| {
                    const field = self.stats.fields.get(term.field) orelse break :blk count;
                    sum +|= (field.frequencies.get(term.term) orelse break :blk count).value;
                }
                break :blk @intCast(@min(count, sum));
            },
            .phrase => blk: {
                if (node.groups.len == 0) break :blk 0;
                var upper = count;
                // Every phrase position requires one alternative. Union
                // ceilings within a position, then intersect across positions.
                // Missing statistics remain unknown, never an exclusion proof.
                for (node.groups) |group| {
                    var sum: u64 = 0;
                    for (group) |term| {
                        const field = self.stats.fields.get(node.field) orelse {
                            sum = count;
                            break;
                        };
                        sum +|= if (field.frequencies.get(term)) |frequency| frequency.value else count;
                    }
                    upper = @min(upper, @as(u32, @intCast(@min(count, sum))));
                }
                break :blk upper;
            },
            .boolean => blk: {
                var upper = count;
                for (node.must) |child| upper = @min(upper, self.nodeCandidateUpperBound(child));
                if (node.minimum != 0) {
                    if (node.minimum > node.should.len) break :blk 0;
                    var sum: u64 = 0;
                    for (node.should) |child| sum +|= self.nodeCandidateUpperBound(child);
                    upper = @min(upper, @as(u32, @intCast(@min(count, sum / node.minimum))));
                }
                break :blk upper;
            },
        };
    }
    pub fn bound(self: *const TextNavigationPlan, source: Summaries) !f32 {
        return (try self.rangeBound(source)).upper;
    }
    pub fn rangeBound(self: *const TextNavigationPlan, source: Summaries) !RangeBound {
        // Native membership can change boosted-term lowering and f32 addition
        // order. Cover both canonical paths before the physical mask is known.
        const plain = try self.nodeBound(self.root, source);
        const constrained = try self.nodeBound(self.constrained_root, source);
        return .{ .upper = @max(plain.upper, constrained.upper), .possible = plain.possible or constrained.possible, .exact = plain.exact and constrained.exact };
    }
    fn nodeBound(self: *const TextNavigationPlan, node: *const LoweredText, source: Summaries) anyerror!RangeBound {
        var upper: f32 = 0;
        var possible = true;
        var exact = true;
        switch (node.kind) {
            .none => possible = false,
            .all, .bitmap => return .{ .upper = if (node.boost >= 0 and std.math.isFinite(node.boost)) node.boost else std.math.inf(f32), .possible = true, .exact = node.boost >= 0 and std.math.isFinite(node.boost) },
            .filter => {
                const terms = node.pattern_terms orelse {
                    if (source.pattern) |pattern| return pattern(source.ptr, node.pattern_query.?);
                    return .{ .upper = if (node.boost >= 0 and std.math.isFinite(node.boost)) node.boost else std.math.inf(f32), .possible = true, .exact = node.boost >= 0 and std.math.isFinite(node.boost) };
                };
                possible = false;
                for (terms) |term| {
                    const summary = try source.read(source.ptr, term.field, term.term, 1, self.config);
                    possible = possible or summary.frequency != 0;
                }
                // Patterns score once per document, regardless of the number
                // of expanded terms. Expansions are admission proofs only.
                upper = node.boost;
            },
            .term => {
                exact = false;
                const term = node.term.?;
                const stats = try @constCast(&self.stats).get(term.field, term.term);
                const summary = try source.read(source.ptr, term.field, term.term, stats.average, self.config);
                possible = summary.frequency != 0;
                if (possible) upper = summary.tf_upper * inverted.bm25Idf(self.stats.count, @min(self.stats.count, stats.frequency)) * term.boost;
                if (possible) if (source.score) |score| if (try score(source.ptr, term.field, term.term, stats.average, self.config, inverted.bm25Idf(self.stats.count, @min(self.stats.count, stats.frequency)), node.legacy_norm)) |ceiling| {
                    upper = ceiling * term.boost;
                    exact = true;
                };
                if (term.boost < 0 or !std.math.isFinite(term.boost)) upper = std.math.inf(f32);
            },
            .phrase => {
                // Exact phrase frequency cannot exceed first-position TF.
                // Every position needs at least one present alternative.
                exact = !node.scored;
                var idf: f32 = 0;
                var first: ?index_mod.IndexSnapshot.TextTermSummary = null;
                for (node.groups, 0..) |group, i| {
                    var present = false;
                    for (group) |term| {
                        const stats = try @constCast(&self.stats).get(node.field, term);
                        const summary = try source.read(source.ptr, node.field, term, stats.average, self.config);
                        present = present or summary.frequency != 0;
                        if (i == 0 and first == null) first = summary;
                        idf += inverted.bm25Idf(self.stats.count, @min(self.stats.count, stats.frequency));
                    }
                    possible = possible and present;
                }
                possible = possible and node.groups.len != 0;
                upper = if (!node.scored) node.boost else if (first) |summary| summary.tf_upper * idf * node.boost else 0;
                if (possible and node.scored) if (source.score) |score| {
                    const term = node.groups[0][0];
                    const stats = try @constCast(&self.stats).get(node.field, term);
                    if (try score(source.ptr, node.field, term, stats.average, self.config, idf, true)) |ceiling| {
                        upper = ceiling * node.boost;
                        exact = true;
                    }
                };
            },
            .boolean => {
                // Negative-only Boolean children score their canonical baseline.
                // A positive sibling may route the parent, so this contribution
                // must survive metadata lowering as well as posting scoring.
                upper = node.baseline orelse 0;
                for (node.must) |child| {
                    const value = try self.nodeBound(child, source);
                    possible = possible and value.possible;
                    exact = exact and value.exact;
                    upper += value.upper;
                }
                var optional: f32 = 0;
                var present: usize = 0;
                for (node.should) |child| {
                    const value = try self.nodeBound(child, source);
                    present += @intFromBool(value.possible);
                    exact = exact and value.exact;
                    const score = @max(0, value.upper);
                    if (node.group_optional) optional += score else upper += score;
                }
                possible = possible and present >= node.minimum and (node.must.len != 0 or present != 0 or node.baseline != null);
                if (node.group_optional) upper += optional;
                upper *= node.boost;
            },
        }
        if (!possible) return .{ .upper = 0, .possible = false, .exact = true };
        if (node.boost < 0 or !std.math.isFinite(upper)) return .{ .upper = std.math.inf(f32), .possible = true };
        return .{ .upper = if (upper > 0 and !exact) std.math.nextAfter(f32, upper * 1.000001, std.math.inf(f32)) else upper, .possible = true, .exact = exact };
    }
};

const StreamingBoolStats = struct {
    const Frequency = struct { value: u32 = 0, local: bool = false, candidates: ?[]const index_mod.IndexSnapshot.TextCandidate = null };
    const Field = struct { average: f32, frequencies: std.StringHashMapUnmanaged(Frequency) = .empty };
    a: Allocator,
    snap: ?*const index_mod.IndexSnapshot = null,
    metadata: ?TextNavigationPlan.Statistics = null,
    preparation: ?*const TextNavigationPlan = null,
    count: u32,
    fields: std.StringHashMapUnmanaged(Field) = .empty,
    overrides: []const distributed_stats_mod.TextFieldStats = &.{},
    sealed: bool = false,
    lowered: ?*const LoweredText = null,
    pattern_expansions: std.ArrayListUnmanaged(struct { query: SearchQuery, terms: ?[]const TermQuery }) = .empty,
    analyses: std.ArrayListUnmanaged(struct { text: []const u8, analyzer: *const analysis_mod.Analyzer, tokens: []const analysis_mod.Token }) = .empty,
    phrases: std.ArrayListUnmanaged(struct { field: []const u8, text: []const u8, analyzer: *const analysis_mod.Analyzer, filter: ?query_mod.Filter }) = .empty,
    fn patternTerms(self: *@This(), query: SearchQuery) !?[]const TermQuery {
        for (self.pattern_expansions.items) |entry| if (TextNavigationPlan.sameQuery(entry.query, query)) return entry.terms;
        const source = self.metadata orelse return null;
        const expand = source.patterns orelse return null;
        const terms = try expand(source.ptr, self.a, query);
        try self.pattern_expansions.append(self.a, .{ .query = query, .terms = terms });
        return terms;
    }
    fn analyzed(self: *@This(), text: []const u8, analyzer: *const analysis_mod.Analyzer) ![]const analysis_mod.Token {
        if (self.preparation) |prepared| for (prepared.stats.analyses.items) |entry| if (entry.analyzer == analyzer and std.mem.eql(u8, entry.text, text)) return entry.tokens;
        for (self.analyses.items) |entry| if (entry.analyzer == analyzer and std.mem.eql(u8, entry.text, text)) return entry.tokens;
        if (self.sealed) return error.InvalidArgument;
        const tokens = try analyzer.analyze(self.a, text);
        try self.analyses.append(self.a, .{ .text = text, .analyzer = analyzer, .tokens = tokens });
        return tokens;
    }
    fn phraseFilter(self: *@This(), q: PhraseQuery) !?query_mod.Filter {
        const analyzer = q.analyzer orelse &analysis_mod.default_analyzer;
        if (self.preparation) |prepared| for (prepared.stats.phrases.items) |entry| if (entry.analyzer == analyzer and std.mem.eql(u8, entry.field, q.field) and std.mem.eql(u8, entry.text, q.text)) return entry.filter;
        for (self.phrases.items) |entry| if (entry.analyzer == analyzer and std.mem.eql(u8, entry.field, q.field) and std.mem.eql(u8, entry.text, q.text)) return entry.filter;
        if (self.sealed) return error.InvalidArgument;
        const filter = try buildPhraseFilterFromTokens(self.a, q.field, q.analyzed_tokens orelse try self.analyzed(q.text, analyzer), 0, false);
        try self.phrases.append(self.a, .{ .field = q.field, .text = q.text, .analyzer = analyzer, .filter = filter });
        return filter;
    }
    fn add(self: *@This(), field: []const u8, term: []const u8, local: bool) !void {
        const entry = try self.fields.getOrPut(self.a, field);
        if (!entry.found_existing) entry.value_ptr.* = .{ .average = if (self.metadata) |source| source.average(source.ptr, field) else self.snap.?.textAvgDocLen(field) };
        const value = try entry.value_ptr.frequencies.getOrPut(self.a, term);
        if (!value.found_existing) {
            value.key_ptr.* = try self.a.dupe(u8, term);
            value.value_ptr.* = .{};
        }
        value.value_ptr.local = value.value_ptr.local or local;
    }
    fn collect(self: *@This(), query: SearchQuery) anyerror!void {
        switch (query) {
            .term => |t| try self.add(t.field, t.term, matchingFieldStats(self.overrides, t.field, &.{t.term}) == null),
            .match => |m| {
                const analyzer = m.analyzer orelse &analysis_mod.default_analyzer;
                const tokens = m.analyzed_tokens orelse try self.analyzed(m.text, analyzer);
                const names = try self.a.alloc([]const u8, tokens.len);
                for (tokens, names) |token, *name| name.* = token.term;
                const local = matchingFieldStats(self.overrides, m.field, names) == null;
                for (tokens) |token| try self.add(m.field, token.term, local);
            },
            .phrase => |q| {
                const filter = (try self.phraseFilter(q)) orelse return;
                switch (filter) {
                    .phrase => |pf| for (pf.terms) |term| {
                        try self.add(q.field, term, self.overrides.len == 0 and pf.slop == 0);
                    },
                    .multi_phrase => |pf| for (pf.term_alternatives) |group| {
                        for (group) |term| try self.add(q.field, term, false);
                    },
                    else => unreachable,
                }
            },
            .term_phrase => |q| for (q.terms) |term| {
                try self.add(q.field, term, self.overrides.len == 0);
            },
            .multi_phrase => |q| for (q.terms) |group| {
                for (group) |term| try self.add(q.field, term, false);
            },
            .bool_query => |b| for ([_][]const SearchQuery{ b.must, b.should, b.must_not }) |children| {
                for (children) |child| try self.collect(child);
            },
            else => {},
        }
    }
    fn load(self: *@This()) !void {
        defer self.sealed = true;
        var fields = self.fields.iterator();
        while (fields.next()) |field| {
            const frequencies = &field.value_ptr.frequencies;
            if (self.metadata) |source| {
                const names = try self.a.alloc([]const u8, frequencies.count());
                const values = try self.a.alloc(u32, names.len);
                var keys = frequencies.keyIterator();
                for (names) |*name| name.* = keys.next().?.*;
                try source.frequencies(source.ptr, self.a, field.key_ptr.*, names, values);
                for (names, values) |name, value| frequencies.getPtr(name).?.value = value;
                continue;
            }
            // A publication-wide frontier already selected this bounded native
            // window. Re-enumerating the global term directory per window would
            // turn sparse metadata planning into quadratic archive work.
            if (self.preparation == null) {
                if (self.snap.?.text_statistics) |reader| if (reader.prepare) |prepare| {
                    const requested = try self.a.alloc([]const u8, frequencies.count());
                    var keys = frequencies.keyIterator();
                    for (requested) |*key| key.* = keys.next().?.*;
                    try prepare(reader.ptr, self.a, field.key_ptr.*, requested);
                };
                if (self.snap.?.text_statistics) |reader| if (reader.candidates) |candidate_reader| {
                    var terms = frequencies.iterator();
                    while (terms.next()) |entry| entry.value_ptr.candidates = try candidate_reader(reader.ptr, self.a, field.key_ptr.*, entry.key_ptr.*);
                };
            }
            var count: usize = 0;
            var entries = frequencies.iterator();
            while (entries.next()) |entry| if (entry.value_ptr.local) {
                count += 1;
            };
            if (count == 0) continue;
            const names = try self.a.alloc([]const u8, count);
            const values = try self.a.alloc(u32, names.len);
            entries = frequencies.iterator();
            var i: usize = 0;
            while (entries.next()) |entry| if (entry.value_ptr.local) {
                names[i] = entry.key_ptr.*;
                i += 1;
            };
            if (self.preparation) |prepared| {
                const prepared_field = prepared.stats.fields.get(field.key_ptr.*) orelse return error.InvalidArgument;
                for (names, values) |name, *value| value.* = (prepared_field.frequencies.get(name) orelse return error.InvalidArgument).value;
            } else try self.snap.?.termDocFreqs(self.a, field.key_ptr.*, names, values);
            for (names, values) |name, value| frequencies.getPtr(name).?.value = value;
        }
    }
    fn get(self: *@This(), field: []const u8, term: []const u8) !struct { frequency: u32, known: bool, average: f32 } {
        const value = self.fields.get(field) orelse return error.InvalidArgument;
        const frequency = value.frequencies.get(term) orelse return error.InvalidArgument;
        return .{ .frequency = frequency.value, .known = frequency.local, .average = value.average };
    }
    fn average(self: *@This(), field: []const u8) !f32 {
        return (self.fields.get(field) orelse return error.InvalidArgument).average;
    }
};

/// Request-owned immutable syntax. Segment binders only attach scoring constants,
/// authenticated lookups and private iterator state; analysis and grouping never
/// run on a metadata/scoring lane.
const LoweredText = struct {
    kind: enum { none, all, term, bitmap, boolean, phrase, filter } = .none,
    filter: ?query_mod.Filter = null,
    pattern_terms: ?[]const TermQuery = null,
    pattern_query: ?SearchQuery = null,
    term: ?TermQuery = null,
    bitmap: ?*const roaring.RoaringBitmap = null,
    must: []const *const LoweredText = &.{},
    should: []const *const LoweredText = &.{},
    must_not: []const *const LoweredText = &.{},
    minimum: u32 = 0,
    baseline: ?f32 = null,
    group_optional: bool = false,
    boost: f32 = 1,
    legacy_norm: bool = false,
    force_local: bool = false,
    override: ?distributed_stats_mod.TextFieldStats = null,
    field: []const u8 = "",
    groups: []const []const []const u8 = &.{},
    slop: u32 = 0,
    scored: bool = false,

    const Candidate = index_mod.IndexSnapshot.TextCandidate;
    /// null denotes unknown membership. Only positive necessary clauses may
    /// narrow candidates; prohibitions and optional clauses cannot drop a segment.
    fn mergeCandidates(a: Allocator, left: ?[]const Candidate, right: ?[]const Candidate, intersection: bool) !?[]const Candidate {
        if (left == null or right == null) return if (intersection) left orelse right else null;
        const capacity = if (intersection) @min(left.?.len, right.?.len) else @min(4096, left.?.len + right.?.len);
        const out = try a.alloc(Candidate, capacity);
        var i: usize = 0;
        var j: usize = 0;
        var count: usize = 0;
        while (i < left.?.len or j < right.?.len) {
            const order: std.math.Order = if (i == left.?.len) .gt else if (j == right.?.len) .lt else std.math.order(left.?[i].segment_idx, right.?[j].segment_idx);
            if (order == .eq or !intersection) {
                if (count == out.len) {
                    a.free(out);
                    return null;
                }
                out[count] = if (order == .gt) right.?[j] else left.?[i];
                count += 1;
            }
            if (order != .gt) i += 1;
            if (order != .lt) j += 1;
        }
        return out[0..count];
    }
    fn termCandidates(stats: *StreamingBoolStats, field: []const u8, term: []const u8) !?[]const Candidate {
        const entry = (stats.fields.get(field) orelse return error.InvalidArgument).frequencies.get(term) orelse return error.InvalidArgument;
        if (entry.local and entry.value == 0) return &.{};
        return entry.candidates;
    }
    fn candidateSegments(self: *const LoweredText, a: Allocator, stats: *StreamingBoolStats) anyerror!?[]const Candidate {
        switch (self.kind) {
            .none => return &.{},
            .term => return termCandidates(stats, self.term.?.field, self.term.?.term),
            .phrase => {
                var required: ?[]const Candidate = null;
                for (self.groups) |group| {
                    var alternatives: ?[]const Candidate = &.{};
                    for (group) |term| alternatives = try mergeCandidates(a, alternatives, try termCandidates(stats, self.field, term), false);
                    required = try mergeCandidates(a, required, alternatives, true);
                }
                return required;
            },
            .boolean => {
                if (self.minimum > self.should.len) return &.{};
                var required: ?[]const Candidate = null;
                for (self.must) |child| required = try mergeCandidates(a, required, try child.candidateSegments(a, stats), true);
                if (self.minimum != 0) {
                    var alternatives: ?[]const Candidate = &.{};
                    for (self.should) |child| alternatives = try mergeCandidates(a, alternatives, try child.candidateSegments(a, stats), false);
                    required = try mergeCandidates(a, required, alternatives, true);
                }
                return required;
            },
            .all, .bitmap, .filter => return null,
        }
    }

    const Lowerer = struct {
        a: Allocator,
        stats: *StreamingBoolStats,
        constrained: bool,
        fn node(self: *@This(), value: LoweredText) !*const LoweredText {
            const result = try self.a.create(LoweredText);
            result.* = value;
            return result;
        }
        fn terms(self: *@This(), input: []const SimpleTextTerm, legacy: bool) ![]const *const LoweredText {
            const out = try self.a.alloc(*const LoweredText, input.len);
            for (input, out) |term, *result| result.* = try self.node(.{ .kind = .term, .term = .{ .field = term.field, .term = term.term, .boost = term.boost }, .legacy_norm = legacy });
            return out;
        }
        fn appendSimple(self: *@This(), out: *std.ArrayListUnmanaged(SimpleTextTerm), query: SearchQuery) !bool {
            switch (query) {
                .term => |t| try out.append(self.a, .{ .field = t.field, .term = t.term, .boost = t.boost }),
                .match => |m| {
                    const tokens = m.analyzed_tokens orelse try self.stats.analyzed(m.text, m.analyzer orelse &analysis_mod.default_analyzer);
                    if (!singleAnalyzedTerm(tokens)) return false;
                    for (tokens, 0..) |token, i| {
                        var duplicate = false;
                        for (tokens[0..i]) |prior| if (std.mem.eql(u8, prior.term, token.term)) {
                            duplicate = true;
                            break;
                        };
                        if (!duplicate) try out.append(self.a, .{ .field = m.field, .term = token.term, .boost = m.boost });
                    }
                },
                else => return false,
            }
            return true;
        }
        fn simple(self: *@This(), b: BoolQuery) !?*const LoweredText {
            if (self.stats.overrides.len != 0 or (b.pure_should_optional and b.must.len == 0)) return null;
            var must: std.ArrayListUnmanaged(SimpleTextTerm) = .empty;
            var should: std.ArrayListUnmanaged(SimpleTextTerm) = .empty;
            var prohibited: std.ArrayListUnmanaged(SimpleTextTerm) = .empty;
            for (b.must) |q| if (!try self.appendSimple(&must, q)) return null;
            for (b.should) |q| if (!try self.appendSimple(&should, q)) return null;
            for (b.must_not) |q| if (!try self.appendSimple(&prohibited, q)) return null;
            if (must.items.len == 0 and should.items.len == 0) return null;
            var field: ?[]const u8 = null;
            for ([_][]const SimpleTextTerm{ must.items, should.items, prohibited.items }) |list| if (list.len != 0) {
                field = simpleTermsField(list, field) orelse return null;
            };
            const minimum = if (should.items.len != 0 and b.min_should == 0 and must.items.len == 0) 1 else b.min_should;
            if (minimum > should.items.len) return try self.node(.{});
            var wand = must.items.len == 0 and prohibited.items.len == 0 and minimum == 1 and (!self.constrained or b.boost == 1);
            for (should.items) |term| if (term.boost != 1) {
                wand = false;
            };
            return try self.node(.{ .kind = .boolean, .must = try self.terms(must.items, !wand), .should = try self.terms(should.items, !wand), .must_not = try self.terms(prohibited.items, !wand), .minimum = minimum, .group_optional = must.items.len != 0, .boost = b.boost });
        }
        fn children(self: *@This(), input: []const SearchQuery) anyerror![]const *const LoweredText {
            const out = try self.a.alloc(*const LoweredText, input.len);
            for (input, out) |query, *result| result.* = try self.lower(query);
            return out;
        }
        fn phrase(self: *@This(), field: []const u8, input: []const []const []const u8, slop: u32, scored: bool, boost: f32) !*const LoweredText {
            if (input.len == 0) return self.node(.{});
            const groups = try self.a.alloc([]const []const u8, input.len);
            for (input, groups) |group, *out| {
                var unique: std.ArrayListUnmanaged([]const u8) = .empty;
                for (group, 0..) |term, i| {
                    var duplicate = false;
                    for (group[0..i]) |prior| if (std.mem.eql(u8, prior, term)) {
                        duplicate = true;
                        break;
                    };
                    if (!duplicate) try unique.append(self.a, term);
                }
                if (unique.items.len == 0) return self.node(.{});
                out.* = unique.items;
            }
            return self.node(.{ .kind = .phrase, .field = field, .groups = groups, .slop = slop, .scored = scored, .boost = boost });
        }
        fn exactGroups(self: *@This(), terms_: []const []const u8) ![]const []const []const u8 {
            const groups = try self.a.alloc([]const []const u8, terms_.len);
            for (groups, 0..) |*group, i| group.* = terms_[i..][0..1];
            return groups;
        }
        fn lower(self: *@This(), query: SearchQuery) anyerror!*const LoweredText {
            switch (query) {
                inline .prefix, .wildcard, .regexp, .fuzzy => |q| return self.node(.{ .kind = .filter, .filter = try searchQueryToFilterArena(self.a, query), .pattern_terms = try self.stats.patternTerms(query), .pattern_query = query, .boost = q.boost }),
                .match_none => return self.node(.{}),
                .match_all => return self.node(.{ .kind = .all }),
                .doc_num => |d| return self.node(.{ .kind = if (d.bitmap != null) .bitmap else .none, .bitmap = d.bitmap, .boost = d.boost }),
                .term => |t| return self.node(.{ .kind = .term, .term = t, .legacy_norm = self.constrained and t.boost != 1 }),
                .bool_query => |b| {
                    if (try self.simple(b)) |result| return result;
                    return self.node(.{ .kind = .boolean, .must = try self.children(b.must), .should = try self.children(b.should), .must_not = try self.children(b.must_not), .boost = b.boost, .minimum = if (b.should.len == 0) 0 else if (b.min_should == 0 and b.must.len == 0 and !b.pure_should_optional) 1 else b.min_should, .baseline = if (b.must.len == 0 and (b.should.len == 0 or b.pure_should_optional)) (if (b.pure_should_optional) @as(f32, 0) else @as(f32, 1)) else null });
                },
                .match => |m| {
                    const tokens = m.analyzed_tokens orelse try self.stats.analyzed(m.text, m.analyzer orelse &analysis_mod.default_analyzer);
                    const names = try self.a.alloc([]const u8, tokens.len);
                    for (tokens, names) |token, *name| name.* = token.term;
                    const override = matchingFieldStats(self.stats.overrides, m.field, names);
                    const legacy = self.constrained and m.boost != 1;
                    var unique: std.ArrayListUnmanaged(*const LoweredText) = .empty;
                    for (tokens, 0..) |token, i| {
                        var duplicate = false;
                        for (tokens[0..i]) |prior| if (std.mem.eql(u8, prior.term, token.term)) {
                            duplicate = true;
                            break;
                        };
                        if (!duplicate) try unique.append(self.a, try self.node(.{ .kind = .term, .term = .{ .field = m.field, .term = token.term, .boost = if (legacy) m.boost else 1 }, .force_local = override == null, .override = override, .legacy_norm = legacy }));
                    }
                    return self.node(.{ .kind = .boolean, .should = unique.items, .minimum = 1, .boost = if (legacy) 1 else m.boost });
                },
                .term_phrase => |q| return self.phrase(q.field, try self.exactGroups(q.terms), 0, true, q.boost),
                .multi_phrase => |q| return self.phrase(q.field, q.terms, 0, false, q.boost),
                .phrase => |q| {
                    const filter = (try self.stats.phraseFilter(q)) orelse return self.node(.{});
                    return switch (filter) {
                        .phrase => |pf| self.phrase(q.field, try self.exactGroups(pf.terms), pf.slop, pf.slop == 0, q.boost),
                        .multi_phrase => |pf| self.phrase(q.field, pf.term_alternatives, pf.slop, false, q.boost),
                        else => unreachable,
                    };
                },
                else => unreachable,
            }
        }
    };
};

const StreamingBoolBuilder = struct {
    control: query_mod.ExecutionControl = .{},
    a: Allocator,
    snap: *const index_mod.IndexSnapshot,
    segment: *const index_mod.SegmentEntry,
    offset: u32,
    config: inverted.BM25Config,
    stats: *StreamingBoolStats,
    constrained: bool,
    planning: bool = false,
    compute_bounds: bool = true,
    summaries_only: bool = false,
    exact_summaries: bool = false,
    summary_range: ?struct { first: usize, end: usize } = null,
    summary_fields: std.StringHashMapUnmanaged(void) = .empty,
    shared_readers: bool = false,
    shared_cache_allocator: ?Allocator = null,
    position_mode: bool = false,
    force_local_stats: bool = false,
    stats_override: ?distributed_stats_mod.TextFieldStats = null,
    diagnostics: ?*SearchDiagnostics = null,
    nodes: std.ArrayListUnmanaged(*StreamingBoolNode) = .empty,
    readers: std.StringHashMapUnmanaged(?*inverted.ScopedInvertedIndexReader) = .empty,
    segment_lease: ?index_mod.IndexSnapshot.SegmentLease = null,
    lookups: std.StringHashMapUnmanaged(std.StringHashMapUnmanaged(?inverted.LookupResult)) = .empty,
    fn deinit(self: *@This()) void {
        for (self.nodes.items) |node| {
            if (node.pattern_pin) |pin| pin.release();
            if (node.term) |*term| term.deinit();
        }
        var readers = self.readers.valueIterator();
        while (readers.next()) |reader| if (reader.*) |value| value.deinit();
        if (self.segment_lease) |*lease| lease.deinit();
    }
    fn openTerm(self: *@This(), value: *StreamingBoolNode) !void {
        const prepared = value.prepared_term.?;
        var iterator = try prepared.lookup.iterator(self.a);
        iterator.decode_positions = false;
        value.term = .{ .iter = iterator, .doc_freq = prepared.frequency, .idf = prepared.idf, .boost = value.boost, .block_max = switch (prepared.lookup) {
            .postings => |postings| postings.block_max,
            .one_hit => null,
        }, .chunk_size = switch (prepared.lookup) {
            .postings => |postings| postings.scoringChunkSize(),
            .one_hit => 0,
        } };
        // Payloads remain unopened until approximation has an actual target.
        value.term_started = false;
    }
    const CloneMap = std.AutoHashMapUnmanaged(*const StreamingBoolNode, *StreamingBoolNode);
    fn cloneChildren(self: *@This(), source: []const *StreamingBoolNode, map: *CloneMap) anyerror![]const *StreamingBoolNode {
        const result = try self.a.alloc(*StreamingBoolNode, source.len);
        for (source, result) |child, *out| out.* = try self.cloneNode(child, map);
        return result;
    }
    fn cloneNode(self: *@This(), source: *const StreamingBoolNode, map: *CloneMap) anyerror!*StreamingBoolNode {
        if (map.get(source)) |node| return node;
        const node = try self.allocateNode();
        node.* = source.*;
        node.diagnostics = self.diagnostics;
        node.steps = 0;
        try map.put(self.a, source, node);
        node.must = try self.cloneChildren(source.must, map);
        node.should = try self.cloneChildren(source.should, map);
        node.must_not = try self.cloneChildren(source.must_not, map);
        node.pivots = try self.a.alloc(u32, source.pivots.len);
        const groups = try self.a.alloc([]const *StreamingBoolNode, source.phrase_groups.len);
        for (source.phrase_groups, groups) |group, *out| out.* = try self.cloneChildren(group, map);
        node.phrase_groups = groups;
        if (node.prepared_term != null) try self.openTerm(node);
        return node;
    }
    fn instantiate(self: *@This(), root: *const StreamingBoolNode) !*StreamingBoolNode {
        var map: CloneMap = .empty;
        defer map.deinit(self.a);
        return self.cloneNode(root, &map);
    }
    fn fieldReader(self: *@This(), field: []const u8) !?*inverted.ScopedInvertedIndexReader {
        const entry = try self.readers.getOrPut(self.a, field);
        if (!entry.found_existing) {
            entry.value_ptr.* = null;
            // Four 64 KiB hot slabs plus four concurrent fill slabs preserve the native I/O
            // grain while sharing cache storage between scoring lanes.
            if (self.segment.query_ordinal == null and self.segment_lease == null) self.segment_lease = try self.snap.leaseSegment(self.snap.segmentOrdinal(self.segment));
            const bound = if (self.segment_lease) |lease| lease.entry else self.segment;
            const reader = (try bound.reader.invertedIndexScopedWithOptions(self.a, field, .{ .concurrent = self.shared_readers, .cache_bytes = if (self.shared_readers) 512 * 1024 else 256 * 1024, .cache_allocator = self.shared_cache_allocator })) orelse return null;
            const value = self.a.create(inverted.ScopedInvertedIndexReader) catch |err| {
                var owned = reader;
                owned.deinit();
                return err;
            };
            value.* = reader;
            entry.value_ptr.* = value;
        }
        return entry.value_ptr.*;
    }
    fn summaryTerm(self: *@This(), field: []const u8, term: []const u8, average: f32) !index_mod.IndexSnapshot.TextTermSummary {
        if (self.summary_range) |range| {
            const reader = self.snap.text_statistics.?;
            return reader.range_summary.?(reader.ptr, self.a, range.first, range.end, field, term, average, self.config);
        }
        const index = self.snap.segmentOrdinal(self.segment);
        if (self.summaries_only and !self.exact_summaries) if (self.snap.text_statistics) |reader| if (reader.planning) |planning| {
            if (try planning(reader.ptr, self.a, index, field, term, average, self.config)) |summary| return summary;
        };
        if (self.snap.text_statistics != null and !self.summary_fields.contains(field)) {
            const frequencies = &(self.stats.fields.getPtr(field) orelse return error.InvalidArgument).frequencies;
            const names = try self.a.alloc([]const u8, frequencies.count());
            var keys = frequencies.keyIterator();
            for (names) |*name| name.* = keys.next().?.*;
            try self.snap.prefetchTextTermSummaries(self.a, index, field, names, average, self.config);
            try self.summary_fields.put(self.a, field, {});
        }
        if (try self.snap.cachedTextTermSummary(self.a, index, field, term, average, self.config)) |summary| {
            if (self.diagnostics) |d| d.boolean_summary_hits += 1;
            return summary;
        }
        const lookup = try self.lookupTerm(field, term);
        const summary: index_mod.IndexSnapshot.TextTermSummary = if (lookup) |found| .{
            .frequency = found.docFreq(),
            .tf_upper = if (!validStreamingBounds(self.config, average)) std.math.inf(f32) else switch (found) {
                .postings => |postings| if (postings.block_max) |blocks| blocks.maxImpactAllWithIdf(average, 1, self.config) else inverted.BM25TermScorer.init(average, 1, self.config).maxScore(),
                .one_hit => |hit| inverted.bm25ScoreWithIdf(1, hit.norm_bits, average, 1, self.config),
            },
        } else .{ .frequency = 0, .tf_upper = 0 };
        try self.snap.rememberTextTermSummary(index, field, term, average, self.config, summary);
        if (self.diagnostics) |d| d.boolean_summary_loads += 1;
        return summary;
    }
    fn lookupTerm(self: *@This(), field: []const u8, term: []const u8) !?inverted.LookupResult {
        const field_entry = try self.lookups.getOrPut(self.a, field);
        if (!field_entry.found_existing) {
            field_entry.value_ptr.* = .empty;
            if (try self.fieldReader(field)) |reader| if (self.stats.fields.getPtr(field)) |stats| {
                var names: [64][]const u8 = undefined;
                var count_: usize = 0;
                var keys = stats.frequencies.keyIterator();
                while (count_ < names.len) : (count_ += 1) names[count_] = (keys.next() orelse break).*;
                try reader.prefetchTerms(names[0..count_]);
            };
        }
        const entry = try field_entry.value_ptr.getOrPut(self.a, term);
        if (!entry.found_existing) {
            entry.value_ptr.* = null;
            const reader = (try self.fieldReader(field)) orelse return null;
            var lookup = (try reader.lookup(term)) orelse return null;
            if (self.shared_readers and lookup == .postings and lookup.postings.impact_chunk_count != 0) {
                lookup.postings.prepared_impact_chunk_ids = try lookup.postings.decodedImpactChunkIds(self.a);
            }
            entry.value_ptr.* = lookup;
        }
        return entry.value_ptr.*;
    }
    fn allocateNode(self: *@This()) !*StreamingBoolNode {
        const value = try self.a.create(StreamingBoolNode);
        value.* = .{ .segment = self.segment, .count = self.segment.reader.doc_count, .offset = self.offset };
        try self.nodes.append(self.a, value);
        return value;
    }
    fn children(self: *@This(), queries: []const SearchQuery) anyerror![]const *StreamingBoolNode {
        const values = try self.a.alloc(*StreamingBoolNode, queries.len);
        for (queries, values) |query, *value| value.* = try self.build(query);
        return values;
    }
    fn simpleTerms(self: *@This(), terms: []const SimpleTextTerm, legacy: bool) anyerror![]const *StreamingBoolNode {
        const values = try self.a.alloc(*StreamingBoolNode, terms.len);
        for (terms, values) |term, *value| {
            value.* = try self.build(.{ .term = .{ .field = term.field, .term = term.term, .boost = term.boost } });
            value.*.legacy_norm = legacy;
        }
        return values;
    }
    /// Nested nodes retain the established simple-Boolean lowering and its
    /// arithmetic order. Mixed/nested shapes use the general clause tree.
    fn simple(self: *@This(), bq: BoolQuery) anyerror!?*StreamingBoolNode {
        if (self.stats.overrides.len != 0 or (bq.pure_should_optional and bq.must.len == 0)) return null;
        var must: std.ArrayListUnmanaged(SimpleTextTerm) = .empty;
        var should: std.ArrayListUnmanaged(SimpleTextTerm) = .empty;
        var prohibited: std.ArrayListUnmanaged(SimpleTextTerm) = .empty;
        for (bq.must) |child| if (!try appendSimpleTextTerms(self.a, &must, child)) return null;
        for (bq.should) |child| if (!try appendSimpleTextTerms(self.a, &should, child)) return null;
        for (bq.must_not) |child| if (!try appendSimpleTextTerms(self.a, &prohibited, child)) return null;
        if (must.items.len == 0 and should.items.len == 0) return null;
        var field: ?[]const u8 = null;
        for ([_][]const SimpleTextTerm{ must.items, should.items, prohibited.items }) |terms| {
            if (terms.len != 0) field = simpleTermsField(terms, field) orelse return null;
        }
        const minimum = if (should.items.len != 0 and bq.min_should == 0 and must.items.len == 0) 1 else bq.min_should;
        const value = try self.allocateNode();
        if (minimum > should.items.len) return value;
        var wand = must.items.len == 0 and prohibited.items.len == 0 and minimum == 1 and (!self.constrained or bq.boost == 1);
        for (should.items) |term| if (term.boost != 1) {
            wand = false;
        };
        value.kind = .boolean;
        value.boost = bq.boost;
        value.minimum = minimum;
        value.group_optional = must.items.len != 0;
        value.must = try self.simpleTerms(must.items, !wand);
        value.should = try self.simpleTerms(should.items, !wand);
        value.must_not = try self.simpleTerms(prohibited.items, !wand);
        value.pivots = try self.a.alloc(u32, value.should.len);
        return value;
    }
    fn phrase(self: *@This(), field: []const u8, terms: []const []const []const u8, slop: u32, scored: bool, boost: f32) anyerror!*StreamingBoolNode {
        return self.phraseBound(field, terms, slop, scored, boost, false);
    }
    fn phraseBound(self: *@This(), field: []const u8, terms: []const []const []const u8, slop: u32, scored: bool, boost: f32, unique: bool) anyerror!*StreamingBoolNode {
        const value = try self.allocateNode();
        if (terms.len == 0) return value;
        for (terms) |alternatives| if (alternatives.len == 0) return value;
        value.boost = boost;
        const weights = if (scored) exactPhraseWeights(self.stats.overrides, field, terms) else null;
        if (weights) |w| {
            if (w.idf == 0) return value;
            value.phrase_idf = w.idf;
        }
        value.phrase_scored = scored and (self.stats.overrides.len == 0 or weights != null);
        value.phrase_slop = slop;
        value.config = self.config;
        value.average = if (weights) |w| w.average else try self.stats.average(field);
        value.diagnostics = self.diagnostics;
        const groups = try self.a.alloc([]const *StreamingBoolNode, terms.len);
        const heads = try self.a.alloc(*StreamingBoolNode, terms.len);
        const previous_mode = self.position_mode;
        const previous_local = self.force_local_stats;
        self.position_mode = true;
        self.force_local_stats = true;
        defer self.position_mode = previous_mode;
        defer self.force_local_stats = previous_local;
        for (terms, 0..) |alternatives, i| {
            var nodes: std.ArrayListUnmanaged(*StreamingBoolNode) = .empty;
            for (alternatives, 0..) |term, j| {
                var duplicate = false;
                if (!unique) for (alternatives[0..j]) |prior| if (std.mem.eql(u8, prior, term)) {
                    duplicate = true;
                    break;
                };
                if (duplicate) continue;
                const node = try self.build(.{ .term = .{ .field = field, .term = term } });
                if (node.kind == .none) continue;
                try nodes.append(self.a, node);
                if (value.phrase_scored and weights == null) value.phrase_idf += inverted.bm25Idf(self.stats.count, (try self.stats.get(field, term)).frequency);
            }
            if (nodes.items.len == 0) return value;
            groups[i] = try nodes.toOwnedSlice(self.a);
            if (groups[i].len == 1) heads[i] = groups[i][0] else {
                const head = try self.allocateNode();
                head.kind = .boolean;
                head.should = groups[i];
                head.minimum = 1;
                head.pivots = try self.a.alloc(u32, groups[i].len);
                heads[i] = head;
            }
        }
        value.kind = .phrase;
        value.requires_positions = true;
        value.phrase_groups = groups;
        value.must = heads;
        value.segment_upper = if (!self.planning or !self.compute_bounds) std.math.inf(f32) else if (!value.phrase_scored) boost else if (validStreamingBounds(self.config, value.average)) blk: {
            if (groups[0][0].summary) |summary| break :blk summary.tf_upper * value.phrase_idf * boost;
            const lookup = groups[0][0].prepared_term.?.lookup;
            const ceiling = switch (lookup) {
                .postings => |postings| if (postings.block_max) |blocks| blocks.maxImpactAllWithIdf(value.average, value.phrase_idf, self.config) else inverted.BM25TermScorer.init(value.average, value.phrase_idf, self.config).maxScore(),
                .one_hit => |hit| inverted.bm25ScoreWithIdf(1, hit.norm_bits, value.average, value.phrase_idf, self.config),
            };
            break :blk ceiling * boost;
        } else std.math.inf(f32);
        return value;
    }
    fn buildRequest(self: *@This(), bq: BoolQuery) anyerror!*StreamingBoolNode {
        return if (self.stats.lowered) |root| self.bind(root) else self.build(.{ .bool_query = bq });
    }
    fn bindChildren(self: *@This(), input: []const *const LoweredText) anyerror![]const *StreamingBoolNode {
        const out = try self.a.alloc(*StreamingBoolNode, input.len);
        for (input, out) |child, *result| result.* = try self.bind(child);
        return out;
    }
    fn bind(self: *@This(), input: *const LoweredText) anyerror!*StreamingBoolNode {
        if (input.kind == .filter) return self.filterNode(input.filter.?, input.boost);
        if (input.kind == .term) {
            const previous_local = self.force_local_stats;
            const previous_override = self.stats_override;
            self.force_local_stats = input.force_local;
            self.stats_override = input.override;
            defer self.force_local_stats = previous_local;
            defer self.stats_override = previous_override;
            const value = try self.build(.{ .term = input.term.? });
            value.legacy_norm = input.legacy_norm;
            return value;
        }
        if (input.kind == .phrase) return self.phraseBound(input.field, input.groups, input.slop, input.scored, input.boost, true);
        const value = try self.allocateNode();
        value.kind = switch (input.kind) {
            .none => .none,
            .all => .all,
            .bitmap => .bitmap,
            .boolean => .boolean,
            else => unreachable,
        };
        value.bitmap = input.bitmap;
        value.boost = input.boost;
        value.minimum = input.minimum;
        value.baseline = input.baseline;
        value.group_optional = input.group_optional;
        value.must = try self.bindChildren(input.must);
        value.should = try self.bindChildren(input.should);
        value.must_not = try self.bindChildren(input.must_not);
        value.pivots = try self.a.alloc(u32, value.should.len);
        for ([_][]const *StreamingBoolNode{ value.must, value.should, value.must_not }) |children_| for (children_) |child| {
            value.requires_positions = value.requires_positions or child.requires_positions;
        };
        return value;
    }
    fn filterNode(self: *@This(), filter: query_mod.Filter, boost: f32) !*StreamingBoolNode {
        const value = try self.allocateNode();
        value.boost = boost;
        // Metadata bounds may overestimate membership, but must not read payloads or
        // reject a segment on an unavailable pattern bound.
        if (self.summaries_only) {
            value.kind = .bitmap;
            value.segment_upper = std.math.inf(f32);
            return value;
        }
        if (self.control.pattern_cache) |cache| if (try cache.pin(filter, self.segment, self.control)) |pin| {
            value.pattern_pin = pin;
            value.kind = .bitmap;
            value.bitmap_local = true;
            value.bitmap = pin.bitmap();
            return value;
        };
        var local = try filter.withControl(self.control).executeWithOffset(self.a, self.segment, self.offset);
        defer local.deinit();
        const bitmap = try self.a.create(roaring.RoaringBitmap);
        bitmap.* = try local.addOffset(self.offset);
        value.kind = .bitmap;
        value.bitmap = bitmap;
        return value;
    }
    fn build(self: *@This(), query: SearchQuery) anyerror!*StreamingBoolNode {
        if (query == .bool_query) if (try self.simple(query.bool_query)) |value| return value;
        switch (query) {
            inline .prefix, .wildcard, .regexp, .fuzzy => |q| return self.filterNode(try searchQueryToFilterArena(self.a, query), q.boost),
            .term_phrase => |q| {
                const groups = try self.a.alloc([]const []const u8, q.terms.len);
                for (groups, 0..) |*group, i| group.* = q.terms[i..][0..1];
                return self.phrase(q.field, groups, 0, true, q.boost);
            },
            .multi_phrase => |q| return self.phrase(q.field, q.terms, 0, false, q.boost),
            .phrase => |q| {
                const filter = (try self.stats.phraseFilter(q)) orelse return self.allocateNode();
                switch (filter) {
                    .phrase => |pf| {
                        const groups = try self.a.alloc([]const []const u8, pf.terms.len);
                        for (groups, 0..) |*group, i| group.* = pf.terms[i..][0..1];
                        return self.phrase(q.field, groups, pf.slop, pf.slop == 0, q.boost);
                    },
                    .multi_phrase => |pf| return self.phrase(q.field, pf.term_alternatives, pf.slop, false, q.boost),
                    else => unreachable,
                }
            },
            else => {},
        }
        const value = try self.allocateNode();
        switch (query) {
            .match_none => {},
            .match_all => value.kind = .all,
            .doc_num => |dq| {
                if (dq.bitmap) |bitmap| {
                    value.kind = .bitmap;
                    value.bitmap = bitmap;
                    value.boost = dq.boost;
                }
            },
            .term => |tq| {
                value.boost = tq.boost;
                value.legacy_norm = self.constrained and tq.boost != 1;
                const local = try self.stats.get(tq.field, tq.term);
                const override = if (self.force_local_stats) null else self.stats_override orelse matchingFieldStats(self.stats.overrides, tq.field, &.{tq.term});
                const frequency_hint = if (override) |global| global.termDocFreq(tq.term).? else local.frequency;
                const average = if (override) |global| global.avgDocLen() else local.average;
                const count = if (override) |global| global.global_doc_count else self.stats.count;
                if (count == 0 or (local.known and local.frequency == 0)) return value;
                if (self.summaries_only) {
                    const summary = try self.summaryTerm(tq.field, tq.term, average);
                    if (summary.frequency == 0) return value;
                    const frequency = @min(count, if (frequency_hint != 0) frequency_hint else summary.frequency);
                    value.kind = .term;
                    value.summary = summary;
                    value.segment_upper = summary.tf_upper * inverted.bm25Idf(count, frequency) * tq.boost;
                    return value;
                }
                const lookup = (try self.lookupTerm(tq.field, tq.term)) orelse return value;
                // Match the authoritative WAND context: zero overrides use the
                // segment frequency and counts above the corpus are clamped.
                const frequency = @min(count, if (frequency_hint != 0) frequency_hint else lookup.docFreq());
                value.positions = self.position_mode;
                value.average = average;
                value.config = self.config;
                value.scorer = .init(average, inverted.bm25Idf(count, frequency), self.config);
                value.prepared_term = .{ .lookup = lookup, .frequency = frequency, .idf = inverted.bm25Idf(count, frequency) };
                if (self.planning) {
                    value.kind = .term;
                    if (self.compute_bounds and validStreamingBounds(self.config, average) and inverted.bm25Idf(count, frequency) >= 0) {
                        const ceiling = switch (lookup) {
                            .postings => |postings| if (postings.block_max) |blocks| blocks.maxImpactAllWithIdf(average, inverted.bm25Idf(count, frequency), self.config) else inverted.bm25MaxScore(count, frequency, self.config),
                            .one_hit => |hit| inverted.bm25Score(1, hit.norm_bits, count, frequency, average, self.config),
                        };
                        value.segment_upper = ceiling * tq.boost;
                    }
                    return value;
                }
                try self.openTerm(value);
                value.kind = .term;
            },
            .match => |mq| {
                const analyzer = mq.analyzer orelse &analysis_mod.default_analyzer;
                const tokens = mq.analyzed_tokens orelse try self.stats.analyzed(mq.text, analyzer);
                var names: std.ArrayListUnmanaged([]const u8) = .empty;
                for (tokens) |token| try names.append(self.a, token.term);
                const previous_override = self.stats_override;
                const previous_local = self.force_local_stats;
                self.stats_override = matchingFieldStats(self.stats.overrides, mq.field, names.items);
                self.force_local_stats = self.stats_override == null;
                defer self.stats_override = previous_override;
                defer self.force_local_stats = previous_local;
                const legacy = self.constrained and mq.boost != 1;
                var unique: std.ArrayListUnmanaged(*StreamingBoolNode) = .empty;
                for (tokens, 0..) |token, i| {
                    var duplicate = false;
                    for (tokens[0..i]) |previous| if (std.mem.eql(u8, previous.term, token.term)) {
                        duplicate = true;
                        break;
                    };
                    if (!duplicate) try unique.append(self.a, try self.build(.{ .term = .{ .field = mq.field, .term = token.term, .boost = if (legacy) mq.boost else 1 } }));
                }
                value.kind = .boolean;
                value.should = try unique.toOwnedSlice(self.a);
                value.minimum = 1;
                value.boost = if (legacy) 1 else mq.boost;
            },
            .bool_query => |bq| {
                value.kind = .boolean;
                value.boost = bq.boost;
                value.must = try self.children(bq.must);
                value.should = try self.children(bq.should);
                value.must_not = try self.children(bq.must_not);
                value.minimum = if (bq.should.len == 0) 0 else if (bq.min_should == 0 and bq.must.len == 0 and !bq.pure_should_optional) 1 else bq.min_should;
                if (bq.must.len == 0 and (bq.should.len == 0 or bq.pure_should_optional)) value.baseline = if (bq.pure_should_optional) 0 else 1;
            },
            .phrase, .term_phrase, .multi_phrase => unreachable,
            else => unreachable,
        }
        if (value.kind == .boolean) {
            value.pivots = try self.a.alloc(u32, value.should.len);
            for ([_][]const *StreamingBoolNode{ value.must, value.should, value.must_not }) |children_| for (children_) |child| {
                value.requires_positions = value.requires_positions or child.requires_positions;
            };
        }
        return value;
    }
};

fn canStreamBool(query: SearchQuery, depth: usize) bool {
    if (depth > 32) return false;
    return switch (query) {
        inline .prefix, .wildcard, .regexp, .fuzzy => |q| std.math.isFinite(q.boost),
        .term => |t| std.math.isFinite(t.boost),
        .match => |m| std.math.isFinite(m.boost),
        .phrase => |q| !q.auto_fuzzy and q.max_edits == 0 and std.math.isFinite(q.boost),
        .term_phrase => |q| !q.auto_fuzzy and q.max_edits == 0 and std.math.isFinite(q.boost),
        .multi_phrase => |q| !q.auto_fuzzy and q.max_edits == 0 and std.math.isFinite(q.boost),
        .match_none, .match_all => true,
        .doc_num => |d| d.producer == null and d.ids.len == 0 and std.math.isFinite(d.boost),
        .bool_query => |b| blk: {
            if (!std.math.isFinite(b.boost)) break :blk false;
            for ([_][]const SearchQuery{ b.must, b.should, b.must_not }) |children| for (children) |child| if (!canStreamBool(child, depth + 1)) break :blk false;
            break :blk true;
        },
        else => false,
    };
}

fn validStreamingBounds(config: inverted.BM25Config, average: f32) bool {
    return config.k1 >= 0 and std.math.isFinite(config.k1) and config.b >= 0 and config.b <= 1 and std.math.isFinite(config.b) and average > 0;
}

/// Query-scoped immutable segment lowering. Scoped readers own navigation and
/// concurrent backing caches; range nodes own only mutable decoder state.
const StreamingBoolPrepared = struct {
    const Budget = @import("../sparse/ordinal_lookup.zig").MaskBudget;
    const Locked = @import("../sql/parallel_scheduler.zig").LockedAllocator;
    budget: Budget,
    locked: Locked,
    arena: std.heap.ArenaAllocator,
    builder: StreamingBoolBuilder,
    segment_lease: index_mod.IndexSnapshot.SegmentLease,
    root: *StreamingBoolNode = undefined,
    upper: f32 = std.math.inf(f32),

    fn create(cache: *StreamingBoolPreparedCache, plan: index_mod.IndexSnapshot.TextSegmentPlan) !?*StreamingBoolPrepared {
        const self = try cache.backing.create(StreamingBoolPrepared);
        self.budget = .{ .backing = cache.backing, .limit = cache.entry_bytes };
        self.locked = .{ .backing = self.budget.allocator() };
        self.arena = std.heap.ArenaAllocator.init(self.locked.allocator());
        const segment_lease = cache.snap.leaseSegment(plan.segment_idx) catch |err| {
            self.arena.deinit();
            cache.backing.destroy(self);
            return err;
        };
        self.segment_lease = segment_lease;
        const segment = segment_lease.entry;
        self.builder = .{ .a = self.arena.allocator(), .snap = cache.snap, .segment = segment, .offset = plan.doc_offset, .config = cache.request.bm25_config, .control = cache.request.control, .stats = cache.stats, .constrained = requestHasDocNumConstraints(cache.request) or cache.producers.present(), .planning = true, .compute_bounds = false, .shared_readers = true, .shared_cache_allocator = self.locked.allocator() };
        segment.beginAccess();
        defer segment.endAccess();
        self.prepare(cache.bq) catch |err| {
            const capped = (err == error.OutOfMemory and self.budget.exhausted) or err == error.CacheBudgetExceeded or err == error.SegmentReadBudgetExceeded;
            self.destroy();
            if (capped) return null;
            return err;
        };
        return self;
    }
    fn prepare(self: *@This(), bq: BoolQuery) !void {
        self.root = try self.builder.buildRequest(bq);
        self.upper = try self.root.segmentBound();
    }
    fn destroy(self: *@This()) void {
        self.builder.deinit();
        self.arena.deinit();
        std.debug.assert(self.budget.live == 0);
        self.segment_lease.deinit();
        self.budget.backing.destroy(self);
    }
};

/// Four bounded resident entries cover the scoring lanes. Construction is
/// singleflight per segment and runs outside the coordinator lock. References
/// pin readers through iterator destruction; only idle entries can be evicted.
const StreamingBoolPreparedCache = struct {
    const Slot = struct { segment: ?usize = null, owner: ?*StreamingBoolPrepared = null, users: usize = 0, building: bool = false, age: u64 = 0 };
    const BoundSlot = struct { segment: ?usize = null, upper: f32 = std.math.inf(f32), building: bool = false, age: u64 = 0 };
    const Lease = struct {
        cache: *StreamingBoolPreparedCache,
        slot: *Slot,
        owner: *StreamingBoolPrepared,
        fn release(self: *@This()) void {
            self.cache.mutex.lockUncancelable(self.cache.io);
            defer self.cache.mutex.unlock(self.cache.io);
            std.debug.assert(self.slot.users != 0 and self.slot.owner == self.owner);
            self.slot.users -= 1;
            self.cache.changed.broadcast(self.cache.io);
        }
    };
    io: std.Io,
    snap: *const index_mod.IndexSnapshot,
    bq: BoolQuery,
    request: SearchRequest,
    stats: *StreamingBoolStats,
    producers: ProducerConstraints,
    entry_bytes: usize = 8 * 1024 * 1024,
    backing: Allocator = std.heap.page_allocator,
    slots: [4]Slot = @splat(.{}),
    mutex: std.Io.Mutex = .init,
    changed: std.Io.Condition = .init,
    clock: u64 = 0,
    preparations: platform_atomic.Value(u64) = .init(0),
    reuses: platform_atomic.Value(u64) = .init(0),
    bounds: [4]BoundSlot = @splat(.{}),
    bound_clock: u64 = 0,
    bound_refinements: platform_atomic.Value(u64) = .init(0),
    bound_reuses: platform_atomic.Value(u64) = .init(0),
    /// Query-owned scalar singleflight. Syntax, BM25 and constraints are fixed
    /// for this cache; warm bounds still check this facade's current authority.
    fn checkBoundContext(self: *@This(), plan: index_mod.IndexSnapshot.TextSegmentPlan) !void {
        try self.snap.checkScoringReadContext();
        if (self.snap.segments[plan.segment_idx].query_source) |source| try source.checkReadContext();
    }
    fn buildExactBound(self: *@This(), plan: index_mod.IndexSnapshot.TextSegmentPlan, a: Allocator) !f32 {
        const upper = try exactStreamingBoolBound(self.snap, self.bq, self.request, self.stats, self.producers, plan, a);
        try self.checkBoundContext(plan);
        return upper;
    }
    fn exactBound(self: *@This(), plan: index_mod.IndexSnapshot.TextSegmentPlan, a: Allocator) !f32 {
        try self.checkBoundContext(plan);
        try self.mutex.lock(self.io);
        while (true) {
            var found: ?*BoundSlot = null;
            var victim: ?*BoundSlot = null;
            for (&self.bounds) |*slot| {
                if (slot.segment == plan.segment_idx) found = slot;
                if (!slot.building and (victim == null or slot.segment == null or slot.age < victim.?.age)) victim = slot;
            }
            if (found) |slot| {
                if (!slot.building) {
                    self.bound_clock +%= 1;
                    slot.age = self.bound_clock;
                    const upper = slot.upper;
                    self.mutex.unlock(self.io);
                    try self.checkBoundContext(plan);
                    _ = self.bound_reuses.fetchAdd(1, .monotonic);
                    return upper;
                }
            } else if (victim) |slot| {
                self.bound_clock +%= 1;
                slot.* = .{ .segment = plan.segment_idx, .building = true, .age = self.bound_clock };
                self.mutex.unlock(self.io);
                const upper = self.buildExactBound(plan, a) catch |err| {
                    self.mutex.lockUncancelable(self.io);
                    slot.* = .{};
                    self.changed.broadcast(self.io);
                    self.mutex.unlock(self.io);
                    return err;
                };
                self.mutex.lockUncancelable(self.io);
                slot.upper = upper;
                slot.building = false;
                self.changed.broadcast(self.io);
                self.mutex.unlock(self.io);
                _ = self.bound_refinements.fetchAdd(1, .monotonic);
                return upper;
            }
            self.changed.wait(self.io, &self.mutex) catch |err| {
                self.mutex.unlock(self.io);
                return err;
            };
        }
    }
    fn deinit(self: *@This()) void {
        for (&self.slots) |*slot| {
            std.debug.assert(slot.users == 0 and !slot.building);
            if (slot.owner) |owner| owner.destroy();
        }
    }
    fn get(self: *@This(), plan: index_mod.IndexSnapshot.TextSegmentPlan) !?Lease {
        var selected_segment = try self.snap.leaseSegment(plan.segment_idx);
        defer selected_segment.deinit();
        const segment = selected_segment.entry;
        if (segment.query_source) |source| try source.checkReadContext();
        try self.mutex.lock(self.io);
        while (true) {
            var found: ?*Slot = null;
            var victim: ?*Slot = null;
            for (&self.slots) |*slot| {
                if (slot.segment == plan.segment_idx) found = slot;
                if (slot.users == 0 and !slot.building and (victim == null or slot.segment == null or slot.age < victim.?.age)) victim = slot;
            }
            if (found) |slot| {
                if (!slot.building) {
                    self.clock +%= 1;
                    slot.age = self.clock;
                    const owner = slot.owner orelse {
                        self.mutex.unlock(self.io);
                        return null;
                    };
                    slot.users += 1;
                    _ = self.reuses.fetchAdd(1, .monotonic);
                    self.mutex.unlock(self.io);
                    return .{ .cache = self, .slot = slot, .owner = owner };
                }
            } else if (victim) |slot| {
                const old = slot.owner;
                self.clock +%= 1;
                slot.* = .{ .segment = plan.segment_idx, .building = true, .users = 1, .age = self.clock };
                self.mutex.unlock(self.io);
                if (old) |owner| owner.destroy();
                const prepared = StreamingBoolPrepared.create(self, plan) catch |err| {
                    self.mutex.lockUncancelable(self.io);
                    slot.* = .{};
                    self.changed.broadcast(self.io);
                    self.mutex.unlock(self.io);
                    return err;
                };
                self.mutex.lockUncancelable(self.io);
                slot.owner = prepared;
                slot.building = false;
                if (prepared == null) slot.users = 0;
                self.changed.broadcast(self.io);
                self.mutex.unlock(self.io);
                if (prepared) |owner| {
                    _ = self.preparations.fetchAdd(1, .monotonic);
                    return .{ .cache = self, .slot = slot, .owner = owner };
                }
                return null;
            }
            self.changed.wait(self.io, &self.mutex) catch |err| {
                self.mutex.unlock(self.io);
                return err;
            };
        }
    }
};

const StreamingBoolPlanning = struct {
    cache: *StreamingBoolPreparedCache,
    plans: []index_mod.IndexSnapshot.TextSegmentPlan,
    next: std.atomic.Value(usize) = .init(0),
    loads: platform_atomic.Value(u64) = .init(0),
    hits: platform_atomic.Value(u64) = .init(0),
    fn run(self: *@This()) anyerror!void {
        var budget: StreamingBoolPrepared.Budget = .{ .backing = std.heap.page_allocator, .limit = self.cache.entry_bytes };
        var arena = std.heap.ArenaAllocator.init(budget.allocator());
        defer arena.deinit();
        while (true) {
            const index = self.next.fetchAdd(1, .monotonic);
            if (index >= self.plans.len) return;
            const plan = &self.plans[index];
            const segment = &self.cache.snap.segments[plan.segment_idx];
            if (segment.reader.doc_count == 0) continue;
            _ = arena.reset(.free_all);
            var diagnostics: SearchDiagnostics = .{};
            var builder: StreamingBoolBuilder = .{ .a = arena.allocator(), .snap = self.cache.snap, .segment = segment, .offset = plan.doc_offset, .config = self.cache.request.bm25_config, .control = self.cache.request.control, .stats = self.cache.stats, .constrained = requestHasDocNumConstraints(self.cache.request) or self.cache.producers.present(), .planning = true, .summaries_only = true, .diagnostics = &diagnostics };
            defer builder.deinit();
            segment.beginAccess();
            defer segment.endAccess();
            const root = builder.buildRequest(self.cache.bq) catch |err| {
                if ((err == error.OutOfMemory and budget.exhausted) or err == error.SegmentReadBudgetExceeded or err == error.CacheBudgetExceeded) continue;
                return err;
            };
            plan.score_upper_bound = try root.segmentBound();
            _ = self.loads.fetchAdd(diagnostics.boolean_summary_loads, .monotonic);
            _ = self.hits.fetchAdd(diagnostics.boolean_summary_hits, .monotonic);
        }
    }

    fn execute(self: *@This()) !u64 {
        const scheduler = StreamingBoolParallel.scheduler;
        const lanes = @max(1, @min(4, scheduler.global().fanout(self.plans.len, 32 * 1024 * 1024, self.cache.entry_bytes)));
        var tasks: [3]?scheduler.Task(anyerror!void) = @splat(null);
        defer for (&tasks) |*slot| if (slot.*) |*task| if (task.future != null) {
            task.cancel(self.cache.io) catch {};
        };
        var submitted: u64 = 0;
        for (tasks[0 .. lanes - 1]) |*slot| {
            slot.* = scheduler.global().submit(self.cache.io, self.cache.entry_bytes, run, .{self});
            if (slot.* == null) try self.run() else submitted += 1;
        }
        try self.run();
        for (&tasks) |*slot| if (slot.*) |*task| try task.await(self.cache.io);
        return submitted;
    }
};

/// Fragmented snapshots amortize this metadata-only prepass. The same lowering
/// and field statistics as scoring compose safe ceilings, while original global
/// offsets preserve tie ordering after promising segments are visited first.
fn planStreamingBoolSegments(a: Allocator, scratch: *std.heap.ArenaAllocator, snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints) ![]index_mod.IndexSnapshot.TextSegmentPlan {
    return planStreamingBoolSegmentsCached(a, scratch, snap, bq, request, stats, producers, null);
}
fn planStreamingBoolSegmentsCached(a: Allocator, scratch: *std.heap.ArenaAllocator, snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints, cache: ?*StreamingBoolPreparedCache) ![]index_mod.IndexSnapshot.TextSegmentPlan {
    const candidates = if (stats.lowered) |root| try root.candidateSegments(stats.a, stats) else null;
    return planStreamingBoolSegmentsSelected(a, scratch, snap, bq, request, stats, producers, cache, candidates);
}
fn planStreamingBoolSegmentsSelected(a: Allocator, scratch: *std.heap.ArenaAllocator, snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints, cache: ?*StreamingBoolPreparedCache, candidates: ?[]const index_mod.IndexSnapshot.TextCandidate) ![]index_mod.IndexSnapshot.TextSegmentPlan {
    const plans = try a.alloc(index_mod.IndexSnapshot.TextSegmentPlan, if (candidates) |selected| selected.len else snap.segments.len);
    errdefer a.free(plans);
    const enabled = snap.segments.len > 16;
    var offset: u32 = 0;
    for (plans, 0..) |*plan, position| {
        const i = if (candidates) |selected| selected[position].segment_idx else position;
        if (i >= snap.segments.len) return error.InvalidArgument;
        const segment = &snap.segments[i];
        if (candidates) |selected| offset = selected[position].doc_offset;
        var upper = std.math.inf(f32);
        if (enabled and cache == null and segment.reader.doc_count != 0) {
            segment.beginAccess();
            defer segment.endAccess();
            _ = scratch.reset(.retain_capacity);
            var builder: StreamingBoolBuilder = .{ .a = scratch.allocator(), .snap = snap, .segment = segment, .offset = offset, .config = request.bm25_config, .control = request.control, .stats = stats, .constrained = requestHasDocNumConstraints(request) or producers.present(), .planning = true, .summaries_only = true, .diagnostics = request.diagnostics };
            defer builder.deinit();
            upper = try (try builder.buildRequest(bq)).segmentBound();
        }
        plan.* = .{ .segment_idx = i, .doc_offset = offset, .score_upper_bound = upper };
        offset = try std.math.add(u32, offset, segment.reader.doc_count);
    }
    if (enabled) if (cache) |shared| {
        var planning: StreamingBoolPlanning = .{ .cache = shared, .plans = plans };
        const submitted = try planning.execute();
        if (request.diagnostics) |diagnostics| {
            diagnostics.boolean_plan_tasks += submitted;
            diagnostics.boolean_summary_loads += planning.loads.load(.monotonic);
            diagnostics.boolean_summary_hits += planning.hits.load(.monotonic);
        }
    };
    if (enabled) stable_sort.sort(index_mod.IndexSnapshot.TextSegmentPlan, plans, {}, struct {
        fn less(_: void, left: index_mod.IndexSnapshot.TextSegmentPlan, right: index_mod.IndexSnapshot.TextSegmentPlan) bool {
            if (left.score_upper_bound == right.score_upper_bound) return left.doc_offset < right.doc_offset;
            return left.score_upper_bound > right.score_upper_bound;
        }
    }.less);
    return plans;
}

fn streamingCutoff(collector: *const FastTopK, shared: ?*StreamingBoolParallel) ?scorer_mod.ScoredHit {
    var result: ?scorer_mod.ScoredHit = if (collector.worstCompetitiveDocId()) |doc| .{ .doc_id = doc, .score = collector.minCompetitiveScore() } else null;
    if (collector.minimum_competitive_score) |floor| {
        const inherited: scorer_mod.ScoredHit = .{ .doc_id = std.math.maxInt(u32), .score = floor };
        if (result == null or scorer_mod.scoredHitBetterThan(inherited, result.?)) result = inherited;
    }
    if (shared) |owner| if (owner.cutoff_valid.load(.acquire)) {
        const cutoff_bits = owner.cutoff.load(.acquire);
        const global: scorer_mod.ScoredHit = .{ .doc_id = @truncate(cutoff_bits), .score = @bitCast(@as(u32, @truncate(cutoff_bits >> 32))) };
        if (result == null or scorer_mod.scoredHitBetterThan(global, result.?)) result = global;
    };
    return result;
}
fn scoreStreamingBoolSegment(snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints, plan: index_mod.IndexSnapshot.TextSegmentPlan, arena: *std.heap.ArenaAllocator, collector: *FastTopK, shared: ?*StreamingBoolParallel) !void {
    return scoreStreamingBoolRange(snap, bq, request, stats, producers, .{ .plan = plan, .first = 0, .end = snap.segments[plan.segment_idx].reader.doc_count }, arena, collector, shared);
}

fn scoreStreamingBoolRange(snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints, work: StreamingBoolParallel.Work, arena: *std.heap.ArenaAllocator, collector: *FastTopK, shared: ?*StreamingBoolParallel) !void {
    return scoreStreamingBoolRangeCached(snap, bq, request, stats, producers, work, arena, collector, shared, if (shared) |owner| owner.prepared else null);
}
fn exactStreamingBoolBound(snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints, plan: index_mod.IndexSnapshot.TextSegmentPlan, a: Allocator) !f32 {
    var refinement: StreamingBoolBuilder = .{ .a = a, .snap = snap, .segment = &snap.segments[plan.segment_idx], .offset = plan.doc_offset, .config = request.bm25_config, .control = request.control, .stats = stats, .constrained = requestHasDocNumConstraints(request) or producers.present(), .planning = true, .summaries_only = true, .exact_summaries = true };
    defer refinement.deinit();
    return (try refinement.buildRequest(bq)).segmentBound();
}

fn scoreStreamingBoolRangeCached(snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints, work: StreamingBoolParallel.Work, arena: *std.heap.ArenaAllocator, collector: *FastTopK, shared: ?*StreamingBoolParallel, cache: ?*StreamingBoolPreparedCache) !void {
    const plan = work.plan;
    try collector.flushPending();
    if (streamingCutoff(collector, shared)) |cutoff| {
        const worst = cutoff.doc_id;
        const threshold = cutoff.score;
        if (std.math.isFinite(plan.score_upper_bound) and (plan.score_upper_bound < threshold or (plan.score_upper_bound == threshold and @as(u64, plan.doc_offset) + work.first > worst))) {
            collector.pruned = true;
            if (request.diagnostics) |diagnostics| diagnostics.segments_pruned +|= 1;
            return;
        }
    }
    const offset = plan.doc_offset;
    var gate = CandidateGate.init(collector, @as(u64, offset) + work.end);
    const initial = gate.listTarget(offset + work.first) orelse return;
    _ = arena.reset(.retain_capacity);
    if (snap.text_statistics) |reader| if (reader.hierarchical) if (streamingCutoff(collector, shared)) |cutoff| {
        // Coarse hierarchy bounds avoid all leaf reads in the initial prepass.
        // Refine a surviving segment in one batched exact-statistics read before
        // opening its dictionaries, postings or prepared scoring state.
        const ceiling = if (cache) |prepared| try prepared.exactBound(plan, arena.allocator()) else try exactStreamingBoolBound(snap, bq, request, stats, producers, plan, arena.allocator());
        if (std.math.isFinite(ceiling) and (ceiling < cutoff.score or (ceiling == cutoff.score and @as(u64, offset) + work.first > cutoff.doc_id))) {
            collector.pruned = true;
            if (request.diagnostics) |diagnostics| diagnostics.segments_pruned +|= 1;
            return;
        }
    };
    // Bind payload authority only after both metadata ceilings survive.
    var selected_segment = try snap.leaseSegment(plan.segment_idx);
    defer selected_segment.deinit();
    const segment = selected_segment.entry;
    try collector.beginSegment(offset, segment.reader.doc_count);
    segment.beginAccess();
    defer segment.endAccess();
    _ = arena.reset(.retain_capacity);
    var lease = if (cache) |prepared| try prepared.get(plan) else null;
    defer if (lease) |*selected| selected.release();
    var builder: StreamingBoolBuilder = .{ .a = arena.allocator(), .snap = snap, .segment = segment, .offset = offset, .config = request.bm25_config, .control = request.control, .stats = stats, .constrained = requestHasDocNumConstraints(request) or producers.present(), .diagnostics = request.diagnostics };
    defer builder.deinit();
    const root = if (lease) |selected| try builder.instantiate(selected.owner.root) else try builder.buildRequest(bq);
    if (request.diagnostics) |diagnostics| {
        diagnostics.segments_searched += 1;
        for (builder.nodes.items) |node| if (node.term != null) {
            diagnostics.postings_iterators_opened += 1;
        };
    }
    segment.shared.lockDeletionShared();
    defer segment.shared.unlockDeletionShared();
    var first = initial - offset;
    var candidates: usize = 0;
    var ceiling_cache: ?StreamingBoolNode.Bound = null;
    while (first < work.end) {
        const allowed = collector.nextAllowed(&gate, offset + first);
        if (allowed >= gate.end) break;
        const target: u32 = @intCast(allowed - offset);
        if (streamingCutoff(collector, shared)) |cutoff| {
            const worst = cutoff.doc_id;
            const ceiling = if (ceiling_cache) |cached| if (target <= cached.last) cached else try root.bound(target) else try root.bound(target);
            ceiling_cache = ceiling;
            const threshold = cutoff.score;
            if (std.math.isFinite(ceiling.upper) and (ceiling.upper < threshold or (ceiling.upper == threshold and allowed > worst))) {
                collector.pruned = true;
                if (request.diagnostics) |diagnostics| diagnostics.boolean_chunks_skipped += 1;
                first = ceiling.last + 1;
                continue;
            }
        }
        const hit = (try root.approximate(target)) orelse break;
        if (hit.doc >= work.end) break;
        const selected = collector.nextAllowed(&gate, offset + hit.doc);
        if (selected >= gate.end) break;
        if (selected > offset + hit.doc) {
            first = @intCast(selected - offset);
            continue;
        }
        if (!isSegmentDocDeleted(segment, hit.doc) and try root.verify()) try collector.collect(offset + hit.doc, root.current.?.score);
        first = hit.doc + 1;
        candidates += 1;
        if (candidates % 128 == 0 and collector.worstCompetitiveDocId() != null) if (shared) |owner| {
            try collector.flushPending();
            try owner.publishLocal(collector);
        };
    }
    try collector.flushPending();
}

// Workers own bounded page-backed scratch and heaps; query-owned provider state
// and result admission share one coordinator. No worker touches a caller arena
// concurrently with an adaptive provider's stored allocator.
const StreamingBoolParallel = struct {
    const scheduler = @import("../sql/parallel_scheduler.zig");
    const workspace_bytes = 8 * 1024 * 1024;
    const Work = struct { plan: index_mod.IndexSnapshot.TextSegmentPlan, first: u32, end: u32 };
    /// At most one extra range per segment plus 4096 ranges for the corpus.
    /// Large single segments can share lanes without a serial whole-file seed.
    fn rangeGrain(snap: *const index_mod.IndexSnapshot) u32 {
        return @max(4096, @as(u32, @intCast((@as(u64, snap.scoringDocCount()) + 4095) / 4096)));
    }
    fn reusesSegments(snap: *const index_mod.IndexSnapshot) bool {
        const grain = rangeGrain(snap);
        for (snap.segments) |segment| if (segment.reader.doc_count > grain) return true;
        return false;
    }
    fn partition(a: Allocator, snap: *const index_mod.IndexSnapshot, plans: []const index_mod.IndexSnapshot.TextSegmentPlan) ![]Work {
        const grain = rangeGrain(snap);
        var count: usize = 0;
        for (plans) |plan| count += @intCast((@as(u64, snap.segments[plan.segment_idx].reader.doc_count) + grain - 1) / grain);
        const work = try a.alloc(Work, count);
        var i: usize = 0;
        for (plans) |plan| {
            const total = snap.segments[plan.segment_idx].reader.doc_count;
            var first: u32 = 0;
            while (first < total) {
                const end = @min(total, first +| grain);
                work[i] = .{ .plan = plan, .first = first, .end = end };
                i += 1;
                first = end;
            }
        }
        return work;
    }
    const Adapter = struct {
        owner: *StreamingBoolParallel,
        producer: query_mod.DocNumProducer,
        complete: std.atomic.Value(?*const roaring.RoaringBitmap) = .init(null),
        fn produce(raw: *anyopaque, a: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.complete.load(.acquire)) |bitmap| return fromComplete(bitmap, a, offset, count, candidates);
            try self.owner.lock();
            defer self.owner.mutex.unlock(self.owner.io);
            // Another lane may have completed membership while this batch
            // waited for the coordinator. Refine only its bounded candidates.
            if (self.complete.load(.acquire)) |bitmap| return fromComplete(bitmap, a, offset, count, candidates);
            const selected = try self.producer.produce(self.producer.ptr, a, offset, count, candidates);
            self.owner.refreshProviders();
            return selected;
        }
        fn fromComplete(bitmap: *const roaring.RoaringBitmap, a: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const input = candidates orelse return bitmap.sliceRebased(a, offset, @as(u64, offset) + count);
            var result = roaring.RoaringBitmap.init(a);
            errdefer result.deinit();
            var it = input.iterator();
            while (it.next()) |doc| {
                if (doc >= count) return error.InvalidArgument;
                if (bitmap.contains(offset + doc)) try result.add(doc);
            }
            return result;
        }
        fn materialized(raw: *anyopaque) ?*const roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.complete.load(.acquire);
        }
        fn wrapped(self: *@This()) query_mod.DocNumProducer {
            return .{ .ptr = self, .produce = produce, .materialized = if (self.producer.materialized != null) materialized else null };
        }
    };
    io: std.Io,
    snap: *const index_mod.IndexSnapshot,
    bq: BoolQuery,
    request: SearchRequest,
    stats: *StreamingBoolStats,
    work: []const Work,
    next_work: std.atomic.Value(usize) = .init(0),
    retries: []bool,
    collector: *FastTopK,
    prepared: ?*StreamingBoolPreparedCache = null,
    include: ?Adapter = null,
    exclude: ?Adapter = null,
    mutex: std.Io.Mutex = .init,
    cutoff_valid: std.atomic.Value(bool) = .init(false),
    cutoff: platform_atomic.Value(u64) = .init(0),
    fn lock(self: *@This()) !void {
        try self.mutex.lock(self.io);
    }
    // Completion is one-way and its bitmap is immutable. Publish it once;
    // posting navigation then borrows it without a coordinator lock per doc.
    fn refreshProviders(self: *@This()) void {
        for ([_]?*Adapter{ if (self.include) |*value| value else null, if (self.exclude) |*value| value else null }) |maybe| if (maybe) |adapter| {
            if (adapter.complete.load(.acquire) == null) if (adapter.producer.materialized) |get| if (get(adapter.producer.ptr)) |bitmap| adapter.complete.store(bitmap, .release);
        };
    }
    fn publish(self: *@This()) void {
        self.publishCutoff(self.collector);
    }
    fn publishCutoff(self: *@This(), collector: *const FastTopK) void {
        if (collector.worstCompetitiveDocId()) |doc| {
            const next: scorer_mod.ScoredHit = .{ .doc_id = doc, .score = collector.minCompetitiveScore() };
            if (self.cutoff_valid.load(.acquire)) {
                const bits = self.cutoff.load(.acquire);
                const prior: scorer_mod.ScoredHit = .{ .doc_id = @truncate(bits), .score = @bitCast(@as(u32, @truncate(bits >> 32))) };
                if (!scorer_mod.scoredHitBetterThan(next, prior)) return;
            }
            self.cutoff.store((@as(u64, @as(u32, @bitCast(next.score))) << 32) | doc, .release);
            self.cutoff_valid.store(true, .release);
            if (self.request.diagnostics) |diagnostics| diagnostics.boolean_cutoff_publications +|= 1;
        }
    }
    fn publishLocal(self: *@This(), collector: *const FastTopK) !void {
        try self.lock();
        defer self.mutex.unlock(self.io);
        // This lane has k unique admitted winners. Publish their safe cutoff
        // without merging duplicate hits. A cap retry rescans its full range
        // using only retained global winners after every worker has joined.
        self.publishCutoff(collector);
    }
    fn merge(self: *@This(), local: *FastTopK, diagnostics: SearchDiagnostics) !void {
        try self.lock();
        defer self.mutex.unlock(self.io);
        // Global heap storage was reserved before tasks started. Admission never
        // allocates from the request allocator while providers may use it.
        for (local.hits.items) |hit| try scorer_mod.offerTopKWithRank(self.collector.alloc, &self.collector.hits, self.collector.k, hit, self.collector.tie_rank);
        self.collector.total_count += local.total_count;
        self.collector.pruned = self.collector.pruned or local.pruned;
        if (self.request.diagnostics) |target| inline for (@typeInfo(SearchDiagnostics).@"struct".field_names) |name| {
            @field(target, name) +|= @field(diagnostics, name);
        };
        self.publish();
    }
    fn run(self: *@This(), limit: usize) anyerror!void {
        var budget: @import("../sparse/ordinal_lookup.zig").MaskBudget = .{ .backing = std.heap.page_allocator, .limit = limit };
        const a = budget.allocator();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const producers: ProducerConstraints = .{ .include = if (self.include) |*adapter| adapter.wrapped() else null, .exclude = if (self.exclude) |*adapter| adapter.wrapped() else null };
        var local: FastTopK = .{ .tie_rank = self.request.tie_rank, .alloc = a, .k = self.collector.k, .after = self.request.search_after, .minimum_competitive_score = self.request.minimum_competitive_score, .producers = producers, .doc_num_predicate = self.request.doc_num_predicate, .filter_doc_bitmap = self.request.filter_doc_bitmap, .exclude_doc_bitmap = self.request.exclude_doc_bitmap, .filter_doc_nums = self.request.filter_doc_nums, .filter_doc_nums_positive = self.request.filter_doc_nums_positive, .exclude_doc_nums = self.request.exclude_doc_nums };
        defer local.deinit();
        while (true) {
            const index = self.next_work.fetchAdd(1, .monotonic);
            if (index >= self.work.len) break;
            local.hits.clearRetainingCapacity();
            local.total_count = 0;
            local.pruned = false;
            local.pending_count = 0;
            var diagnostics: SearchDiagnostics = .{};
            var request = self.request;
            request.diagnostics = &diagnostics;
            scoreStreamingBoolRange(self.snap, self.bq, request, self.stats, producers, self.work[index], &arena, &local, self) catch |err| {
                if (err == error.OutOfMemory and budget.exhausted) {
                    self.retries[index] = true;
                    local.pending_count = 0;
                    budget.exhausted = false;
                    continue;
                }
                return err;
            };
            diagnostics.boolean_range_tasks += 1;
            try self.merge(&local, diagnostics);
        }
    }
};

fn preferParallelText(snap: *const index_mod.IndexSnapshot) bool {
    if (snap.scoringDocCount() < 4096) return false;
    if (snap.read_context_io != null) return true;
    for (snap.segments) |segment| if (segment.query_source) |source| if (source == .ranges and source.ranges.read_io != null) return true;
    return false;
}

/// Fixed frontier for broad terms, ordered by conservative range score bounds.
/// Immutable-ID intervals preserve membership; strict pruning preserves ties.
const StreamingBoolRangePlanner = struct {
    const Node = struct { first: usize, end: usize, upper: f32 };
    snap: *const index_mod.IndexSnapshot,
    bq: BoolQuery,
    request: SearchRequest,
    stats: *StreamingBoolStats,
    producers: ProducerConstraints,
    heap: []Node,
    len: usize = 0,
    scratch: std.heap.ArenaAllocator,
    fn init(snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints) !@This() {
        var self: @This() = .{ .snap = snap, .bq = bq, .request = request, .stats = stats, .producers = producers, .heap = try std.heap.page_allocator.alloc(Node, 4096), .scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator) };
        errdefer self.deinit();
        self.push(.{ .first = 0, .end = snap.segments.len, .upper = try self.bound(0, snap.segments.len) });
        return self;
    }
    fn deinit(self: *@This()) void {
        self.scratch.deinit();
        std.heap.page_allocator.free(self.heap);
    }
    fn better(left: Node, right: Node) bool {
        return left.upper > right.upper or (left.upper == right.upper and left.first < right.first);
    }
    fn push(self: *@This(), node: Node) void {
        std.debug.assert(self.len < self.heap.len);
        var index: usize = self.len;
        self.len += 1;
        while (index != 0) {
            const parent = (index - 1) / 2;
            if (!better(node, self.heap[parent])) break;
            self.heap[index] = self.heap[parent];
            index = parent;
        }
        self.heap[index] = node;
    }
    fn pop(self: *@This()) Node {
        const result = self.heap[0];
        self.len -= 1;
        if (self.len == 0) return result;
        const last = self.heap[self.len];
        var index: usize = 0;
        while (index * 2 + 1 < self.len) {
            var child = index * 2 + 1;
            if (child + 1 < self.len and better(self.heap[child + 1], self.heap[child])) child += 1;
            if (!better(self.heap[child], last)) break;
            self.heap[index] = self.heap[child];
            index = child;
        }
        self.heap[index] = last;
        return result;
    }
    fn bound(self: *@This(), first: usize, end: usize) !f32 {
        _ = self.scratch.reset(.retain_capacity);
        const reader = self.snap.text_statistics.?;
        const ordinal = reader.routing[first].segment_idx;
        if (ordinal >= self.snap.segments.len) return error.InvalidArgument;
        var builder: StreamingBoolBuilder = .{ .a = self.scratch.allocator(), .snap = self.snap, .segment = &self.snap.segments[ordinal], .offset = 0, .config = self.request.bm25_config, .control = self.request.control, .stats = self.stats, .constrained = requestHasDocNumConstraints(self.request) or self.producers.present(), .planning = true, .summaries_only = true, .summary_range = .{ .first = first, .end = end } };
        defer builder.deinit();
        return (try builder.buildRequest(self.bq)).segmentBound();
    }
    fn next(self: *@This(), collector: *FastTopK, output: []index_mod.IndexSnapshot.TextSegmentPlan) !?[]const index_mod.IndexSnapshot.TextSegmentPlan {
        while (self.len != 0) {
            try self.snap.checkScoringReadContext();
            const node = self.pop();
            if (streamingCutoff(collector, null)) |cutoff| if (node.upper < cutoff.score) {
                collector.pruned = true;
                if (self.request.diagnostics) |d| d.segments_pruned +|= @intCast(node.end - node.first);
                continue;
            };
            if (node.end - node.first > output.len and self.len + 2 <= self.heap.len) {
                const middle = node.first + (node.end - node.first) / 2;
                self.push(.{ .first = node.first, .end = middle, .upper = try self.bound(node.first, middle) });
                self.push(.{ .first = middle, .end = node.end, .upper = try self.bound(middle, node.end) });
                continue;
            }
            const end = @min(node.end, node.first + output.len);
            if (end < node.end) self.push(.{ .first = end, .end = node.end, .upper = node.upper });
            const routing = self.snap.text_statistics.?.routing;
            for (output[0 .. end - node.first], routing[node.first..end]) |*plan, candidate| {
                if (candidate.segment_idx >= self.snap.segments.len) return error.InvalidArgument;
                plan.* = .{ .segment_idx = candidate.segment_idx, .doc_offset = candidate.doc_offset, .score_upper_bound = node.upper };
            }
            return output[0 .. end - node.first];
        }
        return null;
    }
};

fn scoreStreamingBoolPlans(alloc: Allocator, snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, stats: *StreamingBoolStats, producers: ProducerConstraints, plans: []const index_mod.IndexSnapshot.TextSegmentPlan, arena: *std.heap.ArenaAllocator, collector: *FastTopK, cache: ?*StreamingBoolPreparedCache, io: ?std.Io) !void {
    if (request.diagnostics) |diagnostics| diagnostics.segments_considered +|= @intCast(plans.len);
    const scheduler = StreamingBoolParallel.scheduler;
    const work = if (io != null and snap.scoringDocCount() >= 4096) try StreamingBoolParallel.partition(alloc, snap, plans) else try alloc.alloc(StreamingBoolParallel.Work, 0);
    defer alloc.free(work);
    const lanes = if (work.len > 1) @min(4, scheduler.global().fanout(work.len - 1, 32 * 1024 * 1024, StreamingBoolParallel.workspace_bytes)) else 1;
    const scoring_cache = if (lanes > 1 or snap.segments.len > 16) cache else null;
    if (lanes == 1) {
        for (plans) |plan| try scoreStreamingBoolRangeCached(snap, bq, request, stats, producers, .{ .plan = plan, .first = 0, .end = snap.segments[plan.segment_idx].reader.doc_count }, arena, collector, null, scoring_cache);
    } else {
        // A bounded first range seeds the cutoff; its entire segment need not
        // finish before other lanes start scoring disjoint ranges.
        try scoreStreamingBoolRangeCached(snap, bq, request, stats, producers, work[0], arena, collector, null, cache);
        try collector.hits.ensureTotalCapacity(collector.alloc, collector.k);
        const retries = try alloc.alloc(bool, work.len - 1);
        defer alloc.free(retries);
        @memset(retries, false);
        var shared: StreamingBoolParallel = .{ .io = io.?, .snap = snap, .bq = bq, .request = request, .stats = stats, .work = work[1..], .retries = retries, .collector = collector, .prepared = cache };
        if (producers.include) |producer| shared.include = .{ .owner = &shared, .producer = producer };
        if (producers.exclude) |producer| shared.exclude = .{ .owner = &shared, .producer = producer };
        shared.refreshProviders();
        shared.publish();
        var tasks: [4]?scheduler.Task(anyerror!void) = @splat(null);
        defer for (&tasks) |*slot| if (slot.*) |*task| if (task.future != null) {
            task.cancel(io.?) catch {};
        };
        var submitted: u64 = 0;
        for (1..lanes) |lane| {
            tasks[lane] = scheduler.global().submit(io.?, StreamingBoolParallel.workspace_bytes, StreamingBoolParallel.run, .{ &shared, StreamingBoolParallel.workspace_bytes });
            if (tasks[lane] == null) try shared.run(StreamingBoolParallel.workspace_bytes) else submitted += 1;
        }
        try shared.run(StreamingBoolParallel.workspace_bytes);
        for (&tasks) |*slot| if (slot.*) |*task| try task.await(io.?);
        if (request.diagnostics) |diagnostics| diagnostics.boolean_parallel_tasks += submitted;
        for (shared.work, retries) |range, retry| if (retry) {
            if (request.diagnostics) |diagnostics| diagnostics.boolean_workspace_retries += 1;
            try scoreStreamingBoolRangeCached(snap, bq, request, stats, producers, range, arena, collector, null, cache);
        };
    }
}

fn executeStreamingTextBool(alloc: Allocator, snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest, producers: ProducerConstraints) !?SearchResult {
    if (request.aggregations.len != 0 or !canStreamBool(.{ .bool_query = bq }, 0)) return null;
    var collector: FastTopK = .{ .tie_rank = request.tie_rank, .alloc = alloc, .k = @min(snap.liveDocCount(), request.k +| request.offset), .after = request.search_after, .minimum_competitive_score = request.minimum_competitive_score, .producers = producers, .doc_num_predicate = request.doc_num_predicate, .filter_doc_bitmap = request.filter_doc_bitmap, .exclude_doc_bitmap = request.exclude_doc_bitmap, .filter_doc_nums = request.filter_doc_nums, .filter_doc_nums_positive = request.filter_doc_nums_positive, .exclude_doc_nums = request.exclude_doc_nums };
    defer collector.deinit();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var stats_arena = std.heap.ArenaAllocator.init(alloc);
    defer stats_arena.deinit();
    var stats: StreamingBoolStats = .{ .a = stats_arena.allocator(), .snap = snap, .count = snap.scoringDocCount(), .overrides = request.distributed_text_stats, .preparation = if (request.text_navigation_plan) |prepared| if (prepared.stats.count == snap.scoringDocCount() and request.distributed_text_stats.len == 0) prepared else null else null };
    try stats.collect(.{ .bool_query = bq });
    try stats.load();
    var lowerer: LoweredText.Lowerer = .{ .a = stats.a, .stats = &stats, .constrained = requestHasDocNumConstraints(request) or producers.present() };
    stats.lowered = if (stats.preparation) |prepared|
        prepared.scoringRoot(.{ .bool_query = bq }, lowerer.constrained) orelse try lowerer.lower(.{ .bool_query = bq })
    else
        try lowerer.lower(.{ .bool_query = bq });
    var io: ?std.Io = snap.read_context_io;
    for (snap.segments) |segment| if (segment.query_source) |source| if (source == .ranges and source.ranges.read_io != null) {
        io = source.ranges.read_io;
        break;
    };
    const reuse_preparation = snap.segments.len > 16 or StreamingBoolParallel.reusesSegments(snap);
    var prepared: ?StreamingBoolPreparedCache = if (io != null and reuse_preparation) .{ .io = io.?, .snap = snap, .bq = bq, .request = request, .stats = &stats, .producers = producers } else null;
    defer if (prepared) |*cache| cache.deinit();
    const cache = if (prepared) |*value| value else null;
    const sparse = if (stats.lowered) |root| try root.candidateSegments(stats.a, &stats) else null;
    const hierarchical = if (snap.text_statistics) |reader| reader.range_summary != null and reader.routing.len == snap.segments.len and reader.routing.len > 16 else false;
    if (hierarchical and (sparse == null or sparse.?.len >= (snap.segments.len + 1) / 2)) {
        var planner = try StreamingBoolRangePlanner.init(snap, bq, request, &stats, producers);
        defer planner.deinit();
        var batch: [64]index_mod.IndexSnapshot.TextSegmentPlan = undefined;
        var batch_arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer batch_arena.deinit();
        while (try planner.next(&collector, &batch)) |plans| {
            try scoreStreamingBoolPlans(batch_arena.allocator(), snap, bq, request, &stats, producers, plans, &arena, &collector, cache, io);
            _ = batch_arena.reset(.free_all);
        }
    } else {
        const plans = try planStreamingBoolSegmentsSelected(alloc, &arena, snap, bq, request, &stats, producers, cache, sparse);
        defer alloc.free(plans);
        try scoreStreamingBoolPlans(alloc, snap, bq, request, &stats, producers, plans, &arena, &collector, cache, io);
    }
    if (request.diagnostics) |diagnostics| if (cache) |value| {
        diagnostics.boolean_segment_preparations += value.preparations.load(.monotonic);
        diagnostics.boolean_prepared_reuses += value.reuses.load(.monotonic);
    };
    const hits = try collector.finish();
    defer alloc.free(hits);
    if (request.diagnostics) |diagnostics| diagnostics.boolean_candidates_scored += collector.total_count;
    return try buildResult(alloc, snap, hits, collector.total_count, if (collector.pruned) .gte else .exact, request);
}

fn executeBool(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    bq: BoolQuery,
    request: SearchRequest,
) anyerror!SearchResult {
    if (preferParallelText(snap)) if (try executeStreamingTextBool(alloc, snap, bq, request, .{})) |result| return result;
    if (bq.boost == 1 and bq.should.len == 0 and bq.must.len >= 1 and bq.must.len <= 2 and bq.must_not.len <= 1 and
        request.filter_doc_bitmap == null and request.exclude_doc_bitmap == null)
    {
        const producer_include = bq.must.len == 2 and bq.must[1] == .doc_num and bq.must[1].doc_num.producer != null and bq.must[1].doc_num.boost == 0;
        const producer_exclude = bq.must_not.len == 1 and bq.must_not[0] == .doc_num and bq.must_not[0].doc_num.producer != null;
        const native_include = bq.must.len == 1 or (bq.must[1] == .doc_num and bq.must[1].doc_num.ids.len == 0 and bq.must[1].doc_num.boost == 0 and (bq.must[1].doc_num.bitmap != null or producer_include));
        const native_exclude = bq.must_not.len == 0 or (bq.must_not[0] == .doc_num and bq.must_not[0].doc_num.ids.len == 0 and (bq.must_not[0].doc_num.bitmap != null or producer_exclude));
        if ((producer_include or producer_exclude) and native_include and native_exclude) {
            var constrained = request;
            if (bq.must.len == 2 and !producer_include) constrained.filter_doc_bitmap = bq.must[1].doc_num.bitmap;
            if (bq.must_not.len == 1 and !producer_exclude) constrained.exclude_doc_bitmap = bq.must_not[0].doc_num.bitmap;
            const producers: ProducerConstraints = .{
                .include = if (producer_include) bq.must[1].doc_num.producer else null,
                .exclude = if (producer_exclude) bq.must_not[0].doc_num.producer else null,
            };
            const base = bq.must[0];
            const simple: ?BoolQuery = switch (base) {
                .term, .match, .phrase, .term_phrase, .multi_phrase, .prefix, .wildcard, .regexp, .fuzzy => .{ .should = &.{base} },
                .bool_query => |query| query,
                else => null,
            };
            if (simple) |query| {
                if (preferParallelText(snap)) if (try executeStreamingTextBool(alloc, snap, query, constrained, producers)) |result| return result;
                if (try executeSimpleTextBoolWithProducers(alloc, snap, query, constrained, producers)) |result| return result;
                if (try executeStreamingTextBool(alloc, snap, query, constrained, producers)) |result| return result;
            }
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const filter = try searchQueryToFilterArena(arena.allocator(), .{ .bool_query = bq });
            var membership = try snap.executeFilterBitmap(alloc, filter.withControl(request.control));
            defer membership.deinit();
            constrained = request;
            constrained.query = bq.must[0];
            constrained.filter_doc_bitmap = &membership;
            constrained.graph_queries = &.{};
            return execute(alloc, snap, constrained);
        }

        var constrained = request;
        var recognized = bq.must.len == 2 or bq.must_not.len == 1;
        if (bq.must.len == 2) {
            if (bq.must[1] == .doc_num and bq.must[1].doc_num.ids.len == 0 and bq.must[1].doc_num.boost == 0 and bq.must[1].doc_num.bitmap != null)
                constrained.filter_doc_bitmap = bq.must[1].doc_num.bitmap
            else
                recognized = false;
        }
        if (bq.must_not.len == 1) {
            if (bq.must_not[0] == .doc_num and bq.must_not[0].doc_num.ids.len == 0 and bq.must_not[0].doc_num.bitmap != null)
                constrained.exclude_doc_bitmap = bq.must_not[0].doc_num.bitmap
            else
                recognized = false;
        }
        if (recognized) {
            constrained.query = bq.must[0];
            constrained.graph_queries = &.{};
            return execute(alloc, snap, constrained);
        }
    }
    if (try executeSimpleTextBool(alloc, snap, bq, request)) |result| return result;
    if (try executeStreamingTextBool(alloc, snap, bq, request, .{})) |result| return result;
    return executeBoolAllHit(alloc, snap, bq, request);
}

fn queryHasDeferredProducer(query: SearchQuery) bool {
    return switch (query) {
        .doc_num => |d| d.producer != null,
        .bool_query => |b| blk: {
            for ([_][]const SearchQuery{ b.must, b.should, b.must_not }) |children| for (children) |child| {
                if (queryHasDeferredProducer(child)) break :blk true;
            };
            break :blk false;
        },
        else => false,
    };
}

fn queryHasIndexedMembership(query: SearchQuery) bool {
    return switch (query) {
        .knn, .hybrid => false,
        .doc_num => |d| d.producer == null,
        .bool_query => |b| blk: {
            for ([_][]const SearchQuery{ b.must, b.should, b.must_not }) |children| for (children) |child| {
                if (!queryHasIndexedMembership(child)) break :blk false;
            };
            break :blk true;
        },
        else => true,
    };
}

// A mixed subtree can still contain required indexed predicates. Descend only
// through positive must edges: optional OR branches and exclusions cannot bound
// every result. Wholly indexed subtrees retain their complete Boolean semantics.
fn appendRequiredIndexedBounds(alloc: Allocator, clauses: *std.ArrayListUnmanaged(query_mod.Filter), query: SearchQuery) anyerror!void {
    if (query == .match_all) return;
    if (queryHasIndexedMembership(query)) {
        try clauses.append(alloc, try searchQueryToFilterArena(alloc, query));
    } else if (query == .bool_query) {
        for (query.bool_query.must) |child| try appendRequiredIndexedBounds(alloc, clauses, child);
    }
}

// Only required clauses establish a safe candidate bound. Optional/disjunctive
// producer branches must never be used to discard a different branch's rows.
fn indexedMustCandidates(alloc: Allocator, snap: *const index_mod.IndexSnapshot, bq: BoolQuery, request: SearchRequest) !?roaring.RoaringBitmap {
    if (!queryHasDeferredProducer(.{ .bool_query = bq })) return null;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var clauses = std.ArrayListUnmanaged(query_mod.Filter).empty;
    try appendRequiredIndexedBounds(arena.allocator(), &clauses, .{ .bool_query = bq });
    if (clauses.items.len == 0) return null;
    var required: [2]query_mod.Filter = undefined;
    var stages: [2]query_mod.Filter = undefined;
    var excluded: [2]query_mod.Filter = undefined;
    const filter = filterWithDocNumConstraints(.{ .bool_filter = .{ .must = clauses.items, .should = &.{}, .must_not = &.{} } }, request, &required, &excluded, &stages);
    return try snap.executeFilterBitmap(alloc, filter.withControl(request.control));
}

/// Scoring fallback for trees containing deferred membership. Indexed required
/// clauses establish a bound first; score accumulation keeps caller order.
fn executeBoolAllHit(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    bq: BoolQuery,
    original_request: SearchRequest,
) anyerror!SearchResult {
    var candidates = try indexedMustCandidates(alloc, snap, bq, original_request);
    defer if (candidates) |*bitmap| bitmap.deinit();
    var request = original_request;
    if (candidates) |*bitmap| request.filter_doc_bitmap = bitmap;
    var combined: ScoreMap = .{};
    var initialized = false;
    defer combined.deinit(alloc);
    const effective_min_should: u32 = if (bq.should.len > 0 and
        bq.min_should == 0 and
        bq.must.len == 0 and
        !bq.pure_should_optional) 1 else bq.min_should;

    for (bq.must) |sub_query| {
        const sub_hits = try executeQueryAllScored(alloc, snap, sub_query, request);
        defer alloc.free(sub_hits);
        if (!initialized) {
            combined = try scoreMapFromHits(alloc, sub_hits);
            initialized = true;
        } else {
            try intersectScoresWithHits(alloc, &combined, sub_hits);
        }
    }

    const uses_baseline = bq.must.len == 0 and (bq.pure_should_optional or bq.should.len == 0);
    if (uses_baseline) {
        combined = try buildBaselineScoreMap(alloc, snap, request, if (bq.pure_should_optional) 0.0 else 1.0);
        initialized = true;
    }

    if (bq.should.len > 0) {
        if (!initialized) {
            var should_counts = std.AutoHashMap(u64, u32).init(alloc);
            defer should_counts.deinit();
            for (bq.should) |sub_query| {
                const sub_hits = try executeQueryAllScored(alloc, snap, sub_query, request);
                defer alloc.free(sub_hits);
                try addScoresFromHits(alloc, &combined, sub_hits);
                if (effective_min_should > 1) {
                    for (sub_hits) |hit| {
                        const entry = try should_counts.getOrPut(hit.doc_id);
                        if (!entry.found_existing) entry.value_ptr.* = 0;
                        entry.value_ptr.* += 1;
                    }
                }
            }
            if (effective_min_should > 1) {
                var to_remove = std.ArrayListUnmanaged(u32).empty;
                defer to_remove.deinit(alloc);
                var it = combined.iterator();
                while (it.next()) |entry| {
                    const should_count = should_counts.get(entry.key_ptr.*) orelse 0;
                    if (should_count < effective_min_should) {
                        try to_remove.append(alloc, entry.key_ptr.*);
                    }
                }
                for (to_remove.items) |id| {
                    _ = combined.remove(id);
                }
            }
        } else {
            var should_counts = if (effective_min_should > 0) std.AutoHashMap(u64, u32).init(alloc) else null;
            defer if (should_counts) |*counts| counts.deinit();
            for (bq.should) |sub_query| {
                const sub_hits = try executeQueryAllScored(alloc, snap, sub_query, request);
                defer alloc.free(sub_hits);
                try addOptionalScoresFromHits(alloc, &combined, sub_hits);
                if (should_counts) |*counts| {
                    for (sub_hits) |hit| {
                        if (combined.contains(hit.doc_id)) {
                            const entry = try counts.getOrPut(hit.doc_id);
                            if (!entry.found_existing) entry.value_ptr.* = 0;
                            entry.value_ptr.* += 1;
                        }
                    }
                }
            }
            if (should_counts) |*counts| {
                var to_remove = std.ArrayListUnmanaged(u32).empty;
                defer to_remove.deinit(alloc);
                var it = combined.iterator();
                while (it.next()) |entry| {
                    const count = counts.get(entry.key_ptr.*) orelse 0;
                    if (count < effective_min_should) {
                        try to_remove.append(alloc, entry.key_ptr.*);
                    }
                }
                for (to_remove.items) |id| {
                    _ = combined.remove(id);
                }
            }
        }
    }

    for (bq.must_not) |sub_query| {
        const sub_hits = try executeQueryAllScored(alloc, snap, sub_query, request);
        defer alloc.free(sub_hits);
        try subtractScoresFromHits(alloc, &combined, sub_hits);
    }

    // Both baseline variants already applied the constraints. Optional
    // clauses and subtraction cannot add keys outside that baseline.
    if (!uses_baseline) try applyDocNumConstraintsToScoreMap(alloc, &combined, request);

    const all_scored = try scoreMapToSortedHits(alloc, combined, bq.boost);
    defer alloc.free(all_scored);

    return buildResult(alloc, snap, all_scored, @intCast(all_scored.len), .exact, afterDocNumConstraints(request));
}

pub fn searchQueryToFilterArena(alloc: Allocator, sq: SearchQuery) anyerror!query_mod.Filter {
    return searchQueryToFilterWithPreparation(alloc, sq, null);
}
pub fn searchQueryToFilterWithPreparation(alloc: Allocator, sq: SearchQuery, prepared: ?*const TextNavigationPlan) anyerror!query_mod.Filter {
    if (prepared) |plan| if (TextNavigationPlan.sameQuery(sq, plan.query)) return plan.membership;
    return switch (sq) {
        .match_none => .{ .match_none = {} },
        .match_all => .{ .match_all = {} },
        .term_phrase => |pq| .{ .phrase = .{
            .field = pq.field,
            .terms = pq.terms,
            .slop = 0,
            .max_edits = pq.max_edits,
            .auto_fuzzy = pq.auto_fuzzy,
        } },
        .multi_phrase => |pq| .{ .multi_phrase = .{
            .field = pq.field,
            .term_alternatives = pq.terms,
            .slop = 0,
            .max_edits = pq.max_edits,
            .auto_fuzzy = pq.auto_fuzzy,
        } },
        .term => |tq| .{ .term = .{ .field = tq.field, .term = tq.term } },
        .fuzzy => |fq| .{ .fuzzy = .{
            .field = fq.field,
            .term = fq.term,
            .max_edits = if (fq.auto_fuzzy)
                (if (fq.term.len > 5) 2 else if (fq.term.len > 2) 1 else 0)
            else
                fq.max_edits,
            .prefix_len = fq.prefix_len,
        } },
        .numeric_range => |rq| try nativeNumericRange(rq),
        .date_range => |rq| .{ .date_range = .{
            .field = rq.field,
            .start_ns = rq.start_ns,
            .end_ns = rq.end_ns,
            .inclusive_start = rq.inclusive_start,
            .inclusive_end = rq.inclusive_end,
        } },
        .doc_id => |dq| .{ .doc_id = .{ .doc_ids = dq.ids } },
        .doc_num => |dq| dq.filter(),
        .bool_field => |bq| .{ .bool_field = .{ .field = bq.field, .value = bq.value } },
        .geo_distance => |gq| .{ .geo_distance = .{
            .field = gq.field,
            .center = gq.center,
            .radius_meters = gq.radius_meters,
        } },
        .geo_bbox => |gq| .{ .geo_bbox = .{
            .field = gq.field,
            .min_lat = gq.min_lat,
            .min_lon = gq.min_lon,
            .max_lat = gq.max_lat,
            .max_lon = gq.max_lon,
        } },
        .term_range => |rq| .{ .term_range = .{
            .field = rq.field,
            .min = rq.min,
            .max = rq.max,
            .inclusive_min = rq.inclusive_min,
            .inclusive_max = rq.inclusive_max,
        } },
        .ip_range => |iq| .{ .ip_range = .{
            .field = iq.field,
            .cidr = iq.cidr,
        } },
        .geo_shape => |gq| .{ .geo_shape = .{
            .field = gq.field,
            .relation = geoShapeFilterRelation(gq.relation),
            .polygons = gq.polygons,
        } },
        .match => |mq| blk: {
            const analyzed = try QueryTextAnalysis.init(alloc, mq);
            defer analyzed.deinit(alloc);
            const tokens = analyzed.tokens;
            if (tokens.len == 0) break :blk .{ .match_none = {} };
            if (tokens.len == 1) {
                break :blk .{ .term = .{
                    .field = mq.field,
                    .term = try alloc.dupe(u8, tokens[0].term),
                } };
            }
            var filters = try alloc.alloc(query_mod.Filter, tokens.len);
            for (tokens, 0..) |tok, i| {
                filters[i] = .{ .term = .{
                    .field = mq.field,
                    .term = try alloc.dupe(u8, tok.term),
                } };
            }
            break :blk .{ .bool_filter = .{ .must = &.{}, .should = filters, .must_not = &.{} } };
        },
        .phrase => |pq| (try buildPhraseFilter(alloc, pq)) orelse
            .{ .bool_filter = .{ .must = &.{}, .should = &.{}, .must_not = &.{} } },
        .prefix => |pq| .{ .prefix = .{ .field = pq.field, .prefix = pq.prefix, .indexed_field = pq.indexed_field } },
        .wildcard => |wq| .{ .wildcard = .{ .field = wq.field, .pattern = wq.pattern } },
        .regexp => |rq| .{ .regexp = .{ .field = rq.field, .pattern = rq.pattern } },
        .bool_query => |bq| blk: {
            const must = try searchQuerySliceToFilterSliceArena(alloc, bq.must, prepared);
            var should = try searchQuerySliceToFilterSliceArena(alloc, bq.should, prepared);
            const must_not = try searchQuerySliceToFilterSliceArena(alloc, bq.must_not, prepared);
            const filter_must = if (must.len == 0 and (bq.pure_should_optional or should.len == 0)) required: {
                const match_all = try alloc.alloc(query_mod.Filter, 1);
                match_all[0] = .{ .match_all = {} };
                break :required match_all;
            } else must;
            const effective_min_should: u32 = if (should.len > 0 and
                bq.min_should == 0 and
                filter_must.len == 0 and
                !bq.pure_should_optional) 1 else bq.min_should;
            if (effective_min_should == 1) should = try query_mod.RangeFilter.fusePointsArena(alloc, should);
            break :blk .{
                .bool_filter = .{
                    // Preserve optional should, empty Boolean and pure exclusion
                    // semantics with a universe anchor in the membership engine.
                    .must = filter_must,
                    .should = should,
                    .must_not = must_not,
                    .min_should_match = effective_min_should,
                },
            };
        },
        else => return error.InvalidArgument,
    };
}

fn searchQuerySliceToFilterSliceArena(alloc: Allocator, items: []const SearchQuery, prepared: ?*const TextNavigationPlan) anyerror![]query_mod.Filter {
    if (items.len == 0) return &.{};
    var out = try alloc.alloc(query_mod.Filter, items.len);
    for (items, 0..) |item, i| {
        out[i] = try searchQueryToFilterWithPreparation(alloc, item, prepared);
    }
    return out;
}

/// Result of queryToFilter, includes allocated resources that must be freed.
const OwnedFilter = struct {
    filter: query_mod.Filter,
    /// Duped term strings that must be freed by the caller.
    duped_terms: []const []const u8,
    /// Allocated filter slice (for bool should), or empty.
    filter_slice: []query_mod.Filter,

    pub fn deinit(self: *const OwnedFilter, alloc: Allocator) void {
        for (self.duped_terms) |dt| alloc.free(dt);
        if (self.duped_terms.len > 0) alloc.free(self.duped_terms);
        if (self.filter_slice.len > 0) alloc.free(self.filter_slice);
    }
};

/// Convert a SearchQuery to a Filter for use in sort-by-field mode.
fn queryToFilter(alloc: Allocator, sq: SearchQuery) !OwnedFilter {
    return switch (sq) {
        .match_none => .{ .filter = .{ .match_none = {} }, .duped_terms = &.{}, .filter_slice = &.{} },
        .match_all => .{ .filter = .{ .match_all = {} }, .duped_terms = &.{}, .filter_slice = &.{} },
        .term_phrase => |pq| .{
            .filter = .{ .phrase = .{ .field = pq.field, .terms = pq.terms, .slop = 0, .max_edits = pq.max_edits, .auto_fuzzy = pq.auto_fuzzy } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .multi_phrase => |pq| .{
            .filter = .{ .multi_phrase = .{ .field = pq.field, .term_alternatives = pq.terms, .slop = 0, .max_edits = pq.max_edits, .auto_fuzzy = pq.auto_fuzzy } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .term => |tq| .{ .filter = .{ .term = .{ .field = tq.field, .term = tq.term } }, .duped_terms = &.{}, .filter_slice = &.{} },
        .fuzzy => |fq| .{
            .filter = .{ .fuzzy = .{
                .field = fq.field,
                .term = fq.term,
                .max_edits = if (fq.auto_fuzzy)
                    (if (fq.term.len > 5) 2 else if (fq.term.len > 2) 1 else 0)
                else
                    fq.max_edits,
                .prefix_len = fq.prefix_len,
            } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .numeric_range => |rq| .{
            .filter = try nativeNumericRange(rq),
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .date_range => |rq| .{
            .filter = .{ .date_range = .{
                .field = rq.field,
                .start_ns = rq.start_ns,
                .end_ns = rq.end_ns,
                .inclusive_start = rq.inclusive_start,
                .inclusive_end = rq.inclusive_end,
            } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .doc_id => |dq| .{
            .filter = .{ .doc_id = .{ .doc_ids = dq.ids } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .doc_num => |dq| .{
            .filter = dq.filter(),
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .bool_field => |bq| .{
            .filter = .{ .bool_field = .{ .field = bq.field, .value = bq.value } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .geo_distance => |gq| .{
            .filter = .{ .geo_distance = .{
                .field = gq.field,
                .center = gq.center,
                .radius_meters = gq.radius_meters,
            } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .geo_bbox => |gq| .{
            .filter = .{ .geo_bbox = .{
                .field = gq.field,
                .min_lat = gq.min_lat,
                .min_lon = gq.min_lon,
                .max_lat = gq.max_lat,
                .max_lon = gq.max_lon,
            } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .term_range => |rq| .{
            .filter = .{ .term_range = .{
                .field = rq.field,
                .min = rq.min,
                .max = rq.max,
                .inclusive_min = rq.inclusive_min,
                .inclusive_max = rq.inclusive_max,
            } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .ip_range => |iq| .{
            .filter = .{ .ip_range = .{ .field = iq.field, .cidr = iq.cidr } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .geo_shape => |gq| .{
            .filter = .{ .geo_shape = .{
                .field = gq.field,
                .relation = geoShapeFilterRelation(gq.relation),
                .polygons = gq.polygons,
            } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .match => |mq| blk: {
            const analyzed = try QueryTextAnalysis.init(alloc, mq);
            defer analyzed.deinit(alloc);
            const tokens = analyzed.tokens;

            if (tokens.len == 0) break :blk OwnedFilter{ .filter = .{ .match_none = {} }, .duped_terms = &.{}, .filter_slice = &.{} };
            if (tokens.len == 1) {
                const duped = try alloc.dupe(u8, tokens[0].term);
                const duped_list = try alloc.alloc([]const u8, 1);
                duped_list[0] = duped;
                break :blk OwnedFilter{
                    .filter = .{ .term = .{ .field = mq.field, .term = duped } },
                    .duped_terms = duped_list,
                    .filter_slice = &.{},
                };
            }

            // Multiple terms -> bool should (OR)
            var term_filters = try alloc.alloc(query_mod.Filter, tokens.len);
            var duped_list = try alloc.alloc([]const u8, tokens.len);
            for (tokens, 0..) |tok, i| {
                const duped = try alloc.dupe(u8, tok.term);
                duped_list[i] = duped;
                term_filters[i] = .{ .term = .{ .field = mq.field, .term = duped } };
            }
            break :blk OwnedFilter{
                .filter = .{ .bool_filter = .{ .must = &.{}, .should = term_filters, .must_not = &.{} } },
                .duped_terms = duped_list,
                .filter_slice = term_filters,
            };
        },
        .phrase => |pq| blk: {
            const filter = (try buildPhraseFilter(alloc, pq)) orelse
                query_mod.Filter{ .bool_filter = .{ .must = &.{}, .should = &.{}, .must_not = &.{} } };
            const duped_terms = switch (filter) {
                .phrase => |pf| pf.terms,
                else => &.{},
            };
            break :blk OwnedFilter{
                .filter = filter,
                .duped_terms = duped_terms,
                .filter_slice = &.{},
            };
        },
        .prefix => |pq| .{
            .filter = .{ .prefix = .{ .field = pq.field, .prefix = pq.prefix, .indexed_field = pq.indexed_field } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .wildcard => |wq| .{
            .filter = .{ .wildcard = .{ .field = wq.field, .pattern = wq.pattern } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .regexp => |rq| .{
            .filter = .{ .regexp = .{ .field = rq.field, .pattern = rq.pattern } },
            .duped_terms = &.{},
            .filter_slice = &.{},
        },
        .bool_query => .{ .filter = .{ .match_all = {} }, .duped_terms = &.{}, .filter_slice = &.{} },
        .knn => .{ .filter = .{ .match_all = {} }, .duped_terms = &.{}, .filter_slice = &.{} },
        .hybrid => .{ .filter = .{ .match_all = {} }, .duped_terms = &.{}, .filter_slice = &.{} },
    };
}

/// Execute a search with sort-by-field (no BM25 scoring).
fn executeSort(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    request: SearchRequest,
) !SearchResult {
    var read_scope = segment_mod.TypedReadScope.init(alloc);
    defer read_scope.deinit();
    const reads = &read_scope;
    const sort_spec = request.sort.?;

    // Get matching doc IDs via filter
    const owned_filter = try queryToFilter(alloc, request.query);
    defer owned_filter.deinit(alloc);
    const doc_ids = try snap.executeFilter(alloc, owned_filter.filter.withControl(request.control));
    defer alloc.free(doc_ids);

    // Read sort field values and pair with doc IDs
    const DocVal = struct { doc_id: u32, value: f64 };
    var doc_vals = std.ArrayListUnmanaged(DocVal).empty;
    defer doc_vals.deinit(alloc);

    for (doc_ids) |did| {
        const val = try readF64ForDoc(alloc, reads, snap, did, sort_spec.field) orelse 0.0;
        try doc_vals.append(alloc, .{ .doc_id = did, .value = val });
    }

    // Sort by value
    const is_asc = sort_spec.order == .asc;
    stable_sort.sort(DocVal, doc_vals.items, is_asc, struct {
        fn cmp(asc: bool, a: DocVal, b: DocVal) bool {
            if (asc) return a.value < b.value;
            return a.value > b.value;
        }
    }.cmp);

    const total: u32 = @intCast(doc_vals.items.len);
    const start = @min(request.offset, total);
    const end = @min(start + request.k, total);
    const page = doc_vals.items[start..end];

    var hits = try alloc.alloc(ScoredHit, page.len);
    errdefer alloc.free(hits);

    for (page, 0..) |dv, i| {
        const hit = ScoredHit{
            .doc_id = dv.doc_id,
            .score = @floatCast(dv.value),
            .id = null,
            .stored_data = null,
        };
        hits[i] = hit;
    }

    errdefer freeStoredBodies(alloc, hits);
    if (request.include_stored) try populateStoredHits(alloc, snap, hits, request.diagnostics);

    // Collect aggregations over all matching docs
    var agg_results: []NamedAggResult = &.{};
    if (request.aggregations.len > 0) {
        var all_scored = try alloc.alloc(scorer_mod.ScoredHit, doc_ids.len);
        defer alloc.free(all_scored);
        for (doc_ids, 0..) |did, i| {
            all_scored[i] = .{ .doc_id = did, .score = 0.0 };
        }
        agg_results = try collectAggregations(alloc, snap, all_scored, request.aggregations);
    }

    return .{ .alloc = alloc, .hits = hits, .total_hits = total, .aggregations = agg_results };
}

/// Find the named HBC index from the request's index list.
fn findHBCIndex(request: SearchRequest, name: []const u8) ?*hbc_mod.HBCIndex {
    for (request.hbc_indexes) |ref| {
        if (std.mem.eql(u8, ref.name, name)) return ref.index;
    }
    return null;
}

/// Execute a KNN vector search.
fn executeKNN(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    kq: KNNQuery,
    request: SearchRequest,
) !SearchResult {
    const hbc_index = findHBCIndex(request, kq.index_name) orelse {
        return .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
    };

    var hbc_results = try hbc_index.search(kq.vector, kq.k);
    defer hbc_results.deinit();

    const n = hbc_results.items.items.len;
    var hits = try alloc.alloc(ScoredHit, n);
    errdefer alloc.free(hits);

    for (hbc_results.items.items, 0..) |item, i| {
        const doc_id: u32 = @intCast(item.vector_id);
        const hit = ScoredHit{
            .doc_id = doc_id,
            .score = 1.0 / (1.0 + item.distance),
            .id = null,
            .stored_data = null,
        };
        hits[i] = hit;
    }

    errdefer freeStoredBodies(alloc, hits);
    if (request.include_stored) try populateStoredHits(alloc, snap, hits, request.diagnostics);

    return .{ .alloc = alloc, .hits = hits, .total_hits = @intCast(n) };
}

/// Execute a hybrid search: BM25 text + KNN vector, fused via RRF/RSF.
fn executeHybrid(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    hq: HybridQuery,
    request: SearchRequest,
) !SearchResult {
    // Execute text search directly (avoid recursive execute → error set loop)
    // Fusion needs document numbers and scores, not candidate bodies or
    // aggregations. Materialize owned bodies once, for the fused winners.
    var candidate_request = request;
    candidate_request.include_stored = false;
    candidate_request.aggregations = &.{};
    var text_result = switch (hq.text_query) {
        .match_none => try executeMatchNone(alloc, candidate_request),
        .match => |mq| try executeMatch(alloc, snap, mq, candidate_request),
        .phrase => |pq| try executePhrase(alloc, snap, pq, candidate_request),
        .term_phrase => |pq| try executeTermPhrase(alloc, snap, pq, candidate_request),
        .multi_phrase => |pq| try executeMultiPhrase(alloc, snap, pq, candidate_request),
        .term => |tq| try executeTerm(alloc, snap, tq, candidate_request),
        .fuzzy => |fq| try executeFuzzy(alloc, snap, fq, candidate_request),
        .numeric_range => |rq| try executeNumericRange(alloc, snap, rq, candidate_request),
        .date_range => |rq| try executeDateRange(alloc, snap, rq, candidate_request),
        .doc_id => |dq| try executeDocID(alloc, snap, dq, candidate_request),
        .bool_field => |bq| try executeBoolField(alloc, snap, bq, candidate_request),
        .geo_distance => |gq| try executeGeoDistance(alloc, snap, gq, candidate_request),
        .geo_bbox => |gq| try executeGeoBBox(alloc, snap, gq, candidate_request),
        .term_range => |rq| try executeTermRange(alloc, snap, rq, candidate_request),
        .ip_range => |iq| try executeIPRange(alloc, snap, iq, candidate_request),
        .geo_shape => |gq| try executeGeoShape(alloc, snap, gq, candidate_request),
        .prefix => |pq| try executePrefix(alloc, snap, pq, candidate_request),
        .wildcard => |wq| try executeWildcard(alloc, snap, wq, candidate_request),
        .regexp => |rq| try executeRegexp(alloc, snap, rq, candidate_request),
        .bool_query => |bq| try executeBool(alloc, snap, bq, candidate_request),
    };
    defer text_result.deinit();

    // Execute KNN search directly
    var knn_result = try executeKNN(alloc, snap, hq.knn, candidate_request);
    defer knn_result.deinit();

    // Convert to fusion RankedResult format
    var text_ranked = try alloc.alloc(fusion_mod.RankedHit, text_result.hits.len);
    defer alloc.free(text_ranked);
    var text_initialized: usize = 0;
    defer for (text_ranked[0..text_initialized]) |rh| alloc.free(rh.doc_id);
    for (text_result.hits, 0..) |hit, i| {
        text_ranked[i] = .{
            .doc_id = try std.fmt.allocPrint(alloc, "{d}", .{hit.doc_id}),
            .score = @floatCast(hit.score),
        };
        text_initialized += 1;
    }

    var knn_ranked = try alloc.alloc(fusion_mod.RankedHit, knn_result.hits.len);
    defer alloc.free(knn_ranked);
    var knn_initialized: usize = 0;
    defer for (knn_ranked[0..knn_initialized]) |rh| alloc.free(rh.doc_id);
    for (knn_result.hits, 0..) |hit, i| {
        knn_ranked[i] = .{
            .doc_id = try std.fmt.allocPrint(alloc, "{d}", .{hit.doc_id}),
            .score = @floatCast(hit.score),
        };
        knn_initialized += 1;
    }

    const ranked_results = [_]fusion_mod.RankedResult{
        .{ .index_name = "text", .hits = text_ranked },
        .{ .index_name = "knn", .hits = knn_ranked },
    };

    const fused = try fusion_mod.fuse(alloc, &ranked_results, hq.fusion_config);
    defer fusion_mod.freeHits(alloc, fused);

    // Convert fused results back to ScoredHits
    const result_count = @min(fused.len, request.k);
    var hits = try alloc.alloc(ScoredHit, result_count);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |*hit| {
            freeStoredHit(alloc, hit);
            freeIndexScores(alloc, hit.index_scores);
        }
        alloc.free(hits);
    }

    for (fused[0..result_count], 0..) |fh, i| {
        const doc_id = std.fmt.parseInt(u32, fh.doc_id, 10) catch 0;
        const hit = ScoredHit{
            .doc_id = doc_id,
            .score = @floatCast(fh.score),
            .id = null,
            .stored_data = null,
            .index_scores = try cloneIndexScores(alloc, fh.index_scores),
        };
        errdefer freeIndexScores(alloc, hit.index_scores);
        hits[i] = hit;
        initialized += 1;
    }

    if (request.include_stored) try populateStoredHits(alloc, snap, hits, request.diagnostics);

    return .{ .alloc = alloc, .hits = hits, .total_hits = @intCast(result_count) };
}

fn buildResult(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    scored: []const scorer_mod.ScoredHit,
    total_count: u32,
    total_relation: TotalHitsRelation,
    request: SearchRequest,
) !SearchResult {
    // Fallback scorers may return an unfiltered candidate set. Numeric and
    // bitmap constraints share the same boundary before final pagination.
    if (requestHasDocNumConstraints(request)) {
        var filtered: std.ArrayListUnmanaged(scorer_mod.ScoredHit) = .empty;
        defer filtered.deinit(alloc);
        for (scored) |hit| if (try requestAllowsDocNum(request, hit.doc_id)) {
            try filtered.append(alloc, hit);
        };
        const next = afterDocNumConstraints(request);
        const count = if (filtered.items.len == scored.len) total_count else @as(u32, @intCast(filtered.items.len));
        return buildResult(alloc, snap, filtered.items, count, total_relation, next);
    }
    if (request.tie_rank) |order| {
        const sorted = try alloc.dupe(scorer_mod.ScoredHit, scored);
        defer alloc.free(sorted);
        try scorer_mod.prepareHits(alloc, sorted, order);
        scorer_mod.sortScoredHitsWithRank(sorted, order);
        var start: usize = 0;
        if (request.search_after) |cursor| {
            start = sorted.len;
            const boundary = try scorer_mod.prepareHit(alloc, .{ .doc_id = cursor.doc_id, .score = cursor.score }, order);
            for (sorted, 0..) |hit, i| if (scorer_mod.betterWithRank(boundary, hit, order)) {
                start = i;
                break;
            };
        }
        var next = request;
        next.tie_rank = null;
        next.search_after = null;
        // Skip cursor predecessors only for the page. Aggregations operate
        // on the complete set of eligible hits in either tie order.
        next.offset +|= @intCast(start);
        return buildResult(alloc, snap, sorted, total_count, total_relation, next);
    }
    // Apply cursor filter: skip all results at or before the cursor position.
    // Scored results are sorted by (score desc, doc_id asc).
    var filtered_start: usize = 0;
    if (request.search_after) |cursor| {
        for (scored, 0..) |sh, i| {
            if (sh.score < cursor.score or (sh.score == cursor.score and sh.doc_id > cursor.doc_id)) {
                filtered_start = i;
                break;
            }
        } else {
            filtered_start = scored.len;
        }
    }

    const after_cursor = scored[filtered_start..];
    const total: u32 = @intCast(after_cursor.len);
    const start = @min(request.offset, total);
    const end = @min(start +| request.k, total);
    const result_slice = after_cursor[start..end];

    var hits = try alloc.alloc(ScoredHit, result_slice.len);
    errdefer alloc.free(hits);

    for (result_slice, 0..) |sh, i| {
        const hit = ScoredHit{
            .doc_id = sh.doc_id,
            .score = sh.score,
            .id = null,
            .stored_data = null,
        };

        hits[i] = hit;
    }

    errdefer freeStoredBodies(alloc, hits);
    if (request.include_stored) try populateStoredHits(alloc, snap, hits, request.diagnostics);

    const agg_results = try collectAggregations(alloc, snap, scored, request.aggregations);

    // Set cursor to last hit for next page
    var result_cursor: ?SearchCursor = null;
    if (hits.len > 0) {
        const last = hits[hits.len - 1];
        result_cursor = .{ .score = last.score, .doc_id = last.doc_id };
    }

    return .{ .alloc = alloc, .hits = hits, .total_hits = total_count, .total_hits_relation = total_relation, .aggregations = agg_results, .cursor = result_cursor };
}

/// Collect aggregation results by reading typed doc values for each matching doc.
fn collectAggregations(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    scored: []const scorer_mod.ScoredHit,
    agg_specs: []const AggSpec,
) ![]NamedAggResult {
    var read_scope = segment_mod.TypedReadScope.init(alloc);
    defer read_scope.deinit();
    const reads = &read_scope;
    if (agg_specs.len == 0) return &.{};

    var results = try alloc.alloc(NamedAggResult, agg_specs.len);
    errdefer alloc.free(results);

    var candidates = StatsCandidates.init(alloc, snap, scored);
    defer candidates.deinit();
    for (agg_specs, 0..) |spec, spec_idx| {
        results[spec_idx] = .{
            .name = spec.name,
            .result = try collectOneAgg(alloc, reads, snap, scored, spec, &candidates),
            .sub_results = try collectSubAggs(alloc, reads, snap, scored, spec),
        };
    }

    return results;
}

/// Collect sub-aggregation results for a bucket aggregation.
/// Groups docs by bucket key, runs sub-aggs per bucket.
fn collectSubAggs(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    scored: []const scorer_mod.ScoredHit,
    spec: AggSpec,
) !?[]const BucketSubResult {
    if (spec.sub_aggs.len == 0) return null;

    // Group scored hits by bucket key
    const BucketList = std.ArrayListUnmanaged(scorer_mod.ScoredHit);
    var i64_buckets = std.AutoHashMapUnmanaged(i64, BucketList){};
    defer {
        var it = i64_buckets.valueIterator();
        while (it.next()) |v| v.deinit(alloc);
        i64_buckets.deinit(alloc);
    }
    var timestamp_buckets = std.AutoHashMapUnmanaged(i128, BucketList){};
    defer {
        var it = timestamp_buckets.valueIterator();
        while (it.next()) |v| v.deinit(alloc);
        timestamp_buckets.deinit(alloc);
    }
    var u32_buckets = std.AutoHashMapUnmanaged(u32, BucketList){};
    defer {
        var it = u32_buckets.valueIterator();
        while (it.next()) |v| v.deinit(alloc);
        u32_buckets.deinit(alloc);
    }

    switch (spec.agg_type) {
        .histogram => |h| {
            for (scored) |hit| {
                if (try readF64ForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |val| {
                    const bk: i64 = @intFromFloat(@floor(val / h.interval));
                    const gop = try i64_buckets.getOrPut(alloc, bk);
                    if (!gop.found_existing) gop.value_ptr.* = .empty;
                    try gop.value_ptr.append(alloc, hit);
                }
            }
        },
        .date_histogram => |dh| {
            for (scored) |hit| {
                if (try readTimestampForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |ns| {
                    const bk = try aggregation_mod.truncateSignedToInterval(ns, dh.interval);
                    const gop = try timestamp_buckets.getOrPut(alloc, bk);
                    if (!gop.found_existing) gop.value_ptr.* = .empty;
                    try gop.value_ptr.append(alloc, hit);
                }
            }
        },
        .range => |r| {
            for (scored) |hit| {
                if (try readF64ForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |val| {
                    for (r.ranges, 0..) |rng, ri| {
                        const above = if (rng.from) |f| val >= f else true;
                        const below = if (rng.to) |t| val < t else true;
                        if (above and below) {
                            const gop = try u32_buckets.getOrPut(alloc, @intCast(ri));
                            if (!gop.found_existing) gop.value_ptr.* = .empty;
                            try gop.value_ptr.append(alloc, hit);
                        }
                    }
                }
            }
        },
        .geo_distance => |gd| {
            for (scored) |hit| {
                if (try readGeoPointForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |pt| {
                    const dist = geo_mod.haversineDistance(gd.center, pt);
                    for (gd.ranges, 0..) |rng, ri| {
                        const above = if (rng.from) |f| dist >= f else true;
                        const below = if (rng.to) |t| dist < t else true;
                        if (above and below) {
                            const gop = try u32_buckets.getOrPut(alloc, @intCast(ri));
                            if (!gop.found_existing) gop.value_ptr.* = .empty;
                            try gop.value_ptr.append(alloc, hit);
                        }
                    }
                }
            }
        },
        .terms => {
            // Terms sub-agg grouping would require string bucket keys;
            // for now, skip sub-aggs on terms facets (can be added later)
            return null;
        },
        .geohash_grid => {
            // Similar to terms — skip for now
            return null;
        },
        .stats => return null, // stats is a metric, not a bucket agg
    }

    // Build BucketSubResult array from whichever bucket map was used
    if (i64_buckets.count() > 0) {
        return try buildSubResultsI64(alloc, reads, snap, &i64_buckets, spec.sub_aggs);
    } else if (timestamp_buckets.count() > 0) {
        return try buildSubResultsTimestamp(alloc, reads, snap, &timestamp_buckets, spec.sub_aggs);
    } else if (u32_buckets.count() > 0) {
        return try buildSubResultsU32(alloc, reads, snap, &u32_buckets, spec.sub_aggs);
    }
    return null;
}

/// Collect leaf-level aggregations (no sub-aggs) for a subset of docs.
fn collectLeafAggs(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    scored: []const scorer_mod.ScoredHit,
    sub_specs: []const AggSpec,
) ![]NamedAggResult {
    var results = try alloc.alloc(NamedAggResult, sub_specs.len);
    errdefer alloc.free(results);
    var candidates = StatsCandidates.init(alloc, snap, scored);
    defer candidates.deinit();
    for (sub_specs, 0..) |spec, i| {
        results[i] = .{
            .name = spec.name,
            .result = try collectOneAgg(alloc, reads, snap, scored, spec, &candidates),
        };
    }
    return results;
}

fn buildSubResultsI64(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    buckets: *std.AutoHashMapUnmanaged(i64, std.ArrayListUnmanaged(scorer_mod.ScoredHit)),
    sub_specs: []const AggSpec,
) ![]const BucketSubResult {
    var results = try alloc.alloc(BucketSubResult, buckets.count());
    var idx: usize = 0;
    var it = buckets.iterator();
    while (it.next()) |entry| {
        results[idx] = .{
            .bucket_key = .{ .int = entry.key_ptr.* },
            .aggs = try collectLeafAggs(alloc, reads, snap, entry.value_ptr.items, sub_specs),
        };
        idx += 1;
    }
    stable_sort.sort(BucketSubResult, results, {}, struct {
        fn cmp(_: void, a: BucketSubResult, b: BucketSubResult) bool {
            return a.bucket_key.int < b.bucket_key.int;
        }
    }.cmp);
    return results;
}

fn buildSubResultsTimestamp(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    buckets: *std.AutoHashMapUnmanaged(i128, std.ArrayListUnmanaged(scorer_mod.ScoredHit)),
    sub_specs: []const AggSpec,
) ![]const BucketSubResult {
    var results = try alloc.alloc(BucketSubResult, buckets.count());
    var idx: usize = 0;
    var it = buckets.iterator();
    while (it.next()) |entry| {
        results[idx] = .{
            .bucket_key = .{ .timestamp = entry.key_ptr.* },
            .aggs = try collectLeafAggs(alloc, reads, snap, entry.value_ptr.items, sub_specs),
        };
        idx += 1;
    }
    stable_sort.sort(BucketSubResult, results, {}, struct {
        fn cmp(_: void, a: BucketSubResult, b: BucketSubResult) bool {
            return a.bucket_key.timestamp < b.bucket_key.timestamp;
        }
    }.cmp);
    return results;
}

fn buildSubResultsU32(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    buckets: *std.AutoHashMapUnmanaged(u32, std.ArrayListUnmanaged(scorer_mod.ScoredHit)),
    sub_specs: []const AggSpec,
) ![]const BucketSubResult {
    var results = try alloc.alloc(BucketSubResult, buckets.count());
    var idx: usize = 0;
    var it = buckets.iterator();
    while (it.next()) |entry| {
        results[idx] = .{
            .bucket_key = .{ .range_idx = entry.key_ptr.* },
            .aggs = try collectLeafAggs(alloc, reads, snap, entry.value_ptr.items, sub_specs),
        };
        idx += 1;
    }
    stable_sort.sort(BucketSubResult, results, {}, struct {
        fn cmp(_: void, a: BucketSubResult, b: BucketSubResult) bool {
            return a.bucket_key.range_idx < b.bucket_key.range_idx;
        }
    }.cmp);
    return results;
}

fn collectOneAgg(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    scored: []const scorer_mod.ScoredHit,
    spec: AggSpec,
    candidates: *StatsCandidates,
) !AggResult {
    switch (spec.agg_type) {
        .stats => {
            // Batched path: iterate chunks per segment for SIMD-friendly bulk collection
            var stats = aggregation_mod.StatsAgg.init();
            try collectStatsGrouped(reads, snap, candidates, spec.field, &stats);
            return .{ .stats = stats };
        },
        .histogram => |h| {
            var hist = aggregation_mod.HistogramAgg.init(alloc, h.interval, 0.0);
            defer hist.deinit();

            for (scored) |hit| {
                if (try readF64ForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |val| {
                    try hist.collect(val);
                }
            }

            const keys = try hist.sortedKeys(alloc);
            errdefer alloc.free(keys);
            var counts = try alloc.alloc(u64, keys.len);
            for (keys, 0..) |k, i| {
                counts[i] = hist.getCount(k);
            }

            return .{ .histogram = .{ .keys = keys, .counts = counts } };
        },
        .terms => |t| {
            var facet = aggregation_mod.TermsFacet.init(alloc);
            defer facet.deinit();

            for (scored) |hit| {
                if (try readBytesForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |val| {
                    defer alloc.free(val);
                    try facet.collect(val);
                }
            }

            const entries = try facet.topK(alloc, t.top_k);
            return .{ .terms = entries };
        },
        .date_histogram => |dh| {
            var agg = aggregation_mod.SignedDateHistogramAgg.init(alloc, dh.interval);
            defer agg.deinit();

            for (scored) |hit| {
                if (try readTimestampForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |ns| {
                    try agg.collect(ns);
                }
            }

            const keys = try agg.sortedKeys(alloc);
            errdefer alloc.free(keys);
            var counts = try alloc.alloc(u64, keys.len);
            for (keys, 0..) |k, i| {
                counts[i] = agg.getCount(k);
            }

            return .{ .date_histogram = .{ .keys = keys, .counts = counts } };
        },
        .range => |r| {
            var agg = try aggregation_mod.RangeAgg.init(alloc, r.ranges);
            defer agg.deinit();

            for (scored) |hit| {
                if (try readF64ForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |val| {
                    agg.collect(val);
                }
            }

            return .{ .range = try alloc.dupe(aggregation_mod.RangeBucket, agg.buckets) };
        },
        .geo_distance => |gd| {
            var agg = try aggregation_mod.GeoDistanceAgg.init(alloc, gd.center, gd.ranges);
            defer agg.deinit();

            for (scored) |hit| {
                if (try readGeoPointForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |pt| {
                    agg.collect(pt);
                }
            }

            return .{ .geo_distance = try alloc.dupe(aggregation_mod.GeoDistanceBand, agg.bands) };
        },
        .geohash_grid => |gg| {
            var agg = aggregation_mod.GeohashGridAgg.init(alloc, gg.precision);
            defer agg.deinit();

            for (scored) |hit| {
                if (try readGeoPointForDoc(alloc, reads, snap, hit.doc_id, spec.field)) |pt| {
                    try agg.collect(pt);
                }
            }

            const entries = try agg.topK(alloc, gg.top_k);
            return .{ .geohash_grid = entries };
        },
    }
}

/// Batched stats collection: iterates chunks per segment, decompresses each chunk
/// once, and collects all matching doc values in bulk using SIMD-friendly collectChunk.
/// Falls back to per-doc reads for non-f64/u64 types.
const StatsCandidates = struct {
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    scored: []const scorer_mod.ScoredHit,
    docs: ?[]u32 = null,
    offsets: ?[]usize = null,
    count: usize = 0,

    fn init(alloc: Allocator, snap: *const index_mod.IndexSnapshot, scored: []const scorer_mod.ScoredHit) StatsCandidates {
        return .{ .alloc = alloc, .snap = snap, .scored = scored };
    }
    fn deinit(self: *StatsCandidates) void {
        if (self.docs) |docs| self.alloc.free(docs);
        if (self.offsets) |offsets| self.alloc.free(offsets);
    }
    fn prepare(self: *StatsCandidates) ![]const u32 {
        if (self.docs) |docs| return docs[0..self.count];
        // Sort global IDs once, then compact them to local IDs in place.
        // Segment offsets cost O(segments); candidate storage stays four bytes
        // per hit rather than carrying a segment index on every document.
        const docs = try self.alloc.alloc(u32, self.scored.len);
        errdefer self.alloc.free(docs);
        const offsets = try self.alloc.alloc(usize, self.snap.segments.len + 1);
        for (self.scored, docs) |hit, *id| id.* = hit.doc_id;
        stable_sort.sort(u32, docs, {}, struct {
            fn less(_: void, x: u32, y: u32) bool {
                return x < y;
            }
        }.less);
        var count: usize = 0;
        var segment: usize = 0;
        offsets[0] = 0;
        var base: u64 = 0;
        for (docs) |global| {
            while (segment < self.snap.segments.len and global >= base + self.snap.segments[segment].reader.doc_count) : (segment += 1) {
                base += self.snap.segments[segment].reader.doc_count;
                offsets[segment + 1] = count;
            }
            if (segment == self.snap.segments.len) continue;
            docs[count] = @intCast(global - base);
            count += 1;
        }
        while (segment < self.snap.segments.len) : (segment += 1) offsets[segment + 1] = count;
        self.docs = docs;
        self.offsets = offsets;
        self.count = count;
        return docs[0..count];
    }
};

fn collectStatsBatched(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    scored: []const scorer_mod.ScoredHit,
    field: []const u8,
    stats: *aggregation_mod.StatsAgg,
) !void {
    var candidates = StatsCandidates.init(alloc, snap, scored);
    defer candidates.deinit();
    try collectStatsGrouped(reads, snap, &candidates, field, stats);
}

fn collectStatsGrouped(
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    candidates: *StatsCandidates,
    field: []const u8,
    stats: *aggregation_mod.StatsAgg,
) !void {
    const docs = try candidates.prepare();
    for (snap.segments, 0..) |_, seg_idx| {
        const local_ids = docs[candidates.offsets.?[seg_idx]..candidates.offsets.?[seg_idx + 1]];
        if (local_ids.len == 0) continue;
        var selected_segment = try snap.leaseSegment(seg_idx);
        defer selected_segment.deinit();
        const seg = selected_segment.entry;
        try reads.retainSegment(selected_segment);
        const reader = (try reads.get(seg.reader.encoded(), field)) orelse continue;

        // Selective aggregations probe only their candidates. Dense scans use
        // one cursor and join sorted IDs in linear time without value arrays.
        if (local_ids.len <= reader.num_chunks) {
            var previous: ?u32 = null;
            for (local_ids) |id| {
                if (previous == id) continue;
                previous = id;
                if (try readNumericAsF64(reader, id)) |value| stats.collect(value);
            }
            continue;
        }
        var selected: usize = 0;
        // One decode per chunk, shared scratch, and no separate doc-ID/value
        // arrays. Scans and sparse point operations share the field owner.
        var cursor = typed_dv.TypedDocValuesReader.Cursor.init(reader);
        defer cursor.deinit();
        while (try cursor.next()) |entry| {
            if (entry.doc_id >= seg.reader.doc_count) return error.InvalidData;
            while (selected < local_ids.len and local_ids[selected] < entry.doc_id) : (selected += 1) {}
            if (selected == local_ids.len) break;
            if (local_ids[selected] != entry.doc_id) continue;
            const value: ?f64 = switch (entry.value) {
                .f64_val => |v| v,
                .u64_val => |v| @floatFromInt(v),
                .i64_val => |v| @floatFromInt(v),
                .numeric_val => |v| typed_dv.numericValueAsF64(v),
                else => null,
            };
            if (value) |v| stats.collect(v);
        }
    }
}

/// Read an f64 typed doc value for a global doc ID by resolving segment + field.
fn readF64ForDoc(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    global_id: u32,
    field: []const u8,
) !?f64 {
    _ = alloc;
    const resolved = snap.resolveDocId(global_id) orelse return null;
    var selected_segment = try snap.leaseSegment(resolved.seg_idx);
    defer selected_segment.deinit();
    const seg = selected_segment.entry;
    try reads.retainSegment(selected_segment);
    const reader = (try reads.get(seg.reader.encoded(), field)) orelse return null;
    return readNumericAsF64(reader, resolved.local_id);
}

fn readNumericAsF64(reader: *const typed_dv.TypedDocValuesReader, local_id: u32) !?f64 {
    return switch (reader.value_type) {
        .f64_val => try reader.getF64(local_id),
        .u64_val => {
            const v = try reader.getU64(local_id) orelse return null;
            return @floatFromInt(v);
        },
        .i64_val => {
            const v = try reader.getI64(local_id) orelse return null;
            return @floatFromInt(v);
        },
        .numeric_val => {
            const v = try reader.getNumeric(local_id) orelse return null;
            return typed_dv.numericValueAsF64(v);
        },
        else => null,
    };
}

/// Read a bytes typed doc value for a global doc ID. Caller owns returned slice.
fn readBytesForDoc(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    global_id: u32,
    field: []const u8,
) !?[]u8 {
    const resolved = snap.resolveDocId(global_id) orelse return null;
    var selected_segment = try snap.leaseSegment(resolved.seg_idx);
    defer selected_segment.deinit();
    const seg = selected_segment.entry;
    try reads.retainSegment(selected_segment);
    const reader = (try reads.get(seg.reader.encoded(), field)) orelse return null;
    if (reader.value_type != .bytes_val) return null;

    return reader.getBytesAllocWithAllocator(alloc, resolved.local_id);
}

/// Read signed timestamps, promoting legacy unsigned doc values exactly.
fn readTimestampForDoc(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    global_id: u32,
    field: []const u8,
) !?i128 {
    _ = alloc;
    const resolved = snap.resolveDocId(global_id) orelse return null;
    var selected_segment = try snap.leaseSegment(resolved.seg_idx);
    defer selected_segment.deinit();
    const seg = selected_segment.entry;
    try reads.retainSegment(selected_segment);
    const reader = (try reads.get(seg.reader.encoded(), field)) orelse return null;
    if (reader.value_type == .datetime_ns) return try reader.getDateTimeNs(resolved.local_id);
    if (reader.value_type != .u64_val) return null;
    return if (try reader.getU64(resolved.local_id)) |ns| @as(i128, ns) else null;
}

/// Read a geo_point typed doc value for a global doc ID.
fn readGeoPointForDoc(
    alloc: Allocator,
    reads: *segment_mod.TypedReadScope,
    snap: *const index_mod.IndexSnapshot,
    global_id: u32,
    field: []const u8,
) !?geo_mod.GeoPoint {
    _ = alloc;
    const resolved = snap.resolveDocId(global_id) orelse return null;
    var selected_segment = try snap.leaseSegment(resolved.seg_idx);
    defer selected_segment.deinit();
    const seg = selected_segment.entry;
    try reads.retainSegment(selected_segment);
    const reader = (try reads.get(seg.reader.encoded(), field)) orelse return null;
    if (reader.value_type != .geo_point) return null;
    const gp = try reader.getGeoPoint(resolved.local_id) orelse return null;
    return geo_mod.GeoPoint{ .lat = gp.lat, .lon = gp.lon };
}

// ============================================================================
// Tests
// ============================================================================

fn buildTestSegmentWithStoredDocs(alloc: Allocator, docs: []const struct {
    id: []const u8,
    data: []const u8,
    terms: []const inverted.InvertedIndexBuilder.TermHit,
}) ![]u8 {
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();

    for (docs, 0..) |doc, i| {
        try inv_builder.addDocument(@intCast(i), doc.terms);
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("title");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);

    for (docs) |doc| {
        try seg_writer.addStoredDoc(doc.id, doc.data);
    }

    return seg_writer.build();
}

test "search term query" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{\"title\":\"hello world\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
            .{ .term = "world", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{\"title\":\"hello zig\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
            .{ .term = "zig", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "hello" } },
        .k = 10,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    // Both docs should have stored data
    try std.testing.expect(result.hits[0].stored_data != null);
    try std.testing.expect(result.hits[0].id != null);
}

test "external lake selected term and match scoring applies doc number predicates before top-k" {
    const a = std.testing.allocator;
    const segment = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "first", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "second", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "third", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
    });
    defer a.free(segment);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(segment);
    const stats = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 9, .global_total_field_len = 90, .term_doc_freqs = &.{.{ .term = "hello", .doc_freq = 3 }} }};
    for ([_]SearchQuery{ .{ .term = .{ .field = "title", .term = "hello" } }, .{ .match = .{ .field = "title", .text = "hello" } } }) |query| {
        for ([_]bool{ false, true }) |distributed| {
            var selected = try execute(a, writer.snapshot(), .{ .query = query, .k = 1, .include_stored = false, .filter_doc_nums = &.{2}, .filter_doc_nums_positive = true, .distributed_text_stats = if (distributed) &stats else &.{} });
            defer selected.deinit();
            try std.testing.expectEqual(@as(usize, 1), selected.hits.len);
            try std.testing.expectEqual(@as(u32, 2), selected.hits[0].doc_id);
            const expected_avg = if (distributed) stats[0].avgDocLen() else writer.snapshot().textAvgDocLen("title");
            try std.testing.expectApproxEqAbs(inverted.bm25Score(1, 10, if (distributed) 9 else 3, 3, expected_avg, .{}), selected.hits[0].score, 0.00001);
            var excluded = try execute(a, writer.snapshot(), .{ .query = query, .k = 1, .include_stored = false, .exclude_doc_nums = &.{ 0, 1 }, .distributed_text_stats = if (distributed) &stats else &.{} });
            defer excluded.deinit();
            try std.testing.expectEqual(@as(usize, 1), excluded.hits.len);
            try std.testing.expectEqual(@as(u32, 2), excluded.hits[0].doc_id);
        }
    }
}

test "bool fallback applies native doc number constraints before allocating baseline scores" {
    const a = std.testing.allocator;
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var segment = segment_mod.SegmentWriter.init(arena.allocator());
        defer segment.deinit();
        for (0..4096) |i| {
            var id: [32]u8 = undefined;
            try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        }
        try writer.addSegment(try segment.build());
    }
    var selected = roaring.RoaringBitmap.init(a);
    defer selected.deinit();
    try selected.add(0);
    try selected.add(4095);
    const Check = struct {
        fn run(alloc: Allocator, snap: *const index_mod.IndexSnapshot, bitmap: *const roaring.RoaringBitmap) !void {
            const queries = [_]BoolQuery{
                .{ .should = &.{.{ .match_none = {} }}, .pure_should_optional = true },
                .{ .must_not = &.{.{ .match_none = {} }} },
                .{ .must = &.{.{ .match_all = {} }} },
            };
            for (queries) |query| {
                var result = try executeBoolAllHit(alloc, snap, query, .{
                    .query = .{ .bool_query = query },
                    .k = 2,
                    .include_stored = false,
                    .filter_doc_bitmap = bitmap,
                    .exclude_doc_nums = &.{0},
                });
                defer result.deinit();
                try std.testing.expectEqual(1, result.total_hits);
                try std.testing.expectEqual(1, result.hits.len);
                try std.testing.expectEqual(4095, result.hits[0].doc_id);
                try std.testing.expectEqual(@as(f32, if (query.pure_should_optional) 0 else 1), result.hits[0].score);
            }
        }
    };
    // A single unconstrained score map would already exhaust this buffer.
    var buffer: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    try Check.run(fixed.allocator(), writer.snapshot(), &selected);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Check.run, .{ writer.snapshot(), &selected });

    // A storage predicate alone must also narrow the baseline before it
    // enters the score map, even without an indexed include set.
    const Gate = struct {
        visits: usize = 0,
        fn allows(ctx: *anyopaque, doc: u32) !bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.visits += 1;
            return doc == 4095;
        }
    };
    fixed.reset();
    var gate: Gate = .{};
    const negative: BoolQuery = .{ .must_not = &.{.{ .match_none = {} }} };
    var filtered = try executeBoolAllHit(fixed.allocator(), writer.snapshot(), negative, .{
        .query = .{ .bool_query = negative },
        .k = 1,
        .doc_num_predicate = .{ .ptr = &gate, .allows = Gate.allows },
        .include_stored = false,
    });
    defer filtered.deinit();
    try std.testing.expectEqual(1, filtered.total_hits);
    try std.testing.expectEqual(1, filtered.hits.len);
    try std.testing.expectEqual(4095, filtered.hits[0].doc_id);
    try std.testing.expectEqual(4096, gate.visits);
}

test "match_all applies native doc number constraints before a deep page without retaining its prefix" {
    const a = std.testing.allocator;
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..2) |part| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var segment = segment_mod.SegmentWriter.init(arena.allocator());
        defer segment.deinit();
        for (0..2048) |i| {
            var id: [32]u8 = undefined;
            try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}-{d}", .{ part, i }), "{}");
        }
        try writer.addSegment(try segment.build());
    }
    const Gate = struct {
        visits: usize = 0,
        fn allows(ctx: *anyopaque, doc: u32) !bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.visits += 1;
            return doc != 2048;
        }
    };
    {
        var numbers: [4096]u32 = undefined;
        for (&numbers, 0..) |*id, i| id.* = @intCast(i);
        var visits: usize = 0;
        query_mod.test_number_visits = &visits;
        defer query_mod.test_number_visits = null;
        var constrained = try execute(a, writer.snapshot(), .{
            .query = .{ .match_all = {} },
            .k = 2,
            .offset = 2046,
            .filter_doc_nums = &numbers,
            .filter_doc_nums_positive = true,
            .exclude_doc_nums = &.{ 2047, 2048 },
            .include_stored = false,
        });
        defer constrained.deinit();
        try std.testing.expectEqual(4094, constrained.total_hits);
        try std.testing.expectEqual(2046, constrained.hits[0].doc_id);
        try std.testing.expectEqual(2049, constrained.hits[1].doc_id);
        try std.testing.expectEqual(4098, visits);

        // Numeric search clauses and count lowering use the same half-open
        // ranges. Repeated values at the boundary still denote one document.
        visits = 0;
        const boundary: SearchQuery = .{ .doc_num = .{ .ids = &.{ 0, 2047, 2048, 2048, 4095, 4096 } } };
        var counted = try executeCountCandidates(a, writer.snapshot(), boundary);
        defer counted.deinit();
        try std.testing.expectEqual(5, visits);
        try std.testing.expectEqual(4, counted.total_hits);
        const unsorted: SearchQuery = .{ .doc_num = .{ .ids = &.{ 2048, 0, 4096, 4095, 2048, 2047 } } };
        var unordered = try execute(a, writer.snapshot(), .{ .query = unsorted, .include_stored = false });
        defer unordered.deinit();
        try std.testing.expectEqual(counted.hits.len, unordered.hits.len);
        for (counted.hits, unordered.hits, [_]u32{ 0, 2047, 2048, 4095 }) |l, r, expected| {
            try std.testing.expectEqual(expected, l.doc_id);
            try std.testing.expectEqual(expected, r.doc_id);
        }
    }

    for ([_]bool{ false, true }) |gated| {
        var gate: Gate = .{};
        var buffer: [64 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&buffer);
        var page = try execute(fixed.allocator(), writer.snapshot(), .{
            .query = .{ .match_all = {} },
            .offset = if (gated) 4093 else 4094,
            .k = 1,
            .doc_num_predicate = if (gated) .{ .ptr = &gate, .allows = Gate.allows } else null,
            .exclude_doc_nums = &.{2047},
            .include_stored = false,
        });
        defer page.deinit();
        try std.testing.expectEqual(@as(u32, if (gated) 4094 else 4095), page.total_hits);
        try std.testing.expectEqual(1, page.hits.len);
        try std.testing.expectEqual(4095, page.hits[0].doc_id);
        try std.testing.expectEqual(@as(usize, if (gated) 4095 else 0), gate.visits);
    }
}

test "bool fallback applies native doc number constraints" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{\"title\":\"hello one\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{\"title\":\"hello two\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc3", .data = "{\"title\":\"hello three\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const stats_terms = [_]distributed_stats_mod.TermDocFreq{
        .{ .term = "hello", .doc_freq = 3 },
    };
    const distributed_stats = [_]distributed_stats_mod.TextFieldStats{
        .{
            .field = "title",
            .global_doc_count = 3,
            .global_total_field_len = 30,
            .term_doc_freqs = &stats_terms,
        },
    };
    const include_doc_nums = [_]u32{ 0, 2 };
    const exclude_doc_nums = [_]u32{2};

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .bool_query = .{
            .must = &.{.{ .term = .{ .field = "title", .term = "hello" } }},
        } },
        .k = 10,
        .distributed_text_stats = &distributed_stats,
        .filter_doc_nums = &include_doc_nums,
        .filter_doc_nums_positive = true,
        .exclude_doc_nums = &exclude_doc_nums,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 0), result.hits[0].doc_id);
    try std.testing.expectEqualStrings("doc1", result.hits[0].id.?);
}

test "match_all applies native doc number constraints (#931)" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{\"title\":\"hello one\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{\"title\":\"hello two\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc3", .data = "{\"title\":\"hello three\"}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const snap = writer.snapshot();

    // Unlike every other query type (see "bool fallback applies native doc
    // number constraints" above), match_all never went through a path that
    // consulted filter_doc_nums/exclude_doc_nums, so a match_all query
    // silently ignored a resolved exclusion (exclusion_query/bool.must_not).
    const exclude_doc_nums = [_]u32{1};
    var excluded = try execute(alloc, snap, .{
        .query = .{ .match_all = {} },
        .k = 10,
        .exclude_doc_nums = &exclude_doc_nums,
    });
    defer excluded.deinit();
    try std.testing.expectEqual(@as(u32, 2), excluded.total_hits);
    try std.testing.expectEqual(@as(usize, 2), excluded.hits.len);
    for (excluded.hits) |hit| try std.testing.expect(hit.doc_id != 1);

    const include_doc_nums = [_]u32{ 0, 2 };
    var filtered = try execute(alloc, snap, .{
        .query = .{ .match_all = {} },
        .k = 10,
        .filter_doc_nums = &include_doc_nums,
        .filter_doc_nums_positive = true,
        .exclude_doc_nums = &exclude_doc_nums,
    });
    defer filtered.deinit();
    try std.testing.expectEqual(@as(u32, 2), filtered.total_hits);
    try std.testing.expectEqual(@as(usize, 2), filtered.hits.len);
    try std.testing.expectEqual(@as(u32, 0), filtered.hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 2), filtered.hits[1].doc_id);

    // Offset/limit paginate over the already-constrained set, not the raw one.
    var paged = try execute(alloc, snap, .{
        .query = .{ .match_all = {} },
        .k = 1,
        .offset = 1,
        .exclude_doc_nums = &exclude_doc_nums,
    });
    defer paged.deinit();
    try std.testing.expectEqual(@as(u32, 2), paged.total_hits);
    try std.testing.expectEqual(@as(usize, 1), paged.hits.len);
    try std.testing.expectEqual(@as(u32, 2), paged.hits[0].doc_id);
}

test "constant score pages remain bounded after a cursor and cancel while excluding candidates" {
    const alloc = std.testing.allocator;
    var title = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer title.deinit();
    var segment = segment_mod.SegmentWriter.init(alloc);
    defer segment.deinit();
    var doc_nums: [16384]u32 = undefined;
    for (&doc_nums, 0..) |*doc_num, i| {
        doc_num.* = @intCast(i);
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        try title.addDocument(doc_num.*, &.{.{ .term = "common", .freq = 1, .norm = 10 }});
    }
    const title_bytes = try title.build();
    defer alloc.free(title_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, title_bytes);
    const bytes = try segment.build();
    defer alloc.free(bytes);
    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(bytes);

    const Cancel = struct {
        calls: usize = 0,
        fn check(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.calls += 1;
            return self.calls >= 2;
        }
    };
    var cancel = Cancel{};
    try std.testing.expectError(error.Canceled, execute(alloc, writer.snapshot(), .{
        .query = .{ .doc_num = .{ .ids = &doc_nums } },
        .k = 1,
        .include_stored = false,
        .filter_doc_nums = &.{0},
        .filter_doc_nums_positive = true,
        .control = .{ .cancellation = .{ .ptr = &cancel, .is_cancelled_fn = Cancel.check } },
    }));
    try std.testing.expectEqual(@as(usize, 2), cancel.calls);

    // minimum_should_match counts potentially millions of bitmap members
    // after clause evaluation. Cancellation must interrupt that counting,
    // before its hash table exhausts a bounded request allocator.
    var boolean_scratch: [64 * 1024]u8 = undefined;
    var boolean_alloc = std.heap.FixedBufferAllocator.init(&boolean_scratch);
    cancel.calls = 0;
    const should = [_]query_mod.Filter{
        .{ .doc_num = .{ .doc_nums = &doc_nums } },
        .{ .doc_num = .{ .doc_nums = &doc_nums } },
    };
    const boolean_filter: query_mod.Filter = .{ .bool_filter = .{ .must = &.{}, .must_not = &.{}, .should = &should, .min_should_match = 2 } };
    try std.testing.expectError(error.Canceled, boolean_filter.withControl(.{
        .cancellation = .{ .ptr = &cancel, .is_cancelled_fn = Cancel.check },
    }).execute(boolean_alloc.allocator(), &writer.snapshot().segments[0]));
    try std.testing.expectEqual(@as(usize, 2), cancel.calls);

    const LimitedChecks = struct {
        calls: usize = 0,
        fn check(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.calls += 1;
            return self.calls >= 12;
        }
    };
    var limited = LimitedChecks{};
    var selective = try execute(alloc, writer.snapshot(), .{
        .query = .{ .doc_num = .{ .ids = &doc_nums } },
        .k = 1,
        .include_stored = false,
        .filter_doc_nums = &.{16383},
        .filter_doc_nums_positive = true,
        .control = .{ .cancellation = .{ .ptr = &limited, .is_cancelled_fn = LimitedChecks.check } },
    });
    defer selective.deinit();
    try std.testing.expectEqual(@as(u32, 1), selective.total_hits);
    try std.testing.expectEqual(@as(u32, 16383), selective.hits[0].doc_id);
    try std.testing.expect(limited.calls < 12);

    limited.calls = 0;
    var exclusion = try execute(alloc, writer.snapshot(), .{
        .query = .{ .doc_num = .{ .ids = &doc_nums } },
        .k = 1,
        .include_stored = false,
        .exclude_doc_nums = &.{16383},
        .control = .{ .cancellation = .{ .ptr = &limited, .is_cancelled_fn = LimitedChecks.check } },
    });
    defer exclusion.deinit();
    try std.testing.expectEqual(@as(u32, 16383), exclusion.total_hits);
    try std.testing.expectEqual(@as(u32, 0), exclusion.hits[0].doc_id);
    try std.testing.expect(limited.calls < 12);

    const allowed = [_]u32{ 0, 100, 1000, 2002, 2004, 2006, 2008, 2010, 4094 };
    var scratch: [64 * 1024]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&scratch);
    var request: SearchRequest = .{
        .query = .{ .prefix = .{ .field = "title", .prefix = "com", .boost = 2.5 } },
        .k = 3,
        .offset = 2,
        .include_stored = false,
        .filter_doc_nums = &allowed,
        .filter_doc_nums_positive = true,
        .search_after = .{ .score = 2.5, .doc_id = 2000 },
    };
    var page = try execute(bounded.allocator(), writer.snapshot(), request);
    try std.testing.expectEqual(@as(u32, allowed.len), page.total_hits);
    try std.testing.expectEqual(TotalHitsRelation.exact, page.total_hits_relation);
    try std.testing.expectEqual(@as(usize, 3), page.hits.len);
    for (page.hits, [_]u32{ 2006, 2008, 2010 }) |hit, expected| try std.testing.expectEqual(expected, hit.doc_id);
    request.search_after = page.cursor;
    request.offset = 0;
    page.deinit();
    bounded.reset();
    var next = try execute(bounded.allocator(), writer.snapshot(), request);
    try std.testing.expectEqual(@as(u32, allowed.len), next.total_hits);
    try std.testing.expectEqual(@as(usize, 1), next.hits.len);
    try std.testing.expectEqual(@as(u32, 4094), next.hits[0].doc_id);
    next.deinit();
    for ([_]f32{ 2.4, 2.6 }) |score| {
        bounded.reset();
        request.search_after = .{ .score = score, .doc_id = 2000 };
        var result = try execute(bounded.allocator(), writer.snapshot(), request);
        defer result.deinit();
        try std.testing.expectEqual(@as(u32, allowed.len), result.total_hits);
        try std.testing.expectEqual(@as(usize, if (score < 2.5) 0 else 3), result.hits.len);
        if (score > 2.5) try std.testing.expectEqual(@as(u32, 0), result.hits[0].doc_id);
    }
    bounded.reset();
    request.filter_doc_nums = &.{};
    request.filter_doc_nums_positive = false;
    request.search_after = .{ .score = 2.5, .doc_id = 15000 };
    var deep_page = try execute(bounded.allocator(), writer.snapshot(), request);
    defer deep_page.deinit();
    try std.testing.expectEqual(@as(u32, doc_nums.len), deep_page.total_hits);
    try std.testing.expectEqual(@as(usize, 3), deep_page.hits.len);
    for (deep_page.hits, [_]u32{ 15001, 15002, 15003 }) |hit, expected| try std.testing.expectEqual(expected, hit.doc_id);

    var positive = roaring.RoaringBitmap.init(alloc);
    defer positive.deinit();
    for ([_]u32{ 1000, 2002, 2004, 2006, 2008, 2010, 4094 }) |doc_id| try positive.add(doc_id);
    var negative = roaring.RoaringBitmap.init(alloc);
    defer negative.deinit();
    try negative.add(2004);
    request.filter_doc_bitmap = &positive;
    request.exclude_doc_bitmap = &negative;
    request.filter_doc_nums = &allowed;
    request.filter_doc_nums_positive = true;
    request.exclude_doc_nums = &.{2006};
    request.search_after = .{ .score = 2.5, .doc_id = 2000 };
    request.offset = 2;
    var composed = try execute(alloc, writer.snapshot(), request);
    defer composed.deinit();
    try std.testing.expectEqual(@as(u32, 5), composed.total_hits);
    try std.testing.expectEqual(@as(usize, 2), composed.hits.len);
    try std.testing.expectEqual(@as(u32, 2010), composed.hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 4094), composed.hits[1].doc_id);
    try std.testing.expectEqual(@as(u64, 7), positive.cardinality());
    try std.testing.expectEqual(@as(u64, 1), negative.cardinality());

    request.filter_doc_bitmap = null;
    request.exclude_doc_bitmap = null;
    request.filter_doc_nums_positive = false;
    request.exclude_doc_nums = doc_nums[1 .. doc_nums.len - 1];
    request.search_after = null;
    request.offset = 0;
    var bulk_excluded = try execute(alloc, writer.snapshot(), request);
    defer bulk_excluded.deinit();
    try std.testing.expectEqual(@as(u32, 2), bulk_excluded.total_hits);
    try std.testing.expectEqual(@as(usize, 2), bulk_excluded.hits.len);
    try std.testing.expectEqual(@as(u32, 0), bulk_excluded.hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 16383), bulk_excluded.hits[1].doc_id);
    request.filter_doc_bitmap = &positive;
    var small_match_set = try execute(alloc, writer.snapshot(), request);
    defer small_match_set.deinit();
    try std.testing.expectEqual(@as(u32, 0), small_match_set.total_hits);
    try std.testing.expectEqual(@as(usize, 0), small_match_set.hits.len);
}

test "exact inclusive term range preserves prefix constant scores" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "app", .freq = 1, .norm = 10 },
            .{ .term = "apple", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "app", .freq = 1, .norm = 10 },
            .{ .term = "application", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc3", .data = "{}", .terms = &.{
            .{ .term = "banana", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const snap = writer.snapshot();

    var prefix = try execute(alloc, snap, .{
        .query = .{ .prefix = .{ .field = "title", .prefix = "app", .boost = 2.5 } },
        .k = 10,
    });
    defer prefix.deinit();
    var exact = try execute(alloc, snap, .{
        .query = .{ .term_range = .{
            .field = "title",
            .min = "app",
            .max = "app",
            .inclusive_min = true,
            .inclusive_max = true,
            .boost = 2.5,
        } },
        .k = 10,
    });
    defer exact.deinit();

    try std.testing.expectEqual(prefix.total_hits, exact.total_hits);
    try std.testing.expectEqual(prefix.hits.len, exact.hits.len);
    for (prefix.hits, exact.hits) |prefix_hit, exact_hit| {
        try std.testing.expectEqual(prefix_hit.doc_id, exact_hit.doc_id);
        try std.testing.expectApproxEqAbs(prefix_hit.score, exact_hit.score, 0.00001);
        try std.testing.expectApproxEqAbs(@as(f32, 2.5), exact_hit.score, 0.00001);
    }
}

test "optional pure should preserves zero baseline and text scores" {
    const alloc = std.testing.allocator;
    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "beta", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const snap = writer.snapshot();
    const candidates = [_]u32{ 0, 1 };

    var direct = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "alpha" } },
        .k = 10,
        .filter_doc_nums = &candidates,
        .filter_doc_nums_positive = true,
    });
    defer direct.deinit();
    const optional_query: SearchQuery = .{ .bool_query = .{
        .should = &.{.{ .term = .{ .field = "title", .term = "alpha" } }},
        .pure_should_optional = true,
    } };
    var optional = try execute(alloc, snap, .{
        .query = optional_query,
        .k = 10,
        .filter_doc_nums = &candidates,
        .filter_doc_nums_positive = true,
    });
    defer optional.deinit();

    try std.testing.expectEqual(@as(u32, 2), optional.total_hits);
    try std.testing.expectEqual(@as(usize, 2), optional.hits.len);
    try std.testing.expectEqualStrings("doc1", optional.hits[0].id.?);
    try std.testing.expectApproxEqAbs(direct.hits[0].score, optional.hits[0].score, 0.00001);
    try std.testing.expectEqual(@as(f32, 0.0), optional.hits[1].score);

    var filter_arena = std.heap.ArenaAllocator.init(alloc);
    defer filter_arena.deinit();
    const membership_filter = try searchQueryToFilterArena(
        filter_arena.allocator(),
        optional_query,
    );
    const membership = try snap.executeFilter(alloc, membership_filter);
    defer alloc.free(membership);
    try std.testing.expectEqualSlices(u32, &candidates, membership);
}

test "search match query with analysis" {
    const alloc = std.testing.allocator;

    // Pre-tokenized with stemmed terms (as if analyzer produced them)
    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "run", .freq = 1, .norm = 10 },
            .{ .term = "dog", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "walk", .freq = 1, .norm = 10 },
            .{ .term = "cat", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    // Search for "running dogs" — analyzer should stem to "run" and "dog"
    var result = try execute(alloc, snap, .{
        .query = .{ .match = .{ .field = "title", .text = "running dogs" } },
        .k = 10,
    });
    defer result.deinit();

    // Should find doc1 which has "run" and "dog"
    try std.testing.expect(result.total_hits >= 1);
}

test "search match query can use distributed text stats for shard-consistent bm25" {
    const alloc = std.testing.allocator;

    const left_seg = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 8 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 2, .norm = 12 },
            .{ .term = "beta", .freq = 1, .norm = 12 },
        } },
    });
    defer alloc.free(left_seg);

    const right_seg = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc3", .data = "{}", .terms = &.{
            .{ .term = "beta", .freq = 1, .norm = 8 },
        } },
        .{ .id = "doc4", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
            .{ .term = "beta", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(right_seg);

    var combined_writer = try index_mod.IndexWriter.init(alloc);
    defer combined_writer.deinit();
    try combined_writer.addSegment(left_seg);
    try combined_writer.addSegment(right_seg);
    const combined_snap = combined_writer.snapshot();

    var left_writer = try index_mod.IndexWriter.init(alloc);
    defer left_writer.deinit();
    try left_writer.addSegment(left_seg);
    const left_snap = left_writer.snapshot();

    var right_writer = try index_mod.IndexWriter.init(alloc);
    defer right_writer.deinit();
    try right_writer.addSegment(right_seg);
    const right_snap = right_writer.snapshot();

    const distributed_stats = [_]distributed_stats_mod.TextFieldStats{.{
        .field = "title",
        .global_doc_count = combined_snap.liveDocCount(),
        .global_total_field_len = combined_snap.global_total_field_len.get("title") orelse 0,
        .term_doc_freqs = &.{
            .{ .term = "alpha", .doc_freq = try combined_snap.termDocFreq(alloc, "title", "alpha") },
            .{ .term = "beta", .doc_freq = try combined_snap.termDocFreq(alloc, "title", "beta") },
        },
    }};

    var combined = try execute(alloc, combined_snap, .{
        .query = .{ .match = .{ .field = "title", .text = "alpha beta" } },
        .k = 10,
    });
    defer combined.deinit();

    var left = try execute(alloc, left_snap, .{
        .query = .{ .match = .{ .field = "title", .text = "alpha beta" } },
        .k = 10,
        .distributed_text_stats = &distributed_stats,
    });
    defer left.deinit();

    var right = try execute(alloc, right_snap, .{
        .query = .{ .match = .{ .field = "title", .text = "alpha beta" } },
        .k = 10,
        .distributed_text_stats = &distributed_stats,
    });
    defer right.deinit();

    var merged = std.ArrayListUnmanaged(ScoredHit).empty;
    defer merged.deinit(alloc);
    try merged.appendSlice(alloc, left.hits);
    try merged.appendSlice(alloc, right.hits);
    std.mem.sort(ScoredHit, merged.items, {}, struct {
        fn lessThan(_: void, a: ScoredHit, b: ScoredHit) bool {
            if (a.score != b.score) return a.score > b.score;
            return std.mem.order(u8, a.id.?, b.id.?) == .lt;
        }
    }.lessThan);

    try std.testing.expectEqual(combined.hits.len, merged.items.len);
    for (combined.hits, merged.items) |combined_hit, merged_hit| {
        try std.testing.expectEqualStrings(combined_hit.id.?, merged_hit.id.?);
        try std.testing.expectApproxEqAbs(combined_hit.score, merged_hit.score, 0.0001);
    }
}

test "search bool conjunction query" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
            .{ .term = "beta", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc3", .data = "{}", .terms = &.{
            .{ .term = "beta", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    var result = try execute(alloc, snap, .{
        .query = .{ .bool_query = .{
            .must = &.{
                .{ .match = .{ .field = "title", .text = "alpha" } },
                .{ .match = .{ .field = "title", .text = "beta" } },
            },
        } },
        .k = 10,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc1", result.hits[0].id.?);

    var custom_bm25 = try execute(alloc, snap, .{
        .query = .{ .bool_query = .{
            .must = &.{
                .{ .match = .{ .field = "title", .text = "alpha" } },
                .{ .match = .{ .field = "title", .text = "beta" } },
            },
        } },
        .k = 10,
        .include_stored = false,
        .bm25_config = .{ .k1 = 2.0, .b = 0.0 },
    });
    defer custom_bm25.deinit();
    try std.testing.expectEqual(@as(usize, 1), custom_bm25.hits.len);
    try std.testing.expect(@abs(result.hits[0].score - custom_bm25.hits[0].score) > 0.0001);
}

test "search bool should-only query" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "beta", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    var result = try execute(alloc, snap, .{
        .query = .{ .bool_query = .{
            .should = &.{
                .{ .term = .{ .field = "title", .term = "alpha" } },
                .{ .term = .{ .field = "title", .term = "beta" } },
            },
        } },
        .k = 10,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
}

test "streaming boolean scorer matches all-hit reference on randomized corpus" {
    const alloc = std.testing.allocator;
    const vocabulary = [_][]const u8{ "alpha", "beta", "gamma", "delta" };
    var prng = std.Random.DefaultPrng.init(0x51a7_b001);
    const random = prng.random();

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{ .chunk_size = 8 });
    defer inv_builder.deinit();
    for (0..96) |doc_id| {
        var hits: [vocabulary.len]inverted.InvertedIndexBuilder.TermHit = undefined;
        var hit_count: usize = 0;
        for (vocabulary) |term| {
            if (!random.boolean()) continue;
            hits[hit_count] = .{
                .term = term,
                .freq = random.intRangeAtMost(u32, 1, 5),
                .norm = random.intRangeAtMost(u32, 4, 40),
            };
            hit_count += 1;
        }
        try inv_builder.addDocument(@intCast(doc_id), hits[0..hit_count]);
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("title");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..96) |doc_id| {
        var id_buffer: [24]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buffer, "doc-{d}", .{doc_id});
        try seg_writer.addStoredDoc(id, "{}");
    }
    const segment = try seg_writer.build();
    defer alloc.free(segment);
    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment);
    const snap = writer.snapshot();

    const term_queries = [_]SearchQuery{
        .{ .term = .{ .field = "title", .term = "alpha" } },
        .{ .term = .{ .field = "title", .term = "beta" } },
        .{ .term = .{ .field = "title", .term = "gamma" } },
        .{ .term = .{ .field = "title", .term = "delta" } },
    };
    for (0..48) |_| {
        var must: [2]SearchQuery = undefined;
        var should: [3]SearchQuery = undefined;
        var must_not: [1]SearchQuery = undefined;
        const must_len: usize = random.intRangeAtMost(usize, 0, must.len);
        const should_len: usize = random.intRangeAtMost(usize, 1, should.len);
        const must_not_len: usize = random.intRangeAtMost(usize, 0, must_not.len);
        for (must[0..must_len]) |*item| item.* = term_queries[random.uintLessThan(usize, term_queries.len)];
        for (should[0..should_len]) |*item| item.* = term_queries[random.uintLessThan(usize, term_queries.len)];
        for (must_not[0..must_not_len]) |*item| item.* = term_queries[random.uintLessThan(usize, term_queries.len)];
        const min_should: u32 = if (must_len == 0)
            random.intRangeAtMost(u32, 1, @intCast(should_len))
        else
            random.intRangeAtMost(u32, 0, @intCast(should_len));
        const bool_query = BoolQuery{
            .must = must[0..must_len],
            .should = should[0..should_len],
            .must_not = must_not[0..must_not_len],
            .min_should = min_should,
        };
        const request = SearchRequest{
            .query = .{ .bool_query = bool_query },
            .k = snap.liveDocCount(),
            .include_stored = false,
        };
        var streaming = (try executeSimpleTextBool(alloc, snap, bool_query, request)) orelse return error.TestExpectedEqual;
        defer streaming.deinit();
        var reference = try executeBoolAllHit(alloc, snap, bool_query, request);
        defer reference.deinit();
        try std.testing.expectEqual(reference.total_hits, streaming.total_hits);
        try std.testing.expectEqual(reference.hits.len, streaming.hits.len);
        for (reference.hits, streaming.hits) |expected, actual| {
            try std.testing.expectEqual(expected.doc_id, actual.doc_id);
            try std.testing.expectApproxEqAbs(expected.score, actual.score, 0.00001);
        }
    }
}

test "search pure bool should uses WAND top-k" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "beta", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc3", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 2, .norm = 8 },
            .{ .term = "beta", .freq = 2, .norm = 8 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    var result = try execute(alloc, writer.snapshot(), .{
        .query = .{ .bool_query = .{
            .should = &.{
                .{ .term = .{ .field = "title", .term = "alpha" } },
                .{ .term = .{ .field = "title", .term = "beta" } },
            },
        } },
        .k = 1,
        .include_stored = false,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 2), result.hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 3), result.total_hits);
    try std.testing.expectEqual(TotalHitsRelation.exact, result.total_hits_relation);
}

test "pure conjunction block pruning retains earliest cutoff ties" {
    const alloc = std.testing.allocator;
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{ .chunk_size = 4 });
    defer inv_builder.deinit();
    for (0..40) |doc_id| {
        try inv_builder.addDocument(@intCast(doc_id), &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
            .{ .term = "beta", .freq = 1, .norm = 10 },
        });
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("title");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..40) |doc_id| {
        var id_buf: [16]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buf, "doc-{d}", .{doc_id});
        try seg_writer.addStoredDoc(id, "{}");
    }
    const segment = try seg_writer.build();
    defer alloc.free(segment);
    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment);
    var diagnostics: scorer_mod.SearchDiagnostics = .{};
    var result = try execute(alloc, writer.snapshot(), .{
        .query = .{ .bool_query = .{ .must = &.{
            .{ .term = .{ .field = "title", .term = "alpha" } },
            .{ .term = .{ .field = "title", .term = "beta" } },
        } } },
        .k = 2,
        .include_stored = false,
        .diagnostics = &diagnostics,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqual(@as(u32, 0), result.hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 1), result.hits[1].doc_id);
    try std.testing.expectEqual(TotalHitsRelation.gte, result.total_hits_relation);
    try std.testing.expect(diagnostics.boolean_chunks_skipped > 0);
}

test "pure conjunction metadata scan preserves later competitive block" {
    const alloc = std.testing.allocator;
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{ .chunk_size = 2 });
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{
        .{ .term = "alpha", .freq = 1, .norm = 100 },
        .{ .term = "beta", .freq = 1, .norm = 100 },
    });
    try inv_builder.addDocument(1, &.{
        .{ .term = "alpha", .freq = 1, .norm = 100 },
        .{ .term = "beta", .freq = 1, .norm = 100 },
    });
    var empty_doc: u32 = 2;
    while (empty_doc < 1024) : (empty_doc += 1) try inv_builder.addDocument(empty_doc, &.{});
    try inv_builder.addDocument(1024, &.{
        .{ .term = "alpha", .freq = 100, .norm = 1 },
        .{ .term = "beta", .freq = 100, .norm = 1 },
    });
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("title");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..1025) |doc_id| {
        var id_buf: [16]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buf, "doc-{d}", .{doc_id});
        try seg_writer.addStoredDoc(id, "{}");
    }
    const segment = try seg_writer.build();
    defer alloc.free(segment);
    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment);
    var diagnostics: scorer_mod.SearchDiagnostics = .{};
    var result = try execute(alloc, writer.snapshot(), .{
        .query = .{ .bool_query = .{ .must = &.{
            .{ .term = .{ .field = "title", .term = "alpha" } },
            .{ .term = .{ .field = "title", .term = "beta" } },
        } } },
        .k = 1,
        .include_stored = false,
        .diagnostics = &diagnostics,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 1024), result.hits[0].doc_id);
    try std.testing.expect(diagnostics.boolean_chunks_skipped > 0);
}

test "search bool query general path respects doc number constraints" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc3", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
            .{ .term = "blocked", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const filter_doc_nums = [_]u32{ 0, 1, 2 };
    const exclude_doc_nums = [_]u32{0};

    var result = try execute(alloc, snap, .{
        .query = .{ .bool_query = .{
            .must = &.{.{ .term = .{ .field = "title", .term = "alpha" } }},
            .must_not = &.{.{ .prefix = .{ .field = "title", .prefix = "blo" } }},
        } },
        .k = 10,
        .filter_doc_nums = &filter_doc_nums,
        .filter_doc_nums_positive = true,
        .exclude_doc_nums = &exclude_doc_nums,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 1), result.hits[0].doc_id);
    try std.testing.expectEqualStrings("doc2", result.hits[0].id.?);
}

test "count candidate scan applies live key predicates before its bounded window" {
    const a = std.testing.allocator;
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for ([_]usize{ 0, 3 }, [_]usize{ 3, 4096 }) |start, end| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var segment = segment_mod.SegmentWriter.init(arena.allocator());
        defer segment.deinit();
        for (start..end) |i| {
            var id: [32]u8 = undefined;
            try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        }
        try writer.addSegment(try segment.build());
    }
    try std.testing.expect(try writer.deleteById("row-2"));

    const Check = struct {
        visits: usize = 0,
        stop: ?*std.atomic.Value(bool) = null,

        fn odd(ptr: *anyopaque, doc: u32) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (doc == 2) return error.VisitedDeletedDoc;
            self.visits += 1;
            if (self.stop) |signal| signal.store(true, .release);
            return doc % 2 == 1;
        }

        fn run(alloc: Allocator, snapshot: *const index_mod.IndexSnapshot) !void {
            var check: @This() = .{};
            var window = try executeCountCandidateWindow(alloc, snapshot, .{ .match_all = {} }, .{
                .limit = 2,
                .predicate = .{ .ptr = &check, .allows = odd },
            });
            defer window.deinit();
            try std.testing.expectEqual(2, window.hits.len);
            try std.testing.expectEqual(1, window.hits[0].doc_id);
            try std.testing.expectEqual(3, window.hits[1].doc_id);
            try std.testing.expectEqual(TotalHitsRelation.gte, window.total_hits_relation);
            try std.testing.expectEqual(5, check.visits);
        }
    };
    // A full candidate hit array exceeds this budget several times over.
    var buffer: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    try Check.run(fixed.allocator(), writer.snapshot());
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Check.run, .{writer.snapshot()});

    var check: Check = .{};
    const predicate: DocNumPredicate = .{ .ptr = &check, .allows = Check.odd };
    fixed.reset();
    var exact = try executeCountCandidateWindow(fixed.allocator(), writer.snapshot(), .{ .match_all = {} }, .{
        .predicate = predicate,
        .materialize = false,
    });
    defer exact.deinit();
    try std.testing.expectEqual(0, exact.hits.len);
    try std.testing.expectEqual(2048, exact.total_hits);
    try std.testing.expectEqual(TotalHitsRelation.exact, exact.total_hits_relation);

    // Cross both a segment and a bitmap append boundary. The window
    // includes the first ID after the complete tile, exactly once.
    var tiled = try executeCountCandidateWindow(a, writer.snapshot(), .{ .match_all = {} }, .{
        .limit = 257,
        .predicate = predicate,
    });
    defer tiled.deinit();
    try std.testing.expectEqual(257, tiled.hits.len);
    try std.testing.expectEqual(TotalHitsRelation.gte, tiled.total_hits_relation);
    for (tiled.hits, 0..) |hit, i| try std.testing.expectEqual(2 * i + 1, hit.doc_id);

    var stop = std.atomic.Value(bool).init(false);
    check = .{ .stop = &stop };
    try std.testing.expectError(error.Cancelled, executeCountCandidateWindow(a, writer.snapshot(), .{ .match_all = {} }, .{
        .predicate = predicate,
        .control = .{ .worker_stop = &stop },
    }));
    try std.testing.expect(check.visits <= 256);
}

test "count candidate scan matches empty analyzed query semantics" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    var result = try executeCountCandidates(alloc, snap, .{
        .match = .{ .field = "title", .text = "" },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 0), result.total_hits);
    try std.testing.expectEqual(@as(usize, 0), result.hits.len);
}

test "count candidate scan respects bool min_should" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
            .{ .term = "beta", .freq = 1, .norm = 10 },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    var result = try executeCountCandidates(alloc, snap, .{
        .bool_query = .{
            .should = &.{
                .{ .term = .{ .field = "title", .term = "alpha" } },
                .{ .term = .{ .field = "title", .term = "beta" } },
            },
            .min_should = 2,
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 0), result.hits[0].doc_id);
}

test "search match query with custom analyzer" {
    const alloc = std.testing.allocator;
    const tri_html_analyzer = analysis_mod.Analyzer{
        .char_filters = &.{.html_strip},
        .tokenizer = .whitespace,
        .filters = &.{ .lowercase, .{ .ngram = .{ .min = 3, .max = 3 } } },
    };

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{\"title\":\"<b>Hello</b>\"}", .terms = &.{
            .{ .term = "hel", .freq = 1, .norm = 3, .positions = &.{0} },
            .{ .term = "ell", .freq = 1, .norm = 3, .positions = &.{0} },
            .{ .term = "llo", .freq = 1, .norm = 3, .positions = &.{0} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    var result = try execute(alloc, snap, .{
        .query = .{ .match = .{
            .field = "title",
            .text = "hello",
            .analyzer = &tri_html_analyzer,
        } },
        .k = 10,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc1", result.hits[0].id.?);
}

test "search phrase query with custom analyzer and shared positions" {
    const alloc = std.testing.allocator;
    const tri_html_analyzer = analysis_mod.Analyzer{
        .char_filters = &.{.html_strip},
        .tokenizer = .whitespace,
        .filters = &.{ .lowercase, .{ .ngram = .{ .min = 3, .max = 3 } } },
    };

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{\"title\":\"<b>Hello world</b>\"}", .terms = &.{
            .{ .term = "hel", .freq = 1, .norm = 6, .positions = &.{0} },
            .{ .term = "ell", .freq = 1, .norm = 6, .positions = &.{0} },
            .{ .term = "llo", .freq = 1, .norm = 6, .positions = &.{0} },
            .{ .term = "wor", .freq = 1, .norm = 6, .positions = &.{1} },
            .{ .term = "orl", .freq = 1, .norm = 6, .positions = &.{1} },
            .{ .term = "rld", .freq = 1, .norm = 6, .positions = &.{1} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    var result = try execute(alloc, snap, .{
        .query = .{ .phrase = .{
            .field = "title",
            .text = "hello world",
            .analyzer = &tri_html_analyzer,
        } },
        .k = 10,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc1", result.hits[0].id.?);
}

test "search term phrase uses exact positional BM25 top-k" {
    const alloc = std.testing.allocator;
    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "world", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
        .{ .id = "doc2", .data = "{}", .terms = &.{
            .{ .term = "hello", .freq = 3, .norm = 5, .positions = &.{ 0, 2, 4 } },
            .{ .term = "world", .freq = 2, .norm = 5, .positions = &.{ 1, 3 } },
        } },
        .{ .id = "doc3", .data = "{}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{1} },
            .{ .term = "world", .freq = 1, .norm = 10, .positions = &.{0} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    var result = try execute(alloc, writer.snapshot(), .{
        .query = .{ .term_phrase = .{ .field = "title", .terms = &.{ "hello", "world" } } },
        .k = 1,
        .include_stored = false,
    });
    defer result.deinit();
    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqual(TotalHitsRelation.exact, result.total_hits_relation);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 1), result.hits[0].doc_id);
    try std.testing.expect(result.hits[0].score > 0);
    const snap = writer.snapshot();
    const phrase_idf = inverted.bm25Idf(3, 3) * 2.0;
    const expected_score = inverted.bm25ScoreWithIdf(2, 5, snap.textAvgDocLen("title"), phrase_idf, .{});
    try std.testing.expectApproxEqAbs(expected_score, result.hits[0].score, 0.00001);

    // This view contains only doc2. The positional scorer and the
    // Boolean binder both need its corpus size, frequencies and mean
    // length, even though the segment also contains two hidden rows.
    const phrase: SearchQuery = .{ .term_phrase = .{ .field = "title", .terms = &.{ "hello", "world" } } };
    const scoped_score = inverted.bm25ScoreWithIdf(2, 5, 5, inverted.bm25Idf(1, 1) * 2.0, .{});
    for ([_]SearchQuery{ phrase, .{ .bool_query = .{ .must = &.{phrase} } } }) |query| {
        var scoped = try execute(alloc, snap, .{
            .query = query,
            .k = 1,
            .include_stored = false,
            .filter_doc_nums = &.{1},
            .filter_doc_nums_positive = true,
            .distributed_text_stats = &.{.{
                .field = "title",
                .global_doc_count = 1,
                .global_total_field_len = 5,
                .term_doc_freqs = &.{ .{ .term = "hello", .doc_freq = 1 }, .{ .term = "world", .doc_freq = 1 } },
            }},
        });
        defer scoped.deinit();
        try std.testing.expectEqual(1, scoped.hits.len);
        try std.testing.expectEqual(1, scoped.hits[0].doc_id);
        try std.testing.expectApproxEqAbs(scoped_score, scoped.hits[0].score, 0.00001);
    }

    var custom_bm25 = try execute(alloc, writer.snapshot(), .{
        .query = .{ .term_phrase = .{ .field = "title", .terms = &.{ "hello", "world" } } },
        .k = 1,
        .include_stored = false,
        .bm25_config = .{ .k1 = 2.0, .b = 0.0 },
    });
    defer custom_bm25.deinit();
    try std.testing.expectEqual(@as(u32, 1), custom_bm25.hits[0].doc_id);
    try std.testing.expect(@abs(result.hits[0].score - custom_bm25.hits[0].score) > 0.0001);
}

test "streaming phrase scorer matches randomized positional reference" {
    const alloc = std.testing.allocator;
    const document_count = 64;
    const document_length = 16;
    var prng = std.Random.DefaultPrng.init(0xface_5102);
    const random = prng.random();
    var expected_frequency: [document_count]u32 = @splat(0);
    var alpha_df: u32 = 0;
    var beta_df: u32 = 0;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{ .chunk_size = 8 });
    defer inv_builder.deinit();
    for (0..document_count) |doc_id| {
        var alpha_positions: [document_length]u32 = undefined;
        var beta_positions: [document_length]u32 = undefined;
        var alpha_len: usize = 0;
        var beta_len: usize = 0;
        var previous_alpha = false;
        for (0..document_length) |position| {
            const token = random.uintLessThan(u8, 3);
            const is_alpha = token == 0;
            const is_beta = token == 1;
            if (is_alpha) {
                alpha_positions[alpha_len] = @intCast(position);
                alpha_len += 1;
            } else if (is_beta) {
                beta_positions[beta_len] = @intCast(position);
                beta_len += 1;
            }
            if (previous_alpha and is_beta) expected_frequency[doc_id] += 1;
            previous_alpha = is_alpha;
        }
        var hits: [2]inverted.InvertedIndexBuilder.TermHit = undefined;
        var hit_len: usize = 0;
        if (alpha_len > 0) {
            alpha_df += 1;
            hits[hit_len] = .{ .term = "alpha", .freq = @intCast(alpha_len), .norm = document_length, .positions = alpha_positions[0..alpha_len] };
            hit_len += 1;
        }
        if (beta_len > 0) {
            beta_df += 1;
            hits[hit_len] = .{ .term = "beta", .freq = @intCast(beta_len), .norm = document_length, .positions = beta_positions[0..beta_len] };
            hit_len += 1;
        }
        try inv_builder.addDocument(@intCast(doc_id), hits[0..hit_len]);
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);
    var segment_writer = segment_mod.SegmentWriter.init(alloc);
    defer segment_writer.deinit();
    const field_index = try segment_writer.addField("title");
    try segment_writer.addSection(field_index, .inverted_text, inv_data);
    for (0..document_count) |doc_id| {
        var id_buffer: [24]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buffer, "phrase-{d}", .{doc_id});
        try segment_writer.addStoredDoc(id, "{}");
    }
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment);

    var diagnostics: scorer_mod.SearchDiagnostics = .{};
    var result = try execute(alloc, writer.snapshot(), .{
        .query = .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } },
        .k = document_count,
        .include_stored = false,
        .diagnostics = &diagnostics,
    });
    defer result.deinit();

    var expected = std.ArrayListUnmanaged(scorer_mod.ScoredHit).empty;
    defer expected.deinit(alloc);
    const idf_sum = inverted.bm25Idf(document_count, alpha_df) + inverted.bm25Idf(document_count, beta_df);
    const average_document_length = writer.snapshot().textAvgDocLen("title");
    for (expected_frequency, 0..) |frequency, doc_id| {
        if (frequency == 0) continue;
        try expected.append(alloc, .{
            .doc_id = @intCast(doc_id),
            .score = inverted.bm25ScoreWithIdf(frequency, document_length, average_document_length, idf_sum, .{}),
        });
    }
    scorer_mod.sortScoredHits(expected.items);
    try std.testing.expectEqual(@as(u32, @intCast(expected.items.len)), result.total_hits);
    try std.testing.expectEqual(expected.items.len, result.hits.len);
    for (expected.items, result.hits) |reference, actual| {
        try std.testing.expectEqual(reference.doc_id, actual.doc_id);
        try std.testing.expectApproxEqAbs(reference.score, actual.score, 0.00001);
    }
    try std.testing.expectEqual(
        diagnostics.phrase_candidates_verified * 2,
        diagnostics.phrase_position_records_decoded,
    );
}

test "search with pagination offset" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "a", .data = "{}", .terms = &.{.{ .term = "x", .freq = 3, .norm = 10 }} },
        .{ .id = "b", .data = "{}", .terms = &.{.{ .term = "x", .freq = 2, .norm = 10 }} },
        .{ .id = "c", .data = "{}", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    // Page 1: first result
    var r1 = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 1,
        .offset = 0,
    });
    defer r1.deinit();
    try std.testing.expectEqual(@as(usize, 1), r1.hits.len);
    try std.testing.expect(r1.total_hits >= 1);

    // Page 2: second result
    var r2 = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 1,
        .offset = 1,
    });
    defer r2.deinit();
    try std.testing.expectEqual(@as(usize, 1), r2.hits.len);
    // Second page should have a different doc
    try std.testing.expect(r2.hits[0].doc_id != r1.hits[0].doc_id);
}

test "resolveDocId across segments" {
    const alloc = std.testing.allocator;

    const seg1 = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "a", .data = "data_a", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .data = "data_b", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);

    const seg2 = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "c", .data = "data_c", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    const snap = writer.snapshot();

    // Doc 0 → seg 0, local 0
    const r0 = snap.resolveDocId(0).?;
    try std.testing.expectEqual(@as(usize, 0), r0.seg_idx);
    try std.testing.expectEqual(@as(u32, 0), r0.local_id);

    // Doc 1 → seg 0, local 1
    const r1 = snap.resolveDocId(1).?;
    try std.testing.expectEqual(@as(usize, 0), r1.seg_idx);
    try std.testing.expectEqual(@as(u32, 1), r1.local_id);

    // Doc 2 → seg 1, local 0
    const r2 = snap.resolveDocId(2).?;
    try std.testing.expectEqual(@as(usize, 1), r2.seg_idx);
    try std.testing.expectEqual(@as(u32, 0), r2.local_id);

    // Doc 3 → out of range
    try std.testing.expect(snap.resolveDocId(3) == null);

    // storedDoc by global ID
    const stored = (try snap.storedDoc(2)).?;
    try std.testing.expectEqualStrings("c", stored.id);
}

test "search with stats aggregation" {
    const alloc = std.testing.allocator;

    // Build inverted index
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "hello", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "hello", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "hello", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    // Build typed doc values for a "price" field
    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .numeric_val, 1024);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .numeric_val = .{ .i64_val = 10 } });
    try dv_writer.add(1, .{ .numeric_val = .{ .f64_val = 20.0 } });
    try dv_writer.add(2, .{ .numeric_val = .{ .u64_val = 30 } });
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    // Build segment with both inverted + typed doc values
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const price_idx = try seg_writer.addField("price");
    try seg_writer.addSection(price_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    try seg_writer.addStoredDoc("d3", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "hello" } },
        .k = 10,
        .aggregations = &.{
            .{ .name = "price_stats", .field = "price", .agg_type = .{ .stats = {} } },
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 3), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    try std.testing.expectEqualStrings("price_stats", result.aggregations[0].name);

    const stats = result.aggregations[0].result.stats;
    try std.testing.expectEqual(@as(u64, 3), stats.count);
    try std.testing.expectApproxEqAbs(@as(f64, 10.0), stats.min, 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 30.0), stats.max, 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 60.0), stats.sum, 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 20.0), stats.avg(), 0.001);

    // Public tie order and cursors affect the page, never the aggregation.
    const Order = struct {
        fn rank(_: *const anyopaque, doc: u32) u64 {
            return 2 - doc;
        }
    };
    var page = try execute(alloc, snap, .{
        .query = .{ .match_all = {} },
        .k = 1,
        .search_after = .{ .doc_id = 2, .score = 1 },
        .tie_rank = .{ .ptr = snap, .rank = Order.rank },
        .aggregations = &.{.{ .name = "price_stats", .field = "price", .agg_type = .{ .stats = {} } }},
    });
    defer page.deinit();
    try std.testing.expectEqual(3, page.total_hits);
    try std.testing.expectEqual(1, page.hits.len);
    try std.testing.expectEqual(1, page.hits[0].doc_id);
    try std.testing.expectEqual(3, page.aggregations[0].result.stats.count);
    try std.testing.expectEqual(60.0, page.aggregations[0].result.stats.sum);
}

test "search with histogram aggregation" {
    const alloc = std.testing.allocator;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(3, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .f64_val, 1024);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .f64_val = 5.0 });
    try dv_writer.add(1, .{ .f64_val = 15.0 });
    try dv_writer.add(2, .{ .f64_val = 7.0 });
    try dv_writer.add(3, .{ .f64_val = 25.0 });
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const price_idx = try seg_writer.addField("price");
    try seg_writer.addSection(price_idx, .typed_doc_values, dv_data);
    for (0..4) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{ .name = "price_hist", .field = "price", .agg_type = .{ .histogram = .{ .interval = 10.0 } } },
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    const hist = result.aggregations[0].result.histogram;
    // Buckets: 0 (5.0, 7.0), 1 (15.0), 2 (25.0)
    try std.testing.expectEqual(@as(usize, 3), hist.keys.len);
    try std.testing.expectEqual(@as(i64, 0), hist.keys[0]);
    try std.testing.expectEqual(@as(u64, 2), hist.counts[0]);
    try std.testing.expectEqual(@as(i64, 1), hist.keys[1]);
    try std.testing.expectEqual(@as(u64, 1), hist.counts[1]);
    try std.testing.expectEqual(@as(i64, 2), hist.keys[2]);
    try std.testing.expectEqual(@as(u64, 1), hist.counts[2]);
}

test "search with sort-by-field" {
    const alloc = std.testing.allocator;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .f64_val, 1024);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .f64_val = 30.0 });
    try dv_writer.add(1, .{ .f64_val = 10.0 });
    try dv_writer.add(2, .{ .f64_val = 20.0 });
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const price_idx = try seg_writer.addField("price");
    try seg_writer.addSection(price_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("expensive", "{}");
    try seg_writer.addStoredDoc("cheap", "{}");
    try seg_writer.addStoredDoc("mid", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    // Sort ascending by price
    var result_asc = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .sort = .{ .field = "price", .order = .asc },
    });
    defer result_asc.deinit();

    try std.testing.expectEqual(@as(u32, 3), result_asc.total_hits);
    // Ascending: 10.0, 20.0, 30.0 → doc 1, doc 2, doc 0
    try std.testing.expectApproxEqAbs(@as(f32, 10.0), result_asc.hits[0].score, 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 20.0), result_asc.hits[1].score, 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 30.0), result_asc.hits[2].score, 0.001);

    // Sort descending by price
    var result_desc = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .sort = .{ .field = "price", .order = .desc },
    });
    defer result_desc.deinit();

    try std.testing.expectApproxEqAbs(@as(f32, 30.0), result_desc.hits[0].score, 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 20.0), result_desc.hits[1].score, 0.001);
    try std.testing.expectApproxEqAbs(@as(f32, 10.0), result_desc.hits[2].score, 0.001);
}

test "search with cursor pagination" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "a", .data = "{}", .terms = &.{.{ .term = "x", .freq = 3, .norm = 10 }} },
        .{ .id = "b", .data = "{}", .terms = &.{.{ .term = "x", .freq = 2, .norm = 10 }} },
        .{ .id = "c", .data = "{}", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();

    // Page 1: get first result
    var r1 = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 1,
    });
    defer r1.deinit();
    try std.testing.expectEqual(@as(usize, 1), r1.hits.len);
    try std.testing.expect(r1.cursor != null);

    // Page 2: use cursor from page 1
    var r2 = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 1,
        .search_after = r1.cursor,
    });
    defer r2.deinit();
    try std.testing.expectEqual(@as(usize, 1), r2.hits.len);
    // Should be a different doc
    try std.testing.expect(r2.hits[0].doc_id != r1.hits[0].doc_id);
    try std.testing.expect(r2.cursor != null);

    // Page 3: use cursor from page 2
    var r3 = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 1,
        .search_after = r2.cursor,
    });
    defer r3.deinit();
    try std.testing.expectEqual(@as(usize, 1), r3.hits.len);
    try std.testing.expect(r3.hits[0].doc_id != r2.hits[0].doc_id);
    try std.testing.expect(r3.hits[0].doc_id != r1.hits[0].doc_id);

    // Page 4: should be empty
    var r4 = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 1,
        .search_after = r3.cursor,
    });
    defer r4.deinit();
    try std.testing.expectEqual(@as(usize, 0), r4.hits.len);
    try std.testing.expect(r4.cursor == null);
}

test "KNN search missing index returns empty" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .knn = .{ .index_name = "nonexistent", .vector = &.{ 1.0, 2.0, 3.0 }, .k = 5 } },
        .k = 10,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 0), result.total_hits);
    try std.testing.expectEqual(@as(usize, 0), result.hits.len);
}

test "KNN score conversion distance to score" {
    // Verify the score formula: score = 1.0 / (1.0 + distance)
    // distance=0 → score=1.0, distance=1 → score=0.5, distance=3 → score=0.25
    const score0: f32 = 1.0 / (1.0 + 0.0);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), score0, 0.001);

    const score1: f32 = 1.0 / (1.0 + 1.0);
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), score1, 0.001);

    const score3: f32 = 1.0 / (1.0 + 3.0);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25), score3, 0.001);
}

test "search with date histogram aggregation" {
    const alloc = std.testing.allocator;

    // Build inverted index (all docs match "x")
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    // Build u64 typed doc values for "timestamp" field (nanoseconds)
    const ns_per_s: u64 = 1_000_000_000;
    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .u64_val, 1024);
    defer dv_writer.deinit();
    // Two timestamps in hour 0, one in hour 1
    const base_day: u64 = 19737 * 86400;
    try dv_writer.add(0, .{ .u64_val = (base_day + 1800) * ns_per_s }); // 00:30
    try dv_writer.add(1, .{ .u64_val = (base_day + 1200) * ns_per_s }); // 00:20
    try dv_writer.add(2, .{ .u64_val = (base_day + 5400) * ns_per_s }); // 01:30
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const ts_idx = try seg_writer.addField("timestamp");
    try seg_writer.addSection(ts_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    try seg_writer.addStoredDoc("d3", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{ .name = "by_hour", .field = "timestamp", .agg_type = .{ .date_histogram = .{ .interval = .hour } } },
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    const dh = result.aggregations[0].result.date_histogram;
    try std.testing.expectEqual(@as(usize, 2), dh.keys.len);
    // Hour 0: 2 docs, hour 1: 1 doc
    try std.testing.expectEqual(@as(u64, 2), dh.counts[0]);
    try std.testing.expectEqual(@as(u64, 1), dh.counts[1]);
}

test "search with range aggregation" {
    const alloc = std.testing.allocator;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .f64_val, 1024);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .f64_val = 15.0 });
    try dv_writer.add(1, .{ .f64_val = 50.0 });
    try dv_writer.add(2, .{ .f64_val = 150.0 });
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const price_idx = try seg_writer.addField("price");
    try seg_writer.addSection(price_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    try seg_writer.addStoredDoc("d3", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{ .name = "price_ranges", .field = "price", .agg_type = .{ .range = .{
                .ranges = &.{
                    .{ .from = null, .to = 100 },
                    .{ .from = 100, .to = null },
                },
            } } },
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    const range_result = result.aggregations[0].result.range;
    try std.testing.expectEqual(@as(usize, 2), range_result.len);
    try std.testing.expectEqual(@as(u64, 2), range_result[0].count); // < 100: 15, 50
    try std.testing.expectEqual(@as(u64, 1), range_result[1].count); // >= 100: 150
}

test "search with geo distance aggregation" {
    const alloc = std.testing.allocator;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    // Two geo points: one ~1km from SF center, one ~100km
    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .geo_point, 1024);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .geo_point = .{ .lat = 37.7839, .lon = -122.4194 } }); // ~1km
    try dv_writer.add(1, .{ .geo_point = .{ .lat = 38.5816, .lon = -121.4944 } }); // ~100km
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const loc_idx = try seg_writer.addField("location");
    try seg_writer.addSection(loc_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{
                .name = "by_distance",
                .field = "location",
                .agg_type = .{
                    .geo_distance = .{
                        .center = .{ .lat = 37.7749, .lon = -122.4194 },
                        .ranges = &.{
                            .{ .from = null, .to = 5000 }, // < 5km
                            .{ .from = 5000, .to = null }, // >= 5km
                        },
                    },
                },
            },
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    const gd = result.aggregations[0].result.geo_distance;
    try std.testing.expectEqual(@as(usize, 2), gd.len);
    try std.testing.expectEqual(@as(u64, 1), gd[0].count); // < 5km
    try std.testing.expectEqual(@as(u64, 1), gd[1].count); // >= 5km
}

test "search with geohash grid aggregation" {
    const alloc = std.testing.allocator;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    // Two points in same cell, one far away
    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .geo_point, 1024);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .geo_point = .{ .lat = 37.7749, .lon = -122.4194 } });
    try dv_writer.add(1, .{ .geo_point = .{ .lat = 37.7750, .lon = -122.4195 } });
    try dv_writer.add(2, .{ .geo_point = .{ .lat = 40.7128, .lon = -74.0060 } });
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const loc_idx = try seg_writer.addField("location");
    try seg_writer.addSection(loc_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    try seg_writer.addStoredDoc("d3", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{ .name = "geo_grid", .field = "location", .agg_type = .{ .geohash_grid = .{ .precision = 5 } } },
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    const grid = result.aggregations[0].result.geohash_grid;
    try std.testing.expectEqual(@as(usize, 2), grid.len);
    // Top cell has 2 docs (SF), second has 1 (NYC)
    try std.testing.expectEqual(@as(u64, 2), grid[0].count);
    try std.testing.expectEqual(@as(u64, 1), grid[1].count);
}

test "search with date histogram + stats sub-aggregation" {
    const alloc = std.testing.allocator;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    // Timestamps: two in hour 0, one in hour 1
    const ns_per_s: u64 = 1_000_000_000;
    const base_day: u64 = 19737 * 86400;
    var ts_writer = typed_dv.TypedDocValuesWriter.init(alloc, .u64_val, 1024);
    defer ts_writer.deinit();
    try ts_writer.add(0, .{ .u64_val = (base_day + 1800) * ns_per_s });
    try ts_writer.add(1, .{ .u64_val = (base_day + 1200) * ns_per_s });
    try ts_writer.add(2, .{ .u64_val = (base_day + 5400) * ns_per_s });
    const ts_data = try ts_writer.build();
    defer alloc.free(ts_data);

    // Prices: 10, 20, 30
    var price_writer = typed_dv.TypedDocValuesWriter.init(alloc, .f64_val, 1024);
    defer price_writer.deinit();
    try price_writer.add(0, .{ .f64_val = 10.0 });
    try price_writer.add(1, .{ .f64_val = 20.0 });
    try price_writer.add(2, .{ .f64_val = 30.0 });
    const price_data = try price_writer.build();
    defer alloc.free(price_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const ts_idx = try seg_writer.addField("timestamp");
    try seg_writer.addSection(ts_idx, .typed_doc_values, ts_data);
    const price_idx = try seg_writer.addField("price");
    try seg_writer.addSection(price_idx, .typed_doc_values, price_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    try seg_writer.addStoredDoc("d3", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{
                .name = "by_hour",
                .field = "timestamp",
                .agg_type = .{ .date_histogram = .{ .interval = .hour } },
                .sub_aggs = &.{
                    .{ .name = "price_stats", .field = "price", .agg_type = .{ .stats = {} } },
                },
            },
        },
    });
    defer result.deinit();

    // Should have sub-results for each bucket
    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    const subs = result.aggregations[0].sub_results orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(usize, 2), subs.len); // 2 hourly buckets

    // Bucket 0 (hour 0): docs 0,1 → prices 10, 20
    const hour0_stats = subs[0].aggs[0].result.stats;
    try std.testing.expectEqual(@as(u64, 2), hour0_stats.count);
    try std.testing.expectApproxEqAbs(@as(f64, 10.0), hour0_stats.min, 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 20.0), hour0_stats.max, 0.001);

    // Bucket 1 (hour 1): doc 2 → price 30
    const hour1_stats = subs[1].aggs[0].result.stats;
    try std.testing.expectEqual(@as(u64, 1), hour1_stats.count);
    try std.testing.expectApproxEqAbs(@as(f64, 30.0), hour1_stats.min, 0.001);
}

test "search with range + stats sub-aggregation" {
    const alloc = std.testing.allocator;

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    // Prices: 15, 50, 150
    var price_writer = typed_dv.TypedDocValuesWriter.init(alloc, .f64_val, 1024);
    defer price_writer.deinit();
    try price_writer.add(0, .{ .f64_val = 15.0 });
    try price_writer.add(1, .{ .f64_val = 50.0 });
    try price_writer.add(2, .{ .f64_val = 150.0 });
    const price_data = try price_writer.build();
    defer alloc.free(price_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const price_idx = try seg_writer.addField("price");
    try seg_writer.addSection(price_idx, .typed_doc_values, price_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    try seg_writer.addStoredDoc("d3", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{
                .name = "price_ranges",
                .field = "price",
                .agg_type = .{ .range = .{
                    .ranges = &.{
                        .{ .from = null, .to = 100 },
                        .{ .from = 100, .to = null },
                    },
                } },
                .sub_aggs = &.{
                    .{ .name = "price_stats", .field = "price", .agg_type = .{ .stats = {} } },
                },
            },
        },
    });
    defer result.deinit();

    const subs = result.aggregations[0].sub_results orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(usize, 2), subs.len);

    // Range 0 (< 100): docs 0,1 → prices 15, 50
    const r0_stats = subs[0].aggs[0].result.stats;
    try std.testing.expectEqual(@as(u64, 2), r0_stats.count);
    try std.testing.expectApproxEqAbs(@as(f64, 15.0), r0_stats.min, 0.001);
    try std.testing.expectApproxEqAbs(@as(f64, 50.0), r0_stats.max, 0.001);

    // Range 1 (>= 100): doc 2 → price 150
    const r1_stats = subs[1].aggs[0].result.stats;
    try std.testing.expectEqual(@as(u64, 1), r1_stats.count);
    try std.testing.expectApproxEqAbs(@as(f64, 150.0), r1_stats.min, 0.001);
}

test "search result has empty graph_results by default" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithStoredDocs(alloc, &.{
        .{ .id = "doc1", .data = "{}", .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10 },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "hello" } },
        .k = 10,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), result.graph_results.len);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
}

test "search stored hit cursor preserves order ownership and allocation failure cleanup" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "a", .data = "first", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .data = "second", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "c", .data = "third", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const snapshot = writer.snapshot();
    const Scenario = struct {
        fn run(allocator: Allocator, snap: *const index_mod.IndexSnapshot) !void {
            var hits = [_]ScoredHit{
                .{ .doc_id = 2, .score = 3, .id = null, .stored_data = null },
                .{ .doc_id = 0, .score = 2, .id = null, .stored_data = null },
                .{ .doc_id = 1, .score = 1, .id = null, .stored_data = null },
            };
            defer freeStoredBodies(allocator, &hits);
            try populateStoredHits(allocator, snap, &hits, null);
            try std.testing.expectEqualStrings("c", hits[0].id.?);
            try std.testing.expectEqualStrings("third", hits[0].stored_data.?);
            try std.testing.expectEqualStrings("a", hits[1].id.?);
            try std.testing.expectEqualStrings("first", hits[1].stored_data.?);
            try std.testing.expectEqualStrings("b", hits[2].id.?);
            try std.testing.expectEqualStrings("second", hits[2].stored_data.?);
            try std.testing.expectEqual(@as(f32, 3), hits[0].score);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Scenario.run, .{snapshot});
    var native = try index_mod.IndexWriter.init(a);
    defer native.deinit();
    try native.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    try Scenario.run(a, native.snapshot());
    try std.testing.checkAllAllocationFailures(a, Scenario.run, .{native.snapshot()});
    var native_single = [_]ScoredHit{.{ .doc_id = 1, .score = 1, .id = null, .stored_data = null }};
    defer freeStoredBodies(a, &native_single);
    try populateStoredHits(a, native.snapshot(), &native_single, null);
    try std.testing.expectEqualStrings("b", native_single[0].id.?);
    try std.testing.expectEqualStrings("second", native_single[0].stored_data.?);
    try std.testing.expectEqual(@as(usize, 0), native.snapshot().segments[0].reader.encoded().native.?.identity_bytes);
    var singleton = [_]ScoredHit{.{ .doc_id = 0, .score = 1, .id = null, .stored_data = null }};
    defer freeStoredBodies(a, &singleton);
    try populateStoredHits(a, snapshot, &singleton, null);
    try std.testing.expectEqualStrings("first", singleton[0].stored_data.?);
}

test "search hybrid materializes only fused winners and cleans allocation failures" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "a", .data = "first", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .data = "second", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const Scenario = struct {
        fn run(allocator: Allocator, snap: *const index_mod.IndexSnapshot) !void {
            var diagnostics = scorer_mod.SearchDiagnostics{};
            var result = try executeHybrid(allocator, snap, .{
                .text_query = .{ .term = .{ .field = "title", .term = "hello" } },
                .knn = .{ .index_name = "missing", .vector = &.{ 1, 2 }, .k = 2 },
            }, .{ .query = .{ .match_none = {} }, .k = 2, .diagnostics = &diagnostics });
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 2), result.hits.len);
            try std.testing.expectEqualStrings("first", result.hits[0].stored_data.?);
            try std.testing.expectEqualStrings("second", result.hits[1].stored_data.?);
            try std.testing.expectEqual(@as(u64, 2), diagnostics.stored_body_copies);
            try std.testing.expectEqual(@as(u64, 1), diagnostics.stored_block_decodes);
            try std.testing.expectEqual(@as(u64, 11), diagnostics.stored_body_bytes);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Scenario.run, .{writer.snapshot()});
}

test "native stats aggregate dense and selective candidates with scoped ownership" {
    const a = std.testing.allocator;
    var values = typed_dv.TypedDocValuesWriter.init(a, .u64_val, 128);
    defer values.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..1000) |doc| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "doc-{d}", .{doc}), "");
        if (doc % 2 == 0) try values.add(@intCast(doc), .{ .u64_val = doc + 1 });
    }
    const column = try values.build();
    defer a.free(column);
    try segment.addSection(try segment.addField("rank"), .typed_doc_values, column);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    const Harness = struct {
        fn run(alloc: Allocator, snapshot: *const index_mod.IndexSnapshot) !void {
            var reads = segment_mod.TypedReadScope.init(alloc);
            defer reads.deinit();
            const candidates = try alloc.alloc(scorer_mod.ScoredHit, 1000);
            defer alloc.free(candidates);
            for (candidates, 0..) |*candidate, doc| candidate.* = .{ .doc_id = @intCast(doc), .score = 0 };
            var dense = aggregation_mod.StatsAgg.init();
            try collectStatsBatched(alloc, &reads, snapshot, candidates, "rank", &dense);
            try std.testing.expectEqual(@as(u64, 500), dense.count);
            try std.testing.expectEqual(@as(f64, 250_000), dense.sum);
            try std.testing.expectEqual(@as(usize, 0), reads.cache.?.decode_count);
            var grouped = StatsCandidates.init(alloc, snapshot, candidates);
            defer grouped.deinit();
            var first = aggregation_mod.StatsAgg.init();
            try collectStatsGrouped(&reads, snapshot, &grouped, "rank", &first);
            const directory = (try grouped.prepare()).ptr;
            var repeated = aggregation_mod.StatsAgg.init();
            try collectStatsGrouped(&reads, snapshot, &grouped, "rank", &repeated);
            try std.testing.expectEqual(first.count, repeated.count);
            try std.testing.expectEqual(first.sum, repeated.sum);
            try std.testing.expectEqual(directory, (try grouped.prepare()).ptr);

            const selective = [_]scorer_mod.ScoredHit{ .{ .doc_id = 0, .score = 0 }, .{ .doc_id = 0, .score = 0 }, .{ .doc_id = 100, .score = 0 } };
            var sparse = aggregation_mod.StatsAgg.init();
            try collectStatsBatched(alloc, &reads, snapshot, &selective, "rank", &sparse);
            try std.testing.expectEqual(@as(u64, 2), sparse.count);
            try std.testing.expectEqual(@as(f64, 102), sparse.sum);
            try std.testing.expect(reads.cache.?.decode_count <= 4);
            try std.testing.expectEqual(@as(usize, 1), reads.entries.items.len);
        }
    };
    try Harness.run(a, writer.snapshot());
    try std.testing.checkAllAllocationFailures(a, Harness.run, .{writer.snapshot()});
    try writer.addSegmentWithIdData(2, .fromNative(.{ .contiguous = bytes }));
    var reads = segment_mod.TypedReadScope.init(a);
    defer reads.deinit();
    const mixed = [_]scorer_mod.ScoredHit{
        .{ .doc_id = 1500, .score = 0 },                 .{ .doc_id = 0, .score = 0 },
        .{ .doc_id = 1000, .score = 0 },                 .{ .doc_id = 0, .score = 0 },
        .{ .doc_id = std.math.maxInt(u32), .score = 0 }, .{ .doc_id = 100, .score = 0 },
        .{ .doc_id = 1800, .score = 0 },
    };
    var grouped = StatsCandidates.init(a, writer.snapshot(), &mixed);
    defer grouped.deinit();
    var stats = aggregation_mod.StatsAgg.init();
    try collectStatsGrouped(&reads, writer.snapshot(), &grouped, "rank", &stats);
    try std.testing.expectEqual(@as(u64, 5), stats.count);
    try std.testing.expectEqual(@as(f64, 1405), stats.sum);
    try std.testing.expectEqualSlices(usize, &.{ 0, 3, 6 }, grouped.offsets.?);
}

test "native search identities and bodies outlive the source owner" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "aaa", .data = "first", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "bbb", .data = "second", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
    });
    var writer = try index_mod.IndexWriter.init(a);
    var owner_open = true;
    defer if (owner_open) writer.deinit();
    defer a.free(bytes);
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    var result = try execute(a, writer.snapshot(), .{ .query = .match_all, .k = 2, .include_stored = true });
    defer result.deinit();
    writer.deinit();
    owner_open = false;
    try std.testing.expectEqualStrings("aaa", result.hits[0].id.?);
    try std.testing.expectEqualStrings("bbb", result.hits[1].id.?);
    try std.testing.expectEqualStrings("first", result.hits[0].stored_data.?);
    try std.testing.expectEqualStrings("second", result.hits[1].stored_data.?);
}

test "native ID filters and deletes never retain stable identity pages" {
    const a = std.testing.allocator;
    var builder = segment_mod.SegmentWriter.init(a);
    defer builder.deinit();
    for (0..2048) |i| {
        var id: [1024]u8 = @splat('x');
        std.mem.writeInt(u64, id[0..8], i, .little);
        try builder.addStoredDoc(&id, "");
    }
    const bytes = try builder.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    const entry = &writer.snapshot().segments[0];
    const before = entry.reader.nativeNavigationBytes();
    var matches = try (query_mod.DocIdFilter{ .doc_ids = &.{"absent"} }).execute(a, entry);
    defer matches.deinit();
    const after = entry.reader.nativeNavigationBytes();
    try std.testing.expectEqual(@as(usize, 0), matches.cardinality());
    try std.testing.expectEqual(@as(usize, 0), entry.reader.encoded().native.?.identity_bytes);
    var id: [1024]u8 = @splat('x');
    std.mem.writeInt(u64, id[0..8], 1023, .little);
    const deletes = try writer.deleteAllByIdsTracked(a, &.{ &id, "absent" });
    defer index_mod.IndexWriter.freeDeleteInfos(a, deletes);
    try std.testing.expectEqual(@as(usize, 1), deletes.len);
    try std.testing.expectEqual(@as(usize, 1), deletes[0].local_ids.len);
    try std.testing.expectEqual(@as(usize, 0), entry.reader.encoded().native.?.identity_bytes);
    std.debug.print("LITE_ID_SCAN rows=2048 retained_growth={d} retained_ids=0\n", .{after - before});
}

test "external lake impossible Boolean conjunction skips global scoring reads" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "one", .data = "{}", .terms = &.{.{ .term = "common", .freq = 1, .norm = 1 }} },
        .{ .id = "two", .data = "{}", .terms = &.{.{ .term = "common", .freq = 1, .norm = 1 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const snap = writer.snapshot();
    var reader = (try snap.segments[0].reader.invertedIndexScoped(a, "title")).?;
    defer reader.deinit();
    const terms = [_]SimpleTextTerm{
        .{ .field = "title", .term = "absent", .boost = 1 },
        .{ .field = "title", .term = "common", .boost = 1 },
    };
    try std.testing.expect((try initFastTermStates(a, snap, &reader, "title", &terms, true, null)) == null);
    try std.testing.expectEqual(@as(u64, 0), snap.term_doc_freq_cache_misses);
    const states = (try initFastTermStates(a, snap, &reader, "title", terms[1..], true, null)).?;
    defer deinitFastTermStates(a, states);
    try std.testing.expectEqual(@as(u32, 4), states[0].doc_freq);
}

test "external lake indexed bitmap filters preserve ranking disjunction and exact counts" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "zero", .data = "{}", .terms = &.{.{ .term = "alpha", .freq = 4, .norm = 10 }} },
        .{ .id = "one", .data = "{}", .terms = &.{.{ .term = "beta", .freq = 2, .norm = 10 }} },
        .{ .id = "two", .data = "{}", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    var bitmap = roaring.RoaringBitmap.init(a);
    defer bitmap.deinit();
    try bitmap.add(1);
    try bitmap.add(2);
    const base: SearchQuery = .{ .match = .{ .field = "title", .text = "alpha beta" } };
    const query: SearchQuery = .{ .bool_query = .{ .must = &.{ base, .{ .doc_num = .{ .ids = &.{}, .bitmap = &bitmap, .boost = 0 } } } } };
    var original = try execute(a, writer.snapshot(), .{ .query = base, .k = 3, .include_stored = false });
    defer original.deinit();
    var filtered = try execute(a, writer.snapshot(), .{ .query = query, .k = 3, .include_stored = false });
    defer filtered.deinit();
    try std.testing.expectEqual(@as(usize, 2), filtered.hits.len);
    for (filtered.hits) |hit| {
        try std.testing.expect(bitmap.contains(hit.doc_id));
        const score = for (original.hits) |before| {
            if (before.doc_id == hit.doc_id) break before.score;
        } else return error.TestUnexpectedResult;
        try std.testing.expectEqual(score, hit.score);
    }
    var count = try executeCountCandidates(a, writer.snapshot(), query);
    defer count.deinit();
    try std.testing.expectEqual(@as(u32, 2), count.total_hits);
    try std.testing.expectEqual(@as(u32, 2), try countMatches(a, writer.snapshot(), query));
    const excluded: SearchQuery = .{ .bool_query = .{ .must = &.{base}, .must_not = &.{.{ .doc_num = .{ .ids = &.{}, .bitmap = &bitmap } }} } };
    var remaining = try execute(a, writer.snapshot(), .{ .query = excluded, .k = 3, .include_stored = false });
    defer remaining.deinit();
    try std.testing.expectEqual(@as(usize, 1), remaining.hits.len);
    try std.testing.expectEqual(@as(u32, 0), remaining.hits[0].doc_id);
}

test "search signed date histogram retains negative wide and nested buckets" {
    const alloc = std.testing.allocator;

    // Build inverted index (all docs match "x")
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "x", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .datetime_ns, 1024);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .datetime_ns = -1 });
    try dv_writer.add(1, .{ .datetime_ns = 0 });
    try dv_writer.add(2, .{ .datetime_ns = 253402300799999999999 });
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const title_idx = try seg_writer.addField("title");
    try seg_writer.addSection(title_idx, .inverted_text, inv_data);
    const ts_idx = try seg_writer.addField("timestamp");
    try seg_writer.addSection(ts_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("d1", "{}");
    try seg_writer.addStoredDoc("d2", "{}");
    try seg_writer.addStoredDoc("d3", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    var result = try execute(alloc, snap, .{
        .query = .{ .term = .{ .field = "title", .term = "x" } },
        .k = 10,
        .aggregations = &.{
            .{ .name = "by_hour", .field = "timestamp", .agg_type = .{ .date_histogram = .{ .interval = .hour } }, .sub_aggs = &.{.{ .name = "nested", .field = "timestamp", .agg_type = .{ .date_histogram = .{ .interval = .day } } }} },
        },
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.aggregations.len);
    const dh = result.aggregations[0].result.date_histogram;
    try std.testing.expectEqual(@as(usize, 3), dh.keys.len);
    try std.testing.expectEqual(@as(i128, -std.time.ns_per_hour), dh.keys[0]);
    try std.testing.expectEqual(@as(i128, 0), dh.keys[1]);
    try std.testing.expect(dh.keys[2] > std.math.maxInt(u64));
    for (dh.counts) |count| try std.testing.expectEqual(@as(u64, 1), count);
    const nested = result.aggregations[0].sub_results.?;
    try std.testing.expectEqual(@as(usize, 3), nested.len);
    try std.testing.expectEqual(dh.keys[0], nested[0].bucket_key.timestamp);
    try std.testing.expectEqual(@as(i128, -std.time.ns_per_day), nested[0].aggs[0].result.date_histogram.keys[0]);
}

test "external lake deferred membership refines text candidates with exact scores counts and exclusions" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "zero", .data = "{}", .terms = &.{.{ .term = "rare", .freq = 4, .norm = 10 }} },
        .{ .id = "one", .data = "{}", .terms = &.{.{ .term = "common", .freq = 2, .norm = 10 }} },
        .{ .id = "two", .data = "{}", .terms = &.{.{ .term = "rare", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const Producer = struct {
        calls: usize = 0,
        probed: usize = 0,
        fail: bool = false,
        fn produce(raw: *anyopaque, alloc: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail) return error.InjectedMembershipFailure;
            self.calls += 1;
            var result = roaring.RoaringBitmap.init(alloc);
            errdefer result.deinit();
            const selected = candidates orelse return error.ExpectedTextCandidates;
            self.probed += selected.cardinality();
            var iterator = selected.iterator();
            while (iterator.next()) |doc| {
                if (doc >= count) return error.InvalidArgument;
                if ((offset + doc) % 2 == 0) try result.add(doc);
            }
            return result;
        }
    };
    var producer: Producer = .{};
    const deferred: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .producer = .{ .ptr = &producer, .produce = Producer.produce }, .boost = 0 } };
    const base: SearchQuery = .{ .match = .{ .field = "title", .text = "rare" } };
    const included: SearchQuery = .{ .bool_query = .{ .must = &.{ base, deferred } } };
    const excluded: SearchQuery = .{ .bool_query = .{ .must = &.{base}, .must_not = &.{deferred} } };
    var original = try execute(a, writer.snapshot(), .{ .query = base, .k = 6, .include_stored = false });
    defer original.deinit();
    var bitmap = roaring.RoaringBitmap.init(a);
    defer bitmap.deinit();
    for ([_]u32{ 0, 2, 4 }) |doc| try bitmap.add(doc);
    const bitmap_clause: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .bitmap = &bitmap, .boost = 0 } };
    for ([_]SearchQuery{ included, excluded }) |query| {
        const reference_query: SearchQuery = if (query.bool_query.must.len == 2)
            .{ .bool_query = .{ .must = &.{ base, bitmap_clause } } }
        else
            .{ .bool_query = .{ .must = &.{base}, .must_not = &.{bitmap_clause} } };
        var reference = try execute(a, writer.snapshot(), .{ .query = reference_query, .k = 6, .include_stored = false });
        defer reference.deinit();
        var result = try execute(a, writer.snapshot(), .{ .query = query, .k = 6, .include_stored = false });
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 2), result.hits.len);
        try std.testing.expectEqual(@as(u32, 2), try countMatches(a, writer.snapshot(), query));
        var count = try executeCountCandidates(a, writer.snapshot(), query);
        defer count.deinit();
        try std.testing.expectEqual(@as(u32, 2), count.total_hits);
        for (result.hits) |hit| {
            try std.testing.expectEqual(query.bool_query.must.len == 2, hit.doc_id % 2 == 0);
            const expected = for (original.hits) |before| {
                if (before.doc_id == hit.doc_id) break before.score;
            } else return error.TestUnexpectedResult;
            // Existing filtered/unfiltered scorer kernels can differ by an
            // f32 ULP; deferred membership must exactly match bitmap scoring.
            try std.testing.expectApproxEqAbs(expected, hit.score, 0.000001);
            const bitmap_score = for (reference.hits) |before| {
                if (before.doc_id == hit.doc_id) break before.score;
            } else return error.TestUnexpectedResult;
            try std.testing.expectEqual(bitmap_score, hit.score);
        }
    }
    try std.testing.expectEqual(@as(usize, 12), producer.calls);
    try std.testing.expectEqual(@as(usize, 24), producer.probed);
    producer.fail = true;
    try std.testing.expectError(error.InjectedMembershipFailure, execute(a, writer.snapshot(), .{ .query = included, .k = 2 }));
}

test "external lake producer top k prunes common text without a complete membership pass" {
    const a = std.testing.allocator;
    var builder = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 128 });
    defer builder.deinit();
    for (0..8192) |i| try builder.addDocument(@intCast(i), &.{
        .{ .term = "common", .freq = if (i < 128) 100 else 1, .norm = 100 },
        .{ .term = "other", .freq = if (i < 128) 30 else 1, .norm = 100 },
    });
    const section = try builder.build();
    defer a.free(section);
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..8192) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "doc-{d}", .{i}), "{}");
    }
    const field = try segment.addField("title");
    try segment.addSection(field, .inverted_text, section);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const Producer = struct {
        probed: usize = 0,
        max_batch: usize = 0,
        fn produce(raw: *anyopaque, alloc: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const selected = candidates orelse return error.ExpectedBoundedCandidates;
            self.probed += selected.cardinality();
            self.max_batch = @max(self.max_batch, selected.cardinality());
            var result = roaring.RoaringBitmap.init(alloc);
            errdefer result.deinit();
            var it = selected.iterator();
            while (it.next()) |doc| {
                if (doc >= count) return error.InvalidArgument;
                if ((offset + doc) % 2 == 0) try result.add(doc);
            }
            return result;
        }
    };
    var producer: Producer = .{};
    const deferred: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .producer = .{ .ptr = &producer, .produce = Producer.produce }, .boost = 0 } };
    const term: SearchQuery = .{ .term = .{ .field = "title", .term = "common" } };
    const other: SearchQuery = .{ .term = .{ .field = "title", .term = "other" } };
    var bitmap = roaring.RoaringBitmap.init(a);
    defer bitmap.deinit();
    for (0..8192) |i| try bitmap.add(@intCast(i * 2));
    const fixed: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .bitmap = &bitmap, .boost = 0 } };
    for ([_]SearchQuery{ term, .{ .match = .{ .field = "title", .text = "common other" } }, .{ .bool_query = .{ .must = &.{ term, other } } } }) |base| {
        for ([_]bool{ false, true }) |exclude| {
            const query: SearchQuery = if (exclude) .{ .bool_query = .{ .must = &.{base}, .must_not = &.{deferred} } } else .{ .bool_query = .{ .must = &.{ base, deferred } } };
            const reference_query: SearchQuery = if (exclude) .{ .bool_query = .{ .must = &.{base}, .must_not = &.{fixed} } } else .{ .bool_query = .{ .must = &.{ base, fixed } } };
            var reference = try execute(a, writer.snapshot(), .{ .query = reference_query, .k = 16384, .include_stored = false });
            defer reference.deinit();
            producer = .{};
            var diagnostics: SearchDiagnostics = .{};
            var result = try execute(a, writer.snapshot(), .{ .query = query, .k = 3, .include_stored = false, .diagnostics = &diagnostics });
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 3), result.hits.len);
            for (result.hits, reference.hits[0..3]) |hit, expected| {
                try std.testing.expectEqual(expected.doc_id, hit.doc_id);
                try std.testing.expectEqual(expected.score, hit.score);
            }
            try std.testing.expect(producer.max_batch <= 64);
            try std.testing.expect(producer.probed < 8192);
            try std.testing.expect(diagnostics.wand_chunks_skipped + diagnostics.boolean_chunks_skipped > 0);
            try std.testing.expectEqual(TotalHitsRelation.gte, result.total_hits_relation);
            try std.testing.expectEqual(@as(u32, 8192), try countMatches(a, writer.snapshot(), query));
        }
    }
    // Once adaptive probing switches to complete membership, the same scorer
    // must seek to the sparse answer in a later segment instead of scanning onward.
    var point = roaring.RoaringBitmap.init(a);
    defer point.deinit();
    try point.add(15193);
    try point.prepareRead();
    const Materialized = struct {
        bitmap: *const roaring.RoaringBitmap,
        ready: bool = false,
        probed: usize = 0,
        fn complete(raw: *anyopaque) ?*const roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return if (self.ready) self.bitmap else null;
        }
        fn produce(raw: *anyopaque, alloc: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.probed += (candidates orelse return error.ExpectedBoundedCandidates).cardinality();
            self.ready = true;
            return self.bitmap.sliceRebased(alloc, offset, @as(u64, offset) + count);
        }
    };
    var materialized: Materialized = .{ .bitmap = &point };
    const adaptive: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .boost = 0, .producer = .{ .ptr = &materialized, .produce = Materialized.produce, .materialized = Materialized.complete } } };
    var sparse_answer = try execute(a, writer.snapshot(), .{ .query = .{ .bool_query = .{ .must = &.{ term, adaptive } } }, .k = 3, .include_stored = false });
    defer sparse_answer.deinit();
    try std.testing.expectEqual(@as(usize, 1), sparse_answer.hits.len);
    try std.testing.expectEqual(@as(u32, 15193), sparse_answer.hits[0].doc_id);
    try std.testing.expectEqual(TotalHitsRelation.exact, sparse_answer.total_hits_relation);
    try std.testing.expectEqual(@as(usize, 64), materialized.probed);
}

test "producer top k seeks sparse positive IDs before scoring common terms" {
    const a = std.testing.allocator;
    var builder = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 32 });
    defer builder.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    const words = [_][]const u8{ "alpha", "beta", "delta", "gamma", "omega", "sigma" };
    var terms: [words.len]inverted.InvertedIndexBuilder.TermHit = undefined;
    var clauses: [words.len]SearchQuery = undefined;
    for (words, &clauses) |word, *clause| clause.* = .{ .term = .{ .field = "body", .term = word } };
    for (0..256) |i| {
        for (words, &terms) |word, *term| term.* = .{ .term = word, .freq = if (i == 193) 5 else 1, .norm = 40 };
        try builder.addDocument(@intCast(i), &terms);
        var id: [16]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
    }
    const postings = try builder.build();
    defer a.free(postings);
    try segment.addSection(try segment.addField("body"), .inverted_text, postings);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const snap = writer.snapshot();
    const bq = BoolQuery{ .should = &clauses };
    var diagnostics: SearchDiagnostics = .{};
    var req: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 2, .include_stored = false };
    var oracle = try executeBoolAllHit(a, snap, bq, req);
    defer oracle.deinit();
    try std.testing.expectEqual(@as(u32, 193), oracle.hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 449), oracle.hits[1].doc_id);

    var eligible: [512]u32 = undefined;
    for (&eligible, 0..) |*id, i| id.* = @intCast(i);
    req.filter_doc_nums_positive = true;
    req.filter_doc_nums = &eligible;
    req.diagnostics = &diagnostics;
    req.k = 1;
    var full = try execute(a, snap, req);
    defer full.deinit();
    const broad_work = diagnostics.wand_next_in_score;
    try std.testing.expectEqual(oracle.hits[0].doc_id, full.hits[0].doc_id);

    const winners = [_]u32{ 193, 449 };
    for (0..3) |count| {
        diagnostics = .{};
        req.filter_doc_nums = winners[0..count];
        req.k = @intCast(@max(1, count));
        var selected = try execute(a, snap, req);
        defer selected.deinit();
        try std.testing.expectEqual(count, selected.hits.len);
        for (selected.hits, oracle.hits[0..count]) |actual, expected| {
            try std.testing.expectEqual(expected.doc_id, actual.doc_id);
            try std.testing.expectApproxEqAbs(expected.score, actual.score, 0.000001);
        }
        try std.testing.expectEqual(count, diagnostics.wand_pivots_scored);
        try std.testing.expectEqual(count * words.len, diagnostics.wand_next_in_score);
        try std.testing.expect(broad_work > 10 * diagnostics.wand_next_in_score);
    }

    var mask = roaring.RoaringBitmap.init(a);
    defer mask.deinit();
    try mask.add(449);
    req.filter_doc_bitmap = &mask;
    var masked = try execute(a, snap, req);
    defer masked.deinit();
    try std.testing.expectEqual(@as(usize, 1), masked.hits.len);
    try std.testing.expectEqual(@as(u32, 449), masked.hits[0].doc_id);
    req.exclude_doc_nums = &.{449};
    var excluded = try execute(a, snap, req);
    defer excluded.deinit();
    try std.testing.expectEqual(@as(usize, 0), excluded.hits.len);
}

test "external lake producer top k overlapping masks bound navigation to a posting window" {
    const a = std.testing.allocator;
    var bitmap = roaring.RoaringBitmap.init(a);
    defer bitmap.deinit();
    for (0..500000) |i| try bitmap.add(@intCast(i * 2));
    try bitmap.prepareRead();
    var collector: FastTopK = .{ .alloc = a, .k = 1, .filter_doc_bitmap = &bitmap, .exclude_doc_bitmap = &bitmap };
    defer collector.deinit();
    var gate = CandidateGate.init(&collector, 1000000);
    try std.testing.expectEqual(@as(u64, 4096), collector.nextAllowed(&gate, 0));
    try std.testing.expectEqual(@as(u64, 0x1_0000_0000), collector.nextAllowed(&gate, 999999));
}

test "external lake producer top k shares segment bound planning across fragmented snapshots" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..20) |i| {
        const id = try std.fmt.allocPrint(ca, "segment-{d}", .{i});
        const bytes = try buildTestSegmentWithStoredDocs(ca, &.{.{ .id = id, .data = "{}", .terms = &.{.{ .term = "ranked", .freq = if (i == 19) 100 else 1, .norm = 10 }} }});
        try writer.addSegment(bytes);
    }
    var included = roaring.RoaringBitmap.init(a);
    defer included.deinit();
    try included.addRange(0, 20);
    try included.prepareRead();
    var diagnostics: SearchDiagnostics = .{};
    var result = try execute(a, writer.snapshot(), .{ .query = .{ .term = .{ .field = "title", .term = "ranked" } }, .filter_doc_bitmap = &included, .k = 1, .include_stored = false, .diagnostics = &diagnostics });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 19), result.hits[0].doc_id);
    try std.testing.expectEqual(@as(u64, 20), diagnostics.segments_considered);
    try std.testing.expect(diagnostics.segments_pruned > 0);
    try std.testing.expect(diagnostics.segments_searched < 20);
}

test "streaming boolean nested mixed fields match all hit reference" {
    const a = std.testing.allocator;
    var title = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer title.deinit();
    var body = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer body.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..64) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        try title.addDocument(@intCast(i), &.{ .{ .term = "common", .freq = 1, .norm = 40 }, .{ .term = if (i % 2 == 0) "a" else "b", .freq = @intCast(1 + i % 5), .norm = 40 } });
        try body.addDocument(@intCast(i), &.{ .{ .term = "common", .freq = 2, .norm = 20 }, .{ .term = if (i % 3 == 0) "x" else "y", .freq = @intCast(1 + i % 7), .norm = 20 } });
    }
    const title_bytes = try title.build();
    defer a.free(title_bytes);
    const body_bytes = try body.build();
    defer a.free(body_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, title_bytes);
    try segment.addSection(try segment.addField("body"), .inverted_text, body_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const deletes = try writer.deleteAllByIdsTracked(a, &.{"row-5"});
    defer index_mod.IndexWriter.freeDeleteInfos(a, deletes);
    const ta: SearchQuery = .{ .term = .{ .field = "title", .term = "a" } };
    const tx: SearchQuery = .{ .term = .{ .field = "body", .term = "x" } };
    const missing: SearchQuery = .{ .term = .{ .field = "body", .term = "missing" } };
    const nested: SearchQuery = .{ .bool_query = .{ .should = &.{ ta, tx }, .min_should = 1, .boost = -0.75 } };
    const same_field: SearchQuery = .{ .bool_query = .{ .must = &.{ ta, .{ .term = .{ .field = "title", .term = "common" } } }, .should = &.{ ta, .{ .match = .{ .field = "title", .text = "common a", .boost = 1.3 } } }, .boost = 0.7 } };
    const leaves = [_]SearchQuery{ ta, tx, missing, nested, same_field, .{ .match_all = {} }, .{ .match_none = {} }, .{ .match = .{ .field = "body", .text = "x common x", .boost = 0.25 } } };
    var filter = roaring.RoaringBitmap.init(a);
    defer filter.deinit();
    for (0..128) |i| if (i % 5 != 0) {
        try filter.add(@intCast(i));
    };
    const Producer = struct {
        fn produce(_: *anyopaque, alloc: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            var selected = roaring.RoaringBitmap.init(alloc);
            errdefer selected.deinit();
            var iterator = (candidates orelse return error.ExpectedTextCandidates).iterator();
            while (iterator.next()) |doc| {
                if (doc >= count) return error.InvalidArgument;
                if ((offset + doc) % 5 != 0) try selected.add(doc);
            }
            return selected;
        }
    };
    var marker: u8 = 0;
    const producer: query_mod.DocNumProducer = .{ .ptr = &marker, .produce = Producer.produce };
    var selected_ids: std.ArrayListUnmanaged(u32) = .empty;
    defer selected_ids.deinit(a);
    var selected_iterator = filter.iterator();
    while (selected_iterator.next()) |id| try selected_ids.append(a, id);
    var prng = std.Random.DefaultPrng.init(0x1046_1051);
    const random = prng.random();
    for (0..1000) |iteration| {
        const must = [_]SearchQuery{ leaves[random.uintLessThan(usize, leaves.len)], leaves[random.uintLessThan(usize, leaves.len)] };
        const should = [_]SearchQuery{ leaves[random.uintLessThan(usize, leaves.len)], leaves[random.uintLessThan(usize, leaves.len)], leaves[random.uintLessThan(usize, leaves.len)] };
        const prohibited = [_]SearchQuery{leaves[random.uintLessThan(usize, leaves.len)]};
        const bq: BoolQuery = .{ .must = must[0..random.uintLessThan(usize, 3)], .should = &should, .must_not = prohibited[0 .. iteration % 2], .min_should = random.uintLessThan(u32, 5), .pure_should_optional = iteration % 4 == 0, .boost = if (iteration % 3 == 0) -1 else if (iteration % 3 == 1) 0 else 1.25 };
        const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 7, .offset = @intCast(iteration % 3), .include_stored = false, .filter_doc_bitmap = if (iteration % 2 == 0) &filter else null };
        if (iteration >= 100) {
            // A full-window tree is an unpruned oracle with exactly the same
            // established lowering/f32 grouping. Exercise bounds across more
            // shapes without conflating preexisting same-field lowering policies.
            var full_request = request;
            full_request.k = writer.snapshot().scoringDocCount();
            full_request.offset = 0;
            var full = (try executeStreamingTextBool(a, writer.snapshot(), bq, full_request, .{})).?;
            defer full.deinit();
            var bounded = (try executeStreamingTextBool(a, writer.snapshot(), bq, request, .{})).?;
            defer bounded.deinit();
            try std.testing.expectEqual(TotalHitsRelation.exact, full.total_hits_relation);
            if (bounded.total_hits_relation == .exact) try std.testing.expectEqual(full.total_hits, bounded.total_hits) else try std.testing.expect(bounded.total_hits <= full.total_hits);
            const lower = @min(request.offset, full.hits.len);
            const upper = @min(lower + request.k, full.hits.len);
            try std.testing.expectEqual(upper - lower, bounded.hits.len);
            for (full.hits[lower..upper], bounded.hits) |expected, actual| {
                try std.testing.expectEqual(expected.doc_id, actual.doc_id);
                try std.testing.expectEqual(expected.score, actual.score);
            }
            continue;
        }
        var reference = try executeBoolAllHit(a, writer.snapshot(), bq, request);
        defer reference.deinit();
        var result = (try executeStreamingTextBool(a, writer.snapshot(), bq, request, .{})).?;
        defer result.deinit();
        if (result.total_hits_relation == .exact) try std.testing.expectEqual(reference.total_hits, result.total_hits) else try std.testing.expect(result.total_hits <= reference.total_hits);
        try std.testing.expectEqual(reference.hits.len, result.hits.len);
        for (reference.hits, result.hits) |expected, actual| {
            try std.testing.expectEqual(expected.doc_id, actual.doc_id);
            try std.testing.expectEqual(expected.score, actual.score);
        }
        // Candidate producers preserve exact count/score semantics across
        // segment boundaries, for independent includes and exclusions.
        for ([_]bool{ false, true }) |exclude| {
            var constrained = request;
            constrained.filter_doc_bitmap = null;
            constrained.filter_doc_nums = if (exclude) &.{} else selected_ids.items;
            constrained.filter_doc_nums_positive = !exclude;
            constrained.exclude_doc_nums = if (exclude) selected_ids.items else &.{};
            var expected = try executeBoolAllHit(a, writer.snapshot(), bq, constrained);
            defer expected.deinit();
            var numeric = (try executeStreamingTextBool(a, writer.snapshot(), bq, constrained, .{})).?;
            defer numeric.deinit();
            try std.testing.expectEqual(expected.hits.len, numeric.hits.len);
            for (expected.hits, numeric.hits) |left, right| {
                try std.testing.expectEqual(left.doc_id, right.doc_id);
                try std.testing.expectEqual(left.score, right.score);
            }
            constrained.filter_doc_nums = &.{};
            constrained.filter_doc_nums_positive = false;
            constrained.exclude_doc_nums = &.{};
            var actual = (try executeStreamingTextBool(a, writer.snapshot(), bq, constrained, if (exclude) .{ .exclude = producer } else .{ .include = producer })).?;
            defer actual.deinit();
            if (actual.total_hits_relation == .exact) try std.testing.expectEqual(expected.total_hits, actual.total_hits) else try std.testing.expect(actual.total_hits <= expected.total_hits);
            try std.testing.expectEqual(expected.hits.len, actual.hits.len);
            for (expected.hits, actual.hits) |left, right| {
                try std.testing.expectEqual(left.doc_id, right.doc_id);
                try std.testing.expectEqual(left.score, right.score);
            }
        }
    }
    const FailureCheck = struct {
        fn run(allocator: Allocator, snap: *const index_mod.IndexSnapshot) !void {
            var token: u8 = 0;
            const bq: BoolQuery = .{ .must = &.{ .{ .term = .{ .field = "title", .term = "common" } }, .{ .bool_query = .{ .should = &.{ .{ .term = .{ .field = "title", .term = "a" } }, .{ .match = .{ .field = "body", .text = "common x", .boost = 0.7 } } } } } } };
            var result = (try executeStreamingTextBool(allocator, snap, bq, .{ .query = .{ .bool_query = bq }, .k = 7, .include_stored = true }, .{ .include = .{ .ptr = &token, .produce = Producer.produce } })).?;
            defer result.deinit();
        }
    };
    // Arena growth must take the same allocation path on every injected run;
    // backing allocator remaps otherwise depend on prior heap layout.
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), FailureCheck.run, .{writer.snapshot()});
    try std.testing.expect(canStreamBool(.{ .phrase = .{ .field = "body", .text = "common x" } }, 0));
    try std.testing.expect(!canStreamBool(.{ .phrase = .{ .field = "body", .text = "common x", .max_edits = 1 } }, 0));
}

test "streaming boolean native segment scratch and shared readers remain bounded" {
    const a = std.testing.allocator;
    var inverted_builder = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 64 });
    defer inverted_builder.deinit();
    var segment_builder = segment_mod.SegmentWriter.init(a);
    defer segment_builder.deinit();
    for (0..1000) |i| {
        var id: [32]u8 = undefined;
        try segment_builder.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        try inverted_builder.addDocument(@intCast(i), &.{ .{ .term = "alpha", .freq = 2, .norm = 40 }, .{ .term = "beta", .freq = 3, .norm = 40 } });
    }
    const inverted_bytes = try inverted_builder.build();
    defer a.free(inverted_bytes);
    try segment_builder.addSection(try segment_builder.addField("title"), .inverted_text, inverted_bytes);
    const bytes = try segment_builder.build();
    defer a.free(bytes);
    var first_capacity: usize = 0;
    for ([_]usize{ 1, 8, 32 }) |segments| {
        var writer = try index_mod.IndexWriter.init(a);
        defer writer.deinit();
        for (0..segments) |i| try writer.addSegmentWithIdData(i + 1, .fromNative(.{ .contiguous = bytes }));
        var request_arena = std.heap.ArenaAllocator.init(a);
        defer request_arena.deinit();
        const bq: BoolQuery = .{ .must = &.{ .{ .term = .{ .field = "title", .term = "alpha" } }, .{ .bool_query = .{ .should = &.{ .{ .term = .{ .field = "title", .term = "beta" } }, .{ .term = .{ .field = "absent", .term = "missing" } } } } } } };
        var result = (try executeStreamingTextBool(request_arena.allocator(), writer.snapshot(), bq, .{ .query = .{ .bool_query = bq }, .k = 10, .include_stored = false }, .{})).?;
        defer result.deinit();
        const capacity = request_arena.queryCapacity();
        if (segments == 1) first_capacity = capacity;
        try std.testing.expect(capacity <= first_capacity * 3);
        try std.testing.expectEqual(@as(usize, 10), result.hits.len);
        // Two terms in one field share a single native reader.
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        var stats: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = writer.snapshot(), .count = writer.snapshot().scoringDocCount() };
        try stats.collect(.{ .bool_query = bq });
        try stats.load();
        var builder: StreamingBoolBuilder = .{ .a = scratch.allocator(), .snap = writer.snapshot(), .segment = &writer.snapshot().segments[0], .offset = 0, .config = .{}, .stats = &stats, .constrained = false };
        defer builder.deinit();
        _ = try builder.buildRequest(bq);
        try std.testing.expectEqual(@as(u32, 1), builder.readers.count());
    }
}

test "streaming boolean minimum should pivot and mixed field block bounds" {
    const a = std.testing.allocator;
    var title = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer title.deinit();
    var body = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer body.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..2000) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        const frequency: u32 = if (i < 16) 100 else 1;
        try title.addDocument(@intCast(i), &.{.{ .term = "common", .freq = frequency, .norm = 40 }});
        if (i == 1999) try body.addDocument(@intCast(i), &.{.{ .term = "rare", .freq = 1, .norm = 40 }});
        try body.addDocument(@intCast(i), &.{.{ .term = "ranked", .freq = frequency, .norm = 40 }});
    }
    const title_bytes = try title.build();
    defer a.free(title_bytes);
    const body_bytes = try body.build();
    defer a.free(body_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, title_bytes);
    try segment.addSection(try segment.addField("body"), .inverted_text, body_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const pivot: BoolQuery = .{ .should = &.{ .{ .term = .{ .field = "title", .term = "common" } }, .{ .term = .{ .field = "body", .term = "rare" } } }, .min_should = 2 };
    var stats: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = writer.snapshot(), .count = writer.snapshot().scoringDocCount() };
    try stats.collect(.{ .bool_query = pivot });
    try stats.load();
    var builder: StreamingBoolBuilder = .{ .a = scratch.allocator(), .snap = writer.snapshot(), .segment = &writer.snapshot().segments[0], .offset = 0, .config = .{}, .stats = &stats, .constrained = false };
    defer builder.deinit();
    const root = try builder.build(.{ .bool_query = pivot });
    try std.testing.expectEqual(@as(u32, 1999), (try root.seek(0)).?.doc);
    try std.testing.expect(root.should[0].steps <= 2);
    try std.testing.expect(root.should[1].steps <= 2);
    const ranked: BoolQuery = .{ .must = &.{ .{ .term = .{ .field = "title", .term = "common" } }, .{ .term = .{ .field = "body", .term = "ranked" } } } };
    try stats.collect(.{ .bool_query = ranked });
    try stats.load();
    var ranked_builder: StreamingBoolBuilder = .{ .a = scratch.allocator(), .snap = writer.snapshot(), .segment = &writer.snapshot().segments[0], .offset = 0, .config = .{}, .stats = &stats, .constrained = false };
    defer ranked_builder.deinit();
    const ranked_root = try ranked_builder.build(.{ .bool_query = ranked });
    const first_score = (try ranked_root.seek(0)).?.score;
    const original_block = ranked_root.must[0].term.?.iter.currentBlockCursor().?.ordinal;
    const ceiling = try ranked_root.bound(1536);
    try std.testing.expect(ceiling.upper < first_score);
    try std.testing.expect(ranked_root.must[0].term.?.block_cursor.?.ordinal > original_block);
    try std.testing.expectEqual(original_block, ranked_root.must[0].term.?.iter.currentBlockCursor().?.ordinal);
    // Required clauses also jump to the optional N-of-M candidate, rather
    // than walking a dense must clause one document at a time.
    const required: BoolQuery = .{ .must = pivot.should[0..1], .should = pivot.should, .min_should = 2 };
    const required_root = try builder.build(.{ .bool_query = required });
    try std.testing.expectEqual(@as(u32, 1999), (try required_root.seek(0)).?.doc);
    try std.testing.expect(required_root.must[0].steps <= 2);
    var diagnostics: SearchDiagnostics = .{};
    const request: SearchRequest = .{ .query = .{ .bool_query = ranked }, .k = 3, .include_stored = false, .diagnostics = &diagnostics };
    var expected = try executeBoolAllHit(a, writer.snapshot(), ranked, request);
    defer expected.deinit();
    var actual = (try executeStreamingTextBool(a, writer.snapshot(), ranked, request, .{})).?;
    defer actual.deinit();
    try std.testing.expect(diagnostics.boolean_chunks_skipped > 0);
    try std.testing.expectEqual(TotalHitsRelation.gte, actual.total_hits_relation);
    try std.testing.expect(actual.total_hits < expected.total_hits);
    try std.testing.expectEqual(expected.hits.len, actual.hits.len);
    for (expected.hits, actual.hits) |left, right| {
        try std.testing.expectEqual(left.doc_id, right.doc_id);
        try std.testing.expectEqual(left.score, right.score);
    }
}

test "streaming boolean segment bounds prune fragmented mixed fields with stable ties" {
    const a = std.testing.allocator;
    var storage = std.heap.ArenaAllocator.init(a);
    defer storage.deinit();
    const ca = storage.allocator();
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..20) |i| {
        var segment = segment_mod.SegmentWriter.init(ca);
        defer segment.deinit();
        var title = inverted.InvertedIndexBuilder.init(ca, .{});
        defer title.deinit();
        var body = inverted.InvertedIndexBuilder.init(ca, .{});
        defer body.deinit();
        for (0..32) |doc| {
            try segment.addStoredDoc(try std.fmt.allocPrint(ca, "segment-{d}-row-{d}", .{ i, doc }), "{}");
            const terms = [_]inverted.InvertedIndexBuilder.TermHit{.{ .term = "ranked", .freq = if (i == 19) 100 else 1, .norm = 40 }};
            try title.addDocument(@intCast(doc), &terms);
            try body.addDocument(@intCast(doc), &terms);
        }
        try segment.addSection(try segment.addField("title"), .inverted_text, try title.build());
        try segment.addSection(try segment.addField("body"), .inverted_text, try body.build());
        try writer.addSegmentWithIdData(i + 1, .fromNative(.{ .contiguous = try segment.build() }));
    }
    const clauses = [_]SearchQuery{ .{ .term = .{ .field = "title", .term = "ranked" } }, .{ .term = .{ .field = "body", .term = "ranked" } } };
    for ([_]f32{ 1, 0, -1 }) |boost| {
        const bq: BoolQuery = .{ .must = &clauses, .boost = boost };
        var diagnostics: SearchDiagnostics = .{};
        const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 3, .offset = 1, .include_stored = false, .diagnostics = &diagnostics };
        var reference = try executeBoolAllHit(a, writer.snapshot(), bq, request);
        defer reference.deinit();
        diagnostics = .{};
        var actual = try execute(a, writer.snapshot(), request);
        defer actual.deinit();
        try std.testing.expectEqual(reference.hits.len, actual.hits.len);
        for (reference.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        try std.testing.expectEqual(@as(u64, 20), diagnostics.segments_considered);
        if (boost == 1) {
            try std.testing.expectEqual(@as(u64, 19), diagnostics.segments_pruned);
            try std.testing.expectEqual(@as(u64, 1), diagnostics.segments_searched);
            try std.testing.expectEqual(@as(u64, 2), diagnostics.postings_iterators_opened);
            try std.testing.expectEqual(TotalHitsRelation.gte, actual.total_hits_relation);
        } else if (boost < 0) {
            try std.testing.expectEqual(@as(u64, 0), diagnostics.segments_pruned);
            try std.testing.expectEqual(reference.total_hits, actual.total_hits);
        }
    }
}

test "streaming boolean positional leaves match phrase references and bounded producers" {
    const a = std.testing.allocator;
    var title = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer title.deinit();
    var body = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer body.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    var random_state = std.Random.DefaultPrng.init(0x1051_706f73);
    const random = random_state.random();
    const words = [_][]const u8{ "alpha", "beta", "gamma" };
    for (0..64) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        var positions: [3][16]u32 = undefined;
        var counts: [3]usize = @splat(0);
        for (0..16) |position| {
            const word = random.uintLessThan(usize, 3);
            positions[word][counts[word]] = @intCast(position);
            counts[word] += 1;
        }
        var terms: std.ArrayListUnmanaged(inverted.InvertedIndexBuilder.TermHit) = .empty;
        defer terms.deinit(a);
        for (words, counts, 0..) |word, count, j| if (count != 0) {
            try terms.append(a, .{ .term = word, .freq = @intCast(count), .norm = 16, .positions = positions[j][0..count] });
        };
        try title.addDocument(@intCast(i), terms.items);
        try body.addDocument(@intCast(i), &.{.{ .term = "common", .freq = 1, .norm = 20 }});
        if (i % 4 == 0) try body.addDocument(@intCast(i), &.{.{ .term = "blocked", .freq = 1, .norm = 20 }});
    }
    const title_bytes = try title.build();
    defer a.free(title_bytes);
    const body_bytes = try body.build();
    defer a.free(body_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, title_bytes);
    try segment.addSection(try segment.addField("body"), .inverted_text, body_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    const State = struct {
        bytes: []const u8,
        fn read(raw: *anyopaque, offset: u64, output: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(output, self.bytes[@intCast(offset)..][0..output.len]);
        }
        fn close(_: *anyopaque) void {}
    };
    var source: State = .{ .bytes = bytes };
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    try writer.addSegmentWithIdData(2, .fromNative(.{ .ranges = .{ .ptr = &source, .length = bytes.len, .read_into = State.read, .close = State.close, .read_io = std.testing.io } }));
    const deleted = try writer.deleteAllByIdsTracked(a, &.{"row-5"});
    defer index_mod.IndexWriter.freeDeleteInfos(a, deleted);
    const phrases = [_]SearchQuery{
        .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } },
        .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "alpha" } } },
        .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta", "gamma" }, .boost = -0.7 } },
        .{ .phrase = .{ .field = "title", .text = "alpha beta" } },
        .{ .phrase = .{ .field = "title", .text = "alpha the beta" } },
        .{ .multi_phrase = .{ .field = "title", .terms = &.{ &.{ "alpha", "gamma", "alpha" }, &.{"beta"}, &.{ "alpha", "beta" } }, .boost = 0.25 } },
        .{ .multi_phrase = .{ .field = "title", .terms = &.{ &.{ "absent", "gamma" }, &.{ "beta", "alpha" } } } },
        .{ .multi_phrase = .{ .field = "title", .terms = &.{ &.{"alpha"}, &.{} } } },
        .{ .term_phrase = .{ .field = "title", .terms = &.{"missing"} } },
        .{ .term_phrase = .{ .field = "title", .terms = &.{} } },
    };
    const common: SearchQuery = .{ .term = .{ .field = "body", .term = "common" } };
    const blocked: SearchQuery = .{ .term = .{ .field = "body", .term = "blocked" } };
    var mask = roaring.RoaringBitmap.init(a);
    defer mask.deinit();
    for (0..128) |i| if (i % 3 != 0) {
        try mask.add(@intCast(i));
    };
    for (0..200) |i| {
        const must = [_]SearchQuery{ phrases[i % phrases.len], common };
        const should = [_]SearchQuery{ phrases[(i * 3 + 1) % phrases.len], phrases[(i * 7 + 4) % phrases.len] };
        const prohibited = [_]SearchQuery{ blocked, phrases[(i + 3) % phrases.len] };
        const bq: BoolQuery = .{ .must = must[0 .. i % 3], .should = &should, .must_not = prohibited[0 .. i % 3], .min_should = @intCast(i % 3), .pure_should_optional = i % 4 == 0, .boost = if (i % 3 == 0) -1 else if (i % 3 == 1) 0 else 1.25 };
        const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 7, .offset = @intCast(i % 3), .include_stored = false, .filter_doc_bitmap = if (i % 2 == 0) &mask else null };
        var expected = try executeBoolAllHit(a, writer.snapshot(), bq, request);
        defer expected.deinit();
        var actual = try execute(a, writer.snapshot(), request);
        defer actual.deinit();
        try std.testing.expectEqual(expected.hits.len, actual.hits.len);
        if (actual.total_hits_relation == .exact) try std.testing.expectEqual(expected.total_hits, actual.total_hits) else try std.testing.expect(actual.total_hits <= expected.total_hits);
        for (expected.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
    }
    const Producer = struct {
        calls: usize = 0,
        fn produce(raw: *anyopaque, alloc: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            var selected = roaring.RoaringBitmap.init(alloc);
            errdefer selected.deinit();
            var it = (candidates orelse return error.ExpectedBoundedCandidates).iterator();
            while (it.next()) |doc| {
                if (doc >= count) return error.InvalidArgument;
                if ((offset + doc) % 3 != 0) try selected.add(doc);
            }
            return selected;
        }
    };
    for (phrases) |leaf| for ([_]bool{ false, true }) |exclude| {
        var state: Producer = .{};
        const producer: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .boost = 0, .producer = .{ .ptr = &state, .produce = Producer.produce } } };
        const fixed: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .bitmap = &mask, .boost = 0 } };
        const bq: BoolQuery = if (exclude) .{ .must = &.{leaf}, .must_not = &.{producer} } else .{ .must = &.{ leaf, producer } };
        const reference_query: SearchQuery = .{ .bool_query = if (exclude) .{ .must = &.{leaf}, .must_not = &.{fixed} } else .{ .must = &.{ leaf, fixed } } };
        var expected = try execute(a, writer.snapshot(), .{ .query = reference_query, .k = 7, .include_stored = false });
        defer expected.deinit();
        var actual = try execute(a, writer.snapshot(), .{ .query = .{ .bool_query = bq }, .k = 7, .include_stored = false });
        defer actual.deinit();
        try std.testing.expectEqual(expected.hits.len, actual.hits.len);
        for (expected.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
    };
    const Failure = struct {
        fn run(alloc: Allocator, snap: *const index_mod.IndexSnapshot) !void {
            const bq: BoolQuery = .{ .must = &.{.{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }}, .should = &.{.{ .multi_phrase = .{ .field = "title", .terms = &.{ &.{ "alpha", "gamma" }, &.{"beta"} } } }} };
            var result = try execute(alloc, snap, .{ .query = .{ .bool_query = bq }, .k = 3, .include_stored = true });
            defer result.deinit();
        }
    };
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Failure.run, .{writer.snapshot()});
}

test "streaming boolean approximation delays positions until conjunction and masks align" {
    const a = std.testing.allocator;
    var text = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 64 });
    defer text.deinit();
    var metadata = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 64 });
    defer metadata.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..10000) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        try text.addDocument(@intCast(i), &.{ .{ .term = "alpha", .freq = 1, .norm = 8, .positions = &.{0} }, .{ .term = "beta", .freq = 1, .norm = 8, .positions = &.{if (i == 9999) 1 else 2} } });
        if (i == 9999) try metadata.addDocument(@intCast(i), &.{.{ .term = "rare", .freq = 1, .norm = 8 }});
    }
    const text_bytes = try text.build();
    defer a.free(text_bytes);
    const metadata_bytes = try metadata.build();
    defer a.free(metadata_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, text_bytes);
    try segment.addSection(try segment.addField("metadata"), .inverted_text, metadata_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    const phrase: SearchQuery = .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } };
    const rare: SearchQuery = .{ .term = .{ .field = "metadata", .term = "rare" } };
    var mask = roaring.RoaringBitmap.init(a);
    defer mask.deinit();
    try mask.add(9999);
    for (0..3) |mode| {
        const must = [_]SearchQuery{ if (mode == 1) rare else phrase, if (mode == 1) phrase else rare };
        const bq: BoolQuery = .{ .must = must[0..if (mode == 2) @as(usize, 1) else 2] };
        var diagnostics: SearchDiagnostics = .{};
        var result = (try executeStreamingTextBool(a, writer.snapshot(), bq, .{ .query = .{ .bool_query = bq }, .k = 10, .include_stored = false, .filter_doc_bitmap = if (mode == 2) &mask else null, .diagnostics = &diagnostics }, .{})).?;
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
        try std.testing.expectEqual(@as(u32, 9999), result.hits[0].doc_id);
        try std.testing.expectEqual(@as(u64, 1), diagnostics.phrase_candidates_verified);
        try std.testing.expectEqual(@as(u64, 2), diagnostics.phrase_position_records_decoded);
    }
}

test "streaming boolean ranked cursors preserve distributed and partial stats with bounded heaps" {
    const a = std.testing.allocator;
    var text = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 32 });
    defer text.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..1000) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        try text.addDocument(@intCast(i), &.{ .{ .term = "alpha", .freq = 1, .norm = @intCast(8 + i % 31), .positions = &.{0} }, .{ .term = "beta", .freq = 1, .norm = @intCast(8 + i % 31), .positions = &.{1} } });
    }
    const text_bytes = try text.build();
    defer a.free(text_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, text_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    const complete = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 5000, .global_total_field_len = 200000, .term_doc_freqs = &.{ .{ .term = "alpha", .doc_freq = 2000 }, .{ .term = "beta", .doc_freq = 3000 } } }};
    const partial = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 5000, .global_total_field_len = 200000, .term_doc_freqs = &.{.{ .term = "alpha", .doc_freq = 2000 }} }};
    // Cursor admission counts the complete query but retains only the page
    // window, including a cursor that excludes almost the whole corpus.
    var collector: FastTopK = .{ .alloc = a, .k = 13, .after = .{ .doc_id = 980, .score = 1 } };
    defer collector.deinit();
    for (0..1000) |i| {
        try collector.collectAdmitted(.{ .doc_id = @intCast(i), .score = 1 });
        try std.testing.expect(collector.hits.items.len <= 13);
    }
    try std.testing.expectEqual(@as(u32, 1000), collector.total_count);
    const cursor_hits = try collector.finish();
    defer a.free(cursor_hits);
    try std.testing.expectEqual(@as(usize, 13), cursor_hits.len);
    for (cursor_hits, 981..) |hit, id| try std.testing.expectEqual(@as(u32, @intCast(id)), hit.doc_id);
    const zero_stats = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 5000, .global_total_field_len = 200000, .term_doc_freqs = &.{ .{ .term = "alpha", .doc_freq = 0 }, .{ .term = "beta", .doc_freq = 0 } } }};
    const overcount_stats = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 5000, .global_total_field_len = 200000, .term_doc_freqs = &.{ .{ .term = "alpha", .doc_freq = 7000 }, .{ .term = "beta", .doc_freq = 7000 } } }};
    const stats_options = [_][]const distributed_stats_mod.TextFieldStats{ &.{}, &complete, &partial, &zero_stats, &overcount_stats };
    const leaves = [_]SearchQuery{ .{ .match = .{ .field = "title", .text = "alpha beta alpha", .boost = 0.7 } }, .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" }, .boost = 1.3 } } };
    // A standalone boosted match preserves sum-then-boost arithmetic; wrapping
    // it for cursor navigation must not select simple-Boolean term lowering.
    for (stats_options) |overrides| for (leaves) |leaf| {
        var request: SearchRequest = .{ .query = leaf, .k = 1000, .include_stored = false, .distributed_text_stats = overrides };
        var reference = try execute(a, writer.snapshot(), request);
        defer reference.deinit();
        for ([_]usize{ 0, 801 }) |cursor_index| {
            request.k = 11;
            request.offset = 2;
            request.search_after = .{ .score = reference.hits[cursor_index].score, .doc_id = reference.hits[cursor_index].doc_id };
            var actual = try execute(a, writer.snapshot(), request);
            defer actual.deinit();
            for (reference.hits[cursor_index + 3 ..][0..11], actual.hits) |left, right| {
                try std.testing.expectEqual(left.doc_id, right.doc_id);
                try std.testing.expectEqual(left.score, right.score);
            }
        }
    };
    for (stats_options) |overrides| for (leaves) |leaf| for ([_]f32{ 1, -1, 0 }) |boost| {
        const bq: BoolQuery = .{ .must = &.{leaf}, .should = &.{.{ .term = .{ .field = "title", .term = "alpha", .boost = 0.25 } }}, .boost = boost };
        var request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 1000, .include_stored = false, .distributed_text_stats = overrides };
        // Without overrides, the established simple-Boolean lowering is the
        // scoring contract (including its f32 grouping of match boosts).
        var reference = if (overrides.len == 0) try execute(a, writer.snapshot(), request) else try executeBoolAllHit(a, writer.snapshot(), bq, request);
        defer reference.deinit();
        // Page across both score boundaries and equal-score doc-id ties. The
        // offset applies after the cursor, and total hits still covers the query.
        for ([_]usize{ 0, 37, 801 }) |cursor_index| {
            request.k = 11;
            request.offset = 2;
            request.search_after = .{ .score = reference.hits[cursor_index].score, .doc_id = reference.hits[cursor_index].doc_id };
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var actual = try execute(arena.allocator(), writer.snapshot(), request);
            defer actual.deinit();
            const expected = reference.hits[cursor_index + 3 ..][0..11];
            try std.testing.expectEqual(expected.len, actual.hits.len);
            for (expected, actual.hits) |left, right| {
                try std.testing.expectEqual(left.doc_id, right.doc_id);
                try std.testing.expectEqual(left.score, right.score);
            }
            if (actual.total_hits_relation == .exact) try std.testing.expectEqual(reference.total_hits, actual.total_hits);
        }
    };
}

test "streaming boolean shared parallel scoring coordinates providers errors and workspace retries" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var text = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 64 });
    defer text.deinit();
    var body = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 64 });
    defer body.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..1200) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        try text.addDocument(@intCast(i), &.{ .{ .term = "alpha", .freq = 1, .norm = 20, .positions = &.{0} }, .{ .term = "beta", .freq = 1, .norm = 20, .positions = &.{if (i % 3 == 0) 2 else 1} } });
        try body.addDocument(@intCast(i), &.{.{ .term = "common", .freq = @intCast(1 + i % 7), .norm = 30 }});
    }
    const text_bytes = try text.build();
    defer a.free(text_bytes);
    const body_bytes = try body.build();
    defer a.free(body_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, text_bytes);
    try segment.addSection(try segment.addField("body"), .inverted_text, body_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    const Source = struct {
        bytes: []const u8,
        io: std.Io,
        fail: std.atomic.Value(bool) = .init(false),
        canceled: std.atomic.Value(bool) = .init(false),
        fn bind(raw: *anyopaque, _: Allocator, _: *anyopaque) !index_mod.SegmentSource {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.source();
        }
        fn source(self: *@This()) index_mod.SegmentSource {
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close, .read_io = self.io, .check_read_context = check, .bind_read_context = bind } };
        }
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.canceled.load(.acquire)) return error.Canceled;
        }
        fn read(raw: *anyopaque, offset: u64, output: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail.load(.acquire)) return error.TestReadFailed;
            @memcpy(output, self.bytes[@intCast(offset)..][0..output.len]);
        }
        fn close(_: *anyopaque) void {}
    };
    var source: Source = .{ .bytes = bytes, .io = io };
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..5) |i| try writer.addSegmentWithIdData(i + 1, .fromNative(source.source()));
    const snapshot = try writer.acquireSnapshotWithReadContext(&source);
    defer snapshot.release();
    const Producer = struct {
        calls: usize = 0,
        fail_at: ?usize = null,
        cancel: ?*std.atomic.Value(bool) = null,
        all: ?*const roaring.RoaringBitmap = null,
        complete_after: usize = 3,
        fn materialized(raw: *anyopaque) ?*const roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return if (self.calls >= self.complete_after) self.all else null;
        }
        fn produce(raw: *anyopaque, alloc: Allocator, offset: u32, count: u32, candidates: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.calls == 20) if (self.cancel) |token| token.store(true, .release);
            if (self.fail_at) |n| if (self.calls >= n) return error.TestProviderFailed;
            var bitmap = roaring.RoaringBitmap.init(alloc);
            errdefer bitmap.deinit();
            var it = (candidates orelse return error.ExpectedCandidates).iterator();
            while (it.next()) |doc| {
                if (doc >= count) return error.InvalidArgument;
                if ((offset + doc) % 5 != 0) try bitmap.add(doc);
            }
            return bitmap;
        }
    };
    var selected = roaring.RoaringBitmap.init(a);
    defer selected.deinit();
    for (0..6000) |i| if (i % 5 != 0) {
        try selected.add(@intCast(i));
    };
    const scheduler = StreamingBoolParallel.scheduler.global();
    for ([_]f32{ 1, -1, 0 }) |boost| {
        const bq: BoolQuery = .{ .must = &.{ .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }, .{ .term = .{ .field = "body", .term = "common" } } }, .boost = boost };
        var request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 17, .include_stored = false, .filter_doc_bitmap = &selected };
        var expected = try executeBoolAllHit(a, snapshot, bq, request);
        defer expected.deinit();
        request.filter_doc_bitmap = null;
        var producer: Producer = .{ .all = &selected, .complete_after = if (boost == 0) 1 else 20 };
        var diagnostics: SearchDiagnostics = .{};
        request.diagnostics = &diagnostics;
        const producers: ProducerConstraints = .{ .include = .{ .ptr = &producer, .produce = Producer.produce, .materialized = Producer.materialized } };
        var actual = (try executeStreamingTextBool(a, snapshot, bq, request, producers)).?;
        defer actual.deinit();
        try std.testing.expect(diagnostics.boolean_parallel_tasks > 0);
        try std.testing.expectEqual(producer.complete_after, producer.calls);
        try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
        try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
        try std.testing.expectEqual(expected.hits.len, actual.hits.len);
        for (expected.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        // Explicit worker cap exhaustion discards partial local winners. The
        // coordinator then retries exactly those segments on the caller lane.
        var stats_arena = std.heap.ArenaAllocator.init(a);
        defer stats_arena.deinit();
        var stats: StreamingBoolStats = .{ .a = stats_arena.allocator(), .snap = snapshot, .count = 6000 };
        try stats.collect(request.query);
        try stats.load();
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const plans = try planStreamingBoolSegments(a, &scratch, snapshot, bq, request, &stats, producers);
        defer a.free(plans);
        const work = try StreamingBoolParallel.partition(a, snapshot, plans);
        defer a.free(work);
        const retries = try a.alloc(bool, work.len);
        defer a.free(retries);
        @memset(retries, false);
        var collector: FastTopK = .{ .alloc = a, .k = 17, .filter_doc_bitmap = &selected };
        defer collector.deinit();
        try collector.hits.ensureTotalCapacity(a, 17);
        var shared: StreamingBoolParallel = .{ .io = io, .snap = snapshot, .bq = bq, .request = request, .stats = &stats, .work = work, .retries = retries, .collector = &collector };
        try shared.run(64);
        for (retries) |retry| try std.testing.expect(retry);
        try std.testing.expectEqual(@as(usize, 0), collector.hits.items.len);
        var retry_request = request;
        retry_request.filter_doc_bitmap = &selected;
        for (work) |range| try scoreStreamingBoolRange(snapshot, bq, retry_request, &stats, .{}, range, &scratch, &collector, null);
        const recovered = try collector.finish();
        defer a.free(recovered);
        for (expected.hits, recovered) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        // Saturation retains the same required work on the caller.
        const old_max = scheduler.max_workers;
        scheduler.max_workers = 0;
        defer scheduler.max_workers = old_max;
        var inline_result = (try executeStreamingTextBool(a, snapshot, bq, request, producers)).?;
        defer inline_result.deinit();
        for (expected.hits, inline_result.hits) |left, right| try std.testing.expectEqual(left.doc_id, right.doc_id);
    }
    const bq: BoolQuery = .{ .must = &.{ .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }, .{ .term = .{ .field = "body", .term = "common" } } }, .boost = -1 };
    var failing: Producer = .{ .fail_at = 20 };
    try std.testing.expectError(error.TestProviderFailed, executeStreamingTextBool(a, snapshot, bq, .{ .query = .{ .bool_query = bq }, .k = 17, .include_stored = false }, .{ .include = .{ .ptr = &failing, .produce = Producer.produce } }));
    try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
    try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
    var canceling: Producer = .{ .cancel = &source.canceled };
    try std.testing.expectError(error.Canceled, executeStreamingTextBool(a, snapshot, bq, .{ .query = .{ .bool_query = bq }, .k = 17, .include_stored = false }, .{ .include = .{ .ptr = &canceling, .produce = Producer.produce } }));
    try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
    try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
    source.canceled.store(false, .release);
    source.fail.store(true, .release);
    try std.testing.expectError(error.TestReadFailed, executeStreamingTextBool(a, snapshot, bq, .{ .query = .{ .bool_query = bq }, .k = 17 }, .{}));
    try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
    try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
}

test "streaming boolean phrase block ceilings prune positions and retain stacked starts" {
    const a = std.testing.allocator;
    var text = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 32 });
    defer text.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..8192) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        // Duplicate first-term starts may share a single later-term occurrence.
        const rich = i < 32;
        try text.addDocument(@intCast(i), &.{
            .{ .term = "alpha", .freq = if (rich) 8 else 1, .norm = if (rich) 8 else 100, .positions = if (rich) &.{ 0, 0, 2, 2, 4, 4, 6, 6 } else &.{0} },
            .{ .term = "beta", .freq = if (rich) 4 else 1, .norm = if (rich) 80 else 100, .positions = if (rich) &.{ 1, 3, 5, 7 } else &.{1} },
            .{ .term = "gamma", .freq = if (rich) 4 else 1, .norm = if (rich) 80 else 100, .positions = if (rich) &.{ 2, 4, 6, 8 } else &.{2} },
        });
    }
    const text_bytes = try text.build();
    defer a.free(text_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, text_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    for ([_]f32{ 1, -1, 0 }) |boost| {
        const bq: BoolQuery = .{ .must = &.{.{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta", "gamma" }, .boost = boost } }} };
        var diagnostics: SearchDiagnostics = .{};
        const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 9, .include_stored = false, .diagnostics = &diagnostics };
        var expected = try executeBoolAllHit(a, writer.snapshot(), bq, request);
        defer expected.deinit();
        diagnostics = .{};
        var actual = (try executeStreamingTextBool(a, writer.snapshot(), bq, request, .{})).?;
        defer actual.deinit();
        try std.testing.expectEqual(expected.hits.len, actual.hits.len);
        for (expected.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        if (boost > 0) {
            try std.testing.expect(diagnostics.boolean_chunks_skipped > 0);
            // Current authenticated impact ranges cover 1024 document IDs,
            // independently of the 32-posting payload blocks used here.
            try std.testing.expect(diagnostics.phrase_position_records_decoded <= 3 * 1024);
        }
    }
    // Missing block metadata disables the positional ceiling, retaining the
    // exact verifier for legacy postings instead of inventing a tight bound.
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const bq: BoolQuery = .{ .must = &.{.{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta", "gamma" } } }} };
    var stats: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = writer.snapshot(), .count = 8192 };
    try stats.collect(.{ .bool_query = bq });
    try stats.load();
    var builder: StreamingBoolBuilder = .{ .a = scratch.allocator(), .snap = writer.snapshot(), .segment = &writer.snapshot().segments[0], .offset = 0, .config = .{}, .stats = &stats, .constrained = false };
    defer builder.deinit();
    const root = try builder.buildRequest(bq);
    _ = try root.approximate(0);
    const authenticated = try root.bound(0);
    try std.testing.expect(try root.verify());
    try std.testing.expect(authenticated.upper >= root.current.?.score);
    for (builder.nodes.items) |node| if (node.term) |*term| {
        term.block_max = null;
    };
    const ceiling = try root.bound(0);
    try std.testing.expect(try root.verify());
    try std.testing.expect(ceiling.upper >= root.current.?.score);
}

test "streaming boolean complete distributed statistics avoid cold local frequency reads" {
    const a = std.testing.allocator;
    var text = inverted.InvertedIndexBuilder.init(a, .{});
    defer text.deinit();
    try text.addDocument(0, &.{ .{ .term = "alpha", .freq = 1, .norm = 2, .positions = &.{0} }, .{ .term = "beta", .freq = 1, .norm = 2, .positions = &.{1} } });
    const text_bytes = try text.build();
    defer a.free(text_bytes);
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    try segment.addStoredDoc("row", "{}");
    try segment.addSection(try segment.addField("title"), .inverted_text, text_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    const Source = struct {
        bytes: []const u8,
        fail: bool = false,
        fn bind(raw: *anyopaque, _: Allocator, _: *anyopaque) !index_mod.SegmentSource {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.source();
        }
        fn source(self: *@This()) index_mod.SegmentSource {
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close, .check_read_context = check, .bind_read_context = bind } };
        }
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail) return error.TestReadFailed;
        }
        fn read(raw: *anyopaque, offset: u64, output: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail) return error.TestReadFailed;
            @memcpy(output, self.bytes[@intCast(offset)..][0..output.len]);
        }
        fn close(_: *anyopaque) void {}
    };
    var source: Source = .{ .bytes = bytes };
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(source.source()));
    const snapshot = try writer.acquireSnapshotWithReadContext(&source);
    defer snapshot.release();
    source.fail = true;
    const overrides = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 100, .global_total_field_len = 200, .term_doc_freqs = &.{ .{ .term = "alpha", .doc_freq = 30 }, .{ .term = "beta", .doc_freq = 20 } } }};
    const query: SearchQuery = .{ .bool_query = .{ .must = &.{ .{ .match = .{ .field = "title", .text = "alpha beta alpha" } }, .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } } } } };
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var stats: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = snapshot, .count = 1, .overrides = &overrides };
    try stats.collect(query);
    try stats.load();
    try std.testing.expect(!(try stats.get("title", "alpha")).known);
    try std.testing.expect(!(try stats.get("title", "beta")).known);
    // Constant positional alternatives do not need local BM25 frequencies,
    // even without distributed overrides.
    var constant: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = snapshot, .count = 1 };
    try constant.collect(.{ .multi_phrase = .{ .field = "title", .terms = &.{ &.{ "alpha", "beta" }, &.{"beta"} } } });
    try constant.load();
    try std.testing.expect(!(try constant.get("title", "alpha")).known);
    // Partial match overrides retain the all-local fallback as one context.
    const partial = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 100, .global_total_field_len = 200, .term_doc_freqs = &.{.{ .term = "alpha", .doc_freq = 30 }} }};
    var fallback: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = snapshot, .count = 1, .overrides = &partial };
    try fallback.collect(query);
    try std.testing.expectError(error.TestReadFailed, fallback.load());
}

test "streaming boolean single large segment shares bounded ranges and live cutoffs" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    var text = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 64 });
    defer text.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..12288) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        const norm: u32 = if (i < 4096) 100 else @intCast(8 + i % 31);
        try text.addDocument(@intCast(i), &.{ .{ .term = "alpha", .freq = 1, .norm = norm, .positions = &.{0} }, .{ .term = "beta", .freq = 1, .norm = norm, .positions = &.{1} } });
    }
    const text_bytes = try text.build();
    defer a.free(text_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, text_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    const Source = struct {
        bytes: []const u8,
        io: std.Io,
        fn bind(raw: *anyopaque, _: Allocator, _: *anyopaque) !index_mod.SegmentSource {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.source();
        }
        fn source(self: *@This()) index_mod.SegmentSource {
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close, .read_io = self.io, .bind_read_context = bind } };
        }
        fn read(raw: *anyopaque, offset: u64, output: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(output, self.bytes[@intCast(offset)..][0..output.len]);
        }
        fn close(_: *anyopaque) void {}
    };
    var source: Source = .{ .bytes = bytes, .io = threaded.io() };
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(source.source()));
    const removed = try writer.deleteAllByIdsTracked(a, &.{ "row-4100", "row-9000" });
    defer index_mod.IndexWriter.freeDeleteInfos(a, removed);
    const snapshot = try writer.acquireSnapshotWithReadContext(&source);
    defer snapshot.release();
    for ([_]f32{ 1, -1, 0 }) |boost| {
        const bq: BoolQuery = .{ .must = &.{.{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }}, .boost = boost };
        var diagnostics: SearchDiagnostics = .{};
        var request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 17, .offset = 2, .include_stored = false, .diagnostics = &diagnostics };
        var expected = try executeBoolAllHit(a, snapshot, bq, request);
        defer expected.deinit();
        diagnostics = .{};
        var actual = (try executeStreamingTextBool(a, snapshot, bq, request, .{})).?;
        defer actual.deinit();
        try std.testing.expect(diagnostics.boolean_parallel_tasks > 0);
        try std.testing.expectEqual(@as(u64, 2), diagnostics.boolean_range_tasks);
        try std.testing.expectEqual(@as(u64, 1), diagnostics.boolean_segment_preparations);
        try std.testing.expect(diagnostics.boolean_prepared_reuses >= 2);
        if (boost > 0) try std.testing.expect(diagnostics.boolean_cutoff_publications >= 2);
        for (expected.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        request.search_after = .{ .score = expected.hits[5].score, .doc_id = expected.hits[5].doc_id };
        var expected_page = try executeBoolAllHit(a, snapshot, bq, request);
        defer expected_page.deinit();
        var actual_page = (try executeStreamingTextBool(a, snapshot, bq, request, .{})).?;
        defer actual_page.deinit();
        for (expected_page.hits, actual_page.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
    }
    // Both later ranges have eligible rows, including a boundary and a
    // tombstone. Each worker must start its own forward-only ID cursor.
    {
        const bq: BoolQuery = .{ .must = &.{.{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }} };
        var diagnostics: SearchDiagnostics = .{};
        const req: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 10, .include_stored = false, .diagnostics = &diagnostics, .filter_doc_nums_positive = true, .filter_doc_nums = &.{ 4096, 4100, 8192, 12287 } };
        var selected = try execute(a, snapshot, req);
        defer selected.deinit();
        try std.testing.expect(diagnostics.boolean_parallel_tasks > 0);
        try std.testing.expectEqual(@as(u64, 3), diagnostics.phrase_candidates_verified);
        try std.testing.expectEqual(@as(usize, 3), selected.hits.len);
        var ids = [3]u32{ selected.hits[0].doc_id, selected.hits[1].doc_id, selected.hits[2].doc_id };
        std.mem.sort(u32, &ids, {}, std.sort.asc(u32));
        try std.testing.expectEqualSlices(u32, &.{ 4096, 8192, 12287 }, &ids);
    }
    // Publish from a running lane without merging its hits. This proves cutoff
    // updates need not wait for range completion/global winner admission.
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const serial_segments = try a.dupe(index_mod.SegmentEntry, snapshot.segments);
    defer a.free(serial_segments);
    for (serial_segments) |*serial| serial.query_source = null;
    var serial_snapshot = snapshot.*;
    serial_snapshot.segments = serial_segments;
    serial_snapshot.read_context_io = null;
    for ([_]SearchQuery{
        .{ .term = .{ .field = "title", .term = "alpha" } },
        .{ .match = .{ .field = "title", .text = "alpha beta" } },
        .{ .bool_query = .{ .should = &.{ .{ .term = .{ .field = "title", .term = "alpha" } }, .{ .term = .{ .field = "title", .term = "beta" } } } } },
    }) |simple| {
        const reference_query: BoolQuery = if (simple == .bool_query) simple.bool_query else .{ .should = &.{simple} };
        var diagnostics: SearchDiagnostics = .{};
        const req: SearchRequest = .{ .query = simple, .k = 7, .include_stored = false, .diagnostics = &diagnostics };
        var expected = try executeBoolAllHit(a, &serial_snapshot, reference_query, req);
        defer expected.deinit();
        diagnostics = .{};
        var actual = try execute(a, snapshot, req);
        defer actual.deinit();
        for (expected.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        try std.testing.expect(diagnostics.boolean_parallel_tasks > 0);
    }
    const bq: BoolQuery = .{ .must = &.{.{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }} };
    var stats: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = snapshot, .count = 12288 };
    try stats.collect(.{ .bool_query = bq });
    try stats.load();
    const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 17, .include_stored = false };
    const plans = try planStreamingBoolSegments(a, &scratch, snapshot, bq, request, &stats, .{});
    defer a.free(plans);
    const work = try StreamingBoolParallel.partition(a, snapshot, plans);
    defer a.free(work);
    try std.testing.expectEqual(@as(usize, 3), work.len);
    var prepared: StreamingBoolPreparedCache = .{ .io = threaded.io(), .snap = snapshot, .bq = bq, .request = request, .stats = &stats, .producers = .{} };
    defer prepared.deinit();
    var lease = (try prepared.get(work[2].plan)).?;
    {
        defer lease.release();
        var clones = std.heap.ArenaAllocator.init(a);
        defer clones.deinit();
        var builder: StreamingBoolBuilder = .{ .a = clones.allocator(), .snap = snapshot, .segment = try snapshot.readSegment(0), .offset = 0, .config = .{}, .stats = &stats, .constrained = false };
        defer builder.deinit();
        const root = try builder.instantiate(lease.owner.root);
        for (builder.nodes.items) |node| if (node.term) |term| {
            try std.testing.expect(!node.term_started);
            try std.testing.expectEqual(std.math.maxInt(usize), term.iter.current_chunk_index);
            try std.testing.expectEqual(@as(usize, 0), term.iter.impact_chunk_ids.capacity);
            try std.testing.expect(term.iter.borrowed_impact_chunk_ids.?.ptr == node.prepared_term.?.lookup.postings.prepared_impact_chunk_ids.?.ptr);
        };
        try std.testing.expectEqual(work[2].first, (try root.approximate(work[2].first)).?.doc);
        for (builder.nodes.items) |node| if (node.term) |term| {
            try std.testing.expect(node.term_started);
            try std.testing.expect(term.current.?.doc_id >= work[2].first);
            try std.testing.expect(term.iter.current_chunk_index >= 128);
        };
    }
    var global: FastTopK = .{ .alloc = a, .k = 17 };
    defer global.deinit();
    var local: FastTopK = .{ .alloc = a, .k = 17 };
    defer local.deinit();
    var shared: StreamingBoolParallel = .{ .io = threaded.io(), .snap = snapshot, .bq = bq, .request = request, .stats = &stats, .work = &.{}, .retries = &.{}, .collector = &global };
    var lane_scratch = std.heap.ArenaAllocator.init(a);
    defer lane_scratch.deinit();
    try scoreStreamingBoolRange(snapshot, bq, request, &stats, .{}, work[1], &lane_scratch, &local, &shared);
    try std.testing.expect(shared.cutoff_valid.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), global.hits.items.len);
    // A workspace retry can discard these unpublished winners after their
    // cutoff helped another range prune. Retrying without that cutoff recovers
    // them; the retained global heap alone controls the serial retry.
    local.hits.clearRetainingCapacity();
    try global.hits.ensureTotalCapacity(a, 17);
    var retries = [_]bool{false};
    shared.work = work[2..];
    shared.retries = &retries;
    try shared.run(StreamingBoolParallel.workspace_bytes);
    try std.testing.expect(!retries[0]);
    for (work[0..2]) |range| try scoreStreamingBoolRange(snapshot, bq, request, &stats, .{}, range, &lane_scratch, &global, null);
    const recovered = try global.finish();
    defer a.free(recovered);
    var reference = try executeBoolAllHit(a, snapshot, bq, request);
    defer reference.deinit();
    try std.testing.expectEqual(reference.hits.len, recovered.len);
    for (reference.hits, recovered) |left, right| {
        try std.testing.expectEqual(left.doc_id, right.doc_id);
        try std.testing.expectEqual(left.score, right.score);
    }
}

test "streaming boolean parallel metadata planning tightens phrase ceilings and pins prepared readers" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    var storage = std.heap.ArenaAllocator.init(a);
    defer storage.deinit();
    const ca = storage.allocator();
    const Source = struct {
        bytes: []const u8,
        io: std.Io,
        fail: bool = false,
        fn bind(raw: *anyopaque, _: Allocator, _: *anyopaque) !index_mod.SegmentSource {
            return @as(*@This(), @ptrCast(@alignCast(raw))).source();
        }
        fn source(self: *@This()) index_mod.SegmentSource {
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close, .read_io = self.io, .bind_read_context = bind, .check_read_context = check } };
        }
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail) return error.TestReadFailed;
        }
        fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
        }
        fn close(_: *anyopaque) void {}
    };
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    var sources: [20]*Source = undefined;
    for (0..20) |i| {
        var segment = segment_mod.SegmentWriter.init(ca);
        defer segment.deinit();
        var title = inverted.InvertedIndexBuilder.init(ca, .{});
        defer title.deinit();
        var body = inverted.InvertedIndexBuilder.init(ca, .{});
        defer body.deinit();
        for (0..64) |doc| {
            try segment.addStoredDoc(try std.fmt.allocPrint(ca, "segment-{d}-row-{d}", .{ i, doc }), "{}");
            const high = i == 19;
            try title.addDocument(@intCast(doc), &.{ .{ .term = "alpha", .freq = if (high) 8 else 1, .norm = 40, .positions = if (high) &.{ 0, 2, 4, 6, 8, 10, 12, 14 } else &.{0} }, .{ .term = "beta", .freq = if (high) 8 else 1, .norm = 40, .positions = if (high) &.{ 1, 3, 5, 7, 9, 11, 13, 15 } else &.{1} } });
            try body.addDocument(@intCast(doc), &.{.{ .term = "common", .freq = 1, .norm = 40 }});
        }
        try segment.addSection(try segment.addField("title"), .inverted_text, try title.build());
        try segment.addSection(try segment.addField("body"), .inverted_text, try body.build());
        const source = try ca.create(Source);
        source.* = .{ .bytes = try segment.build(), .io = threaded.io() };
        sources[i] = source;
        try writer.addSegmentWithIdData(i + 1, .fromNative(source.source()));
    }
    const snapshot = try writer.acquireSnapshotWithReadContext(&writer);
    defer snapshot.release();
    for ([_]f32{ 1, 0, -1 }) |boost| {
        const bq: BoolQuery = .{ .must = &.{ .{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }, .{ .term = .{ .field = "body", .term = "common" } } }, .boost = boost };
        var diagnostics: SearchDiagnostics = .{};
        const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 3, .offset = 1, .include_stored = false, .diagnostics = &diagnostics };
        var expected = try executeBoolAllHit(a, snapshot, bq, request);
        defer expected.deinit();
        diagnostics = .{};
        var actual = (try executeStreamingTextBool(a, snapshot, bq, request, .{})).?;
        defer actual.deinit();
        try std.testing.expectEqual(expected.hits.len, actual.hits.len);
        for (expected.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        try std.testing.expect(diagnostics.boolean_plan_tasks > 0);
        try std.testing.expectEqual(@as(u64, if (boost >= 0) 1 else 20), diagnostics.boolean_segment_preparations);
        if (boost == 1) try std.testing.expectEqual(@as(u64, 60), diagnostics.boolean_summary_loads) else {
            try std.testing.expectEqual(@as(u64, 0), diagnostics.boolean_summary_loads);
            try std.testing.expectEqual(@as(u64, 60), diagnostics.boolean_summary_hits);
        }
        if (boost > 0) {
            try std.testing.expectEqual(@as(u64, 19), diagnostics.segments_pruned);
            try std.testing.expectEqual(@as(u64, 1), diagnostics.segments_searched);
        } else if (boost < 0) try std.testing.expectEqual(expected.total_hits, actual.total_hits);
    }
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const bq: BoolQuery = .{ .must = &.{.{ .term_phrase = .{ .field = "title", .terms = &.{ "alpha", "beta" } } }} };
    const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 3, .include_stored = false };
    var stats: StreamingBoolStats = .{ .a = scratch.allocator(), .snap = snapshot, .count = snapshot.scoringDocCount() };
    try stats.collect(request.query);
    try stats.load();
    var cache: StreamingBoolPreparedCache = .{ .io = threaded.io(), .snap = snapshot, .bq = bq, .request = request, .stats = &stats, .producers = .{} };
    defer cache.deinit();
    // Hold the first reader while traversing more segments than the cache can
    // retain. An active reader must survive every eviction.
    var held = (try cache.get(.{ .segment_idx = 0, .doc_offset = 0, .score_upper_bound = std.math.inf(f32) })).?;
    defer held.release();
    for (1..20) |i| {
        var lease = (try cache.get(.{ .segment_idx = i, .doc_offset = @intCast(i * 64), .score_upper_bound = std.math.inf(f32) })).?;
        lease.release();
    }
    var again = (try cache.get(.{ .segment_idx = 0, .doc_offset = 0, .score_upper_bound = std.math.inf(f32) })).?;
    defer again.release();
    try std.testing.expect(held.owner == again.owner);
    sources[0].fail = true;
    try std.testing.expectError(error.TestReadFailed, cache.get(.{ .segment_idx = 0, .doc_offset = 0, .score_upper_bound = std.math.inf(f32) }));
    sources[0].fail = false;
    var builder: StreamingBoolBuilder = .{ .a = scratch.allocator(), .snap = snapshot, .segment = try snapshot.readSegment(0), .offset = 0, .config = .{}, .stats = &stats, .constrained = false };
    defer builder.deinit();
    const root = try builder.instantiate(held.owner.root);
    try std.testing.expect(try root.seek(0) != null);
    // Explicit cache caps are memoized as unavailable, preserving the exact
    // per-range builder rather than failing the query or retrying preparation.
    var capped: StreamingBoolPreparedCache = .{ .io = threaded.io(), .snap = snapshot, .bq = bq, .request = request, .stats = &stats, .producers = .{}, .entry_bytes = 1 };
    defer capped.deinit();
    const plan: index_mod.IndexSnapshot.TextSegmentPlan = .{ .segment_idx = 0, .doc_offset = 0, .score_upper_bound = std.math.inf(f32) };
    try std.testing.expect(try capped.get(plan) == null);
    try std.testing.expect(try capped.get(plan) == null);
    var collector: FastTopK = .{ .alloc = a, .k = 3 };
    defer collector.deinit();
    var range_arena = std.heap.ArenaAllocator.init(a);
    defer range_arena.deinit();
    try scoreStreamingBoolRangeCached(snapshot, bq, request, &stats, .{}, .{ .plan = plan, .first = 32, .end = 64 }, &range_arena, &collector, null, &capped);
    const hits = try collector.finish();
    defer a.free(hits);
    try std.testing.expectEqual(@as(usize, 3), hits.len);
    for (hits, 32..) |hit, doc| try std.testing.expectEqual(@as(u32, @intCast(doc)), hit.doc_id);
    const Failure = struct {
        fn run(alloc: Allocator, snap: *const index_mod.IndexSnapshot, query: BoolQuery, req: SearchRequest, context: *StreamingBoolStats) !void {
            var owned: StreamingBoolPreparedCache = .{ .io = std.testing.io, .snap = snap, .bq = query, .request = req, .stats = context, .producers = .{}, .backing = alloc };
            defer owned.deinit();
            var lease = (try owned.get(.{ .segment_idx = 0, .doc_offset = 0, .score_upper_bound = std.math.inf(f32) })).?;
            defer lease.release();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            var clone: StreamingBoolBuilder = .{ .a = arena.allocator(), .snap = snap, .segment = try snap.readSegment(0), .offset = 0, .config = .{}, .stats = context, .constrained = false };
            defer clone.deinit();
            const node = try clone.instantiate(lease.owner.root);
            try std.testing.expect(try node.seek(32) != null);
        }
    };
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Failure.run, .{ snapshot, bq, request, &stats });
    // A canceled singleflight waiter releases the coordinator mutex without
    // taking the constructor's reference or poisoning its in-progress slot.
    const Waiter = struct {
        fn run(owner: *StreamingBoolPreparedCache, waiting: *std.Io.Event, selected: index_mod.IndexSnapshot.TextSegmentPlan) anyerror!void {
            waiting.set(owner.io);
            if (try owner.get(selected)) |value| {
                var lease = value;
                lease.release();
            }
        }
    };
    capped.slots = @splat(.{});
    capped.slots[0] = .{ .segment = 0, .users = 1, .building = true };
    defer capped.slots[0] = .{};
    var waiting: std.Io.Event = .unset;
    var waiter = try threaded.io().concurrent(Waiter.run, .{ &capped, &waiting, plan });
    try waiting.wait(threaded.io());
    try std.testing.expectError(error.Canceled, waiter.cancel(threaded.io()));
    try std.testing.expect(capped.slots[0].building and capped.slots[0].users == 1);
    capped.slots[0] = .{};
}

test "streaming boolean saturated term bounds preserve high frequency winners" {
    const a = std.testing.allocator;
    var title = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer title.deinit();
    var body = inverted.InvertedIndexBuilder.init(a, .{ .chunk_size = 16 });
    defer body.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (0..2048) |i| {
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "row-{d}", .{i}), "{}");
        const frequency: u32 = if (i == 0) 80000 else if (i == 1024) 100000 else 1;
        try title.addDocument(@intCast(i), &.{.{ .term = "common", .freq = frequency, .norm = 40 }});
        try body.addDocument(@intCast(i), &.{.{ .term = "required", .freq = 1, .norm = 40 }});
    }
    const title_bytes = try title.build();
    defer a.free(title_bytes);
    const body_bytes = try body.build();
    defer a.free(body_bytes);
    try segment.addSection(try segment.addField("title"), .inverted_text, title_bytes);
    try segment.addSection(try segment.addField("body"), .inverted_text, body_bytes);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    const bq: BoolQuery = .{ .must = &.{ .{ .term = .{ .field = "title", .term = "common" } }, .{ .term = .{ .field = "body", .term = "required", .boost = 0 } } } };
    for ([_]inverted.BM25Config{ .{}, .{ .k1 = 100, .b = 0 } }) |config| {
        const req: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 1, .include_stored = false, .bm25_config = config };
        var expected = try executeBoolAllHit(a, writer.snapshot(), bq, req);
        defer expected.deinit();
        var actual = (try executeStreamingTextBool(a, writer.snapshot(), bq, req, .{})).?;
        defer actual.deinit();
        try std.testing.expectEqual(@as(u32, 1024), expected.hits[0].doc_id);
        try std.testing.expectEqual(expected.hits[0].doc_id, actual.hits[0].doc_id);
        try std.testing.expectEqual(expected.hits[0].score, actual.hits[0].score);
    }
}

test "streaming boolean request lowering binds repeated matches without reanalyzing segments" {
    const a = std.testing.allocator;
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..20) |index| {
        var segment = segment_mod.SegmentWriter.init(a);
        defer segment.deinit();
        var text = inverted.InvertedIndexBuilder.init(a, .{});
        defer text.deinit();
        try segment.addStoredDoc("row", "{}");
        try text.addDocument(0, &.{ .{ .term = "alpha", .freq = @intCast(index + 1), .norm = 40 }, .{ .term = "beta", .freq = 1, .norm = 40 } });
        const body = try text.build();
        defer a.free(body);
        try segment.addSection(try segment.addField("body"), .inverted_text, body);
        const bytes = try segment.build();
        errdefer a.free(bytes);
        try writer.addSegmentWithIdData(index + 1, .fromOwnedHeap(bytes));
    }
    var analyzer: analysis_mod.Analyzer = .{ .tokenizer = .unicode_words, .filters = &.{.lowercase} };
    const bq: BoolQuery = .{ .should = &.{ .{ .match = .{ .field = "body", .text = "ALPHA beta ALPHA", .analyzer = &analyzer } }, .{ .match = .{ .field = "body", .text = "ALPHA beta ALPHA", .analyzer = &analyzer } } }, .min_should = 2 };
    const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 7, .include_stored = false };
    var expected = try executeBoolAllHit(a, writer.snapshot(), bq, request);
    defer expected.deinit();
    var storage = std.heap.ArenaAllocator.init(a);
    defer storage.deinit();
    var stats: StreamingBoolStats = .{ .a = storage.allocator(), .snap = writer.snapshot(), .count = 20 };
    try stats.collect(request.query);
    try stats.load();
    // Segment binding must preserve the grouped clause tree and its arithmetic
    // while sharing the request's cached analysis across repeated matches.
    var legacy_scratch = std.heap.ArenaAllocator.init(a);
    defer legacy_scratch.deinit();
    const legacy_plans = try planStreamingBoolSegments(a, &legacy_scratch, writer.snapshot(), bq, request, &stats, .{});
    defer a.free(legacy_plans);
    var legacy_collector: FastTopK = .{ .alloc = a, .k = 7 };
    defer legacy_collector.deinit();
    for (legacy_plans) |plan| try scoreStreamingBoolSegment(writer.snapshot(), bq, request, &stats, .{}, plan, &legacy_scratch, &legacy_collector, null);
    const legacy_hits = try legacy_collector.finish();
    defer a.free(legacy_hits);
    var lowerer: LoweredText.Lowerer = .{ .a = stats.a, .stats = &stats, .constrained = false };
    stats.lowered = try lowerer.lower(request.query);
    try std.testing.expectEqual(@as(usize, 1), stats.analyses.items.len);
    try std.testing.expectEqual(@as(usize, 2), stats.lowered.?.should.len);
    try std.testing.expectEqual(@as(u32, 2), stats.lowered.?.minimum);
    for (stats.lowered.?.should) |child| {
        try std.testing.expectEqual(@as(usize, 2), child.should.len);
        try std.testing.expectEqual(@as(u32, 1), child.minimum);
    }
    // If segment preparation accidentally returns to syntax lowering, this
    // analyzer now produces one nonexistent token and changes every result.
    analyzer.tokenizer = .keyword;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const plans = try planStreamingBoolSegments(a, &scratch, writer.snapshot(), bq, request, &stats, .{});
    defer a.free(plans);
    var collector: FastTopK = .{ .alloc = a, .k = 7 };
    defer collector.deinit();
    for (plans) |plan| try scoreStreamingBoolSegment(writer.snapshot(), bq, request, &stats, .{}, plan, &scratch, &collector, null);
    const hits = try collector.finish();
    defer a.free(hits);
    try std.testing.expectEqual(expected.hits.len, hits.len);
    for (expected.hits, hits) |left, right| {
        try std.testing.expectEqual(left.doc_id, right.doc_id);
        try std.testing.expectApproxEqRel(left.score, right.score, 0.00001);
    }
    for (legacy_hits, hits) |left, right| {
        try std.testing.expectEqual(left.doc_id, right.doc_id);
        try std.testing.expectEqual(@as(u32, @bitCast(left.score)), @as(u32, @bitCast(right.score)));
    }
    analyzer.tokenizer = .unicode_words;
    const Check = struct {
        fn run(alloc: Allocator, snap: *const index_mod.IndexSnapshot, query: SearchQuery) !void {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            var context: StreamingBoolStats = .{ .a = arena.allocator(), .snap = snap, .count = 20 };
            try context.collect(query);
            try context.load();
            var lowering: LoweredText.Lowerer = .{ .a = context.a, .stats = &context, .constrained = true };
            _ = try lowering.lower(query);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Check.run, .{ writer.snapshot(), request.query });
}

test "streaming boolean term candidates avoid inventory plans and exact bounds reuse current authority" {
    const a = std.testing.allocator;
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    try segment.addStoredDoc("row", "{}");
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    const replacements = try a.alloc(index_mod.ReplacementSegmentData, 10000);
    defer a.free(replacements);
    for (replacements, 0..) |*replacement, i| replacement.* = .{ .id = i + 1, .data = .fromNative(.{ .contiguous = bytes }) };
    try writer.replaceSegmentsManyData(&.{}, replacements);
    const Provider = struct {
        revoked: bool = false,
        range_calls: usize = 0,
        fn check(raw: *anyopaque) !void {
            if (@as(*@This(), @ptrCast(@alignCast(raw))).revoked) return error.Canceled;
        }
        fn ensure(_: *anyopaque, _: ?*anyopaque, _: usize) !void {
            return error.UnexpectedPostingRead;
        }
        fn frequencies(_: *anyopaque, _: Allocator, _: []const u8, terms: []const []const u8, output: []u32) !void {
            for (terms, output) |term, *count| count.* = if (std.mem.eql(u8, term, "missing")) 0 else 1;
        }
        fn summary(_: *anyopaque, _: Allocator, _: usize, _: []const u8, _: []const u8, _: f32, _: inverted.BM25Config) !index_mod.IndexSnapshot.TextTermSummary {
            return .{ .frequency = 1, .tf_upper = 2 };
        }
        fn candidates(_: *anyopaque, _: Allocator, _: []const u8, term: []const u8) !?[]const index_mod.IndexSnapshot.TextCandidate {
            if (std.mem.eql(u8, term, "rare")) return &.{.{ .segment_idx = 4321, .doc_offset = 4321 }};
            if (std.mem.eql(u8, term, "missing")) return &.{};
            return null;
        }
        fn rangeSummary(raw: *anyopaque, _: Allocator, first: usize, _: usize, _: []const u8, _: []const u8, _: f32, _: inverted.BM25Config) !index_mod.IndexSnapshot.TextTermSummary {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try check(raw);
            self.range_calls += 1;
            return .{ .frequency = 1, .tf_upper = if (first == 0) 10000 else 0.01 };
        }
    };
    var provider: Provider = .{};
    // Any eager readSegment() now allocates a query binding even though all
    // planning and refinement statistics are available independently.
    for (writer.snapshot().segments) |*entry| entry.reader.encodedMut().postings_loader = .{ .ptr = &provider, .ensure = Provider.ensure };
    const snapshot = try writer.acquireSnapshotWithReadCapability(.{ .ptr = &provider, .check = Provider.check });
    defer snapshot.release();
    snapshot.text_statistics = .{ .ptr = &provider, .check = Provider.check, .frequencies = Provider.frequencies, .summary = Provider.summary, .candidates = Provider.candidates, .hierarchical = true };
    const rare: SearchQuery = .{ .term = .{ .field = "body", .term = "rare" } };
    const common: SearchQuery = .{ .term = .{ .field = "body", .term = "common" } };
    const missing: SearchQuery = .{ .term = .{ .field = "body", .term = "missing" } };
    const bq: BoolQuery = .{ .must = &.{ common, .{ .bool_query = .{ .should = &.{ rare, missing }, .min_should = 1 } } } };
    const request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 1, .include_stored = false };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var stats: StreamingBoolStats = .{ .a = arena.allocator(), .snap = snapshot, .count = 10000 };
    try stats.collect(request.query);
    try stats.load();
    var lowerer: LoweredText.Lowerer = .{ .a = stats.a, .stats = &stats, .constrained = false };
    stats.lowered = try lowerer.lower(request.query);
    const plans = try planStreamingBoolSegments(a, &scratch, snapshot, bq, request, &stats, .{});
    defer a.free(plans);
    try std.testing.expectEqual(@as(usize, 1), plans.len);
    try std.testing.expectEqual(@as(usize, 4321), plans[0].segment_idx);
    try std.testing.expectEqual(@as(u32, 4321), plans[0].doc_offset);
    const phrase = try lowerer.lower(.{ .term_phrase = .{ .field = "body", .terms = &.{ "common", "rare" } } });
    try std.testing.expectEqual(@as(usize, 1), (try phrase.candidateSegments(stats.a, &stats)).?.len);
    const optional = try lowerer.lower(.{ .bool_query = .{ .should = &.{rare}, .pure_should_optional = true } });
    try std.testing.expect((try optional.candidateSegments(stats.a, &stats)) == null);
    const prohibited = try lowerer.lower(.{ .bool_query = .{ .must_not = &.{rare} } });
    try std.testing.expect((try prohibited.candidateSegments(stats.a, &stats)) == null);
    const broad_or = try lowerer.lower(.{ .bool_query = .{ .should = &.{ rare, common }, .min_should = 1 } });
    try std.testing.expect((try broad_or.candidateSegments(stats.a, &stats)) == null);
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    var cache: StreamingBoolPreparedCache = .{ .io = threaded.io(), .snap = snapshot, .bq = bq, .request = request, .stats = &stats, .producers = .{} };
    defer cache.deinit();
    const first = try cache.exactBound(plans[0], scratch.allocator());
    _ = scratch.reset(.free_all);
    try std.testing.expectEqual(first, try cache.exactBound(plans[0], scratch.allocator()));
    try std.testing.expectEqual(@as(u64, 1), cache.bound_refinements.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), cache.bound_reuses.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), snapshot.bound_segments.count());
    // Broad candidates must also remain metadata-only in both the serial and
    // parallel planners, including exact leaf refinement before pruning.
    var broad_request = request;
    broad_request.query = common;
    var broad_stats: StreamingBoolStats = .{ .a = arena.allocator(), .snap = snapshot, .count = 10000 };
    try broad_stats.collect(common);
    try broad_stats.load();
    var broad_lowerer: LoweredText.Lowerer = .{ .a = broad_stats.a, .stats = &broad_stats, .constrained = false };
    broad_stats.lowered = try broad_lowerer.lower(common);
    const broad_bq: BoolQuery = .{ .must = &.{common} };
    const broad_plans = try planStreamingBoolSegments(a, &scratch, snapshot, broad_bq, broad_request, &broad_stats, .{});
    defer a.free(broad_plans);
    try std.testing.expectEqual(@as(usize, 10000), broad_plans.len);
    try std.testing.expectEqual(@as(usize, 0), snapshot.bound_segments.count());
    var broad_cache: StreamingBoolPreparedCache = .{ .io = threaded.io(), .snap = snapshot, .bq = broad_bq, .request = broad_request, .stats = &broad_stats, .producers = .{} };
    defer broad_cache.deinit();
    const parallel_plans = try planStreamingBoolSegmentsCached(a, &scratch, snapshot, broad_bq, broad_request, &broad_stats, .{}, &broad_cache);
    defer a.free(parallel_plans);
    _ = try broad_cache.exactBound(parallel_plans[0], scratch.allocator());
    try std.testing.expectEqual(@as(usize, 0), snapshot.bound_segments.count());
    var winners: FastTopK = .{ .alloc = a, .k = 1 };
    defer winners.deinit();
    try winners.collect(0, 100);
    var unknown = parallel_plans[1];
    unknown.score_upper_bound = std.math.inf(f32);
    try scoreStreamingBoolRangeCached(snapshot, broad_bq, broad_request, &broad_stats, .{}, .{ .plan = unknown, .first = 0, .end = 1 }, &scratch, &winners, null, &broad_cache);
    try std.testing.expect(winners.pruned);
    try std.testing.expectEqual(@as(usize, 0), snapshot.bound_segments.count());
    const routing = try a.alloc(index_mod.IndexSnapshot.TextCandidate, 10000);
    defer a.free(routing);
    for (routing, 0..) |*candidate, i| candidate.* = .{ .segment_idx = i, .doc_offset = @intCast(i) };
    snapshot.text_statistics.?.routing = routing;
    snapshot.text_statistics.?.range_summary = Provider.rangeSummary;
    var range_diagnostics: SearchDiagnostics = .{};
    broad_request.diagnostics = &range_diagnostics;
    var planner = try StreamingBoolRangePlanner.init(snapshot, broad_bq, broad_request, &broad_stats, .{});
    defer planner.deinit();
    var batch: [64]index_mod.IndexSnapshot.TextSegmentPlan = undefined;
    var empty: FastTopK = .{ .alloc = a, .k = 1 };
    defer empty.deinit();
    const initial = (try planner.next(&empty, &batch)).?;
    try std.testing.expect(initial.len <= 64);
    try std.testing.expectEqual(@as(usize, 0), initial[0].segment_idx);
    // A winner obtained from this batch prunes every unseen interval without
    // any native query binding or per-segment planning allocation.
    try empty.collect(0, 100);
    try std.testing.expectEqual(null, try planner.next(&empty, &batch));
    try std.testing.expectEqual(@as(u64, 10000 - initial.len), range_diagnostics.segments_pruned);
    try std.testing.expect(provider.range_calls < 32);
    try std.testing.expectEqual(@as(usize, 0), snapshot.bound_segments.count());
    // Equality must never prune an unordered identity interval.
    empty.hits.clearRetainingCapacity();
    try empty.collect(0, 0);
    var ties = try StreamingBoolRangePlanner.init(snapshot, broad_bq, broad_request, &broad_stats, .{});
    defer ties.deinit();
    var visited: usize = 0;
    while (try ties.next(&empty, &batch)) |selected| visited += selected.len;
    try std.testing.expectEqual(@as(usize, 10000), visited);
    provider.revoked = true;
    try std.testing.expectError(error.Canceled, cache.exactBound(plans[0], scratch.allocator()));
}

test "streaming boolean numeric predicates preserve boosted distributed leaf scores" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "first", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 7, .norm = 5 }} },
        .{ .id = "second", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 11, .norm = 20 }} },
        .{ .id = "third", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 19, .norm = 40 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const globals = [_]distributed_stats_mod.TextFieldStats{.{ .field = "title", .global_doc_count = 27, .global_total_field_len = 1080, .term_doc_freqs = &.{.{ .term = "hello", .doc_freq = 9 }} }};
    for ([_]f32{ 0, 1, 0.25, -0.75 }) |boost| for ([_]SearchQuery{
        .{ .term = .{ .field = "title", .term = "hello", .boost = boost } },
        .{ .match = .{ .field = "title", .text = "hello hello", .boost = boost } },
    }) |query| for ([_]bool{ false, true }) |distributed| for ([_]bool{ false, true }) |exclude| {
        var request: SearchRequest = .{ .query = query, .k = 1, .include_stored = false, .filter_doc_nums = if (exclude) &.{} else &.{2}, .filter_doc_nums_positive = !exclude, .exclude_doc_nums = if (exclude) &.{ 0, 1 } else &.{}, .distributed_text_stats = if (distributed) &globals else &.{} };
        var reference = try execute(a, writer.snapshot(), request);
        defer reference.deinit();
        const bq: BoolQuery = .{ .should = &.{query} };
        request.query = .{ .bool_query = bq };
        var streaming = (try executeStreamingTextBool(a, writer.snapshot(), bq, request, .{})).?;
        defer streaming.deinit();
        try std.testing.expectEqual(@as(usize, 1), reference.hits.len);
        try std.testing.expectEqual(reference.hits.len, streaming.hits.len);
        try std.testing.expectEqual(reference.hits[0].doc_id, streaming.hits[0].doc_id);
        try std.testing.expectEqual(reference.hits[0].score, streaming.hits[0].score);
    };
}

test "streaming boolean broad range planning preserves signed scores ties cursors and filters" {
    const a = std.testing.allocator;
    const strong = try buildTestSegmentWithStoredDocs(a, &.{.{ .id = "winner", .data = "{}", .terms = &.{.{ .term = "common", .freq = 20, .norm = 20 }} }});
    defer a.free(strong);
    const weak = try buildTestSegmentWithStoredDocs(a, &.{.{ .id = "ordinary", .data = "{}", .terms = &.{.{ .term = "common", .freq = 1, .norm = 96 }} }});
    defer a.free(weak);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    const replacements = try a.alloc(index_mod.ReplacementSegmentData, 256);
    defer a.free(replacements);
    const routing = try a.alloc(index_mod.IndexSnapshot.TextCandidate, 256);
    defer a.free(routing);
    for (replacements, 0..) |*replacement, i| replacement.* = .{ .id = i + 1, .data = .fromNative(.{ .contiguous = if (i < 4) strong else weak }) };
    for (routing, 0..) |*candidate, i| candidate.* = .{ .segment_idx = 255 - i, .doc_offset = @intCast(255 - i) };
    try writer.replaceSegmentsManyData(&.{}, replacements);
    const Provider = struct {
        revoked: bool = false,
        fn check(raw: *anyopaque) !void {
            if (@as(*@This(), @ptrCast(@alignCast(raw))).revoked) return error.Canceled;
        }
        fn frequencies(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8, values: []u32) !void {
            @memset(values, 256);
        }
        fn summary(_: *anyopaque, _: Allocator, ordinal: usize, _: []const u8, _: []const u8, average: f32, config: inverted.BM25Config) !index_mod.IndexSnapshot.TextTermSummary {
            return .{ .frequency = 1, .tf_upper = inverted.bm25ScoreWithIdf(if (ordinal < 4) 20 else 1, if (ordinal < 4) 20 else 96, average, 1, config) };
        }
        fn range(raw: *anyopaque, alloc: Allocator, _: usize, end: usize, field: []const u8, term: []const u8, average: f32, config: inverted.BM25Config) !index_mod.IndexSnapshot.TextTermSummary {
            try check(raw);
            return summary(raw, alloc, if (end > 252) 0 else 4, field, term, average, config);
        }
    };
    var provider: Provider = .{};
    const snapshot = writer.snapshot();
    snapshot.text_statistics = .{ .ptr = &provider, .check = Provider.check, .frequencies = Provider.frequencies, .summary = Provider.summary, .routing = routing, .range_summary = Provider.range, .hierarchical = true };
    for ([_]f32{ 1, 0, -1 }) |boost| for ([_]bool{ false, true }) |filtered| {
        const bq: BoolQuery = .{ .must = &.{.{ .term = .{ .field = "title", .term = "common" } }}, .boost = boost };
        var diagnostics: SearchDiagnostics = .{};
        var request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 2, .include_stored = false, .diagnostics = &diagnostics, .exclude_doc_nums = if (filtered) &.{ 0, 1 } else &.{} };
        var reference = try executeBoolAllHit(a, snapshot, bq, request);
        defer reference.deinit();
        diagnostics = .{};
        var actual = (try executeStreamingTextBool(a, snapshot, bq, request, .{})).?;
        defer actual.deinit();
        try std.testing.expectEqual(reference.hits.len, actual.hits.len);
        for (reference.hits, actual.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        if (boost > 0) {
            try std.testing.expect(diagnostics.segments_considered <= 64);
            try std.testing.expect(diagnostics.segments_pruned >= 192);
        } else try std.testing.expectEqual(@as(u64, 256), diagnostics.segments_considered);
        request.search_after = .{ .score = reference.hits[0].score, .doc_id = reference.hits[0].doc_id };
        var expected_page = try executeBoolAllHit(a, snapshot, bq, request);
        defer expected_page.deinit();
        var actual_page = (try executeStreamingTextBool(a, snapshot, bq, request, .{})).?;
        defer actual_page.deinit();
        try std.testing.expectEqual(expected_page.hits.len, actual_page.hits.len);
        for (expected_page.hits, actual_page.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
    };
    provider.revoked = true;
    const bq: BoolQuery = .{ .must = &.{.{ .term = .{ .field = "title", .term = "common" } }} };
    try std.testing.expectError(error.Canceled, executeStreamingTextBool(a, snapshot, bq, .{ .query = .{ .bool_query = bq }, .k = 2 }, .{}));
}

test "streaming boolean inherited publication cutoff preserves ties and lower bound counts" {
    const a = std.testing.allocator;
    var collector: FastTopK = .{ .alloc = a, .k = 3, .minimum_competitive_score = 2 };
    defer collector.deinit();
    const inherited = streamingCutoff(&collector, null).?;
    try std.testing.expectEqual(@as(f32, 2), inherited.score);
    try std.testing.expectEqual(std.math.maxInt(u32), inherited.doc_id);
    // A preceding routing window owns the competitive winners. Local state
    // need not fill before skipping an uncompetitive subtree, and equal-score
    // rows must survive because its global ordinal can beat a retained tie.
    try collector.collect(10, 1);
    try collector.collect(9, 2);
    try collector.collect(8, 2);
    collector.pruned = true;
    const hits = try collector.finish();
    defer a.free(hits);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqual(@as(u32, 8), hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 9), hits[1].doc_id);
    try std.testing.expect(collector.pruned);
    try std.testing.expectEqual(@as(u32, 3), collector.total_count);
}

test "streaming boolean inherited publication cutoff prunes before payload admission" {
    const a = std.testing.allocator;
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    try segment.addStoredDoc("row", "{}");
    var inverted_builder = inverted.InvertedIndexBuilder.init(a, .{});
    defer inverted_builder.deinit();
    try inverted_builder.addDocument(0, &.{.{ .term = "common", .freq = 1, .norm = 1 }});
    const section = try inverted_builder.build();
    defer a.free(section);
    try segment.addSection(try segment.addField("body"), .inverted_text, section);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    var replacements: [20]index_mod.ReplacementSegmentData = undefined;
    for (&replacements, 0..) |*replacement, i| replacement.* = .{ .id = i + 1, .data = .fromNative(.{ .contiguous = bytes }) };
    try writer.replaceSegmentsManyData(&.{}, &replacements);
    const Provider = struct {
        fn check(_: *anyopaque) !void {}
        fn ensure(_: *anyopaque, _: ?*anyopaque, _: usize) !void {
            return error.UnexpectedPostingRead;
        }
        fn frequencies(_: *anyopaque, _: Allocator, _: []const u8, terms: []const []const u8, output: []u32) !void {
            if (terms.len != output.len) return error.InvalidArgument;
            @memset(output, 20);
        }
        fn summary(_: *anyopaque, _: Allocator, _: usize, _: []const u8, _: []const u8, _: f32, _: inverted.BM25Config) !index_mod.IndexSnapshot.TextTermSummary {
            return .{ .frequency = 1, .tf_upper = 1 };
        }
    };
    var provider: u8 = 0;
    const snapshot = writer.snapshot();
    for (snapshot.segments) |*entry| entry.reader.encodedMut().postings_loader = .{ .ptr = &provider, .ensure = Provider.ensure };
    snapshot.text_statistics = .{ .ptr = &provider, .check = Provider.check, .frequencies = Provider.frequencies, .summary = Provider.summary };
    var diagnostics: SearchDiagnostics = .{};
    var result = try execute(a, snapshot, .{ .query = .{ .term = .{ .field = "body", .term = "common" } }, .k = 2, .include_stored = false, .minimum_competitive_score = 1e6, .diagnostics = &diagnostics });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 0), result.hits.len);
    try std.testing.expectEqual(TotalHitsRelation.gte, result.total_hits_relation);
    try std.testing.expectEqual(@as(u64, 20), diagnostics.segments_pruned);
    try std.testing.expectEqual(@as(u64, 0), diagnostics.segments_searched);
}

test "candidate predicates run before constant-score page selection and tie ranking" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "z", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "a", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const Gate = struct {
        visits: usize = 0,
        fn allows(ptr: *anyopaque, doc: u32) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.visits += 1;
            return doc != 2;
        }
        fn rank(_: *const anyopaque, doc: u32) u64 {
            return 2 - doc;
        }
    };
    // The hidden document would win a public-ID tie. The first physical
    // document is the last eligible one in public order.
    for ([_]SearchQuery{ .{ .match_all = {} }, .{ .prefix = .{ .field = "title", .prefix = "hel" } } }) |query| {
        for ([_]bool{ true, false }) |ranked| {
            var gate: Gate = .{};
            var page = try execute(a, writer.snapshot(), .{
                .query = query,
                .k = 1,
                .include_stored = false,
                .doc_num_predicate = .{ .ptr = &gate, .allows = Gate.allows },
                .tie_rank = if (ranked) .{ .ptr = &gate, .rank = Gate.rank } else null,
            });
            defer page.deinit();
            try std.testing.expectEqual(1, page.hits.len);
            try std.testing.expectEqual(@as(u32, @intFromBool(ranked)), page.hits[0].doc_id);
            try std.testing.expectEqual(2, page.total_hits);
            try std.testing.expectEqual(3, gate.visits);
            if (query == .match_all) try std.testing.expectEqual(null, page.cursor);
        }
    }

    // The competitive threshold applies to the combined score, never to
    // an individual required clause in the Boolean fallback.
    const both: BoolQuery = .{ .must = &.{
        .{ .match_all = {} },
        .{ .prefix = .{ .field = "title", .prefix = "hel" } },
    } };
    var gate: Gate = .{};
    var combined = try executeBoolAllHit(a, writer.snapshot(), both, .{
        .query = .{ .bool_query = both },
        .k = 1,
        .include_stored = false,
        .tie_rank = .{ .ptr = &gate, .rank = Gate.rank },
        .minimum_competitive_score = 1.5,
    });
    defer combined.deinit();
    try std.testing.expectEqual(3, combined.total_hits);
    try std.testing.expectEqual(1, combined.hits.len);
    try std.testing.expectEqual(2, combined.hits[0].doc_id);
    try std.testing.expectEqual(2.0, combined.hits[0].score);
}

test "candidate predicates run before text top-k in native and fallback scorers" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "hidden", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 10, .norm = 10 }} },
        .{ .id = "visible", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "also-hidden", .data = "{}", .terms = &.{.{ .term = "hello", .freq = 5, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const Gate = struct {
        fail: bool = false,
        fn allows(ptr: *anyopaque, doc: u32) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail) return error.PredicateFailed;
            return doc == 1;
        }
    };
    var gate: Gate = .{};
    const term: SearchQuery = .{ .term = .{ .field = "title", .term = "hello" } };
    for ([_]SearchQuery{ term, .{ .match_all = {} }, .{ .bool_query = .{ .must = &.{term} } } }) |query| {
        var result = try execute(a, writer.snapshot(), .{ .query = query, .k = 1, .include_stored = false, .doc_num_predicate = .{ .ptr = &gate, .allows = Gate.allows } });
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
        try std.testing.expectEqual(@as(u32, 1), result.hits[0].doc_id);
    }
    gate.fail = true;
    try std.testing.expectError(error.PredicateFailed, execute(a, writer.snapshot(), .{ .query = term, .k = 1, .doc_num_predicate = .{ .ptr = &gate, .allows = Gate.allows } }));
}

test "external lake metadata navigation shares scorer lowering and conservative signed phrase bounds" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "first", .data = "{}", .terms = &.{ .{ .term = "common", .freq = 2, .norm = 10, .positions = &.{ 0, 2 } }, .{ .term = "rare", .freq = 1, .norm = 10, .positions = &.{1} } } },
        .{ .id = "second", .data = "{}", .terms = &.{.{ .term = "common", .freq = 1, .norm = 100, .positions = &.{0} }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const Source = struct {
        snapshot: *const index_mod.IndexSnapshot,
        alloc: Allocator,
        unknown: bool = false,
        fn average(raw: *anyopaque, field: []const u8) f32 {
            return @as(*@This(), @ptrCast(@alignCast(raw))).snapshot.textAvgDocLen(field);
        }
        fn frequencies(raw: *anyopaque, alloc: Allocator, field: []const u8, terms: []const []const u8, values: []u32) !void {
            try @as(*@This(), @ptrCast(@alignCast(raw))).snapshot.termDocFreqs(alloc, field, terms, values);
        }
        fn check(_: *anyopaque) !void {}
        fn rejectPrepare(_: *anyopaque, _: Allocator, _: []const u8, _: []const []const u8) !void {
            return error.UnexpectedGlobalTermPreparation;
        }
        fn rejectCandidates(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !?[]const index_mod.IndexSnapshot.TextCandidate {
            return error.UnexpectedGlobalTermPreparation;
        }
        fn providerSummary(raw: *anyopaque, _: Allocator, _: usize, field: []const u8, term: []const u8, avg: f32, config: inverted.BM25Config) !index_mod.IndexSnapshot.TextTermSummary {
            return summary(raw, field, term, avg, config);
        }
        fn summary(raw: *anyopaque, field: []const u8, term: []const u8, avg: f32, config: inverted.BM25Config) !index_mod.IndexSnapshot.TextTermSummary {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.unknown) return .{ .frequency = 1, .tf_upper = std.math.inf(f32) };
            var reader = (try self.snapshot.segments[0].reader.invertedIndexScoped(self.alloc, field)) orelse return .{ .frequency = 0, .tf_upper = 0 };
            defer reader.deinit();
            const lookup = (try reader.lookup(term)) orelse return .{ .frequency = 0, .tf_upper = 0 };
            var postings = try lookup.iterator(self.alloc);
            defer postings.deinit();
            var upper: f32 = 0;
            while (try postings.next()) |hit| upper = @max(upper, inverted.bm25ScoreWithIdf(hit.freq, hit.norm, avg, 1, config));
            return .{ .frequency = lookup.docFreq(), .tf_upper = upper };
        }
    };
    var source: Source = .{ .snapshot = writer.snapshot(), .alloc = a };
    const common: SearchQuery = .{ .term = .{ .field = "title", .term = "common" } };
    const rare: SearchQuery = .{ .term = .{ .field = "title", .term = "rare" } };
    const missing: SearchQuery = .{ .term = .{ .field = "title", .term = "missing" } };
    const custom: analysis_mod.Analyzer = .{ .tokenizer = .unicode_words, .filters = &.{.lowercase} };
    const queries = [_]SearchQuery{
        .{ .bool_query = .{ .must = &.{ common, .match_all } } },
        .{ .bool_query = .{ .must = &.{common}, .should = &.{.match_all} } },

        .{ .match = .{ .field = "title", .text = "COMMON rare common", .analyzer = &custom } },
        common,
        .{ .bool_query = .{ .must = &.{ common, missing } } },
        .{ .bool_query = .{ .must = &.{ common, rare } } },
        .{ .bool_query = .{ .should = &.{ rare, rare }, .min_should = 2 } },
        .{ .bool_query = .{ .should = &.{ common, .match_all }, .min_should = 2 } },
        .{ .bool_query = .{ .should = &.{ common, missing }, .min_should = 2 } },
        .{ .bool_query = .{ .must = &.{common}, .should = &.{missing} } },
        .{ .term_phrase = .{ .field = "title", .terms = &.{ "common", "missing" } } },
        .{ .match = .{ .field = "title", .text = "COMMON rare common", .boost = 2 } },
        .{ .bool_query = .{ .must = &.{common}, .should = &.{rare}, .boost = 0.5 } },
        .{ .bool_query = .{ .should = &.{ common, rare }, .must_not = &.{rare} } },
        .{ .term_phrase = .{ .field = "title", .terms = &.{ "common", "rare" }, .boost = 3 } },
        .{ .bool_query = .{ .must = &.{common}, .boost = -1 } },
        .{ .bool_query = .{ .must = &.{ common, .{ .bool_query = .{ .must_not = &.{missing}, .boost = 3 } } } } },
        .{ .bool_query = .{ .must = &.{common}, .should = &.{.{ .bool_query = .{ .must_not = &.{rare}, .boost = 3 } }} } },
        // An unexpanded broad clause cannot erase a required term proof.
        .{ .bool_query = .{ .must = &.{ rare, .{ .prefix = .{ .field = "title", .prefix = "co" } } } } },
        .{ .bool_query = .{ .must = &.{rare}, .should = &.{.{ .prefix = .{ .field = "title", .prefix = "" } }} } },
        .{ .bool_query = .{ .should = &.{ common, .{ .prefix = .{ .field = "title", .prefix = "ra" } } }, .min_should = 2 } },
    };
    for (queries, 0..) |query, query_index| {
        const plan = (try TextNavigationPlan.create(a, query, .{ .ptr = &source, .count = source.snapshot.scoringDocCount(), .average = Source.average, .frequencies = Source.frequencies }, .{})).?;
        defer plan.deinit();
        const upper = try plan.bound(.{ .ptr = &source, .read = Source.summary });
        if (query_index < 2) try std.testing.expect(std.math.isFinite(upper));
        const Cancel = struct {
            fn yes(_: *const anyopaque) bool {
                return true;
            }
        };
        try std.testing.expectError(error.Canceled, countMatchesPreparedWithControl(a, source.snapshot, query, plan, .{ .cancellation = .{ .ptr = &source, .is_cancelled_fn = Cancel.yes } }));
        try std.testing.expectError(error.Timeout, countMatchesPreparedWithControl(a, source.snapshot, query, plan, .{ .deadline_ns = 1 }));
        try std.testing.expectEqual(try countMatches(a, source.snapshot, query), try countMatchesPrepared(a, source.snapshot, query, plan));
        if (plan.exactMetadataCount()) |count| try std.testing.expectEqual(try countMatches(a, source.snapshot, query), count);
        try std.testing.expect(plan.candidateUpperBound() >= try countMatches(a, source.snapshot, query));
        // Physical membership wrapping must borrow the analyzed child without
        // bypassing the new required branch.
        const wrapped: SearchQuery = .{ .bool_query = .{ .must = &.{ query, .{ .match_none = {} } } } };
        try std.testing.expectEqual(@as(u32, 0), try countMatchesPrepared(a, source.snapshot, wrapped, plan));
        for ([_]bool{ false, true }) |constrained| {
            try std.testing.expectEqual(if (constrained) plan.scoring_constrained_root else plan.scoring_root, plan.scoringRoot(plan.scoring_query, constrained).?);
            try std.testing.expect(plan.scoringRoot(.{ .term = .{ .field = "title", .term = "unrelated" } }, constrained) == null);
            const selected: []const u32 = if (constrained) &.{0} else &.{};
            var result = try execute(a, source.snapshot, .{ .query = query, .k = 10, .include_stored = false, .filter_doc_nums = selected, .filter_doc_nums_positive = constrained });
            defer result.deinit();
            // A selected window must not re-enumerate global term membership.
            @constCast(source.snapshot).text_statistics = .{ .ptr = &source, .check = Source.check, .frequencies = Source.frequencies, .summary = Source.providerSummary, .prepare = Source.rejectPrepare, .candidates = Source.rejectCandidates };
            defer @constCast(source.snapshot).text_statistics = null;
            var prepared = try execute(a, source.snapshot, .{ .query = query, .k = 10, .include_stored = false, .filter_doc_nums = selected, .filter_doc_nums_positive = constrained, .text_navigation_plan = plan });
            @constCast(source.snapshot).text_statistics = null;
            defer prepared.deinit();
            try std.testing.expectEqual(result.hits.len, prepared.hits.len);
            for (result.hits, prepared.hits) |hit, cached| {
                try std.testing.expect(upper >= hit.score);
                try std.testing.expectEqual(hit.doc_id, cached.doc_id);
                try std.testing.expectEqual(hit.score, cached.score);
            }
        }
        source.unknown = true;
        try std.testing.expect(std.math.isInf(try plan.bound(.{ .ptr = &source, .read = Source.summary })));
        source.unknown = false;
    }
    try std.testing.expect((try TextNavigationPlan.create(a, .{ .bool_query = .{ .must_not = &.{rare} } }, .{ .ptr = &source, .count = 2, .average = Source.average, .frequencies = Source.frequencies }, .{})) == null);
    const baseline: SearchQuery = .{ .bool_query = .{ .must_not = &.{rare} } };
    const full = (try TextNavigationPlan.prepare(a, baseline, .{ .ptr = &source, .count = 2, .average = Source.average, .frequencies = Source.frequencies }, .{})).?;
    defer full.deinit();
    try std.testing.expectEqual(@as(u32, 2), full.candidateUpperBound());
    var reference = try execute(a, source.snapshot, .{ .query = baseline, .k = 10, .include_stored = false });
    defer reference.deinit();
    var reused = try execute(a, source.snapshot, .{ .query = baseline, .k = 10, .include_stored = false, .text_navigation_plan = full });
    defer reused.deinit();
    try std.testing.expectEqual(reference.hits.len, reused.hits.len);
    for (reference.hits, reused.hits) |left, right| {
        try std.testing.expectEqual(left.doc_id, right.doc_id);
        try std.testing.expectEqual(left.score, right.score);
    }
}

test "external lake global frontier patterns stream mixed scores and cursor pages across segments" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..20) |i| {
        var segment = segment_mod.SegmentWriter.init(ca);
        defer segment.deinit();
        var inverted_builder = inverted.InvertedIndexBuilder.init(ca, .{});
        defer inverted_builder.deinit();
        for (0..64) |doc| {
            try segment.addStoredDoc(try std.fmt.allocPrint(ca, "{d}-{d}", .{ i, doc }), "{}");
            try inverted_builder.addDocument(@intCast(doc), &.{ .{ .term = "common", .freq = @intCast(1 + i % 3), .norm = 2 }, .{ .term = if (doc % 2 == 0) "alpine" else "beta", .freq = 1, .norm = 2 } });
        }
        try segment.addSection(try segment.addField("body"), .inverted_text, try inverted_builder.build());
        try writer.addSegmentWithIdData(i + 1, .fromNative(.{ .contiguous = try segment.build() }));
    }
    const snapshot = writer.snapshot();
    const patterns = [_]SearchQuery{ .{ .prefix = .{ .field = "body", .prefix = "alp", .boost = 2 } }, .{ .wildcard = .{ .field = "body", .pattern = "alp*", .boost = 2 } }, .{ .regexp = .{ .field = "body", .pattern = "alp.*", .boost = 2 } }, .{ .fuzzy = .{ .field = "body", .term = "alpine", .boost = 2 } } };
    for (patterns) |pattern| {
        const bq: BoolQuery = .{ .must = &.{pattern}, .should = &.{.{ .term = .{ .field = "body", .term = "common" } }} };
        var request: SearchRequest = .{ .query = .{ .bool_query = bq }, .k = 7, .include_stored = false };
        var reference = try executeBoolAllHit(a, snapshot, bq, request);
        defer reference.deinit();
        var streamed = (try executeStreamingTextBool(a, snapshot, bq, request, .{})).?;
        defer streamed.deinit();
        try std.testing.expectEqual(reference.hits.len, streamed.hits.len);
        for (reference.hits, streamed.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
            try std.testing.expect(right.doc_id % 2 == 0);
        }
        request.search_after = .{ .score = reference.hits[3].score, .doc_id = reference.hits[3].doc_id };
        var expected_page = try executeBoolAllHit(a, snapshot, bq, request);
        defer expected_page.deinit();
        var actual_page = try execute(a, snapshot, request);
        defer actual_page.deinit();
        try std.testing.expectEqual(expected_page.hits.len, actual_page.hits.len);
        for (expected_page.hits, actual_page.hits) |left, right| {
            try std.testing.expectEqual(left.doc_id, right.doc_id);
            try std.testing.expectEqual(left.score, right.score);
        }
        // Standalone patterns use bounded collection with exact counts.
        request.query = pattern;
        request.search_after = null;
        var constant = try execute(a, snapshot, request);
        defer constant.deinit();
        try std.testing.expectEqual(@as(u32, 640), constant.total_hits);
        try std.testing.expectEqual(@as(usize, 7), constant.hits.len);
    }
}

test "producer top k batches competitive relocation ranks through heap and cursor" {
    const Context = struct {
        batches: usize = 0,
        scalar_calls: usize = 0,
        fn rank(_: *const anyopaque, doc: u32) u64 {
            return doc;
        }
        fn resolve(raw: *const anyopaque, _: Allocator, doc: u32) !u64 {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.scalar_calls += 1;
            return 200 - @as(u64, doc);
        }
        fn many(raw: *const anyopaque, _: Allocator, docs: []const u32, ranks: []u64) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.batches += 1;
            try std.testing.expect(docs.len <= 64);
            for (docs, ranks) |doc, *value| value.* = 200 - @as(u64, doc);
        }
    };
    var context: Context = .{};
    var collector: FastTopK = .{ .alloc = std.testing.allocator, .k = 3, .tie_rank = .{ .ptr = &context, .rank = Context.rank, .resolve = Context.resolve, .resolve_many = Context.many }, .after = .{ .doc_id = 127, .score = 1 } };
    defer collector.deinit();
    for (0..128) |doc| try collector.collect(@intCast(doc), 1);
    const hits = try collector.finish();
    defer std.testing.allocator.free(hits);
    try std.testing.expectEqual(@as(u32, 126), hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 124), hits[2].doc_id);
    try std.testing.expectEqual(@as(usize, 2), context.batches);
    try std.testing.expectEqual(@as(usize, 1), context.scalar_calls);
    try std.testing.expectEqual(@as(u32, 128), collector.total_count);
}

test "logical value borrowed pages seek across segments without copying retained membership" {
    const a = std.testing.allocator;
    const count = 16384;
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..2) |part| {
        var segment = segment_mod.SegmentWriter.init(a);
        defer segment.deinit();
        for (0..count) |i| {
            var id: [32]u8 = undefined;
            try segment.addStoredDoc(try std.fmt.bufPrint(&id, "doc-{d}", .{part * count + i}), "{}");
        }
        const bytes = try segment.build();
        defer a.free(bytes);
        try writer.addSegment(bytes);
    }
    try std.testing.expect(try writer.deleteById("doc-1"));
    const State = struct {
        bitmap: roaring.RoaringBitmap,
        borrows: usize = 0,
        releases: usize = 0,
        produced: usize = 0,
        missing: bool = false,
        fail_at: usize = std.math.maxInt(usize),
        fn borrow(raw: *anyopaque, _: u32, _: u32) anyerror!?roaring.BorrowedBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.borrows += 1;
            if (self.borrows == self.fail_at) return error.TestReadFailure;
            if (self.missing) return null;
            return .{ .bitmap = &self.bitmap, .cached_cardinality = self.bitmap.cardinality(), .context = .{ self, self }, .release = release };
        }
        fn release(context: [2]*anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(context[0]));
            self.releases += 1;
        }
        fn produce(raw: *anyopaque, alloc: Allocator, _: u32, _: u32, _: ?*const roaring.RoaringBitmap) anyerror!roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.produced += 1;
            return self.bitmap.cloneExact(alloc);
        }
    };
    var state = State{ .bitmap = roaring.RoaringBitmap.init(a) };
    defer state.bitmap.deinit();
    try state.bitmap.addRange(0, count);
    const query: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .producer = .{ .ptr = &state, .produce = State.produce, .borrow = State.borrow } } };
    for ([_]?u32{ null, count - 2, count - 1, 2 * count - 1 }) |after| {
        var buffer: [2048]u8 = undefined;
        var bounded = std.heap.FixedBufferAllocator.init(&buffer);
        var result = try execute(bounded.allocator(), writer.snapshot(), .{
            .query = query,
            .k = 1,
            .include_stored = false,
            .search_after = if (after) |doc| .{ .doc_id = doc, .score = 1 } else null,
        });
        defer result.deinit();
        try std.testing.expectEqual(@as(u32, 2 * count - 1), result.total_hits);
        const expected = if (after) |doc| doc + 1 else 0;
        try std.testing.expectEqual(@as(usize, if (expected == 2 * count) 0 else 1), result.hits.len);
        if (result.hits.len != 0) try std.testing.expectEqual(expected, result.hits[0].doc_id);
    }
    try std.testing.expectEqual(@as(usize, 0), state.produced);
    try std.testing.expectEqual(state.borrows, state.releases);
    try std.testing.expectEqual(@as(usize, count), state.bitmap.cardinality());
    state.missing = true;
    var fallback = try execute(a, writer.snapshot(), .{ .query = query, .k = 1, .include_stored = false });
    defer fallback.deinit();
    try std.testing.expectEqual(@as(u32, 2 * count - 1), fallback.total_hits);
    try std.testing.expectEqual(@as(usize, 2), state.produced);
    state.missing = false;
    state.fail_at = state.borrows + 2;
    const before = state.releases;
    try std.testing.expectError(error.TestReadFailure, execute(a, writer.snapshot(), .{ .query = query, .k = 1, .include_stored = false }));
    try std.testing.expectEqual(before + 1, state.releases);
}

test "logical value borrowed ranked producer gates retain one pin per segment" {
    const a = std.testing.allocator;
    const State = struct {
        bitmap: roaring.RoaringBitmap,
        borrows: usize = 0,
        releases: usize = 0,
        fn borrow(raw: *anyopaque, _: u32, _: u32) anyerror!?roaring.BorrowedBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.borrows += 1;
            return .{ .bitmap = &self.bitmap, .context = .{ self, self }, .release = release };
        }
        fn release(context: [2]*anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(context[0]));
            self.releases += 1;
        }
        fn produce(_: *anyopaque, _: Allocator, _: u32, _: u32, _: ?*const roaring.RoaringBitmap) anyerror!roaring.RoaringBitmap {
            return error.UnexpectedMaterialization;
        }
        fn producer(self: *@This()) query_mod.DocNumProducer {
            return .{ .ptr = self, .produce = produce, .borrow = borrow };
        }
    };
    var include = State{ .bitmap = roaring.RoaringBitmap.init(a) };
    defer include.bitmap.deinit();
    var exclude = State{ .bitmap = roaring.RoaringBitmap.init(a) };
    defer exclude.bitmap.deinit();
    for (0..256) |i| try include.bitmap.add(@intCast(i * 2));
    for (0..128) |i| try exclude.bitmap.add(@intCast(i * 4));
    var collector = FastTopK{ .alloc = a, .k = 2, .producers = .{ .include = include.producer(), .exclude = exclude.producer() } };
    {
        defer collector.deinit();
        for ([_]u32{ 100000, 200000 }) |offset| {
            try collector.beginSegment(offset, 512);
            for (0..512) |i| try collector.collect(offset + @as(u32, @intCast(i)), 1);
        }
        const hits = try collector.finish();
        defer a.free(hits);
        try std.testing.expectEqual(@as(u32, 256), collector.total_count);
        try std.testing.expectEqual(@as(u32, 100002), hits[0].doc_id);
        try std.testing.expectEqual(@as(u32, 100006), hits[1].doc_id);
        try std.testing.expectEqual(@as(usize, 2), include.borrows);
        try std.testing.expectEqual(@as(usize, 2), exclude.borrows);
    }
    try std.testing.expectEqual(include.borrows, include.releases);
    try std.testing.expectEqual(exclude.borrows, exclude.releases);
}

test "producer top k combines borrowed membership pins with batched relocation ranks" {
    const a = std.testing.allocator;
    const State = struct {
        bitmap: roaring.RoaringBitmap,
        borrows: usize = 0,
        releases: usize = 0,
        batches: usize = 0,
        fn borrow(raw: *anyopaque, _: u32, _: u32) !?roaring.BorrowedBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.borrows += 1;
            return .{ .bitmap = &self.bitmap, .context = .{ self, self }, .release = release };
        }
        fn release(context: [2]*anyopaque) void {
            @as(*@This(), @ptrCast(@alignCast(context[0]))).releases += 1;
        }
        fn produce(_: *anyopaque, _: Allocator, _: u32, _: u32, _: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            return error.UnexpectedMaterialization;
        }
        fn rank(_: *const anyopaque, doc: u32) u64 {
            return 300000 - @as(u64, doc);
        }
        fn ranks(raw: *const anyopaque, _: Allocator, docs: []const u32, output: []u64) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.batches += 1;
            try std.testing.expect(docs.len <= 64);
            for (docs, output) |doc, *out| out.* = rank(raw, doc);
        }
    };
    var state: State = .{ .bitmap = roaring.RoaringBitmap.init(a) };
    defer state.bitmap.deinit();
    for (0..256) |i| try state.bitmap.add(@intCast(i * 2));
    {
        var collector: FastTopK = .{ .alloc = a, .k = 3, .producers = .{ .include = .{ .ptr = &state, .borrow = State.borrow, .produce = State.produce } }, .tie_rank = .{ .ptr = &state, .rank = State.rank, .resolve_many = State.ranks } };
        defer collector.deinit();
        for ([_]u32{ 100000, 200000 }) |offset| {
            try collector.beginSegment(offset, 512);
            for (0..512) |i| try collector.collect(offset + @as(u32, @intCast(i)), 1);
        }
        const hits = try collector.finish();
        defer a.free(hits);
        try std.testing.expectEqual(@as(u32, 512), collector.total_count);
        for (hits, [_]u32{ 200510, 200508, 200506 }) |hit, expected| try std.testing.expectEqual(expected, hit.doc_id);
        try std.testing.expectEqual(@as(usize, 2), state.borrows);
        try std.testing.expect(state.batches > 1);
    }
    try std.testing.expectEqual(state.borrows, state.releases);
}

test "producer top k resolves only final winners for distinct scores and unequal cursor boundaries" {
    const State = struct {
        rows: usize = 0,
        calls: usize = 0,
        fn rank(_: *const anyopaque, doc: u32) u64 {
            return doc;
        }
        fn many(raw: *const anyopaque, _: Allocator, docs: []const u32, output: []u64) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            self.rows += docs.len;
            for (docs, output) |doc, *value| value.* = 1000 - @as(u64, doc);
        }
    };
    const a = std.testing.allocator;
    for ([_]?SearchCursor{ null, .{ .doc_id = 257, .score = 130.5 } }) |after| {
        var state: State = .{};
        var collector: FastTopK = .{ .alloc = a, .k = 3, .after = after, .tie_rank = .{ .ptr = &state, .rank = State.rank, .resolve_many = State.many } };
        defer collector.deinit();
        for (0..257) |doc| try collector.collect(@intCast(doc), @floatFromInt(doc + 1));
        try collector.flushPending();
        try std.testing.expectEqual(@as(usize, 0), state.rows);
        const hits = try collector.finish();
        defer a.free(hits);
        for (hits, 0..) |hit, i| {
            const expected: u32 = @intCast((if (after == null) @as(usize, 256) else 129) - i);
            try std.testing.expectEqual(expected, hit.doc_id);
            try std.testing.expectEqual(1000 - @as(u64, expected), hit.resolved_tie);
        }
        try std.testing.expectEqual(@as(usize, 3), state.rows);
        try std.testing.expectEqual(@as(usize, 1), state.calls);
    }
}

test "producer top k batches score ties spanning distinct candidate tiles" {
    const State = struct {
        batches: usize = 0,
        scalar_calls: usize = 0,
        fn rank(_: *const anyopaque, doc: u32) u64 {
            return 1048576 - @as(u64, doc);
        }
        fn resolve(raw: *const anyopaque, _: Allocator, doc: u32) !u64 {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.scalar_calls += 1;
            return rank(raw, doc);
        }
        fn many(raw: *const anyopaque, _: Allocator, docs: []const u32, output: []u64) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.batches += 1;
            for (docs, output) |doc, *value| value.* = rank(raw, doc);
        }
    };
    const a = std.testing.allocator;
    // One candidate for each score per tile; each score recurs only after the
    // collector flushes. Pick exact score tags in distinct history buckets.
    var scores: [64]f32 = undefined;
    var occupied: [128]bool = @splat(false);
    var used: usize = 0;
    var next: u32 = 1;
    while (used < scores.len) : (next += 1) {
        const score: f32 = @floatFromInt(next);
        const bits: u32 = @bitCast(score);
        const bucket = (bits *% 0x9e3779b1) >> 25;
        if (occupied[bucket]) continue;
        occupied[bucket] = true;
        scores[used] = score;
        used += 1;
    }
    var baseline_batches: usize = 0;
    var baseline: [512]u32 = undefined;
    for ([_]bool{ false, true }) |reuse_history| {
        var state: State = .{};
        var collector: FastTopK = .{ .alloc = a, .k = 512, .tie_rank = .{ .ptr = &state, .rank = State.rank, .resolve = State.resolve, .resolve_many = State.many } };
        defer collector.deinit();
        for (0..4096) |doc| {
            if (!reuse_history and doc % 64 == 0) collector.recent_scores = @splat(null);
            try collector.collect(@intCast(doc), scores[doc % scores.len]);
        }
        const hits = try collector.finish();
        defer a.free(hits);
        if (reuse_history) {
            std.debug.print("cross-tile tie ranks: pairwise_batches={d} history_batches={d}\n", .{ baseline_batches, state.batches });
            try std.testing.expect(state.batches * 2 < baseline_batches);
            for (hits, baseline) |hit, expected| try std.testing.expectEqual(expected, hit.doc_id);
        } else {
            baseline_batches = state.batches;
            for (hits, &baseline) |hit, *expected| expected.* = hit.doc_id;
        }
        for (hits[1..], hits[0 .. hits.len - 1]) |right, left| {
            try std.testing.expect(left.score >= right.score);
            if (left.score == right.score) try std.testing.expect(left.doc_id > right.doc_id);
        }
        try std.testing.expectEqual(@as(usize, 0), state.scalar_calls);
    }
}

test "external lake metadata navigation phrase ceilings union alternatives and preserve unknown statistics" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    var field: StreamingBoolStats.Field = .{ .average = 10 };
    try field.frequencies.put(sa, "rare", .{ .value = 20 });
    try field.frequencies.put(sa, "alternative", .{ .value = 30 });
    try field.frequencies.put(sa, "common", .{ .value = 9000 });
    var phrase: LoweredText = .{ .kind = .phrase, .field = "body", .groups = &.{ &.{"common"}, &.{"rare"} } };
    var plan: TextNavigationPlan = .{ .a = a, .arena = undefined, .query = .match_all, .config = .{}, .stats = .{ .a = sa, .count = 10000 }, .root = &phrase };
    try plan.stats.fields.put(sa, "body", field);
    try std.testing.expectEqual(@as(u32, 20), plan.candidateUpperBound());
    phrase.groups = &.{ &.{ "rare", "alternative" }, &.{"common"} };
    try std.testing.expectEqual(@as(u32, 50), plan.candidateUpperBound());
    phrase.groups = &.{ &.{ "common", "unknown" }, &.{"rare"} };
    try std.testing.expectEqual(@as(u32, 20), plan.candidateUpperBound());
    phrase.groups = &.{ &.{"unknown"}, &.{"unknown"} };
    try std.testing.expectEqual(@as(u32, 10000), plan.candidateUpperBound());
    phrase.groups = &.{ &.{ "common", "common" }, &.{ "common", "common" } };
    try std.testing.expectEqual(@as(u32, 10000), plan.candidateUpperBound());
    phrase.field = "unobserved";
    try std.testing.expectEqual(@as(u32, 10000), plan.candidateUpperBound());
    phrase.groups = &.{};
    try std.testing.expectEqual(@as(u32, 0), plan.candidateUpperBound());
    std.debug.print("PHRASE_COST documents=10000 rare_upper=20 alternative_upper=50 unknown_upper=10000\n", .{});
}

test "logical value multiword match remains one boolean child" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "both", .data = "{}", .terms = &.{ .{ .term = "red", .freq = 1, .norm = 10 }, .{ .term = "blue", .freq = 1, .norm = 10 } } },
        .{ .id = "red", .data = "{}", .terms = &.{.{ .term = "red", .freq = 1, .norm = 10 }} },
        .{ .id = "blue", .data = "{}", .terms = &.{.{ .term = "blue", .freq = 1, .norm = 10 }} },
        .{ .id = "green", .data = "{}", .terms = &.{.{ .term = "green", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const match: SearchQuery = .{ .match = .{ .field = "title", .text = "red blue red" } };
    const red: SearchQuery = .{ .term = .{ .field = "title", .term = "red" } };
    const blue: SearchQuery = .{ .term = .{ .field = "title", .term = "blue" } };
    const cases = [_]struct { query: SearchQuery, ids: []const u32 }{
        .{ .query = match, .ids = &.{ 0, 1, 2 } },
        .{ .query = .{ .bool_query = .{ .must = &.{ match, red } } }, .ids = &.{ 0, 1 } },
        .{ .query = .{ .bool_query = .{ .must = &.{match}, .must_not = &.{blue} } }, .ids = &.{1} },
        .{ .query = .{ .bool_query = .{ .should = &.{ match, red }, .min_should = 2 } }, .ids = &.{ 0, 1 } },
        .{ .query = .{ .bool_query = .{ .must_not = &.{match} } }, .ids = &.{3} },
    };
    for (cases) |case| {
        var result = try execute(a, writer.snapshot(), .{ .query = case.query, .k = 10, .include_stored = false });
        defer result.deinit();
        try std.testing.expectEqual(case.ids.len, result.hits.len);
        try std.testing.expectEqual(@as(u32, @intCast(case.ids.len)), try countMatches(a, writer.snapshot(), case.query));
        for (case.ids) |id| {
            var found = false;
            for (result.hits) |hit| if (hit.doc_id == id) {
                found = true;
            };
            try std.testing.expect(found);
        }
    }
}

test "logical value mixed conjunction bounds deferred verification before scoring" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithStoredDocs(a, &.{
        .{ .id = "zero", .data = "{}", .terms = &.{.{ .term = "other", .freq = 1, .norm = 10 }} },
        .{ .id = "one", .data = "{}", .terms = &.{.{ .term = "other", .freq = 1, .norm = 10 }} },
        .{ .id = "two", .data = "{}", .terms = &.{.{ .term = "needle", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const Producer = struct {
        probed: usize = 0,
        bounded: bool = true,
        fn produce(raw: *anyopaque, alloc: Allocator, _: u32, count: u32, incoming: ?*const roaring.RoaringBitmap) !roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var result = roaring.RoaringBitmap.init(alloc);
            errdefer result.deinit();
            if (incoming) |candidates| {
                if (self.bounded and candidates.cardinality() > 1) return error.VerificationBudgetExceeded;
                self.probed += candidates.cardinality();
                try result.orWith(candidates);
            } else {
                if (self.bounded) return error.ExpectedIndexedCandidates;
                self.probed += count;
                for (0..count) |doc| try result.add(@intCast(doc));
            }
            return result;
        }
    };
    var state: Producer = .{};
    const deferred: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .producer = .{ .ptr = &state, .produce = Producer.produce } } };
    const logical: SearchQuery = .{ .bool_query = .{ .should = &.{deferred} } };
    const term: SearchQuery = .{ .term = .{ .field = "title", .term = "needle" } };
    const other: SearchQuery = .{ .term = .{ .field = "title", .term = "other" } };
    const missing: SearchQuery = .{ .term = .{ .field = "title", .term = "absent" } };
    const complement: SearchQuery = .{ .bool_query = .{ .must_not = &.{other} } };
    const indexed: SearchQuery = .{ .bool_query = .{ .should = &.{ missing, complement } } };
    var expected = roaring.RoaringBitmap.init(a);
    defer expected.deinit();
    try expected.add(2);
    try expected.add(5);
    const reference_leaf: SearchQuery = .{ .doc_num = .{ .ids = &.{}, .bitmap = &expected } };
    const reference: SearchQuery = .{ .bool_query = .{ .should = &.{reference_leaf} } };
    for ([_]bool{ false, true }) |nested| {
        for ([_]bool{ false, true }) |reverse| {
            for (0..3) |scope| {
                state.probed = 0;
                const bound: SearchQuery = if (nested) .{ .bool_query = .{ .must = &.{ logical, .{ .bool_query = .{ .must = &.{indexed} } } } } } else indexed;
                const reference_bound: SearchQuery = if (nested) .{ .bool_query = .{ .must = &.{ reference, .{ .bool_query = .{ .must = &.{indexed} } } } } } else indexed;
                const clauses = if (reverse) [_]SearchQuery{ bound, logical } else [_]SearchQuery{ logical, bound };
                const oracle = if (reverse) [_]SearchQuery{ reference_bound, reference } else [_]SearchQuery{ reference, reference_bound };
                var req: SearchRequest = .{ .query = .{ .bool_query = .{ .must = &clauses, .should = &.{term}, .min_should = 1, .boost = 1.25 } }, .k = 10, .include_stored = false };
                if (scope != 0) {
                    req.filter_doc_bitmap = &expected;
                    req.filter_doc_nums_positive = true;
                    req.filter_doc_nums = if (scope == 1) &.{ 2, 5 } else &.{};
                    req.exclude_doc_nums = &.{5};
                }
                var result = try execute(a, writer.snapshot(), req);
                defer result.deinit();
                var reference_req = req;
                reference_req.query = .{ .bool_query = .{ .must = &oracle, .should = &.{term}, .min_should = 1, .boost = 1.25 } };
                var before = try execute(a, writer.snapshot(), reference_req);
                defer before.deinit();
                try std.testing.expectEqual(before.total_hits, result.total_hits);
                try std.testing.expectEqual(before.hits.len, result.hits.len);
                try std.testing.expectEqual(@as(usize, if (scope == 0) 2 else if (scope == 1) 1 else 0) * @as(usize, if (nested) 2 else 1), state.probed);
                for (before.hits, result.hits) |want, got| {
                    try std.testing.expectEqual(want.doc_id, got.doc_id);
                    try std.testing.expectApproxEqAbs(want.score, got.score, 0.000001);
                }
            }
        }
    }
    // A term in a separate OR branch establishes no necessary bound.
    state.bounded = false;
    state.probed = 0;
    var union_result = try execute(a, writer.snapshot(), .{ .query = .{ .bool_query = .{ .should = &.{ logical, term } } }, .k = 10, .include_stored = false });
    defer union_result.deinit();
    try std.testing.expectEqual(@as(usize, 6), union_result.hits.len);
    try std.testing.expectEqual(@as(usize, 6), state.probed);
    for ([_]SearchQuery{ .{ .bool_query = .{} }, complement }) |query| {
        var result = try execute(a, writer.snapshot(), .{ .query = query, .k = 10, .include_stored = false });
        defer result.deinit();
        try std.testing.expectEqual(result.total_hits, try countMatches(a, writer.snapshot(), query));
    }
}
