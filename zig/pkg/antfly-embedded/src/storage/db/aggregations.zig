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
const stable_sort = @import("../../common/stable_sort.zig");
const antfly_json = @import("antfly-json");
const storage_engine = @import("../engine_selection.zig");
const Allocator = std.mem.Allocator;
pub const contract = @import("aggregations_contract.zig");
const types = @import("types.zig");
const index_manager_mod = @import("catalog/index_manager.zig");
const derived_types = @import("derived/derived_types.zig");
const docstore_mod = @import("../docstore.zig");
const algebraic_mod = @import("algebraic/mod.zig");
const analysis_mod = @import("../../search/analysis.zig");
const introducer_mod = @import("../../introducer.zig");
const search_agg_mod = @import("../../search/aggregation.zig");
const search_mod = @import("../../search/search.zig");
const distributed_stats_mod = @import("../../search/distributed_stats.zig");
const background_text_stats = @import("background_text_stats.zig");
const geo_mod = @import("../../search/geo.zig");
const regex_mod = @import("../../search/regex.zig");
const doc_identity = @import("doc_identity.zig");
const doc_set = @import("doc_set.zig");
const roaring = @import("../../encoding/roaring.zig");

pub const max_aggregation_source_hits = contract.max_aggregation_source_hits;
const max_significant_terms_candidates: usize = 4096;
const min_significant_terms_candidates: usize = 256;
const significant_terms_candidate_multiplier: usize = 8;
const max_significant_terms_memberships: usize = 1_000_000;

pub const NumericRangeRequest = contract.NumericRangeRequest;
pub const DateRangeRequest = contract.DateRangeRequest;
pub const DistanceRangeRequest = contract.DistanceRangeRequest;
pub const CardinalityMode = contract.CardinalityMode;
pub const SearchAggregationRequest = contract.SearchAggregationRequest;
pub const BackgroundQuery = contract.BackgroundQuery;
pub const SearchAggregationBucket = contract.SearchAggregationBucket;
pub const SearchAggregationResult = contract.SearchAggregationResult;

pub const DistributedBackgroundTextStats = background_text_stats.DistributedBackgroundTextStats;

pub fn deinitDistributedBackgroundTextStats(
    alloc: Allocator,
    items: []const DistributedBackgroundTextStats,
) void {
    background_text_stats.deinitAll(alloc, items);
}

pub fn deinitResults(alloc: Allocator, results: []SearchAggregationResult) void {
    for (results) |*result| result.deinit(alloc);
    if (results.len > 0) alloc.free(results);
}

pub fn cloneSearchAggregationResultLabelsDeep(alloc: Allocator, result: *SearchAggregationResult) !void {
    if (!result.owns_labels) {
        result.name = try alloc.dupe(u8, result.name);
        errdefer alloc.free(result.name);
        result.field = try alloc.dupe(u8, result.field);
        errdefer alloc.free(result.field);
        result.type = try alloc.dupe(u8, result.type);
        result.owns_labels = true;
    }
    for (result.buckets) |*bucket| {
        for (bucket.aggregations) |*child| {
            try cloneSearchAggregationResultLabelsDeep(alloc, child);
        }
    }
}

pub const containsDateHistogram = contract.containsDateHistogram;

/// A borrowed domain. Each participant has its own ordinal space.
pub const StatementText = struct {
    snapshot: *const @import("../../index.zig").IndexSnapshot,
    scope: ?*const doc_set.ResolvedDocFilter = null,
    analysis: ?*const introducer_mod.TextAnalysisConfig = null,

    const Control = @import("../../search/query.zig").ExecutionControl;
    fn backgroundBitmap(domain: StatementText, alloc: Allocator, background_query: BackgroundQuery, background_analyzer: ?*const analysis_mod.Analyzer, control: Control) !roaring.RoaringBitmap {
        try control.check();
        const snap = domain.snapshot;
        var background_docs = try executeBackgroundQueryBitmap(
            alloc,
            snap,
            background_query,
            background_analyzer,
        );
        errdefer background_docs.deinit();
        if (domain.scope) |scope| {
            if (scope.hasLegacy() or scope.include == .doc_keys or scope.exclude == .doc_keys)
                return error.UnsupportedAggregation;
            const Membership = struct {
                filter: *const doc_set.ResolvedDocFilter,
                pub fn contains(self: @This(), ordinal: u32) bool {
                    return self.filter.include.containsOrdinal(ordinal) and !self.filter.exclude.containsOrdinal(ordinal);
                }
            };
            var visible = try snap.tryDocNumBitmapForOrdinalMembershipWithCoverageAlloc(alloc, Membership{ .filter = scope }, control, true) orelse return error.UnsupportedAggregation;
            defer visible.deinit();
            background_docs.andWith(&visible);
        }
        return background_docs;
    }

    /// Only counts leave this owner. Use the same visibility bitmap
    /// as the in-process significant terms reduction.
    pub fn countBackground(domain: StatementText, alloc: Allocator, request: contract.BackgroundCandidates, control: Control) !contract.BackgroundCounts {
        try request.validate();
        const analyzer = switch (request.query) {
            .match => |match| try analyzerForConfig(domain.analysis, match.field),
            else => null,
        };
        var visible = try domain.backgroundBitmap(alloc, request.query, analyzer, control);
        defer visible.deinit();
        const counts = try alloc.alloc(u32, request.terms.len);
        errdefer alloc.free(counts);
        for (request.terms, counts) |term, *count| {
            try control.check();
            count.* = std.math.cast(u32, try domain.snapshot.countFilterIntersection(alloc, .{ .term = .{ .field = request.field, .term = term } }, &visible)) orelse return error.QueryCandidateBudgetExceeded;
        }
        try control.check();
        return .{ .documents = std.math.cast(u32, visible.cardinality()) orelse return error.QueryCandidateBudgetExceeded, .frequencies = counts };
    }
};

pub const Context = struct {
    histogram_output_budget: ?*contract.HistogramOutputBudget = null,
    /// Scoped to one histogram; nested histograms establish their own reservation.
    histogram_budget_reserved: ?*bool = null,
    temporal_materializations_exact: bool = false,
    /// Borrowed through the last materialized expression in this statement.
    statement_txn: ?*docstore_mod.DocStore.Txn = null,
    temporal_changes: ?[]const algebraic_mod.index.TemporalChange = null,
    temporal_scan_budget: ?*algebraic_mod.index.TemporalScanBudget = null,
    control: @import("../../search/query.zig").ExecutionControl = .{},
    index_manager: ?*index_manager_mod.IndexManager = null,
    doc_store: ?*docstore_mod.DocStore = null,
    full_text_index_name: ?[]const u8 = null,
    /// Borrowed from the ranked statement through the final nested bucket.
    statement_texts: []const StatementText = &.{},
    algebraic_index_name: ?[]const u8 = null,
    algebraic_scope: AlgebraicScope = .disabled,
    algebraic_available: bool = false,
    algebraic_constraints: []const FixedConstraint = &.{},
    identity_read_generation: ?u64 = null,
    /// Owned by the caller for the duration of aggregation computation. This is
    /// used by distributed/serverless coordinators that do not have a live DB
    /// index manager from which to acquire a generation-pinned text lease.
    text_analysis: ?*const introducer_mod.TextAnalysisConfig = null,
    distributed_text_stats: []const distributed_stats_mod.TextFieldStats = &.{},
    statement_background: bool = false,
    distributed_background_text_stats: []const DistributedBackgroundTextStats = &.{},
};

pub const AlgebraicScope = enum {
    disabled,
    root,
};

pub const FixedConstraint = algebraic_mod.ir.Constraint;

const TermsBucketAccum = struct {
    key: []u8,
    count: i64,
    child_folds: []AlgebraicMetricFold,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.key);
        for (self.child_folds) |*fold| fold.deinit(alloc);
        if (self.child_folds.len > 0) alloc.free(self.child_folds);
        self.* = undefined;
    }
};

const CompositeTermsCandidate = struct {
    key_json: []u8,
    bucket: *TermsBucketAccum,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.key_json);
        self.* = undefined;
    }
};

const TermsCardinalityBucketAccum = struct {
    key: []u8,
    count: i64,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.key);
        self.* = undefined;
    }
};

const DateBucketAccum = struct {
    bucket_start: []u8,
    count: i64,
    child_folds: []AlgebraicMetricFold,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.bucket_start);
        for (self.child_folds) |*fold| fold.deinit(alloc);
        if (self.child_folds.len > 0) alloc.free(self.child_folds);
        self.* = undefined;
    }
};

const HistogramBucketAccum = struct {
    bucket_index: i64,
    count: i64,
    child_folds: []AlgebraicMetricFold,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        for (self.child_folds) |*fold| fold.deinit(alloc);
        if (self.child_folds.len > 0) alloc.free(self.child_folds);
        self.* = undefined;
    }
};

pub const supportsStatementRows = contract.supportsStatementRows;
pub const supportsStatementDomain = contract.supportsStatementDomain;

/// Result labels must survive release of the request arena. Keep ownership
/// transfer and cleanup identical for embedded and Lake statements.
pub fn reduceStatementRows(alloc: Allocator, requests: []const SearchAggregationRequest, rows: types.SearchResult, ctx: Context) ![]SearchAggregationResult {
    if (!supportsStatementDomain(requests, ctx.statement_texts.len != 0)) return error.UnsupportedQueryRequest;
    const results = try computeSearchAggregations(alloc, requests, rows, ctx);
    errdefer deinitResults(alloc, results);
    for (results) |*result| {
        try ctx.control.check();
        try cloneSearchAggregationResultLabelsDeep(alloc, result);
    }
    return results;
}

/// Assign slots once in the same preorder used for collecting candidates.
/// Bucket expansion and pipeline splitting copy requests and retain the slot.
fn bindStatementBackground(a: Allocator, requests: []const SearchAggregationRequest, ctx: Context, cursor: *usize) ![]const SearchAggregationRequest {
    if (requests.len == 0) return &.{};
    const bound = try a.dupe(SearchAggregationRequest, requests);
    for (bound) |*node| {
        try ctx.control.check();
        if (std.mem.eql(u8, node.type, "significant_terms")) {
            if (cursor.* >= ctx.distributed_background_text_stats.len) return error.InvalidAggregation;
            const stats = ctx.distributed_background_text_stats[cursor.*];
            if (!std.mem.eql(u8, stats.aggregation_name, node.name) or !std.mem.eql(u8, stats.field, node.field))
                return error.InvalidAggregation;
            node.statement_background_slot = cursor.*;
            cursor.* += 1;
        }
        node.aggregations = try bindStatementBackground(a, node.aggregations, ctx, cursor);
    }
    return bound;
}

pub fn computeSearchAggregations(
    alloc: Allocator,
    requests: []const SearchAggregationRequest,
    result: types.SearchResult,
    ctx: Context,
) anyerror![]SearchAggregationResult {
    if (comptime storage_engine.enabled) return @import("../aggregation_engine.zig").compute(alloc, requests, result, ctx);
    if (result.hits.len > max_aggregation_source_hits) return error.QueryCandidateBudgetExceeded;
    try contract.validateTemporalRequests(requests);
    var budget = contract.HistogramOutputBudget{};
    var controlled = ctx;
    if (controlled.histogram_output_budget == null) controlled.histogram_output_budget = &budget;
    if (ctx.statement_background) {
        var plan = std.heap.ArenaAllocator.init(alloc);
        defer plan.deinit();
        var cursor: usize = 0;
        const bound = try bindStatementBackground(plan.allocator(), requests, controlled, &cursor);
        if (cursor != ctx.distributed_background_text_stats.len) return error.InvalidAggregation;
        return try computeSearchAggregationsAtDepth(alloc, bound, result, controlled, true);
    }
    return try computeSearchAggregationsAtDepth(alloc, requests, result, controlled, true);
}

fn computeSearchAggregationsAtDepth(
    alloc: Allocator,
    requests: []const SearchAggregationRequest,
    result: types.SearchResult,
    ctx: Context,
    allow_algebraic: bool,
) anyerror![]SearchAggregationResult {
    const split = try splitAggregationRequests(alloc, requests);
    defer split.deinit(alloc);

    var primary = try alloc.alloc(SearchAggregationResult, split.primary.len);
    var primary_filled: usize = 0;
    errdefer {
        for (primary[0..primary_filled]) |*agg| agg.deinit(alloc);
        alloc.free(primary);
    }
    for (split.primary, 0..) |request, i| {
        try ctx.control.check();
        primary[i] = try computeSingleAggregation(alloc, request, result.hits, ctx, allow_algebraic);
        primary_filled = i + 1;
    }

    if (split.pipeline.len == 0) return primary;

    const pipeline = try computeRootPipelineAggregations(alloc, split.pipeline, primary);
    errdefer {
        for (pipeline) |*agg| agg.deinit(alloc);
        if (pipeline.len > 0) alloc.free(pipeline);
    }

    var out = try alloc.alloc(SearchAggregationResult, primary.len + pipeline.len);
    errdefer alloc.free(out);
    for (primary, 0..) |agg, i| out[i] = agg;
    for (pipeline, 0..) |agg, i| out[primary.len + i] = agg;
    alloc.free(primary);
    if (pipeline.len > 0) alloc.free(pipeline);
    return out;
}

fn computeSingleAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
    allow_algebraic: bool,
) anyerror!SearchAggregationResult {
    if (!std.mem.eql(u8, request.type, "date_histogram")) return computeSingleAggregationImpl(alloc, request, hits, ctx, allow_algebraic);
    try contract.validateTemporalRequests(&.{request});
    try ctx.control.check();
    var reserved = false;
    var controlled = ctx;
    controlled.histogram_budget_reserved = &reserved;
    var result = try computeSingleAggregationImpl(alloc, request, hits, controlled, allow_algebraic);
    errdefer result.deinit(alloc);
    // Scan and temporal folds reserve and complete their primary extent before
    // pipelines. Never regenerate buckets removed by a pipeline afterward.
    if (!reserved) {
        if (request.min_doc_count == 0) try completeDateHistogram(alloc, request, &result, controlled) else try reserveDateHistogramOutput(request, result.buckets.len, controlled);
    }
    return result;
}

/// Shared presentation fold for scanning and distributed algebraic execution.
pub fn completeDateHistogram(alloc: Allocator, request: SearchAggregationRequest, result: *SearchAggregationResult, ctx: Context) anyerror!void {
    try ctx.control.check();
    try contract.validateTemporalRequests(&.{request});
    if (request.min_doc_count != 0) return;
    const dt = @import("../../datetime.zig");
    var present = try alloc.alloc(i128, result.buckets.len);
    defer alloc.free(present);
    for (result.buckets, 0..) |bucket, i| present[i] = dt.parseRfc3339ToSignedNs(std.mem.trim(u8, bucket.key_json, "\"")) orelse return error.InvalidAggregation;
    stable_sort.sort(i128, present, {}, std.sort.asc(i128));
    const keys = try dateHistogramExtentKeysAlloc(alloc, request, present, ctx);
    defer alloc.free(keys);
    var buckets: std.ArrayList(SearchAggregationBucket) = .empty;
    errdefer {
        for (buckets.items) |*bucket| bucket.deinit(alloc);
        buckets.deinit(alloc);
    }
    var existing = std.AutoHashMap(i128, usize).init(alloc);
    defer existing.deinit();
    for (result.buckets, 0..) |bucket, i| {
        const key = std.mem.trim(u8, bucket.key_json, "\"");
        if (dt.parseRfc3339ToSignedNs(key)) |ns| try existing.put(ns, i);
    }
    for (keys) |key| {
        try ctx.control.check();
        const formatted = try formatRfc3339Bucket(alloc, key);
        defer alloc.free(formatted);
        const key_json = try std.json.Stringify.valueAlloc(alloc, formatted, .{});
        const found = existing.get(key);
        if (found) |i| {
            alloc.free(key_json);
            if (result.buckets[i].count == 0 and result.buckets[i].aggregations.len == 0 and request.aggregations.len > 0) {
                result.buckets[i].aggregations = try computeSearchAggregationsAtDepth(alloc, request.aggregations, .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 }, ctx, false);
            }
            try buckets.append(alloc, result.buckets[i]);
            result.buckets[i] = .{ .key_json = "", .count = 0 };
        } else {
            errdefer alloc.free(key_json);
            const nested = try computeSearchAggregationsAtDepth(alloc, request.aggregations, .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 }, ctx, false);
            errdefer {
                for (nested) |*child| child.deinit(alloc);
                alloc.free(nested);
            }
            try buckets.append(alloc, .{ .key_json = key_json, .count = 0, .aggregations = nested });
        }
    }
    for (result.buckets) |*bucket| if (bucket.key_json.len > 0) {
        try buckets.append(alloc, bucket.*);
        bucket.* = .{ .key_json = "", .count = 0 };
    };
    if (buckets.items.len > 10000) return error.QueryCandidateBudgetExceeded;
    stable_sort.sort(SearchAggregationBucket, buckets.items, {}, struct {
        fn lessThan(_: void, left: SearchAggregationBucket, right: SearchAggregationBucket) bool {
            const left_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(std.mem.trim(u8, left.key_json, "\"")).?;
            const right_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(std.mem.trim(u8, right.key_json, "\"")).?;
            return left_ns < right_ns;
        }
    }.lessThan);
    const completed = try buckets.toOwnedSlice(alloc);
    if (result.buckets.len > 0) alloc.free(result.buckets);
    result.buckets = completed;
}

fn reserveDateHistogramOutput(request: SearchAggregationRequest, buckets: usize, ctx: Context) !void {
    try ctx.control.check();
    if (ctx.histogram_budget_reserved) |reserved| if (reserved.*) return;
    var local = contract.HistogramOutputBudget{};
    try (ctx.histogram_output_budget orelse &local).charge(buckets, request.aggregations.len);
    if (ctx.histogram_budget_reserved) |reserved| reserved.* = true;
}

/// Legacy executors enumerate keys before constructing metric results. Reserve
/// the final extent here, including explicit bounds, and complete it before pipelines.
fn reserveLegacyHistogramOutput(a: Allocator, request: SearchAggregationRequest, keys: []const i128, ctx: Context) !void {
    if (request.min_doc_count != 0) return reserveDateHistogramOutput(request, keys.len, ctx);
    const extent = try dateHistogramExtentKeysAlloc(a, request, keys, ctx);
    a.free(extent);
}

fn completeLegacyHistogramBuckets(a: Allocator, request: SearchAggregationRequest, primary: []const SearchAggregationRequest, buckets: *[]SearchAggregationBucket, ctx: Context) !void {
    if (request.min_doc_count != 0) return;
    var result: SearchAggregationResult = .{ .name = request.name, .field = request.field, .type = request.type, .buckets = buckets.* };
    errdefer buckets.* = result.buckets;
    var reserved = true; // reserveLegacyHistogramOutput already charged this extent.
    var controlled = ctx;
    controlled.histogram_budget_reserved = &reserved;
    var presentation = request;
    presentation.aggregations = primary;
    try completeDateHistogram(a, presentation, &result, controlled);
    buckets.* = result.buckets;
}

/// Reserve the complete presentation extent before constructing metric results.
/// Explicit bounds extend populated buckets; they never filter observations.
fn dateHistogramExtentKeysAlloc(a: Allocator, request: SearchAggregationRequest, present: []const i128, ctx: Context) ![]i128 {
    try ctx.control.check();
    if (request.min_doc_count != 0) {
        try reserveDateHistogramOutput(request, present.len, ctx);
        return a.dupe(i128, present);
    }
    const interval = try parseDateInterval(request);
    var first: ?i128 = if (present.len > 0) present[0] else null;
    var last: ?i128 = if (present.len > 0) present[present.len - 1] else null;
    if (request.date_bounds_start.len > 0) {
        const dt = @import("../../datetime.zig");
        const lo = try search_agg_mod.truncateSignedToInterval(dt.parseRfc3339ToSignedNs(request.date_bounds_start).?, interval);
        const hi = try search_agg_mod.truncateSignedToInterval(dt.parseRfc3339ToSignedNs(request.date_bounds_end).? - 1, interval);
        first = if (first) |value| @min(value, lo) else lo;
        last = if (last) |value| @max(value, hi) else hi;
    }
    const keys = if (first) |lo| try fillDateHistogramBucketKeys(a, lo, last.?, interval) else try a.alloc(i128, 0);
    errdefer a.free(keys);
    try reserveDateHistogramOutput(request, keys.len, ctx);
    return keys;
}

fn computeSingleAggregationImpl(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
    allow_algebraic: bool,
) anyerror!SearchAggregationResult {
    if (allow_algebraic) {
        // Source-value aggregation semantics stay logical. Resolve a compatible
        // typed/keyword representation only for the indexed execution attempt;
        // a declined plan retains the original source path for fallback.
        var indexed_request = request;
        var owned_field: ?[]u8 = null;
        defer if (owned_field) |field| alloc.free(field);
        if (ctx.index_manager) |manager| if (manager.textIndexEntry(ctx.full_text_index_name)) |entry| {
            entry.lockAnalysisShared();
            defer entry.unlockAnalysisShared();
            if (entry.runtime_schema) |schema| if (@import("../schema.zig").resolveLogicalDocValues(schema, request.field)) |resolved| {
                if (!std.mem.eql(u8, resolved.field, request.field)) {
                    owned_field = try alloc.dupe(u8, resolved.field);
                    indexed_request.field = owned_field.?;
                }
            };
        };
        if (try computeAlgebraicAggregation(alloc, indexed_request, ctx)) |aggregation| {
            var logical_result = aggregation;
            if (logical_result.owns_labels) {
                const logical_field = alloc.dupe(u8, request.field) catch |err| {
                    logical_result.deinit(alloc);
                    return err;
                };
                alloc.free(logical_result.field);
                logical_result.field = logical_field;
            } else logical_result.field = request.field;
            return logical_result;
        }
    }
    if (std.mem.eql(u8, request.type, "count")) {
        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = try std.fmt.allocPrint(alloc, "{d}", .{hits.len}),
        };
    }
    if (std.mem.eql(u8, request.type, "sum")) return try computeNumericMetricAggregation(alloc, request, hits, .sum);
    if (std.mem.eql(u8, request.type, "min")) return try computeNumericMetricAggregation(alloc, request, hits, .min);
    if (std.mem.eql(u8, request.type, "max")) return try computeNumericMetricAggregation(alloc, request, hits, .max);
    if (std.mem.eql(u8, request.type, "avg")) return try computeNumericMetricAggregation(alloc, request, hits, .avg);
    if (std.mem.eql(u8, request.type, "stats")) return try computeNumericMetricAggregation(alloc, request, hits, .stats);
    if (std.mem.eql(u8, request.type, "sumsquares")) return try computeNumericMetricAggregation(alloc, request, hits, .sumsquares);
    if (std.mem.eql(u8, request.type, "cardinality")) return try computeCardinalityAggregation(alloc, request, hits);
    if (std.mem.eql(u8, request.type, "terms")) return try computeTermsAggregation(alloc, request, hits, ctx);
    if (std.mem.eql(u8, request.type, "significant_terms")) return try computeSignificantTermsAggregation(alloc, request, hits, ctx);
    if (std.mem.eql(u8, request.type, "histogram")) return try computeHistogramAggregation(alloc, request, hits, ctx);
    if (std.mem.eql(u8, request.type, "date_histogram")) return try computeDateHistogramAggregation(alloc, request, hits, ctx);
    if (std.mem.eql(u8, request.type, "geohash_grid")) return try computeGeohashGridAggregation(alloc, request, hits, ctx);
    if (std.mem.eql(u8, request.type, "range") or std.mem.eql(u8, request.type, "date_range") or std.mem.eql(u8, request.type, "geo_distance")) return try computeRangeAggregation(alloc, request, hits, ctx);
    if (isPipelineAggregation(request.type)) return error.UnsupportedAggregation;
    return error.UnsupportedAggregation;
}

// Renders a cardinality aggregation result. Every cardinality result is
// self-describing: `approximate` says whether it came from a HyperLogLog sketch,
// and approximate results also carry `relative_error` (the sketch's standard
// error, derived from its precision) so clients can reason about the error
// budget. Exact results report approximate:false and omit relative_error.
fn cardinalityResultJsonAlloc(alloc: Allocator, value: anytype, relative_error: ?f64) ![]u8 {
    if (relative_error) |err| {
        return try std.fmt.allocPrint(alloc, "{{\"value\":{d},\"approximate\":true,\"relative_error\":{d}}}", .{ value, err });
    }
    return try std.fmt.allocPrint(alloc, "{{\"value\":{d},\"approximate\":false}}", .{value});
}

fn computeAlgebraicAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    ctx: Context,
) !?SearchAggregationResult {
    if (ctx.algebraic_scope != .root) return null;
    if (!ctx.algebraic_available) return null;
    const manager = ctx.index_manager orelse return null;
    const store = ctx.doc_store orelse return null;
    const entry = resolveAlgebraicIndex(manager, ctx.algebraic_index_name) orelse return null;
    const index = entry.index;
    if (index.hasErrors()) {
        index.recordPlannerFallback("index_errors", null, null);
        return null;
    }
    if (!index.plannerLifecycleReady()) {
        index.recordPlannerFallback("schema_lifecycle_not_ready", null, null);
        return null;
    }
    if (std.mem.eql(u8, request.type, "stats")) {
        const maybe_result = computeAlgebraicStatsAggregation(alloc, index, store, request, ctx.algebraic_constraints, ctx.identity_read_generation) catch |err| switch (err) {
            error.AlgebraicPlannerScanTooLarge => {
                index.recordPlannerFallback("stats_rollup_too_many_rows", null, null);
                return null;
            },
            else => return err,
        };
        if (maybe_result) |result| {
            index.recordPlannerSelected(null, null);
            return result;
        }
        index.recordPlannerFallback("stats_unsupported", null, null);
        return null;
    }

    if (std.mem.eql(u8, request.type, "cardinality")) {
        // Record the shape so a recurring root cardinality can adaptively promote
        // a sketch (no-op unless adaptive.lazy_materialization is enabled). Skip
        // when constrained/MVCC, matching what the read gate can actually serve.
        if (request.cardinality_mode != .exact and ctx.algebraic_constraints.len == 0 and ctx.identity_read_generation == null) {
            index.observeCardinalityForAdaptive(store, null, request.field);
        }
        // A cardinality(field) carrying a join is a distinct-count over matched
        // join pairs, computed by folding a singleton HLL sketch per pair. It
        // must never fall through to a join-free count (over all docs or the flat
        // hits) — that answers a different question. So when the fold can't serve
        // it (not provably distributive, or a guaranteed fanout blowup), this is
        // an explicit error, not a silently-wrong number.
        if (request.algebraic_join != null) {
            if (request.cardinality_mode != .exact) {
                if (try algebraicDerivedJoinCardinalityAlloc(index, store, request, ctx)) |estimate| {
                    index.recordPlannerSelected(null, estimate);
                    const rel_err = algebraic_mod.hll.relativeErrorForPrecision(algebraic_mod.hll.default_precision);
                    return .{
                        .name = request.name,
                        .field = request.field,
                        .type = request.type,
                        .value_json = try cardinalityResultJsonAlloc(alloc, estimate, rel_err),
                    };
                }
            }
            index.recordPlannerFallback("cardinality_join_unsupported", null, null);
            return error.UnsupportedAggregation;
        }
        // `exact` never consults a sketch; `auto`/`approximate` try one first.
        if (request.cardinality_mode != .exact) {
            const approximate_estimate = index.approxCardinalityTotalForFieldAlloc(
                store,
                request.field,
                ctx.algebraic_constraints,
                ctx.identity_read_generation,
            ) catch |err| switch (err) {
                error.CorruptHllMaterialization => blk: {
                    index.recordPlannerFallback("hll_materialization_corrupt", null, null);
                    if (request.cardinality_mode == .approximate) return err;
                    break :blk null;
                },
                else => return err,
            };
            if (approximate_estimate) |estimate| {
                index.recordPlannerSelected(null, estimate);
                const rel_err = try index.hllRelativeErrorForField(store, null, request.field, ctx.algebraic_constraints, ctx.identity_read_generation);
                return .{
                    .name = request.name,
                    .field = request.field,
                    .type = request.type,
                    .value_json = try cardinalityResultJsonAlloc(alloc, estimate, rel_err),
                };
            }
            // `approximate` requires a sketch; with none it is an explicit error
            // rather than a silent O(n) exact scan the caller did not ask for.
            if (request.cardinality_mode == .approximate) {
                index.recordPlannerFallback("approximate_cardinality_unavailable", null, null);
                return error.UnsupportedAggregation;
            }
        }
        const count = (try index.exactCardinalityForFieldAtGenerationAlloc(store, request.field, ctx.algebraic_constraints, ctx.identity_read_generation)) orelse {
            index.recordPlannerFallback("cardinality_unsupported", null, null);
            return null;
        };
        index.recordPlannerSelected(null, count);
        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = try cardinalityResultJsonAlloc(alloc, count, null),
        };
    }

    if (try computeTemporalMaterializedAggregation(alloc, index, store, request, ctx.algebraic_constraints, ctx)) |temporal| return temporal;
    if (request.exclude_null) return null;
    // Older algebraic plans understand equality constraints only. A typed
    // source range must never be reinterpreted as a scalar constraint.
    for (ctx.algebraic_constraints) |constraint| if (constraint.time_range != null) return null;
    if (std.mem.eql(u8, request.type, "date_histogram") and request.date_bounds_start.len > 0) return null;

    if (isAlgebraicMetricType(request.type)) {
        const op = algebraic_mod.algebra.Op.parse(request.type) orelse return null;
        if (ctx.identity_read_generation != null and request.algebraic_join == null) {
            if (op != .count and index.resolveMeasureField(request.field) == null) return null;
            const doc_ids = (try algebraicMetricCandidateDocIdsAtGenerationAlloc(index, store, ctx.algebraic_constraints, ctx.identity_read_generation)) orelse return null;
            defer index.freeDocIds(doc_ids);
            const raw = try index.rawMetricForDocIdsAlloc(store, op, request.field, doc_ids);
            defer if (raw) |bytes| index.alloc.free(bytes);
            index.recordPlannerSelected(null, null);
            return .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = try algebraicMetricValueJsonAlloc(alloc, op, raw),
            };
        }
        const query = algebraic_mod.ir.Query{
            .kind = .metric,
            .aggregation_name = request.name,
            .constraints = ctx.algebraic_constraints,
            .metric = .{ .name = request.name, .op = op, .field = request.field },
            .join = request.algebraic_join,
        };
        const plan_result = algebraic_mod.planner.planMetricQuery(index, query);
        const plan = plan_result.metric orelse {
            if (plan_result.derived_join_fold) |derived| {
                const raw = try algebraicDerivedJoinMetricRawAlloc(index, store, derived, ctx.identity_read_generation);
                defer if (raw) |bytes| index.alloc.free(bytes);
                index.recordPlannerSelected(null, null);
                return .{
                    .name = request.name,
                    .field = request.field,
                    .type = request.type,
                    .value_json = try algebraicMetricValueJsonAlloc(alloc, op, raw),
                };
            }
            if (try adaptiveMetricRawForQueryAlloc(alloc, index, store, query)) |adaptive_raw| {
                var owned_raw = adaptive_raw;
                defer owned_raw.deinit(index.alloc);
                index.recordPlannerSelected(1, null);
                return .{
                    .name = request.name,
                    .field = request.field,
                    .type = request.type,
                    .value_json = try algebraicMetricValueJsonAlloc(alloc, op, owned_raw.raw),
                };
            }
            index.recordPlannerFallback("metric_no_materialization", plan_result.estimated_scan_rows, if (plan_result.estimated_result_buckets) |count| count else null);
            index.recordObservedQueryShapeWithStore(store, query, "metric_no_materialization");
            return null;
        };
        if (try algebraicPlanExceedsScanBudget(index, store, plan, ctx.algebraic_constraints)) {
            index.recordPlannerFallback("metric_rollup_too_many_rows", try algebraicPlanEstimatedRows(index, store, plan, ctx.algebraic_constraints), null);
            index.recordObservedQueryShapeWithStore(store, query, "metric_rollup_too_many_rows");
            return null;
        }
        const raw = try algebraicMetricRawForPlanAlloc(alloc, index, store, plan, ctx.algebraic_constraints);
        defer if (raw) |bytes| alloc.free(bytes);
        index.recordPlannerSelected(try algebraicPlanEstimatedRows(index, store, plan, ctx.algebraic_constraints), null);
        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = try algebraicMetricValueJsonAlloc(alloc, plan.op, raw),
        };
    }

    if (std.mem.eql(u8, request.type, "terms")) {
        const maybe_result = computeAlgebraicTermsAggregation(alloc, index, store, request, ctx.algebraic_constraints, ctx.identity_read_generation) catch |err| switch (err) {
            error.UnsupportedAggregation => {
                try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "terms_unsupported");
                index.recordPlannerFallback("terms_unsupported", null, null);
                return null;
            },
            error.AlgebraicPlannerScanTooLarge => {
                try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "terms_too_many_rows");
                index.recordPlannerFallback("terms_too_many_rows", null, null);
                return null;
            },
            error.AlgebraicResultBucketLimit => {
                try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "terms_too_many_buckets");
                index.recordPlannerFallback("terms_too_many_buckets", null, null);
                return null;
            },
            else => return err,
        };
        if (maybe_result) |result| {
            index.recordPlannerSelected(null, result.buckets.len);
            return result;
        }
        try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "terms_unsupported");
        index.recordPlannerFallback("terms_unsupported", null, null);
        return null;
    }

    if (std.mem.eql(u8, request.type, "date_histogram")) {
        const maybe_result = computeAlgebraicDateHistogramAggregation(alloc, index, store, request, ctx.algebraic_constraints, ctx.identity_read_generation, ctx) catch |err| switch (err) {
            error.UnsupportedAggregation => {
                try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "date_histogram_unsupported");
                index.recordPlannerFallback("date_histogram_unsupported", null, null);
                return null;
            },
            error.AlgebraicPlannerScanTooLarge => {
                try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "date_histogram_too_many_rows");
                index.recordPlannerFallback("date_histogram_too_many_rows", null, null);
                return null;
            },
            error.AlgebraicResultBucketLimit => {
                try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "date_histogram_too_many_buckets");
                index.recordPlannerFallback("date_histogram_too_many_buckets", null, null);
                return null;
            },
            else => return err,
        };
        if (maybe_result) |result| {
            index.recordPlannerSelected(null, result.buckets.len);
            return result;
        }
        try recordAlgebraicBucketObservation(alloc, index, store, request, ctx.algebraic_constraints, "date_histogram_unsupported");
        index.recordPlannerFallback("date_histogram_unsupported", null, null);
        return null;
    }

    if (std.mem.eql(u8, request.type, "histogram")) {
        const maybe_result = computeAlgebraicHistogramAggregation(alloc, index, store, request, ctx.algebraic_constraints, ctx.identity_read_generation) catch |err| switch (err) {
            error.UnsupportedAggregation => {
                index.recordPlannerFallback("histogram_unsupported", null, null);
                return null;
            },
            error.AlgebraicPlannerScanTooLarge => {
                index.recordPlannerFallback("histogram_too_many_rows", null, null);
                return null;
            },
            error.AlgebraicResultBucketLimit => {
                index.recordPlannerFallback("histogram_too_many_buckets", null, null);
                return null;
            },
            else => return err,
        };
        if (maybe_result) |result| {
            index.recordPlannerSelected(null, result.buckets.len);
            return result;
        }
        index.recordPlannerFallback("histogram_unsupported", null, null);
        return null;
    }

    if (std.mem.eql(u8, request.type, "range") or std.mem.eql(u8, request.type, "date_range")) {
        const maybe_result = computeAlgebraicRangeAggregation(alloc, index, store, request, ctx.algebraic_constraints, ctx.identity_read_generation) catch |err| switch (err) {
            error.UnsupportedAggregation => {
                index.recordPlannerFallback("range_unsupported", null, null);
                return null;
            },
            error.AlgebraicPlannerScanTooLarge => {
                index.recordPlannerFallback("range_too_many_rows", null, null);
                return null;
            },
            error.AlgebraicResultBucketLimit => {
                index.recordPlannerFallback("range_too_many_buckets", null, null);
                return null;
            },
            else => return err,
        };
        if (maybe_result) |result| {
            index.recordPlannerSelected(null, result.buckets.len);
            return result;
        }
        index.recordPlannerFallback("range_unsupported", null, null);
        return null;
    }

    index.recordPlannerFallback("unsupported_type", null, null);
    return null;
}

fn resolveAlgebraicIndex(manager: *index_manager_mod.IndexManager, preferred_name: ?[]const u8) ?*index_manager_mod.IndexManager.AlgebraicIndex {
    return manager.servingAlgebraicIndex(preferred_name);
}

pub const TemporalSelection = union(enum) {
    ready: *index_manager_mod.IndexManager.AlgebraicIndex,
    decline: @import("../../api/query_execution_contract.zig").TemporalDecline,
};

/// Call under the statement capture fence or query lease. A catalog entry
/// under repair is useful for diagnostics, but its unpublished namespace must
/// never escape to the planner. A retained serving generation remains usable.
pub fn selectTemporalAlgebraicIndex(
    manager: *index_manager_mod.IndexManager,
    preferred_name: ?[]const u8,
) TemporalSelection {
    manager.catalog_mutex.lockShared();
    defer manager.catalog_mutex.unlockShared();
    return selectTemporalAlgebraicIndexAssumeCatalog(manager, preferred_name);
}

pub fn selectTemporalAlgebraicIndexAssumeCatalog(
    manager: *index_manager_mod.IndexManager,
    preferred_name: ?[]const u8,
) TemporalSelection {
    const missing: TemporalSelection = .{ .decline = .scan_missing_temporal_index };
    const entry = manager.algebraicIndex(preferred_name) orelse blk: {
        // A captured retrieval name is not an aggregate-index hint. Reuse a
        // unique aggregate index only for an ordinary full-primary projection.
        const name = preferred_name orelse return missing;
        const text = manager.textIndexEntry(name) orelse return missing;
        if (text.isPrivacyProjection() or !text.coversPrimaryDocuments()) return missing;
        break :blk manager.algebraicIndex(null) orelse return missing;
    };
    if (manager.repairUnavailableAssumeCatalog(entry.config.name)) return .{ .decline = .scan_temporal_index_not_ready };
    return .{ .ready = entry };
}

pub fn resolveTemporalAlgebraicIndex(
    manager: *index_manager_mod.IndexManager,
    preferred_name: ?[]const u8,
) ?*index_manager_mod.IndexManager.AlgebraicIndex {
    return switch (selectTemporalAlgebraicIndex(manager, preferred_name)) {
        .ready => |entry| entry,
        .decline => null,
    };
}

fn isAlgebraicMetricType(agg_type: []const u8) bool {
    return std.mem.eql(u8, agg_type, "count") or
        std.mem.eql(u8, agg_type, "sum") or
        std.mem.eql(u8, agg_type, "sumsquares") or
        std.mem.eql(u8, agg_type, "avg") or
        std.mem.eql(u8, agg_type, "min") or
        std.mem.eql(u8, agg_type, "max");
}

fn isAlgebraicFoldMetricType(agg_type: []const u8) bool {
    return isAlgebraicMetricType(agg_type) or std.mem.eql(u8, agg_type, "stats");
}

fn isAlgebraicDocIdMetricType(agg_type: []const u8) bool {
    return isAlgebraicFoldMetricType(agg_type) or std.mem.eql(u8, agg_type, "cardinality");
}

const adaptive_tensor_fragments = [_]algebraic_mod.ir.TensorFragment{ .slice, .reduce, .merge };
const adaptive_scalar_output_dims = [_]algebraic_mod.ir.Dimension{.scalar};
const adaptive_bucket_scalar_output_dims = [_]algebraic_mod.ir.Dimension{ .bucket, .scalar };
const adaptive_time_bucket_scalar_output_dims = [_]algebraic_mod.ir.Dimension{ .time, .bucket, .scalar };
const adaptive_count_laws = [_]algebraic_mod.law.Id{.count};
const adaptive_sum_laws = [_]algebraic_mod.law.Id{.sum};
const adaptive_sumsquares_laws = [_]algebraic_mod.law.Id{.sumsquares};
const adaptive_avg_laws = [_]algebraic_mod.law.Id{.avg};
const adaptive_min_laws = [_]algebraic_mod.law.Id{.min};
const adaptive_max_laws = [_]algebraic_mod.law.Id{.max};

fn adaptiveTensorLawIds(op: algebraic_mod.algebra.Op) []const algebraic_mod.law.Id {
    return switch (op) {
        .count => &adaptive_count_laws,
        .sum => &adaptive_sum_laws,
        .sumsquares => &adaptive_sumsquares_laws,
        .avg => &adaptive_avg_laws,
        .min => &adaptive_min_laws,
        .max => &adaptive_max_laws,
    };
}

fn adaptiveTensorOutputDims(kind: algebraic_mod.ir.QueryKind, has_bucket_axis: bool, has_time_axis: bool) []const algebraic_mod.ir.Dimension {
    if (kind == .date_histogram or has_time_axis) return &adaptive_time_bucket_scalar_output_dims;
    if (kind == .terms or has_bucket_axis) return &adaptive_bucket_scalar_output_dims;
    return &adaptive_scalar_output_dims;
}

fn proveAdaptiveTensorRead(
    materialization_id: []const u8,
    op: algebraic_mod.algebra.Op,
    output_dims: []const algebraic_mod.ir.Dimension,
) bool {
    const path = algebraic_mod.ir.PhysicalAccessPath{
        .owner = materialization_id,
        .layout = .materialized_tensor,
        .fragments = &adaptive_tensor_fragments,
        .output_dims = output_dims,
        .law_ids = adaptiveTensorLawIds(op),
    };
    return algebraic_mod.ir.accessPathCanSatisfy(path, .{
        .fragment = .reduce,
        .layout = .materialized_tensor,
        .output_dims = output_dims,
        .owner = materialization_id,
        .law_id = algebraic_mod.law.fromOp(op),
    }).safe();
}

const AlgebraicNumericRangeFilter = struct {
    numeric_range: Range = .{},

    const Range = struct {
        field: []const u8 = "",
        min: ?f64 = null,
        max: ?f64 = null,
        inclusive_min: bool = true,
        inclusive_max: bool = false,
    };
};

const AlgebraicDateRangeFilter = struct {
    date_range: Range = .{},

    const Range = struct {
        field: []const u8 = "",
        start_ns: ?i128 = null,
        end_ns: ?i128 = null,
        inclusive_start: bool = true,
        inclusive_end: bool = false,
    };
};

fn algebraicNumericRangeFilterJsonAlloc(alloc: Allocator, field: []const u8, range_spec: NumericRangeRequest) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, AlgebraicNumericRangeFilter{
        .numeric_range = .{
            .field = field,
            .min = range_spec.start,
            .max = range_spec.end,
        },
    }, .{ .emit_null_optional_fields = false });
}

fn algebraicDateRangeFilterJsonAlloc(alloc: Allocator, field: []const u8, range_spec: DateRangeRequest) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, AlgebraicDateRangeFilter{
        .date_range = .{
            .field = field,
            .start_ns = if (range_spec.start) |start| try parseRfc3339ToSignedNs(start) else null,
            .end_ns = if (range_spec.end) |end| try parseRfc3339ToSignedNs(end) else null,
        },
    }, .{ .emit_null_optional_fields = false });
}

fn algebraicCandidateCountWithConstraints(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    doc_ids: []const []const u8,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !i64 {
    if (constraints.len == 0) {
        if (try algebraicLiveFilteredDocIdsAlloc(index, store, doc_ids, generation)) |filtered| {
            defer index.freeDocIds(filtered);
            return @intCast(filtered.len);
        }
        return @intCast(doc_ids.len);
    }
    if (try index.resolvedDocSetForConstraintsAtGenerationAlloc(store, constraints, generation)) |resolved_constraints| {
        var constraints_set = resolved_constraints;
        defer constraints_set.deinit(index.alloc);
        if (try algebraicCandidateCountWithResolvedSet(index, store, doc_ids, &constraints_set)) |count| return count;
    }
    const constraint_ids = try index.docIdsForConstraintsAlloc(store, constraints);
    defer index.freeDocIds(constraint_ids);
    var count: i64 = 0;
    for (doc_ids) |doc_id| {
        if (aggregationContainsDocId(constraint_ids, doc_id)) count += 1;
    }
    return count;
}

fn aggregationContainsDocId(doc_ids: []const []const u8, needle: []const u8) bool {
    for (doc_ids) |doc_id| {
        if (std.mem.eql(u8, doc_id, needle)) return true;
    }
    return false;
}

fn appendUniqueDocIdRef(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged([]const u8),
    doc_id: []const u8,
) !void {
    for (out.items) |existing| {
        if (std.mem.eql(u8, existing, doc_id)) return;
    }
    try out.append(alloc, doc_id);
}

fn algebraicCandidateCountWithResolvedSet(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    doc_ids: []const []const u8,
    resolved_constraints: *const doc_set.ResolvedDocSet,
) !?i64 {
    switch (resolved_constraints.*) {
        .all => return @intCast(doc_ids.len),
        .none => return 0,
        .doc_keys => |keys| {
            var count: i64 = 0;
            for (doc_ids) |doc_id| {
                if (aggregationContainsDocId(keys, doc_id)) count += 1;
            }
            return count;
        },
        .ordinals, .ordinal_bitmap => {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            var count: i64 = 0;
            for (doc_ids) |doc_id| {
                const ordinal = (try doc_identity.lookupOrdinalTxn(index.alloc, &txn, doc_id)) orelse return null;
                if (resolved_constraints.containsOrdinal(ordinal)) count += 1;
            }
            return count;
        },
    }
}

fn algebraicConstrainedDocIdsAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    doc_ids: []const []const u8,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?[][]u8 {
    if (constraints.len == 0) return try algebraicLiveFilteredDocIdsAlloc(index, store, doc_ids, generation);
    if (try index.resolvedDocSetForConstraintsAtGenerationAlloc(store, constraints, generation)) |resolved_constraints| {
        var constraints_set = resolved_constraints;
        defer constraints_set.deinit(index.alloc);
        if (try algebraicDocIdsFilteredByResolvedSetAlloc(index, store, doc_ids, &constraints_set)) |filtered| return filtered;
    }
    const constraint_ids = try index.docIdsForConstraintsAlloc(store, constraints);
    defer index.freeDocIds(constraint_ids);
    var out = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (out.items) |doc_id| index.alloc.free(doc_id);
        out.deinit(index.alloc);
    }
    for (doc_ids) |doc_id| {
        if (!aggregationContainsDocId(constraint_ids, doc_id)) continue;
        try out.append(index.alloc, try index.alloc.dupe(u8, doc_id));
    }
    const owned = try out.toOwnedSlice(index.alloc);
    out = .empty;
    errdefer index.freeDocIds(owned);
    if (try algebraicLiveFilteredDocIdsAlloc(index, store, owned, generation)) |filtered| {
        index.freeDocIds(owned);
        return filtered;
    }
    return owned;
}

fn algebraicLiveFilteredDocIdsAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    doc_ids: []const []const u8,
    generation: ?u64,
) !?[][]u8 {
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    var resolved = try doc_identity.resolvedDocSetForIdsAtGenerationTxn(index.alloc, &txn, doc_ids, generation);
    defer resolved.deinit(index.alloc);

    const estimated = resolved.estimatedCardinality() orelse return null;
    if (estimated == doc_ids.len) return null;
    return try algebraicDocIdsFilteredByResolvedSetAlloc(index, store, doc_ids, &resolved);
}

fn algebraicDocIdsForResolvedSetAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    resolved_set: *const doc_set.ResolvedDocSet,
    generation: ?u64,
) !?[][]u8 {
    var out = std.ArrayListUnmanaged([]u8).empty;
    errdefer index.freeDocIds(out.items);

    var txn = try store.beginReadTxn();
    defer txn.abort();

    switch (resolved_set.*) {
        .all => return null,
        .none => {},
        .doc_keys => |keys| {
            for (keys) |key| try out.append(index.alloc, try index.alloc.dupe(u8, key));
        },
        .ordinals => |ordinals| {
            for (ordinals) |ordinal| {
                if (generation) |at| {
                    const state = (try doc_identity.lookupStateTxn(&txn, ordinal)) orelse return null;
                    if (!state.isVisibleAt(at)) continue;
                }
                const doc_id = (try doc_identity.lookupDocIdTxn(index.alloc, &txn, ordinal)) orelse return null;
                try out.append(index.alloc, doc_id);
            }
        },
        .ordinal_bitmap => |*bitmap| {
            var iter = bitmap.iterator();
            while (iter.next()) |ordinal| {
                if (generation) |at| {
                    const state = (try doc_identity.lookupStateTxn(&txn, ordinal)) orelse return null;
                    if (!state.isVisibleAt(at)) continue;
                }
                const doc_id = (try doc_identity.lookupDocIdTxn(index.alloc, &txn, ordinal)) orelse return null;
                try out.append(index.alloc, doc_id);
            }
        },
    }
    return try out.toOwnedSlice(index.alloc);
}

fn algebraicMetricCandidateDocIdsAtGenerationAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?[][]u8 {
    if (generation == null) return null;

    if (constraints.len > 0) {
        const constraint_ids = try index.docIdsForConstraintsAlloc(store, constraints);
        errdefer index.freeDocIds(constraint_ids);
        if (try algebraicLiveFilteredDocIdsAlloc(index, store, constraint_ids, generation)) |filtered| {
            index.freeDocIds(constraint_ids);
            return filtered;
        }
        return constraint_ids;
    }

    var visible = try doc_identity.visibleDocSetFromStoreAlloc(index.alloc, store, generation);
    defer visible.deinit(index.alloc);
    return try algebraicDocIdsForResolvedSetAlloc(index, store, &visible, generation);
}

fn algebraicDocIdsFilteredByResolvedSetAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    doc_ids: []const []const u8,
    resolved_constraints: *const doc_set.ResolvedDocSet,
) !?[][]u8 {
    var out = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (out.items) |doc_id| index.alloc.free(doc_id);
        out.deinit(index.alloc);
    }

    switch (resolved_constraints.*) {
        .all => {
            for (doc_ids) |doc_id| try out.append(index.alloc, try index.alloc.dupe(u8, doc_id));
        },
        .none => {},
        .doc_keys => |keys| {
            for (doc_ids) |doc_id| {
                if (!aggregationContainsDocId(keys, doc_id)) continue;
                try out.append(index.alloc, try index.alloc.dupe(u8, doc_id));
            }
        },
        .ordinals, .ordinal_bitmap => {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            for (doc_ids) |doc_id| {
                const ordinal = (try doc_identity.lookupOrdinalTxn(index.alloc, &txn, doc_id)) orelse return null;
                if (!resolved_constraints.containsOrdinal(ordinal)) continue;
                try out.append(index.alloc, try index.alloc.dupe(u8, doc_id));
            }
        },
    }
    return try out.toOwnedSlice(index.alloc);
}

fn algebraicDocIdMetricResultsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    requests: []const SearchAggregationRequest,
    doc_ids: []const []const u8,
) ![]SearchAggregationResult {
    var out = try alloc.alloc(SearchAggregationResult, requests.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*result| result.deinit(alloc);
        alloc.free(out);
    }
    for (requests, 0..) |request, i| {
        if (std.mem.eql(u8, request.type, "cardinality")) {
            if (request.cardinality_mode == .approximate) return error.UnsupportedAggregation;
            const value = (try index.exactCardinalityForDocIdsAlloc(store, request.field, doc_ids)) orelse return error.UnsupportedAggregation;
            out[i] = .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = try cardinalityResultJsonAlloc(alloc, value, null),
            };
            filled = i + 1;
            continue;
        }
        if (std.mem.eql(u8, request.type, "stats")) {
            const resolved = index.resolveMeasureField(request.field) orelse return error.UnsupportedAggregation;
            const avg_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .avg, resolved, doc_ids);
            defer if (avg_raw) |bytes| index.alloc.free(bytes);
            const min_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .min, resolved, doc_ids);
            defer if (min_raw) |bytes| index.alloc.free(bytes);
            const max_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .max, resolved, doc_ids);
            defer if (max_raw) |bytes| index.alloc.free(bytes);
            const sum_squares_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .sumsquares, resolved, doc_ids);
            defer if (sum_squares_raw) |bytes| index.alloc.free(bytes);
            out[i] = .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = (try algebraicStatsValueJsonAlloc(alloc, avg_raw, min_raw, max_raw, sum_squares_raw)) orelse return error.UnsupportedAggregation,
            };
            filled = i + 1;
            continue;
        }
        const op = algebraic_mod.algebra.Op.parse(request.type) orelse return error.UnsupportedAggregation;
        const raw = if (op == .count)
            try index.rawMetricForDocIdsAlloc(store, op, request.field, doc_ids)
        else blk: {
            const resolved = index.resolveMeasureField(request.field) orelse return error.UnsupportedAggregation;
            break :blk try index.rawMetricForResolvedDocIdsAlloc(store, op, resolved, doc_ids);
        };
        defer if (raw) |bytes| index.alloc.free(bytes);
        out[i] = .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = try algebraicMetricValueJsonAlloc(alloc, op, raw),
        };
        filled = i + 1;
    }
    return out;
}

fn exceedsAlgebraicResultBucketLimit(index: *const algebraic_mod.index.Index, bucket_count: usize) bool {
    const limit = index.config().max_result_buckets orelse return false;
    return bucket_count > limit;
}

// Estimated number of result buckets for a single-field terms aggregation: the
// global distinct-count (NDV) of the bucket field, read from a current HLL
// sketch when one applies. Null when no sketch covers the field, the read is
// constrained, or it pins an MVCC generation — exactly the cases
// approxCardinalityTotalForFieldAlloc already declines. Advisory only; it never
// gates correctness, only lets the planner fast-fail an obviously-too-large
// aggregation before scanning.
fn estimatedTermsBucketCount(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    bucket_field: []const u8,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?usize {
    if (constraints.len != 0 or generation != null) return null;
    const ndv = (try index.approxCardinalityTotalForFieldAlloc(store, bucket_field, &.{}, null)) orelse return null;
    return std.math.cast(usize, ndv) orelse std.math.maxInt(usize);
}

// Fast-fails a terms aggregation a current NDV sketch shows would exceed
// max_result_buckets, before any materialization scan runs. Compares the limit
// against the low end of the sketch's ~2σ error band so a query that might
// actually fit is never rejected here; the authoritative post-scan bucket-count
// check remains the backstop. No-op when no sketch covers the field.
fn rejectTermsAboveEstimatedBucketLimit(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    bucket_field: []const u8,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !void {
    const limit = index.config().max_result_buckets orelse return;
    const estimate = (try estimatedTermsBucketCount(index, store, bucket_field, constraints, generation)) orelse return;
    const rel_err = (try index.hllRelativeErrorForField(store, null, bucket_field, &.{}, null)) orelse 0.0;
    const margin: usize = @intFromFloat(@as(f64, @floatFromInt(estimate)) * rel_err * 2.0);
    const lower_bound = estimate - @min(estimate, margin);
    if (lower_bound > limit) return error.AlgebraicResultBucketLimit;
}

fn algebraicPlanExceedsScanBudget(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    plan: algebraic_mod.planner.MetricPlan,
    constraints: []const FixedConstraint,
) !bool {
    if (plan.materialization.group_by.len <= constraints.len) return false;
    return try algebraicMaterializationExceedsScanBudget(index, store, plan.materialization.name);
}

fn algebraicPlanEstimatedRows(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    plan: algebraic_mod.planner.MetricPlan,
    constraints: []const FixedConstraint,
) !?usize {
    if (plan.materialization.group_by.len <= constraints.len) return 1;
    const limit = index.config().max_planner_scan_rows orelse 4096;
    const capped_limit = if (limit == std.math.maxInt(usize)) limit else limit + 1;
    return try index.countMaterializedExpressionRowsUpTo(store, plan.materialization.name, capped_limit);
}

fn algebraicMaterializationExceedsScanBudget(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    materialization: []const u8,
) !bool {
    const limit = index.config().max_planner_scan_rows orelse return false;
    const capped_limit = if (limit == std.math.maxInt(usize)) limit else limit + 1;
    const rows = try index.countMaterializedExpressionRowsUpTo(store, materialization, capped_limit);
    return rows > limit;
}

fn recordAlgebraicBucketObservation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    reason: []const u8,
) !void {
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    const child_metrics = algebraicChildMetricsAlloc(alloc, child_aggs.primary) catch try alloc.alloc(algebraic_mod.ir.Metric, 0);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const bucket_name = if (std.mem.eql(u8, request.type, "date_histogram")) algebraicBucketName(request) else null;
    const time_field_name = if (std.mem.eql(u8, request.type, "date_histogram"))
        if (index.fieldConfig(request.field, .time)) |field| field.name else request.field
    else
        null;
    index.recordObservedQueryShapeWithStore(store, .{
        .kind = if (std.mem.eql(u8, request.type, "date_histogram")) .date_histogram else .terms,
        .aggregation_name = request.name,
        .bucket_field = if (std.mem.eql(u8, request.type, "terms")) request.field else null,
        .time_field = time_field_name,
        .time_bucket = bucket_name,
        .constraints = constraints,
        .child_metrics = child_metrics,
        .join = request.algebraic_join,
    }, reason);
    for (child_metrics) |child_metric| {
        index.recordObservedQueryShapeWithStore(store, .{
            .kind = if (std.mem.eql(u8, request.type, "date_histogram")) .date_histogram else .terms,
            .aggregation_name = child_metric.name,
            .bucket_field = if (std.mem.eql(u8, request.type, "terms")) request.field else null,
            .time_field = time_field_name,
            .time_bucket = bucket_name,
            .constraints = constraints,
            .metric = child_metric,
            .join = request.algebraic_join,
        }, reason);
    }
}

fn algebraicMetricValueJsonAlloc(alloc: Allocator, op: algebraic_mod.algebra.Op, raw: ?[]const u8) ![]u8 {
    switch (op) {
        .count => {
            const count = if (raw) |bytes| try algebraic_mod.algebra.parseI64(bytes) else 0;
            return try std.fmt.allocPrint(alloc, "{d}", .{count});
        },
        .sum, .sumsquares => {
            const sum = if (raw) |bytes| try algebraic_mod.algebra.parseF64(bytes) else 0;
            return try std.fmt.allocPrint(alloc, "{d}", .{sum});
        },
        .min, .max => {
            if (raw) |bytes| {
                const value = try algebraic_mod.algebra.parseF64(bytes);
                return try std.fmt.allocPrint(alloc, "{d}", .{value});
            }
            return try alloc.dupe(u8, "null");
        },
        .avg => {
            const avg = if (raw) |bytes| try algebraic_mod.algebra.parseAvg(bytes) else algebraic_mod.algebra.AvgState{};
            if (avg.count == 0) return try alloc.dupe(u8, "{\"count\":0,\"sum\":0,\"avg\":0}");
            return try std.fmt.allocPrint(alloc, "{{\"count\":{d},\"sum\":{d},\"avg\":{d}}}", .{
                avg.count,
                avg.sum,
                avg.sum / @as(f64, @floatFromInt(avg.count)),
            });
        },
    }
}

fn algebraicStatsValueJsonAlloc(
    alloc: Allocator,
    avg_raw: ?[]const u8,
    min_raw: ?[]const u8,
    max_raw: ?[]const u8,
    sum_squares_raw: ?[]const u8,
) !?[]u8 {
    const avg_state = if (avg_raw) |raw| try algebraic_mod.algebra.parseAvg(raw) else algebraic_mod.algebra.AvgState{};
    if (avg_state.count == 0) {
        return try alloc.dupe(u8, "{\"count\":0,\"sum\":0,\"avg\":0,\"min\":null,\"max\":null,\"sum_squares\":0,\"variance\":0,\"std_dev\":0}");
    }

    const min_value = if (min_raw) |raw| try algebraic_mod.algebra.parseF64(raw) else return null;
    const max_value = if (max_raw) |raw| try algebraic_mod.algebra.parseF64(raw) else return null;
    const sum_squares = if (sum_squares_raw) |raw| try algebraic_mod.algebra.parseF64(raw) else return null;
    const avg_value = avg_state.sum / @as(f64, @floatFromInt(avg_state.count));
    const variance = (sum_squares / @as(f64, @floatFromInt(avg_state.count))) - (avg_value * avg_value);
    const non_negative_variance = if (variance < 0) 0 else variance;
    return try std.fmt.allocPrint(
        alloc,
        "{{\"count\":{d},\"sum\":{d},\"avg\":{d},\"min\":{d},\"max\":{d},\"sum_squares\":{d},\"variance\":{d},\"std_dev\":{d}}}",
        .{ avg_state.count, avg_state.sum, avg_value, min_value, max_value, sum_squares, non_negative_variance, @sqrt(non_negative_variance) },
    );
}

const AlgebraicMetricRead = struct {
    raw: ?[]u8 = null,

    pub fn deinit(self: *AlgebraicMetricRead, alloc: Allocator) void {
        if (self.raw) |bytes| alloc.free(bytes);
        self.* = undefined;
    }
};

fn algebraicMetricReadForQueryAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    query: algebraic_mod.ir.Query,
    generation: ?u64,
) !?AlgebraicMetricRead {
    const plan_result = algebraic_mod.planner.planMetricQuery(index, query);
    const plan = plan_result.metric orelse {
        if (plan_result.derived_join_fold) |derived| {
            const raw = try algebraicDerivedJoinMetricRawAlloc(index, store, derived, generation);
            defer if (raw) |bytes| index.alloc.free(bytes);
            return .{ .raw = if (raw) |bytes| try alloc.dupe(u8, bytes) else null };
        }
        if (try adaptiveMetricRawForQueryAlloc(alloc, index, store, query)) |adaptive_raw| {
            var owned_raw = adaptive_raw;
            defer owned_raw.deinit(index.alloc);
            return .{ .raw = if (owned_raw.raw) |bytes| try alloc.dupe(u8, bytes) else null };
        }
        return null;
    };
    if (try algebraicPlanExceedsScanBudget(index, store, plan, query.constraints)) return error.AlgebraicPlannerScanTooLarge;
    return .{ .raw = try algebraicMetricRawForPlanAlloc(alloc, index, store, plan, query.constraints) };
}

fn algebraicStatsMetricQuery(
    request: SearchAggregationRequest,
    op: algebraic_mod.algebra.Op,
    constraints: []const FixedConstraint,
) algebraic_mod.ir.Query {
    return .{
        .kind = .metric,
        .aggregation_name = request.name,
        .constraints = constraints,
        .metric = .{ .name = request.name, .op = op, .field = request.field },
        .join = request.algebraic_join,
    };
}

fn computeAlgebraicStatsAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?SearchAggregationResult {
    if (request.field.len == 0) return null;

    if (generation != null and request.algebraic_join == null) {
        const resolved = index.resolveMeasureField(request.field) orelse return null;
        const doc_ids = (try algebraicMetricCandidateDocIdsAtGenerationAlloc(index, store, constraints, generation)) orelse return null;
        defer index.freeDocIds(doc_ids);
        const avg_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .avg, resolved, doc_ids);
        defer if (avg_raw) |bytes| index.alloc.free(bytes);
        const min_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .min, resolved, doc_ids);
        defer if (min_raw) |bytes| index.alloc.free(bytes);
        const max_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .max, resolved, doc_ids);
        defer if (max_raw) |bytes| index.alloc.free(bytes);
        const sum_squares_raw = try index.rawMetricForResolvedDocIdsAlloc(store, .sumsquares, resolved, doc_ids);
        defer if (sum_squares_raw) |bytes| index.alloc.free(bytes);

        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = (try algebraicStatsValueJsonAlloc(alloc, avg_raw, min_raw, max_raw, sum_squares_raw)) orelse return null,
        };
    }

    var avg_read = (try algebraicMetricReadForQueryAlloc(alloc, index, store, algebraicStatsMetricQuery(request, .avg, constraints), generation)) orelse return null;
    defer avg_read.deinit(alloc);
    var min_read = (try algebraicMetricReadForQueryAlloc(alloc, index, store, algebraicStatsMetricQuery(request, .min, constraints), generation)) orelse return null;
    defer min_read.deinit(alloc);
    var max_read = (try algebraicMetricReadForQueryAlloc(alloc, index, store, algebraicStatsMetricQuery(request, .max, constraints), generation)) orelse return null;
    defer max_read.deinit(alloc);
    var sum_squares_read = (try algebraicMetricReadForQueryAlloc(alloc, index, store, algebraicStatsMetricQuery(request, .sumsquares, constraints), generation)) orelse return null;
    defer sum_squares_read.deinit(alloc);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .value_json = (try algebraicStatsValueJsonAlloc(alloc, avg_read.raw, min_read.raw, max_read.raw, sum_squares_read.raw)) orelse return null,
    };
}

fn planAlgebraicMetricForConstraints(
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    time_field: ?[]const u8,
    bucket: ?[]const u8,
) ?algebraic_mod.planner.MetricPlan {
    const op = algebraic_mod.algebra.Op.parse(request.type) orelse return null;
    const query = algebraic_mod.ir.Query{
        .kind = .metric,
        .aggregation_name = request.name,
        .time_field = time_field,
        .time_bucket = bucket,
        .constraints = constraints,
        .metric = .{ .name = request.name, .op = op, .field = request.field },
        .join = request.algebraic_join,
    };
    return algebraic_mod.planner.planMetricQuery(index, query).metric;
}

fn planAlgebraicBucketCount(
    index: *const algebraic_mod.index.Index,
    aggregation_name: []const u8,
    constraints: []const FixedConstraint,
    bucket_group_field: ?[]const u8,
    time_field: ?[]const u8,
    bucket: ?[]const u8,
) ?algebraic_mod.planner.MetricPlan {
    const query = algebraic_mod.ir.Query{
        .kind = if (time_field != null) .date_histogram else .terms,
        .aggregation_name = aggregation_name,
        .bucket_field = bucket_group_field,
        .time_field = time_field,
        .time_bucket = bucket,
        .constraints = constraints,
        .join = null,
    };
    return algebraic_mod.planner.planBucketCountQuery(index, query).count_metric;
}

fn planAlgebraicMetricForGroupLayout(
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    group_layout: []const []const u8,
    time_field: ?[]const u8,
    bucket: ?[]const u8,
) ?algebraic_mod.planner.MetricPlan {
    const op = algebraic_mod.algebra.Op.parse(request.type) orelse return null;
    return algebraic_mod.planner.planMetricForGroupLayout(
        index,
        .{ .name = request.name, .op = op, .field = request.field },
        group_layout,
        time_field,
        bucket,
        null,
    );
}

fn algebraicChildMetricsAlloc(alloc: Allocator, requests: []const SearchAggregationRequest) ![]algebraic_mod.ir.Metric {
    var metric_count: usize = 0;
    for (requests) |request| {
        metric_count += algebraicChildMetricComponentCount(request);
    }

    const metrics = try alloc.alloc(algebraic_mod.ir.Metric, metric_count);
    errdefer if (metrics.len > 0) alloc.free(metrics);
    var filled: usize = 0;
    for (requests) |request| {
        if (std.mem.eql(u8, request.type, "stats")) {
            metrics[filled] = .{ .name = request.name, .op = .avg, .field = request.field };
            metrics[filled + 1] = .{ .name = request.name, .op = .min, .field = request.field };
            metrics[filled + 2] = .{ .name = request.name, .op = .max, .field = request.field };
            metrics[filled + 3] = .{ .name = request.name, .op = .sumsquares, .field = request.field };
            filled += 4;
            continue;
        }
        const op = algebraic_mod.algebra.Op.parse(request.type) orelse return error.UnsupportedAggregation;
        metrics[filled] = .{ .name = request.name, .op = op, .field = request.field };
        filled += 1;
    }
    return metrics;
}

fn algebraicChildMetricComponentCount(request: SearchAggregationRequest) usize {
    if (std.mem.eql(u8, request.type, "stats")) return 4;
    return if (algebraic_mod.algebra.Op.parse(request.type) != null) 1 else 0;
}

fn materializationMetricMatches(
    index: *const algebraic_mod.index.Index,
    mat: algebraic_mod.index.MaterializationConfig,
    op: algebraic_mod.algebra.Op,
    measure_field: []const u8,
    time_field: ?[]const u8,
    bucket: ?[]const u8,
) bool {
    const mat_op = algebraic_mod.algebra.Op.parse(mat.op) orelse return false;
    if (mat_op != op) return false;
    if (op == .count) {
        if (mat.measure != null) return false;
    } else {
        const mat_measure = mat.measure orelse return false;
        const field = index.fieldConfig(measure_field, .measure) orelse return false;
        if (!std.mem.eql(u8, mat_measure, field.name)) return false;
    }
    if (time_field) |query_time| {
        const mat_time = mat.time orelse return false;
        const field = index.fieldConfig(query_time, .time) orelse return false;
        if (!std.mem.eql(u8, mat_time, field.name)) return false;
    } else if (mat.time != null) {
        return false;
    }
    if (bucket) |query_bucket| {
        const mat_bucket = mat.bucket orelse return false;
        if (!std.mem.eql(u8, mat_bucket, query_bucket)) return false;
    } else if (mat.bucket != null) {
        return false;
    }
    return true;
}

fn materializationGroupMatchesConstraints(
    index: *const algebraic_mod.index.Index,
    mat: algebraic_mod.index.MaterializationConfig,
    constraints: []const FixedConstraint,
    bucket_group_field: ?[]const u8,
) bool {
    const expected_len = constraints.len + @intFromBool(bucket_group_field != null);
    if (mat.group_by.len != expected_len) return false;
    for (constraints) |constraint| {
        const field = index.fieldConfig(constraint.field, .group) orelse return false;
        if (fieldPosition(mat.group_by, field.name) == null) return false;
    }
    if (bucket_group_field) |bucket_field| {
        if (fieldPosition(mat.group_by, bucket_field) == null) return false;
    }
    return true;
}

fn materializationGroupCoversConstraints(
    index: *const algebraic_mod.index.Index,
    mat: algebraic_mod.index.MaterializationConfig,
    constraints: []const FixedConstraint,
    bucket_group_field: ?[]const u8,
) bool {
    if (mat.group_by.len < constraints.len + @intFromBool(bucket_group_field != null)) return false;
    for (constraints) |constraint| {
        const field = index.fieldConfig(constraint.field, .group) orelse return false;
        if (fieldPosition(mat.group_by, field.name) == null) return false;
    }
    if (bucket_group_field) |bucket_field| {
        if (fieldPosition(mat.group_by, bucket_field) == null) return false;
    }
    return true;
}

fn sameGroupLayout(lhs: []const []const u8, rhs: []const []const u8) bool {
    if (lhs.len != rhs.len) return false;
    for (lhs, rhs) |left, right| {
        if (!std.mem.eql(u8, left, right)) return false;
    }
    return true;
}

fn algebraicMetricRawForPlanAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    plan: algebraic_mod.planner.MetricPlan,
    constraints: []const FixedConstraint,
) !?[]u8 {
    if (plan.materialization.group_by.len == constraints.len) {
        const group_key = try groupKeyForMaterializationConstraintsAlloc(alloc, index, plan.materialization, constraints);
        defer alloc.free(group_key);
        const raw = try index.rawValueAlloc(store, plan.materialization.name, group_key);
        defer if (raw) |bytes| index.alloc.free(bytes);
        return if (raw) |bytes| try alloc.dupe(u8, bytes) else null;
    }

    const entries = try index.scanMaterializedExpressionEntriesForMaterialization(store, plan.materialization.name);
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }

    var fold = AlgebraicMetricFold.init(plan.op);
    defer fold.deinit(alloc);

    for (entries) |entry| {
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (!decodedGroupMatchesConstraints(index, plan.materialization, decoded, constraints)) continue;
        fold.addRaw(alloc, entry.value) catch continue;
    }
    return try fold.rawAlloc(alloc);
}

fn algebraicDerivedJoinMetricRawAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: algebraic_mod.index.DerivedJoinFoldRequest,
    generation: ?u64,
) !?[]u8 {
    const semantic_id = request.measure orelse request.join.name;
    // A null scan means the fold can't serve this join (not provably
    // distributive, or no tensor program could be built) — distinct from an
    // empty join, which scans to `[]` and folds to the identity value. Surface
    // the decline as unsupported rather than masking it as the identity; a join
    // metric has no correct join-free fallback (the generic engine over flat
    // hits would answer a different question). A guaranteed fanout blowup arrives
    // here as AlgebraicJoinFanoutExceeded, propagated by this same `try`.
    const entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(index.alloc, index, store, request, semantic_id, generation)) orelse return error.UnsupportedAggregation;
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }
    var fold = AlgebraicMetricFold.init(request.op);
    defer fold.deinit(index.alloc);
    for (entries) |entry| {
        fold.addRaw(index.alloc, entry.value) catch continue;
    }
    return try fold.rawAlloc(index.alloc);
}

// Distinct-count of `field` across a join: folds a singleton HLL sketch per
// matched pair through the derived-join machinery (law = .hll) and estimates
// the union of every group's sketch. `base` is the planner's derived_join_fold
// for the same join; we only override the law and the measured field. Uses the
// direct (law-aware) scan rather than the tensor-program path, which keys off
// algebra.Op and has no cardinality op.
fn algebraicDerivedJoinCardinalityTotalAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    base: algebraic_mod.index.DerivedJoinFoldRequest,
    field: []const u8,
    generation: ?u64,
) !?u64 {
    var request = base;
    request.law = .hll;
    request.measure = field;
    const entries = (try index.scanDerivedJoinFoldEntriesAtGeneration(store, request, generation)) orelse return null;
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }
    var merged: ?[]u8 = null;
    defer if (merged) |bytes| index.alloc.free(bytes);
    for (entries) |entry| {
        const next = try algebraic_mod.hll.mergeEncodedAlloc(index.alloc, merged, entry.value);
        if (merged) |bytes| index.alloc.free(bytes);
        merged = next;
    }
    const bytes = merged orelse return 0; // no matched pairs -> zero distinct
    return try algebraic_mod.hll.estimateEncoded(bytes);
}

// Plans the derived join fold for a cardinality(field) aggregation carrying a
// join, then estimates the distinct count. Null when the join can't be proven
// as a distributive fold; the caller turns that into an explicit error rather
// than a join-free count (which would answer a different question).
fn algebraicDerivedJoinCardinalityAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    ctx: Context,
) !?u64 {
    const join_ref = request.algebraic_join orelse return null;
    const query = algebraic_mod.ir.Query{
        .kind = .metric,
        .aggregation_name = request.name,
        .constraints = ctx.algebraic_constraints,
        // op is a placeholder; the cardinality fold overrides the law to .hll.
        .metric = .{ .name = request.name, .op = .count, .field = request.field },
        .join = join_ref,
    };
    const plan_result = algebraic_mod.planner.planMetricQuery(index, query);
    const derived = plan_result.derived_join_fold orelse return null;
    return try algebraicDerivedJoinCardinalityTotalAlloc(index, store, derived, request.field, ctx.identity_read_generation);
}

fn scanDerivedJoinFoldEntriesWithProgramAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: algebraic_mod.index.DerivedJoinFoldRequest,
    semantic_id: []const u8,
    generation: ?u64,
) !?[]algebraic_mod.index.FoldEntry {
    var tensor_program = (try algebraic_mod.planner.planDerivedJoinFoldTensorProgramAlloc(alloc, request, semantic_id)) orelse return null;
    defer tensor_program.deinit(alloc);
    return try index.scanDerivedJoinFoldEntriesWithTensorProgramAtGeneration(
        store,
        request,
        tensor_program.access_paths,
        tensor_program.asProgram(),
        tensor_program.output,
        generation,
    );
}

fn adaptiveMetricRawForQueryAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    query: algebraic_mod.ir.Query,
) !?algebraic_mod.index.AdaptiveRawResult {
    const recommendation = try algebraic_mod.adaptive.recommendationAlloc(alloc, query);
    defer alloc.free(recommendation);
    const fields = try adaptiveRecommendationGroupFieldsAlloc(alloc, index, query);
    defer if (fields.len > 0) alloc.free(fields);
    const group_key = try groupKeyForConstraintFieldsAlloc(alloc, index, fields, query.constraints);
    defer alloc.free(group_key);
    const metric = query.metric orelse return null;
    if (try index.adaptiveMaterializedExpressionRawValueForRecommendationAlloc(store, recommendation, group_key, null)) |expr_raw| {
        return expr_raw;
    }
    const materialization_id = (try index.readyAdaptiveMaterializationIdAlloc(store, recommendation)) orelse return null;
    defer index.alloc.free(materialization_id);
    if (!proveAdaptiveTensorRead(
        materialization_id,
        metric.op,
        adaptiveTensorOutputDims(query.kind, query.bucket_field != null or query.constraints.len > 0, query.time_field != null),
    )) return null;
    return .{ .raw = try index.adaptiveTensorRawValueAlloc(store, materialization_id, group_key, null) };
}

fn adaptiveRecommendationGroupFieldsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    query: algebraic_mod.ir.Query,
) ![][]const u8 {
    const extra = @intFromBool(query.bucket_field != null);
    const fields = try alloc.alloc([]const u8, query.constraints.len + extra);
    var pos: usize = 0;
    if (query.bucket_field) |bucket_field| {
        const field = index.fieldConfig(bucket_field, .group) orelse return error.UnsupportedAggregation;
        fields[pos] = field.name;
        pos += 1;
    }
    for (query.constraints) |constraint| {
        const field = index.fieldConfig(constraint.field, .group) orelse return error.UnsupportedAggregation;
        fields[pos] = field.name;
        pos += 1;
    }
    return fields;
}

const AlgebraicMetricFold = struct {
    op: algebraic_mod.algebra.Op,
    raw_value: ?[]u8 = null,
    found: bool = false,

    fn init(op: algebraic_mod.algebra.Op) AlgebraicMetricFold {
        return .{ .op = op };
    }

    pub fn deinit(self: *AlgebraicMetricFold, alloc: Allocator) void {
        if (self.raw_value) |bytes| alloc.free(bytes);
        self.* = undefined;
    }

    fn addRaw(self: *AlgebraicMetricFold, alloc: Allocator, raw: []const u8) !void {
        const law_id = algebraic_mod.law.fromOp(self.op);
        const next = try algebraic_mod.tensor.mergeOneSlotValuesAlloc(alloc, law_id, self.raw_value, raw);
        if (self.raw_value) |old| alloc.free(old);
        self.raw_value = next;
        self.found = true;
    }

    fn rawAlloc(self: AlgebraicMetricFold, alloc: Allocator) !?[]u8 {
        if (!self.found) return null;
        return if (self.raw_value) |bytes| try alloc.dupe(u8, bytes) else null;
    }

    fn valueJsonAlloc(self: AlgebraicMetricFold, alloc: Allocator) ![]u8 {
        if (!self.found) return try algebraicMetricValueJsonAlloc(alloc, self.op, null);
        return try algebraicMetricValueJsonAlloc(alloc, self.op, self.raw_value);
    }
};

fn fieldPosition(fields: []const []const u8, field_name: []const u8) ?usize {
    for (fields, 0..) |field, i| {
        if (std.mem.eql(u8, field, field_name)) return i;
    }
    return null;
}

fn compositeTermsBucketKeyAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    group_layout: []const []const u8,
    bucket_fields: []const []const u8,
    decoded: []const []const u8,
) !?[]u8 {
    const values = try alloc.alloc([]const u8, bucket_fields.len);
    defer alloc.free(values);
    for (bucket_fields, 0..) |bucket_field_name, i| {
        const field = index.fieldConfig(bucket_field_name, .group) orelse return null;
        const pos = fieldPosition(group_layout, field.name) orelse return null;
        if (pos >= decoded.len) return null;
        values[i] = decoded[pos];
    }
    return try algebraic_mod.token.canonicalTupleAlloc(alloc, values);
}

fn compositeTermsKeyJsonAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    bucket_key: []const u8,
) ![]u8 {
    const decoded = try algebraic_mod.token.decodeTupleAlloc(alloc, bucket_key);
    defer {
        for (decoded) |item| alloc.free(item);
        alloc.free(decoded);
    }
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '[');
    for (decoded, 0..) |component, i| {
        if (i > 0) try out.append(alloc, ',');
        const component_json = try index.scalarTokenJsonAlloc(alloc, component);
        defer alloc.free(component_json);
        try out.appendSlice(alloc, component_json);
    }
    try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

fn optionalStringEql(lhs: ?[]const u8, rhs: ?[]const u8) bool {
    if (lhs) |left| {
        const right = rhs orelse return false;
        return std.mem.eql(u8, left, right);
    }
    return rhs == null;
}

fn constraintValueForField(
    index: *const algebraic_mod.index.Index,
    constraints: []const FixedConstraint,
    field_name: []const u8,
) ?[]const u8 {
    for (constraints) |constraint| {
        const field = index.fieldConfig(constraint.field, .group) orelse continue;
        if (std.mem.eql(u8, field.name, field_name)) return constraint.value;
    }
    return null;
}

fn groupKeyForMaterializationConstraintsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    mat: algebraic_mod.index.MaterializationConfig,
    constraints: []const FixedConstraint,
) ![]u8 {
    const values = try alloc.alloc([]const u8, mat.group_by.len);
    defer alloc.free(values);
    var owned = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (owned.items) |item| alloc.free(item);
        owned.deinit(alloc);
    }
    for (mat.group_by, 0..) |field_name, i| {
        const raw = constraintValueForField(index, constraints, field_name) orelse return error.UnsupportedAggregation;
        const encoded = try index.constraintTokenAlloc(alloc, field_name, raw);
        try owned.append(alloc, encoded);
        values[i] = encoded;
    }
    return try algebraic_mod.token.canonicalTupleAlloc(alloc, values);
}

fn groupKeyForConstraintFieldsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    fields: []const []const u8,
    constraints: []const FixedConstraint,
) ![]u8 {
    const values = try alloc.alloc([]const u8, fields.len);
    defer alloc.free(values);
    var owned = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (owned.items) |item| alloc.free(item);
        owned.deinit(alloc);
    }
    for (fields, 0..) |field_name, i| {
        const raw = constraintValueForField(index, constraints, field_name) orelse return error.UnsupportedAggregation;
        const encoded = try index.constraintTokenAlloc(alloc, field_name, raw);
        try owned.append(alloc, encoded);
        values[i] = encoded;
    }
    return try algebraic_mod.token.canonicalTupleAlloc(alloc, values);
}

fn decodedGroupMatchesConstraints(
    index: *const algebraic_mod.index.Index,
    mat: algebraic_mod.index.MaterializationConfig,
    decoded: []const []const u8,
    constraints: []const FixedConstraint,
) bool {
    if (decoded.len != mat.group_by.len) return false;
    for (constraints) |constraint| {
        const field = index.fieldConfig(constraint.field, .group) orelse return false;
        const pos = fieldPosition(mat.group_by, field.name) orelse return false;
        const encoded = index.constraintTokenAlloc(index.alloc, field.name, constraint.value) catch return false;
        defer index.alloc.free(encoded);
        if (!std.mem.eql(u8, decoded[pos], encoded)) return false;
    }
    return true;
}

fn decodedAdaptiveGroupMatchesConstraints(
    index: *const algebraic_mod.index.Index,
    decoded: []const []const u8,
    constraints: []const FixedConstraint,
    offset: usize,
) bool {
    if (decoded.len < offset + constraints.len) return false;
    for (constraints, 0..) |constraint, i| {
        const field = index.fieldConfig(constraint.field, .group) orelse return false;
        const encoded = index.constraintTokenAlloc(index.alloc, field.name, constraint.value) catch return false;
        defer index.alloc.free(encoded);
        if (!std.mem.eql(u8, decoded[offset + i], encoded)) return false;
    }
    return true;
}

fn computeAlgebraicTermsAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?SearchAggregationResult {
    if (request.fields.len > 1) {
        return try computeAlgebraicCompositeTermsAggregation(alloc, index, store, request, constraints, generation);
    }
    if (request.field.len == 0 or request.background_query != null) return null;
    const bucket_field = index.fieldConfig(request.field, .group) orelse {
        if (std.mem.startsWith(u8, request.field, "/")) {
            const path_child_aggs = try splitAggregationRequests(alloc, request.aggregations);
            defer path_child_aggs.deinit(alloc);
            if (termsChildAggsAllCardinality(path_child_aggs.primary)) {
                return try computeAlgebraicPathFactTermsCardinalityChildrenAggregation(alloc, index, store, request, constraints, path_child_aggs.primary, generation);
            }
            if (generation != null) return null;
            return try computeAlgebraicPathFactTermsAggregation(alloc, index, store, request, constraints);
        }
        return null;
    };
    if (constraintValueForField(index, constraints, bucket_field.name) != null) return null;

    // A recurring terms(field) is a recurring distinct-count of that field.
    // Record it so leader-gated maintenance can promote an ungrouped NDV sketch
    // — which both answers cardinality(field) and powers the bucket-count
    // pre-gate below. Only meaningful for unconstrained, non-MVCC reads.
    if (constraints.len == 0 and generation == null) {
        index.observeCardinalityForAdaptive(store, null, bucket_field.name);
    }
    // Cheap pre-gate: reject a terms aggregation a current NDV sketch shows is
    // over the bucket limit before doing any materialization scan. No-op when
    // no sketch covers the field; the post-scan check stays authoritative.
    try rejectTermsAboveEstimatedBucketLimit(index, store, bucket_field.name, constraints, generation);

    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    if (termsChildAggsAllCardinality(child_aggs.primary)) {
        // A join folds distinct counts across matched pairs; the non-join path
        // would ignore the join, so route to the derived-join variant (which
        // returns null = unsupported if the join can't be proven).
        if (request.algebraic_join != null) {
            return try computeDerivedJoinTermsCardinalityChildrenAggregation(alloc, index, store, request, bucket_field.name, constraints, child_aggs.primary, child_aggs.pipeline, generation);
        }
        return try computeAlgebraicTermsCardinalityChildrenAggregation(alloc, index, store, request, bucket_field.name, constraints, child_aggs.primary, child_aggs.pipeline, generation);
    }
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const query = algebraic_mod.ir.Query{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field.name,
        .constraints = constraints,
        .child_metrics = child_metrics,
        .join = request.algebraic_join,
    };
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, query);
    defer plan_result.deinit(alloc);
    if (generation != null) {
        if (request.algebraic_join == null and (plan_result.join_kind != null or plan_result.derived_join_fold != null)) return null;
        if (plan_result.derived_join_fold) |derived| {
            if (request.algebraic_join == null) return null;
            return try computeDerivedJoinTermsAggregation(
                alloc,
                index,
                store,
                request,
                child_aggs.primary,
                derived,
                plan_result.derived_child_join_folds,
                generation,
            );
        }
        return try computeAlgebraicTermsFromVisibleDocFactsAlloc(alloc, index, store, request, bucket_field.name, constraints, child_aggs.primary, child_aggs.pipeline, generation);
    }
    const count_plan = plan_result.count_metric orelse {
        if (plan_result.derived_join_fold) |derived| {
            return try computeDerivedJoinTermsAggregation(
                alloc,
                index,
                store,
                request,
                child_aggs.primary,
                derived,
                plan_result.derived_child_join_folds,
                null,
            );
        }
        return try computeAdaptiveTermsAggregation(alloc, index, store, request, bucket_field.name, constraints, child_aggs.primary, child_aggs.pipeline);
    };
    const child_plans = plan_result.child_metrics;
    const bucket_position = fieldPosition(count_plan.materialization.group_by, bucket_field.name) orelse return null;
    if (try algebraicMaterializationExceedsScanBudget(index, store, count_plan.materialization.name)) return error.AlgebraicPlannerScanTooLarge;

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    var tensor_program = (try algebraic_mod.planner.planBucketQueryMultiOutputTensorProgramAlloc(alloc, index, query)) orelse return null;
    defer tensor_program.deinit(alloc);
    const row_names = try materializedExpressionNamesFromTensorProgramOutputsAlloc(alloc, tensor_program);
    defer if (row_names.len > 0) alloc.free(row_names);
    const rows_opt = try index.scanMaterializedExpressionRows(store, row_names);
    if (rows_opt) |rows| {
        defer {
            for (rows) |*row| row.deinit(index.alloc);
            if (rows.len > 0) index.alloc.free(rows);
        }
        for (rows) |row| {
            if (row.values.len < 1 + child_plans.len) return error.InvalidAlgebraicTensorRow;
            const count_raw = row.values[0] orelse continue;
            const count = algebraic_mod.algebra.parseI64(count_raw) catch continue;
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, row.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != count_plan.materialization.group_by.len) continue;
            if (!decodedGroupMatchesConstraints(index, count_plan.materialization, decoded, constraints)) continue;
            const key = decoded[bucket_position];
            const key_text = index.scalarTokenTextAlloc(alloc, key) catch continue;
            defer alloc.free(key_text);
            if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
            if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;

            const bucket_accum = try ensureTermsBucketAccum(alloc, &buckets_accum, key, child_plans);
            bucket_accum.count += count;
            for (child_plans, 0..) |_, child_idx| {
                if (row.values[child_idx + 1]) |bytes| try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
            }
        }
    } else {
        const entries = try index.scanMaterializedExpressionEntriesForMaterialization(store, count_plan.materialization.name);
        defer {
            for (entries) |*entry| entry.deinit(index.alloc);
            if (entries.len > 0) index.alloc.free(entries);
        }
        for (entries) |entry| {
            const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != count_plan.materialization.group_by.len) continue;
            if (!decodedGroupMatchesConstraints(index, count_plan.materialization, decoded, constraints)) continue;
            const key = decoded[bucket_position];
            const key_text = index.scalarTokenTextAlloc(alloc, key) catch continue;
            defer alloc.free(key_text);
            if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
            if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;

            const bucket_accum = try ensureTermsBucketAccum(alloc, &buckets_accum, key, child_plans);
            bucket_accum.count += count;
            for (child_plans, 0..) |child_plan, child_idx| {
                const raw = try index.rawValueAlloc(store, child_plan.materialization.name, entry.group_key);
                defer if (raw) |bytes| index.alloc.free(bytes);
                if (raw) |bytes| try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
            }
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(TermsBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsBucketAccum, rhs: TermsBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        const key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key);
        buckets[idx] = .{
            .key_json = key_json,
            .count = candidate.count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds),
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeAlgebraicTermsFromVisibleDocFactsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    bucket_field_name: []const u8,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
    pipeline_requests: []const SearchAggregationRequest,
    generation: ?u64,
) !?SearchAggregationResult {
    const entries = try index.scalarDocFactEntriesForFieldAlloc(store, .group, bucket_field_name);
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }

    var grouped = std.StringHashMapUnmanaged(std.ArrayListUnmanaged([]const u8)).empty;
    defer {
        var it_grouped = grouped.iterator();
        while (it_grouped.next()) |entry| {
            alloc.free(entry.key_ptr.*);
            entry.value_ptr.deinit(alloc);
        }
        grouped.deinit(alloc);
    }

    for (entries) |entry| {
        const key_text = index.scalarTokenTextAlloc(alloc, entry.scalar) catch continue;
        defer alloc.free(key_text);
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;

        const gop = try grouped.getOrPut(alloc, entry.scalar);
        if (!gop.found_existing) {
            gop.key_ptr.* = try alloc.dupe(u8, entry.scalar);
            gop.value_ptr.* = .empty;
        }
        try appendUniqueDocIdRef(alloc, gop.value_ptr, entry.doc_id);
    }

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_requests);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);

    var grouped_it = grouped.iterator();
    while (grouped_it.next()) |entry| {
        const constrained_ids = try algebraicConstrainedDocIdsAlloc(index, store, entry.value_ptr.items, constraints, generation);
        defer if (constrained_ids) |ids| index.freeDocIds(ids);
        const effective_ids: []const []const u8 = if (constrained_ids) |ids| ids else entry.value_ptr.items;
        const count: i64 = @intCast(effective_ids.len);
        if (count == 0) continue;
        if (request.min_doc_count > 0 and count < request.min_doc_count) continue;

        var child_folds = try alloc.alloc(AlgebraicMetricFold, child_metrics.len);
        var child_folds_filled: usize = 0;
        errdefer {
            for (child_folds[0..child_folds_filled]) |*fold| fold.deinit(alloc);
            if (child_folds.len > 0) alloc.free(child_folds);
        }
        for (child_metrics, 0..) |child, i| {
            child_folds[i] = AlgebraicMetricFold.init(child.op);
            child_folds_filled = i + 1;
            const raw = if (child.op == .count)
                try index.rawMetricForDocIdsAlloc(store, child.op, child.field, effective_ids)
            else blk: {
                const resolved = index.resolveMeasureField(child.field) orelse return error.UnsupportedAggregation;
                break :blk try index.rawMetricForResolvedDocIdsAlloc(store, child.op, resolved, effective_ids);
            };
            defer if (raw) |bytes| index.alloc.free(bytes);
            if (raw) |bytes| try child_folds[i].addRaw(alloc, bytes);
        }
        try buckets_accum.append(alloc, .{
            .key = try alloc.dupe(u8, entry.key_ptr.*),
            .count = count,
            .child_folds = child_folds,
        });
    }

    if (exceedsAlgebraicResultBucketLimit(index, buckets_accum.items.len)) return error.AlgebraicResultBucketLimit;
    std.mem.sortUnstable(TermsBucketAccum, buckets_accum.items, {}, struct {
        fn lessThan(_: void, lhs: TermsBucketAccum, rhs: TermsBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < buckets_accum.items.len) @intCast(request.size) else buckets_accum.items.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (buckets_accum.items[0..limit], 0..) |candidate, idx| {
        buckets[idx] = .{
            .key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key),
            .count = candidate.count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_requests, candidate.child_folds),
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, pipeline_requests, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeAlgebraicCompositeTermsAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?SearchAggregationResult {
    if (request.background_query != null or request.fields.len < 2) return null;
    if (generation != null) return null;
    if (request.term_prefix.len > 0 or request.term_pattern.len > 0) return null;
    for (request.fields) |field_name| {
        const field = index.fieldConfig(field_name, .group) orelse return null;
        if (constraintValueForField(index, constraints, field.name) != null) return null;
    }
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const query = algebraic_mod.ir.Query{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_fields = request.fields,
        .constraints = constraints,
        .child_metrics = child_metrics,
        .join = request.algebraic_join,
    };
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, query);
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    const child_plans = plan_result.child_metrics;
    if (try algebraicMaterializationExceedsScanBudget(index, store, count_plan.materialization.name)) return error.AlgebraicPlannerScanTooLarge;

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    var tensor_program = (try algebraic_mod.planner.planBucketQueryMultiOutputTensorProgramAlloc(alloc, index, query)) orelse return null;
    defer tensor_program.deinit(alloc);
    const row_names = try materializedExpressionNamesFromTensorProgramOutputsAlloc(alloc, tensor_program);
    defer if (row_names.len > 0) alloc.free(row_names);
    const rows_opt = try index.scanMaterializedExpressionRows(store, row_names);
    if (rows_opt) |rows| {
        defer {
            for (rows) |*row| row.deinit(index.alloc);
            if (rows.len > 0) index.alloc.free(rows);
        }
        for (rows) |row| {
            if (row.values.len < 1 + child_plans.len) return error.InvalidAlgebraicTensorRow;
            const count_raw = row.values[0] orelse continue;
            const count = algebraic_mod.algebra.parseI64(count_raw) catch continue;
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, row.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != count_plan.materialization.group_by.len) continue;
            if (!decodedGroupMatchesConstraints(index, count_plan.materialization, decoded, constraints)) continue;
            const bucket_key = (try compositeTermsBucketKeyAlloc(alloc, index, count_plan.materialization.group_by, request.fields, decoded)) orelse continue;
            defer alloc.free(bucket_key);
            const bucket_accum = try ensureTermsBucketAccum(alloc, &buckets_accum, bucket_key, child_plans);
            bucket_accum.count += count;
            for (child_plans, 0..) |_, child_idx| {
                if (row.values[child_idx + 1]) |bytes| try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
            }
        }
    } else {
        const entries = try index.scanMaterializedExpressionEntriesForMaterialization(store, count_plan.materialization.name);
        defer {
            for (entries) |*entry| entry.deinit(index.alloc);
            if (entries.len > 0) index.alloc.free(entries);
        }
        for (entries) |entry| {
            const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != count_plan.materialization.group_by.len) continue;
            if (!decodedGroupMatchesConstraints(index, count_plan.materialization, decoded, constraints)) continue;
            const bucket_key = (try compositeTermsBucketKeyAlloc(alloc, index, count_plan.materialization.group_by, request.fields, decoded)) orelse continue;
            defer alloc.free(bucket_key);
            const bucket_accum = try ensureTermsBucketAccum(alloc, &buckets_accum, bucket_key, child_plans);
            bucket_accum.count += count;
            for (child_plans, 0..) |child_plan, child_idx| {
                const raw = try index.rawValueAlloc(store, child_plan.materialization.name, entry.group_key);
                defer if (raw) |bytes| index.alloc.free(bytes);
                if (raw) |bytes| try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
            }
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;

    var candidates = try alloc.alloc(CompositeTermsCandidate, kept_count);
    var candidates_filled: usize = 0;
    var candidates_freed = false;
    errdefer {
        if (!candidates_freed) {
            for (candidates[0..candidates_filled]) |*candidate| candidate.deinit(alloc);
            if (candidates.len > 0) alloc.free(candidates);
        }
    }
    for (buckets_accum.items) |*bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[candidates_filled] = .{
            .key_json = try compositeTermsKeyJsonAlloc(alloc, index, bucket.key),
            .bucket = bucket,
        };
        candidates_filled += 1;
    }

    std.mem.sortUnstable(CompositeTermsCandidate, candidates, {}, struct {
        fn lessThan(_: void, lhs: CompositeTermsCandidate, rhs: CompositeTermsCandidate) bool {
            if (lhs.bucket.count == rhs.bucket.count) return std.mem.order(u8, lhs.key_json, rhs.key_json) == .lt;
            return lhs.bucket.count > rhs.bucket.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |*candidate, idx| {
        var nested = try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.bucket.child_folds);
        errdefer if (nested.len > 0) deinitResults(alloc, nested);
        buckets[idx] = .{
            .key_json = candidate.key_json,
            .count = candidate.bucket.count,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
        candidate.key_json = candidate.key_json[0..0];
        nested = nested[0..0];
    }
    for (candidates[limit..]) |*candidate| candidate.deinit(alloc);
    if (candidates.len > 0) alloc.free(candidates);
    candidates_freed = true;
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeAlgebraicPathFactTermsAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?SearchAggregationResult {
    for (constraints) |constraint| {
        if (!std.mem.startsWith(u8, constraint.field, "/")) return null;
    }

    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const child_ops = try childOpsForMetricsAlloc(alloc, child_metrics);
    defer if (child_ops.len > 0) alloc.free(child_ops);
    const child_measure_kinds = pathFactChildMetricMeasureKindsAlloc(alloc, index, store, child_metrics) catch |err| switch (err) {
        error.UnsupportedAggregation => return null,
        else => return err,
    };
    defer if (child_measure_kinds.len > 0) alloc.free(child_measure_kinds);

    var stats = (try index.pathProfileStatsAlloc(store, request.field)) orelse return null;
    defer stats.deinit(index.alloc);

    var kinds = std.ArrayListUnmanaged(algebraic_mod.pathfact.Kind).empty;
    defer kinds.deinit(alloc);
    if (stats.profile.string_count > 0) try kinds.append(alloc, .string);
    if (stats.profile.number_count > 0) try kinds.append(alloc, .number);
    if (stats.profile.bool_count > 0) try kinds.append(alloc, .bool);
    if (stats.profile.null_count > 0) try kinds.append(alloc, .null);
    if (stats.profile.object_count > 0) try kinds.append(alloc, .object);
    if (stats.profile.array_count > 0 and stats.profile.scalarKindCount() == 0) try kinds.append(alloc, .array);
    if (kinds.items.len == 0) return null;

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (kinds.items) |kind| {
        const fold = algebraic_mod.index.PathFactBucketFoldRequest{
            .kind = .terms,
            .op = .count,
            .bucket_path = request.field,
            .bucket_kind = kind,
            .constraints = constraints,
        };
        var plan = (try algebraic_mod.planner.planPathFactBucketFoldTensorProgramAlloc(alloc, index, fold, request.name)) orelse return null;
        defer plan.deinit(alloc);
        const entries = (try index.scanPathFactBucketFoldEntriesWithTensorProgram(store, fold, plan.access_paths, plan.asProgram(), plan.output)) orelse return null;
        defer {
            for (entries) |*entry| entry.deinit(index.alloc);
            if (entries.len > 0) index.alloc.free(entries);
        }
        for (entries) |entry| {
            const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
            var decoded = decodePathFactTermsAxisAlloc(alloc, entry.group_key) catch continue;
            defer decoded.deinit(alloc);
            if (request.term_prefix.len > 0 and (decoded.kind != .string or !std.mem.startsWith(u8, decoded.value, request.term_prefix))) continue;
            if (request.term_pattern.len > 0 and (decoded.kind != .string or !(try regexMatches(alloc, request.term_pattern, decoded.value)))) continue;
            const bucket_accum = try ensureTermsBucketAccumForOps(alloc, &buckets_accum, entry.group_key, child_ops);
            bucket_accum.count += count;
        }
    }

    for (child_metrics, 0..) |metric, child_idx| {
        const measure_path = metric.field;
        for (kinds.items) |kind| {
            const fold = algebraic_mod.index.PathFactBucketFoldRequest{
                .kind = .terms,
                .op = metric.op,
                .bucket_path = request.field,
                .bucket_kind = kind,
                .measure_path = measure_path,
                .measure_kind = child_measure_kinds[child_idx],
                .constraints = constraints,
            };
            var plan = (try algebraic_mod.planner.planPathFactBucketFoldTensorProgramAlloc(alloc, index, fold, metric.name)) orelse return null;
            defer plan.deinit(alloc);
            const entries = (try index.scanPathFactBucketFoldEntriesWithTensorProgram(store, fold, plan.access_paths, plan.asProgram(), plan.output)) orelse return null;
            defer {
                for (entries) |*entry| entry.deinit(index.alloc);
                if (entries.len > 0) index.alloc.free(entries);
            }
            for (entries) |entry| {
                const bucket_accum = findTermsBucketAccum(&buckets_accum, entry.group_key) orelse continue;
                try bucket_accum.child_folds[child_idx].addRaw(alloc, entry.value);
            }
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(TermsBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsBucketAccum, rhs: TermsBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        var decoded = try decodePathFactTermsAxisAlloc(alloc, candidate.key);
        defer decoded.deinit(alloc);
        buckets[idx] = .{
            .key_json = try pathFactTermKeyJsonAlloc(alloc, decoded.kind, decoded.value),
            .count = candidate.count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds),
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn termsChildAggsAllCardinality(requests: []const SearchAggregationRequest) bool {
    if (requests.len == 0) return false;
    for (requests) |request| {
        if (!std.mem.eql(u8, request.type, "cardinality") or request.field.len == 0) return false;
    }
    return true;
}

fn cardinalityChildrenRequireApproximate(requests: []const SearchAggregationRequest) bool {
    for (requests) |request| {
        if (request.cardinality_mode == .approximate) return true;
    }
    return false;
}

fn computeAlgebraicPathFactTermsCardinalityChildrenAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
    generation: ?u64,
) !?SearchAggregationResult {
    const children = try alloc.alloc(algebraic_mod.index.CardinalityChildRequest, child_requests.len);
    defer if (children.len > 0) alloc.free(children);
    for (child_requests, 0..) |child, i| {
        children[i] = .{
            .name = child.name,
            .field = child.field,
        };
    }

    const partials = (try index.scanDistributedTermsCardinalityPartials(store, request.name, request.field, children, constraints, generation)) orelse return null;
    defer algebraic_mod.distributed.freePartials(index.alloc, partials);

    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    return try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, index, request, constraints, merged);
}

fn computeAlgebraicTermsCardinalityChildrenAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    bucket_field: []const u8,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
    generation: ?u64,
) !?SearchAggregationResult {
    const entries = try index.scalarDocFactEntriesForFieldAlloc(store, .group, bucket_field);
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }
    const constraint_ids = if (constraints.len > 0) try index.docIdsForConstraintsAlloc(store, constraints) else null;
    defer if (constraint_ids) |ids| index.freeDocIds(ids);
    var live_txn: ?docstore_mod.DocStore.Txn = null;
    if (generation != null) live_txn = try store.beginReadTxn();
    defer if (live_txn) |*txn| txn.abort();

    var buckets_accum = std.ArrayListUnmanaged(TermsCardinalityBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (entries) |entry| {
        if (constraint_ids) |ids| {
            if (!aggregationContainsDocId(ids, entry.doc_id)) continue;
        }
        if (live_txn) |*txn| {
            if (!try index.docVisibleAtGenerationTxn(txn, entry.doc_id, generation)) continue;
        }
        const key_text = index.scalarTokenTextAlloc(alloc, entry.scalar) catch continue;
        defer alloc.free(key_text);
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;
        const bucket = try ensureTermsCardinalityBucketAccum(alloc, &buckets_accum, entry.scalar);
        bucket.count += 1;
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsCardinalityBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }
    std.mem.sortUnstable(TermsCardinalityBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsCardinalityBucketAccum, rhs: TermsCardinalityBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    // Build only the canonical group keys that can appear in the response. HLL
    // reads below point-read this bounded set rather than cursor-scanning every
    // materialized group before `terms.size` is applied.
    const selected_group_keys = try index.alloc.alloc([]const u8, limit);
    var selected_group_keys_initialized: usize = 0;
    defer {
        for (selected_group_keys[0..selected_group_keys_initialized]) |key| index.alloc.free(key);
        index.alloc.free(selected_group_keys);
    }
    for (candidates[0..limit], 0..) |candidate, i| {
        selected_group_keys[i] = try index.approxCardinalityGroupKeyForScalarAlloc(candidate.key);
        selected_group_keys_initialized += 1;
    }
    // Per child, estimates are aligned with selected_group_keys/candidates. A
    // null slice means no matching HLL exists and auto mode uses the exact path;
    // a null element means that selected group has no contributed values.
    const child_hll_estimates = try alloc.alloc(?[]?u64, child_requests.len);
    @memset(child_hll_estimates, null);
    defer {
        for (child_hll_estimates) |maybe_estimates| if (maybe_estimates) |estimates| index.alloc.free(estimates);
        alloc.free(child_hll_estimates);
    }
    // Parallel to child_hll_estimates: the HLL standard error for each child served
    // from a sketch, so the emitted result can carry its error budget.
    const child_rel_errors = try alloc.alloc(?f64, child_requests.len);
    defer alloc.free(child_rel_errors);
    for (child_rel_errors) |*e| e.* = null;
    for (child_requests, 0..) |child_request, ci| {
        child_hll_estimates[ci] = null;
        if (child_request.cardinality_mode == .exact) continue;
        // Record the grouped cardinality shape so it can adaptively promote a
        // per-group sketch (no-op unless adaptive.lazy_materialization is on, and
        // only for unconstrained, non-MVCC reads the gate can serve).
        if (constraints.len == 0 and generation == null) {
            index.observeCardinalityForAdaptive(store, bucket_field, child_request.field);
        }
        const maybe_estimates = index.approxCardinalityEstimatesForGroupKeysAlloc(
            store,
            &.{bucket_field},
            child_request.field,
            selected_group_keys,
            constraints,
            generation,
        ) catch |err| switch (err) {
            error.CorruptHllMaterialization => blk: {
                index.recordPlannerFallback("hll_materialization_corrupt", null, null);
                if (child_request.cardinality_mode == .approximate) return err;
                break :blk null;
            },
            else => return err,
        };
        const estimates = maybe_estimates orelse {
            if (child_request.cardinality_mode == .approximate) return error.UnsupportedAggregation;
            continue;
        };
        child_hll_estimates[ci] = estimates;
        child_rel_errors[ci] = try index.hllRelativeErrorForField(store, &.{bucket_field}, child_request.field, constraints, generation);
        // Record that this nested cardinality child is served from a
        // materialized HLL sketch, mirroring the root cardinality path, so
        // planner accounting/observability reflects the HLL routing.
        index.recordPlannerSelected(null, null);
    }

    for (candidates[0..limit], 0..) |candidate, idx| {
        const key_text = try index.scalarTokenTextAlloc(alloc, candidate.key);
        defer alloc.free(key_text);
        const child_constraints = try alloc.alloc(FixedConstraint, constraints.len + 1);
        defer alloc.free(child_constraints);
        @memcpy(child_constraints[0..constraints.len], constraints);
        child_constraints[constraints.len] = .{ .field = bucket_field, .value = key_text };

        const child_results = try alloc.alloc(SearchAggregationResult, child_requests.len);
        var child_filled: usize = 0;
        errdefer {
            for (child_results[0..child_filled]) |*child| child.deinit(alloc);
            alloc.free(child_results);
        }
        for (child_requests, 0..) |child_request, child_idx| {
            const value: u64 = if (child_hll_estimates[child_idx]) |estimates|
                estimates[idx] orelse 0
            else
                (try index.exactCardinalityForFieldAtGenerationAlloc(store, child_request.field, child_constraints, generation)) orelse return null;
            child_results[child_idx] = .{
                .name = child_request.name,
                .field = child_request.field,
                .type = child_request.type,
                .value_json = try cardinalityResultJsonAlloc(alloc, value, child_rel_errors[child_idx]),
            };
            child_filled = child_idx + 1;
        }

        buckets[idx] = .{
            .key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key),
            .count = candidate.count,
            .aggregations = child_results,
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

// Terms over a join with cardinality children: per bucket, the distinct count
// of each child field across the join. The bucket counts come from the
// bucket-count fold; each cardinality child runs an HLL fold grouped by the
// bucket field, whose per-group sketches are then estimated. Returns null when
// the join can't be proven as a distributive fold, so the caller treats it as
// unsupported rather than silently dropping the join (which the non-join path
// would do).
fn computeDerivedJoinTermsCardinalityChildrenAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    bucket_field: []const u8,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
    generation: ?u64,
) !?SearchAggregationResult {
    if (request.algebraic_join == null) return null;
    const query = algebraic_mod.ir.Query{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field,
        .constraints = constraints,
        .join = request.algebraic_join,
    };
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, query);
    defer plan_result.deinit(alloc);
    const count_derived = plan_result.derived_join_fold orelse return null;
    if (count_derived.group_by.len != 1 or !std.mem.eql(u8, count_derived.group_by[0], bucket_field)) return null;

    const count_entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(alloc, index, store, count_derived, request.name, generation)) orelse return null;
    defer {
        for (count_entries) |*entry| entry.deinit(index.alloc);
        if (count_entries.len > 0) index.alloc.free(count_entries);
    }

    var buckets_accum = std.ArrayListUnmanaged(TermsCardinalityBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }
    for (count_entries) |entry| {
        const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != 1) continue;
        const key = decoded[0];
        const key_text = index.scalarTokenTextAlloc(alloc, key) catch continue;
        defer alloc.free(key_text);
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;
        const bucket = try ensureTermsCardinalityBucketAccum(alloc, &buckets_accum, key);
        bucket.count += count;
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsCardinalityBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }
    stable_sort.sort(TermsCardinalityBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsCardinalityBucketAccum, rhs: TermsCardinalityBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);
    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;

    // Per cardinality child: an HLL fold grouped by the bucket field; estimate
    // each group's sketch into a (group_key -> distinct count) map.
    const HllEstimateMap = std.StringHashMapUnmanaged(u64);
    const child_hll_maps = try alloc.alloc(?HllEstimateMap, child_requests.len);
    defer {
        for (child_hll_maps) |*maybe_map| {
            if (maybe_map.*) |*map| {
                var it = map.keyIterator();
                while (it.next()) |key| alloc.free(key.*);
                map.deinit(alloc);
            }
        }
        alloc.free(child_hll_maps);
    }
    for (child_hll_maps) |*m| m.* = null;
    const child_rel_err = algebraic_mod.hll.relativeErrorForPrecision(algebraic_mod.hll.default_precision);
    for (child_requests, 0..) |child_request, ci| {
        if (child_request.cardinality_mode == .exact) return error.UnsupportedAggregation;
        var hll_fold = count_derived;
        hll_fold.law = .hll;
        hll_fold.measure = child_request.field;
        const child_entries = (try index.scanDerivedJoinFoldEntriesAtGeneration(store, hll_fold, generation)) orelse return error.UnsupportedAggregation;
        defer {
            for (child_entries) |*entry| entry.deinit(index.alloc);
            if (child_entries.len > 0) index.alloc.free(child_entries);
        }
        var map: HllEstimateMap = .empty;
        errdefer {
            var it = map.keyIterator();
            while (it.next()) |key| alloc.free(key.*);
            map.deinit(alloc);
        }
        for (child_entries) |entry| {
            const estimate = try algebraic_mod.hll.estimateEncoded(entry.value);
            const gop = try map.getOrPut(alloc, entry.group_key);
            if (!gop.found_existing) gop.key_ptr.* = try alloc.dupe(u8, entry.group_key);
            gop.value_ptr.* = estimate;
        }
        child_hll_maps[ci] = map;
        index.recordPlannerSelected(null, null);
    }

    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        const child_results = try alloc.alloc(SearchAggregationResult, child_requests.len);
        var child_filled: usize = 0;
        errdefer {
            for (child_results[0..child_filled]) |*child| child.deinit(alloc);
            alloc.free(child_results);
        }
        const group_key = try index.approxCardinalityGroupKeyForScalarAlloc(candidate.key);
        defer index.alloc.free(group_key);
        for (child_requests, 0..) |child_request, child_idx| {
            const map = child_hll_maps[child_idx] orelse return error.UnsupportedAggregation;
            const value: u64 = map.get(group_key) orelse 0;
            child_results[child_idx] = .{
                .name = child_request.name,
                .field = child_request.field,
                .type = child_request.type,
                .value_json = try cardinalityResultJsonAlloc(alloc, value, child_rel_err),
            };
            child_filled = child_idx + 1;
        }
        buckets[idx] = .{
            .key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key),
            .count = candidate.count,
            .aggregations = child_results,
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn pathFactChildMetricMeasureKindsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    metrics: []const algebraic_mod.ir.Metric,
) ![]algebraic_mod.pathfact.Kind {
    const kinds = try alloc.alloc(algebraic_mod.pathfact.Kind, metrics.len);
    errdefer if (kinds.len > 0) alloc.free(kinds);
    for (metrics, 0..) |metric, i| {
        if (metric.op == .count) return error.UnsupportedAggregation;
        const field = metric.field;
        if (!std.mem.startsWith(u8, field, "/")) return error.UnsupportedAggregation;
        var stats = (try index.pathProfileStatsAlloc(store, field)) orelse return error.UnsupportedAggregation;
        defer stats.deinit(index.alloc);
        if (stats.profile.number_count > 0 and
            stats.profile.string_count == 0 and
            stats.profile.bool_count == 0 and
            stats.profile.null_count == 0 and
            stats.profile.object_count == 0 and
            stats.profile.array_count == 0)
        {
            kinds[i] = .number;
            continue;
        }
        if (stats.profile.string_count > 0 and
            stats.profile.string_numeric_parse_success_count == stats.profile.string_count and
            stats.profile.string_numeric_parse_failure_count == 0 and
            stats.profile.number_count == 0 and
            stats.profile.bool_count == 0 and
            stats.profile.null_count == 0 and
            stats.profile.object_count == 0 and
            stats.profile.array_count == 0)
        {
            kinds[i] = .string;
            continue;
        }
        return error.UnsupportedAggregation;
    }
    return kinds;
}

fn computeDerivedJoinTermsAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    child_requests: []const SearchAggregationRequest,
    derived: algebraic_mod.index.DerivedJoinFoldRequest,
    child_derived: []const algebraic_mod.index.DerivedJoinFoldRequest,
    generation: ?u64,
) !?SearchAggregationResult {
    if (derived.op != .count or derived.group_by.len != 1 or derived.measure != null) return null;
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_requests);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    if (child_metrics.len != child_derived.len) return null;
    const child_ops = try alloc.alloc(algebraic_mod.algebra.Op, child_derived.len);
    defer if (child_ops.len > 0) alloc.free(child_ops);
    for (child_derived, 0..) |child, i| {
        if (child.group_by.len != 1 or !std.mem.eql(u8, child.group_by[0], derived.group_by[0])) return null;
        child_ops[i] = child.op;
    }
    const entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(alloc, index, store, derived, request.name, generation)) orelse return null;
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (entries) |entry| {
        const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != 1) continue;
        const key = decoded[0];
        const key_text = index.scalarTokenTextAlloc(alloc, key) catch continue;
        defer alloc.free(key_text);
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;

        const bucket_accum = try ensureTermsBucketAccumForOps(alloc, &buckets_accum, key, child_ops);
        bucket_accum.count += count;
    }
    for (child_derived, 0..) |child, child_idx| {
        const child_entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(alloc, index, store, child, child_metrics[child_idx].name, generation)) orelse continue;
        defer {
            for (child_entries) |*entry| entry.deinit(index.alloc);
            if (child_entries.len > 0) index.alloc.free(child_entries);
        }
        for (child_entries) |entry| {
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != 1) continue;
            const bucket_accum = findTermsBucketAccum(&buckets_accum, decoded[0]) orelse continue;
            try bucket_accum.child_folds[child_idx].addRaw(alloc, entry.value);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(TermsBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsBucketAccum, rhs: TermsBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        buckets[idx] = .{
            .key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key),
            .count = candidate.count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_requests, candidate.child_folds),
        };
        buckets_filled = idx + 1;
    }

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

pub fn algebraicTermsAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (request.field.len == 0 or request.background_query != null) return null;
    const bucket_field = index.fieldConfig(request.field, .group) orelse {
        if (std.mem.startsWith(u8, request.field, "/")) {
            const path_child_aggs = try splitAggregationRequests(alloc, request.aggregations);
            defer path_child_aggs.deinit(alloc);
            if (termsChildAggsAllCardinality(path_child_aggs.primary)) {
                return try algebraicPathFactTermsCardinalityAggregationFromDistributedPartialsAlloc(alloc, index, request, path_child_aggs.primary, path_child_aggs.pipeline, merged);
            }
            return try algebraicPathFactTermsAggregationFromDistributedPartialsAlloc(alloc, index, request, merged);
        }
        return null;
    };
    if (constraintValueForField(index, constraints, bucket_field.name) != null) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    if (termsChildAggsAllCardinality(child_aggs.primary)) {
        return try algebraicTermsCardinalityAggregationFromDistributedPartialsAlloc(alloc, index, request, bucket_field.name, child_aggs.primary, child_aggs.pipeline, merged);
    }
    for (child_aggs.primary) |child| {
        if (!isAlgebraicDocIdMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field.name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    const child_plans = plan_result.child_metrics;
    const bucket_position = fieldPosition(count_plan.materialization.group_by, bucket_field.name) orelse return null;

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, count_plan.materialization.name)) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, partial.canonical_axis) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != count_plan.materialization.group_by.len) continue;
        if (!decodedGroupMatchesConstraints(index, count_plan.materialization, decoded, constraints)) continue;
        const key = decoded[bucket_position];
        const key_text = index.scalarTokenTextAlloc(alloc, key) catch continue;
        defer alloc.free(key_text);
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;

        const bucket_accum = try ensureTermsBucketAccum(alloc, &buckets_accum, key, child_plans);
        bucket_accum.count += count;
        for (child_plans, 0..) |child_plan, child_idx| {
            const raw = distributedPartialValue(merged.rows, partial.canonical_axis, child_plan.materialization.name) orelse continue;
            try bucket_accum.child_folds[child_idx].addRaw(alloc, raw);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(TermsBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsBucketAccum, rhs: TermsBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        buckets[idx] = .{
            .key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key),
            .count = candidate.count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds),
        };
        buckets_filled = idx + 1;
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

pub fn algebraicTermsCardinalityAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    bucket_field: []const u8,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (!termsChildAggsAllCardinality(child_requests)) return null;

    var buckets_accum = std.ArrayListUnmanaged(TermsCardinalityBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, request.name)) continue;
        if (partial.law_id != .count) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, partial.canonical_axis) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != 1) continue;
        const key_text = index.scalarTokenTextAlloc(alloc, decoded[0]) catch continue;
        defer alloc.free(key_text);
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;

        const bucket = try ensureTermsCardinalityBucketAccum(alloc, &buckets_accum, decoded[0]);
        bucket.count += count;
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsCardinalityBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }
    std.mem.sortUnstable(TermsCardinalityBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsCardinalityBucketAccum, rhs: TermsCardinalityBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        const axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{candidate.key});
        defer alloc.free(axis);
        const child_results = try alloc.alloc(SearchAggregationResult, child_requests.len);
        var child_filled: usize = 0;
        errdefer {
            for (child_results[0..child_filled]) |*child| child.deinit(alloc);
            alloc.free(child_results);
        }
        for (child_requests, 0..) |child_request, child_idx| {
            var cardinality: u64 = 0;
            var relative_error: ?f64 = null;
            var found_hll = false;
            if (child_request.cardinality_mode != .exact) {
                for (merged.rows) |row| {
                    if (row.law_id != .hll) continue;
                    if (!std.mem.eql(u8, row.canonical_axis, axis)) continue;
                    if (!(try distributedHllCardinalityMetricMatches(alloc, row.metric, child_request.name))) continue;
                    if (found_hll) return error.InvalidDistributedAlgebraicMerge;
                    cardinality = try algebraic_mod.hll.estimateEncoded(row.value);
                    relative_error = try algebraic_mod.hll.relativeErrorEncoded(row.value);
                    found_hll = true;
                }
                if (!found_hll and child_request.cardinality_mode == .approximate) return error.UnsupportedAggregation;
            }
            // A child/bucket must use one merge law across every shard. Never
            // silently prefer an HLL row over exact distinct-token rows: doing
            // so drops the exact-only shard's contribution and under-counts.
            if (found_hll) {
                for (merged.rows) |row| {
                    if (row.law_id != .count) continue;
                    if (!std.mem.eql(u8, row.canonical_axis, axis)) continue;
                    if (try distributedCardinalityMetricMatches(alloc, row.metric, child_request.name))
                        return error.InvalidDistributedAlgebraicMerge;
                }
            }
            if (!found_hll) {
                for (merged.rows) |row| {
                    if (row.law_id != .count) continue;
                    if (!std.mem.eql(u8, row.canonical_axis, axis)) continue;
                    if (!(try distributedCardinalityMetricMatches(alloc, row.metric, child_request.name))) continue;
                    cardinality += 1;
                }
            }
            child_results[child_idx] = .{
                .name = child_request.name,
                .field = child_request.field,
                .type = child_request.type,
                .value_json = try cardinalityResultJsonAlloc(alloc, cardinality, relative_error),
            };
            child_filled = child_idx + 1;
        }
        buckets[idx] = .{
            .key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key),
            .count = candidate.count,
            .aggregations = child_results,
        };
        buckets_filled = idx + 1;
    }

    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);
    return .{
        .name = request.name,
        .field = bucket_field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn algebraicPathFactTermsCardinalityAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (!termsChildAggsAllCardinality(child_requests)) return null;
    if (cardinalityChildrenRequireApproximate(child_requests)) return error.UnsupportedAggregation;

    var buckets_accum = std.ArrayListUnmanaged(TermsCardinalityBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, request.name)) continue;
        if (partial.law_id != .count) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        var decoded = decodePathFactTermsAxisAlloc(alloc, partial.canonical_axis) catch continue;
        defer decoded.deinit(alloc);
        if (request.term_prefix.len > 0 and (decoded.kind != .string or !std.mem.startsWith(u8, decoded.value, request.term_prefix))) continue;
        if (request.term_pattern.len > 0 and (decoded.kind != .string or !(try regexMatches(alloc, request.term_pattern, decoded.value)))) continue;

        const bucket = try ensureTermsCardinalityBucketAccum(alloc, &buckets_accum, partial.canonical_axis);
        bucket.count += count;
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsCardinalityBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }
    std.mem.sortUnstable(TermsCardinalityBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsCardinalityBucketAccum, rhs: TermsCardinalityBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        var decoded = try decodePathFactTermsAxisAlloc(alloc, candidate.key);
        defer decoded.deinit(alloc);
        const child_results = try alloc.alloc(SearchAggregationResult, child_requests.len);
        var child_filled: usize = 0;
        errdefer {
            for (child_results[0..child_filled]) |*child| child.deinit(alloc);
            alloc.free(child_results);
        }
        for (child_requests, 0..) |child_request, child_idx| {
            var cardinality: u64 = 0;
            for (merged.rows) |row| {
                if (row.law_id != .count) continue;
                if (!std.mem.eql(u8, row.canonical_axis, candidate.key)) continue;
                if (!(try distributedCardinalityMetricMatches(alloc, row.metric, child_request.name))) continue;
                cardinality += 1;
            }
            child_results[child_idx] = .{
                .name = child_request.name,
                .field = child_request.field,
                .type = child_request.type,
                .value_json = try cardinalityResultJsonAlloc(alloc, cardinality, null),
            };
            child_filled = child_idx + 1;
        }
        buckets[idx] = .{
            .key_json = try pathFactTermKeyJsonAlloc(alloc, decoded.kind, decoded.value),
            .count = candidate.count,
            .aggregations = child_results,
        };
        buckets_filled = idx + 1;
    }

    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn algebraicPathFactTermsAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const child_ops = try childOpsForMetricsAlloc(alloc, child_metrics);
    defer if (child_ops.len > 0) alloc.free(child_ops);

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, request.name)) continue;
        if (partial.law_id != .count) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        var decoded = decodePathFactTermsAxisAlloc(alloc, partial.canonical_axis) catch continue;
        defer decoded.deinit(alloc);
        if (request.term_prefix.len > 0 and (decoded.kind != .string or !std.mem.startsWith(u8, decoded.value, request.term_prefix))) continue;
        if (request.term_pattern.len > 0 and (decoded.kind != .string or !(try regexMatches(alloc, request.term_pattern, decoded.value)))) continue;

        const bucket_accum = try ensureTermsBucketAccumForOps(alloc, &buckets_accum, partial.canonical_axis, child_ops);
        bucket_accum.count += count;
        for (child_metrics, 0..) |metric, child_idx| {
            const raw = distributedPartialValueByLaw(merged.rows, partial.canonical_axis, metric.name, algebraic_mod.law.fromOp(metric.op)) orelse continue;
            try bucket_accum.child_folds[child_idx].addRaw(alloc, raw);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(TermsBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsBucketAccum, rhs: TermsBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        var decoded = try decodePathFactTermsAxisAlloc(alloc, candidate.key);
        defer decoded.deinit(alloc);
        buckets[idx] = .{
            .key_json = try pathFactTermKeyJsonAlloc(alloc, decoded.kind, decoded.value),
            .count = candidate.count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds),
        };
        buckets_filled = idx + 1;
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

const OwnedPathFactTermsAxis = struct {
    kind: algebraic_mod.pathfact.Kind,
    value: []u8,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.value);
        self.* = undefined;
    }
};

fn decodePathFactTermsAxisAlloc(alloc: Allocator, axis: []const u8) !OwnedPathFactTermsAxis {
    const parts = try algebraic_mod.token.decodeTupleAlloc(alloc, axis);
    defer {
        for (parts) |part| alloc.free(part);
        alloc.free(parts);
    }
    if (parts.len != 2) return error.InvalidAlgebraicTensorExpr;
    const kind = std.meta.stringToEnum(algebraic_mod.pathfact.Kind, parts[0]) orelse return error.InvalidAlgebraicTensorExpr;
    return .{
        .kind = kind,
        .value = try alloc.dupe(u8, parts[1]),
    };
}

fn pathFactTermKeyJsonAlloc(alloc: Allocator, kind: algebraic_mod.pathfact.Kind, value: []const u8) ![]u8 {
    return switch (kind) {
        .bool => if (std.mem.eql(u8, value, "true") or std.mem.eql(u8, value, "false"))
            try alloc.dupe(u8, value)
        else
            error.InvalidAlgebraicTensorExpr,
        .number => blk: {
            _ = std.fmt.parseFloat(f64, value) catch return error.InvalidAlgebraicTensorExpr;
            break :blk try alloc.dupe(u8, value);
        },
        .string => try std.json.Stringify.valueAlloc(alloc, value, .{}),
        .null => if (value.len == 0) try alloc.dupe(u8, "null") else error.InvalidAlgebraicTensorExpr,
        .object => if (value.len == 0) try alloc.dupe(u8, "{\"kind\":\"object\",\"structural\":true}") else error.InvalidAlgebraicTensorExpr,
        .array => if (value.len == 0) try alloc.dupe(u8, "{\"kind\":\"array\",\"structural\":true}") else error.InvalidAlgebraicTensorExpr,
    };
}

pub fn algebraicDistributedTermsMaterializationsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?[][]const u8 {
    if (request.field.len == 0 or request.background_query != null) return null;
    const bucket_field = index.fieldConfig(request.field, .group) orelse return null;
    if (constraintValueForField(index, constraints, bucket_field.name) != null) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field.name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    return try materializedExpressionNamesOwnedAlloc(alloc, count_plan, plan_result.child_metrics);
}

pub fn algebraicMetricAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    const op = algebraic_mod.algebra.Op.parse(request.type) orelse return null;
    const query = algebraic_mod.ir.Query{
        .kind = .metric,
        .aggregation_name = request.name,
        .constraints = constraints,
        .metric = .{ .name = request.name, .op = op, .field = request.field },
    };
    const plan = algebraic_mod.planner.planMetricQuery(index, query).metric orelse return null;

    const raw = try algebraicDistributedMetricRawForPlanAlloc(alloc, index, plan, constraints, merged);
    defer if (raw) |bytes| alloc.free(bytes);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .value_json = try algebraicMetricValueJsonAlloc(alloc, plan.op, raw),
    };
}

pub fn algebraicCardinalityAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    request: SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (!std.mem.eql(u8, request.type, "cardinality") or request.field.len == 0) return null;
    if (request.cardinality_mode != .exact) {
        var encoded: ?[]const u8 = null;
        for (merged.rows) |row| {
            if (row.law_id != .hll) continue;
            if (!(try distributedHllCardinalityMetricMatches(alloc, row.metric, request.name))) continue;
            if (encoded != null) return error.InvalidDistributedAlgebraicMerge;
            encoded = row.value;
        }
        if (encoded) |sketch| {
            return .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = try cardinalityResultJsonAlloc(
                    alloc,
                    try algebraic_mod.hll.estimateEncoded(sketch),
                    try algebraic_mod.hll.relativeErrorEncoded(sketch),
                ),
            };
        }
        if (request.cardinality_mode == .approximate) return error.UnsupportedAggregation;
    }
    var count: u64 = 0;
    for (merged.rows) |row| {
        if (row.law_id != .count) continue;
        if (!(try distributedCardinalityMetricMatches(alloc, row.metric, request.name))) continue;
        count += 1;
    }
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .value_json = try cardinalityResultJsonAlloc(alloc, count, null),
    };
}

fn distributedHllCardinalityMetricMatches(
    alloc: Allocator,
    metric: []const u8,
    aggregation_name: []const u8,
) !bool {
    const parts = algebraic_mod.token.decodeTupleAlloc(alloc, metric) catch return false;
    defer {
        for (parts) |part| alloc.free(part);
        if (parts.len > 0) alloc.free(parts);
    }
    return parts.len == 2 and
        std.mem.eql(u8, parts[0], "cardinality-hll:v1") and
        std.mem.eql(u8, parts[1], aggregation_name);
}

fn distributedCardinalityMetricMatches(
    alloc: Allocator,
    metric: []const u8,
    aggregation_name: []const u8,
) !bool {
    const parts = algebraic_mod.token.decodeTupleAlloc(alloc, metric) catch return false;
    defer {
        for (parts) |part| alloc.free(part);
        if (parts.len > 0) alloc.free(parts);
    }
    return parts.len == 3 and
        std.mem.eql(u8, parts[0], "cardinality:v1") and
        std.mem.eql(u8, parts[1], aggregation_name);
}

pub fn algebraicDistributedMetricMaterializationsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?[][]const u8 {
    const op = algebraic_mod.algebra.Op.parse(request.type) orelse return null;
    if (request.algebraic_join != null) return null;
    const query = algebraic_mod.ir.Query{
        .kind = .metric,
        .aggregation_name = request.name,
        .constraints = constraints,
        .metric = .{ .name = request.name, .op = op, .field = request.field },
    };
    const plan = algebraic_mod.planner.planMetricQuery(index, query).metric orelse return null;
    return try materializedExpressionNamesOwnedAlloc(alloc, plan, &.{});
}

fn algebraicDistributedMetricRawForPlanAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    plan: algebraic_mod.planner.MetricPlan,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?[]u8 {
    if (plan.materialization.group_by.len == constraints.len) {
        const group_key = try groupKeyForMaterializationConstraintsAlloc(alloc, index, plan.materialization, constraints);
        defer alloc.free(group_key);
        const value = distributedPartialValue(merged.rows, group_key, plan.materialization.name) orelse return null;
        return try alloc.dupe(u8, value);
    }

    var fold = AlgebraicMetricFold.init(plan.op);
    defer fold.deinit(alloc);
    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, plan.materialization.name)) continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, partial.canonical_axis) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (!decodedGroupMatchesConstraints(index, plan.materialization, decoded, constraints)) continue;
        try fold.addRaw(alloc, partial.value);
    }
    return try fold.rawAlloc(alloc);
}

fn algebraicStatsMetricPlan(
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    op: algebraic_mod.algebra.Op,
    constraints: []const FixedConstraint,
) ?algebraic_mod.planner.MetricPlan {
    return algebraic_mod.planner.planMetricQuery(index, algebraicStatsMetricQuery(request, op, constraints)).metric;
}

fn appendUniqueOwnedString(
    alloc: Allocator,
    names: *std.ArrayListUnmanaged([]const u8),
    value: []const u8,
) !void {
    for (names.items) |existing| {
        if (std.mem.eql(u8, existing, value)) return;
    }
    try names.append(alloc, try alloc.dupe(u8, value));
}

pub fn algebraicDistributedStatsMaterializationsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?[][]const u8 {
    if (!std.mem.eql(u8, request.type, "stats")) return null;
    if (request.field.len == 0 or request.algebraic_join != null) return null;

    var names = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (names.items) |name| alloc.free(@constCast(name));
        names.deinit(alloc);
    }

    const ops = [_]algebraic_mod.algebra.Op{ .avg, .min, .max, .sumsquares };
    for (ops) |op| {
        const plan = algebraicStatsMetricPlan(index, request, op, constraints) orelse return null;
        const plan_names = try materializedExpressionNamesOwnedAlloc(alloc, plan, &.{});
        defer freeAlgebraicDistributedMaterializations(alloc, plan_names);
        for (plan_names) |name| try appendUniqueOwnedString(alloc, &names, name);
    }
    return try names.toOwnedSlice(alloc);
}

pub fn algebraicStatsAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (!std.mem.eql(u8, request.type, "stats")) return null;
    if (request.field.len == 0 or request.algebraic_join != null) return null;

    const avg_plan = algebraicStatsMetricPlan(index, request, .avg, constraints) orelse return null;
    const min_plan = algebraicStatsMetricPlan(index, request, .min, constraints) orelse return null;
    const max_plan = algebraicStatsMetricPlan(index, request, .max, constraints) orelse return null;
    const sum_squares_plan = algebraicStatsMetricPlan(index, request, .sumsquares, constraints) orelse return null;

    const avg_raw = try algebraicDistributedMetricRawForPlanAlloc(alloc, index, avg_plan, constraints, merged);
    defer if (avg_raw) |bytes| alloc.free(bytes);
    const min_raw = try algebraicDistributedMetricRawForPlanAlloc(alloc, index, min_plan, constraints, merged);
    defer if (min_raw) |bytes| alloc.free(bytes);
    const max_raw = try algebraicDistributedMetricRawForPlanAlloc(alloc, index, max_plan, constraints, merged);
    defer if (max_raw) |bytes| alloc.free(bytes);
    const sum_squares_raw = try algebraicDistributedMetricRawForPlanAlloc(alloc, index, sum_squares_plan, constraints, merged);
    defer if (sum_squares_raw) |bytes| alloc.free(bytes);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .value_json = (try algebraicStatsValueJsonAlloc(alloc, avg_raw, min_raw, max_raw, sum_squares_raw)) orelse return null,
    };
}

pub fn algebraicDateHistogramAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    return algebraicDateHistogramAggregationFromDistributedPartialsWithContextAlloc(alloc, index, request, constraints, merged, .{});
}

pub fn algebraicDateHistogramAggregationFromDistributedPartialsWithContextAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
    ctx: Context,
) !?SearchAggregationResult {
    var reserved = false;
    var controlled = ctx;
    controlled.histogram_budget_reserved = &reserved;
    var result = (try algebraicDateHistogramAggregationFromDistributedPartialsImpl(alloc, index, request, constraints, merged, controlled)) orelse return null;
    errdefer result.deinit(alloc);
    if (!reserved) {
        if (request.min_doc_count == 0) try completeDateHistogram(alloc, request, &result, controlled) else try reserveDateHistogramOutput(request, result.buckets.len, controlled);
    }
    return result;
}

fn algebraicDateHistogramAggregationFromDistributedPartialsImpl(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
    ctx: Context,
) !?SearchAggregationResult {
    if (request.field.len == 0) return null;
    const bucket_name = algebraicBucketName(request) orelse return null;
    const interval = parseDateInterval(request) catch return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    if (termsChildAggsAllCardinality(child_aggs.primary)) {
        return try algebraicHistogramCardinalityAggregationFromDistributedPartialsAlloc(alloc, index, request, true, child_aggs.primary, child_aggs.pipeline, merged, ctx);
    }
    const time_field = index.fieldConfig(request.field, .time) orelse return null;
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .date_histogram,
        .aggregation_name = request.name,
        .time_field = time_field.name,
        .time_bucket = bucket_name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    const child_plans = plan_result.child_metrics;

    var buckets_accum = std.ArrayListUnmanaged(DateBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, count_plan.materialization.name)) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, partial.canonical_axis) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != 2) continue;
        _ = (try parseRfc3339ToSignedNs(decoded[0])) orelse continue;
        const inner_group = algebraic_mod.token.decodeTupleAlloc(alloc, decoded[1]) catch continue;
        defer {
            for (inner_group) |item| alloc.free(item);
            alloc.free(inner_group);
        }
        if (inner_group.len != count_plan.materialization.group_by.len) continue;
        if (!decodedGroupMatchesConstraints(index, count_plan.materialization, inner_group, constraints)) continue;

        const bucket_accum = try ensureDateBucketAccum(alloc, &buckets_accum, decoded[0], child_plans);
        bucket_accum.count += count;
        for (child_plans, 0..) |child_plan, child_idx| {
            const raw = distributedPartialValue(merged.rows, partial.canonical_axis, child_plan.materialization.name) orelse continue;
            try bucket_accum.child_folds[child_idx].addRaw(alloc, raw);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(DateBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(DateBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: DateBucketAccum, rhs: DateBucketAccum) bool {
            return @import("../../datetime.zig").parseRfc3339ToSignedNs(lhs.bucket_start).? < @import("../../datetime.zig").parseRfc3339ToSignedNs(rhs.bucket_start).?;
        }
    }.lessThan);

    const bucket_keys = if (request.min_doc_count == 0 and candidates.len > 0) blk: {
        const first_ns = (try parseRfc3339ToSignedNs(candidates[0].bucket_start)) orelse return null;
        const last_ns = (try parseRfc3339ToSignedNs(candidates[candidates.len - 1].bucket_start)) orelse return null;
        break :blk try fillDateHistogramBucketKeys(alloc, first_ns, last_ns, interval);
    } else blk: {
        const keys = try alloc.alloc(i128, candidates.len);
        errdefer alloc.free(keys);
        for (candidates, 0..) |candidate, i| {
            keys[i] = (try parseRfc3339ToSignedNs(candidate.bucket_start)) orelse return null;
        }
        break :blk keys;
    };
    defer if (bucket_keys.len > 0) alloc.free(bucket_keys);
    try reserveLegacyHistogramOutput(alloc, request, bucket_keys, ctx);

    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    var candidate_index: usize = 0;
    for (bucket_keys, 0..) |bucket_key, idx| {
        const formatted = try formatRfc3339Bucket(alloc, bucket_key);
        defer alloc.free(formatted);
        const key_json = try std.json.Stringify.valueAlloc(alloc, formatted, .{});
        errdefer alloc.free(key_json);
        var candidate_opt: ?DateBucketAccum = null;
        while (candidate_index < candidates.len) {
            const candidate = candidates[candidate_index];
            const candidate_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(candidate.bucket_start) orelse return error.InvalidAggregation;
            if (candidate_ns < bucket_key) {
                candidate_index += 1;
                continue;
            }
            if (candidate_ns == bucket_key) candidate_opt = candidate;
            break;
        }
        const nested = if (candidate_opt) |candidate|
            try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds)
        else
            try alloc.alloc(SearchAggregationResult, 0);
        buckets[idx] = .{
            .key_json = key_json,
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
    }

    try completeLegacyHistogramBuckets(alloc, request, child_aggs.primary, &buckets, ctx);
    buckets_filled = buckets.len;
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

pub fn algebraicDistributedDateHistogramMaterializationsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?[][]const u8 {
    if (request.field.len == 0) return null;
    const time_field = index.fieldConfig(request.field, .time) orelse return null;
    const bucket_name = algebraicBucketName(request) orelse return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .date_histogram,
        .aggregation_name = request.name,
        .time_field = time_field.name,
        .time_bucket = bucket_name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    return try materializedExpressionNamesOwnedAlloc(alloc, count_plan, plan_result.child_metrics);
}

pub fn algebraicDateRangeAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    {
        const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
        defer child_aggs.deinit(alloc);
        if (termsChildAggsAllCardinality(child_aggs.primary)) {
            return try algebraicRangeCardinalityAggregationFromDistributedPartialsAlloc(alloc, index, request, false, child_aggs.primary, child_aggs.pipeline, merged);
        }
    }
    if (try algebraicDistributedDateRangePlanAlloc(alloc, index, request, constraints)) |plan_result_value| {
        var plan_result = plan_result_value;
        defer plan_result.deinit(alloc);
        const count_plan = plan_result.count_metric orelse return null;
        const child_plans = plan_result.child_metrics;
        const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
        defer child_aggs.deinit(alloc);
        const child_ops = try childOpsForPlansAlloc(alloc, child_plans);
        defer if (child_ops.len > 0) alloc.free(child_ops);

        var buckets_accum = std.ArrayListUnmanaged(HistogramBucketAccum).empty;
        defer {
            for (buckets_accum.items) |*item| item.deinit(alloc);
            buckets_accum.deinit(alloc);
        }

        for (merged.rows) |partial| {
            if (!std.mem.eql(u8, partial.metric, count_plan.materialization.name)) continue;
            const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, partial.canonical_axis) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != 2) continue;
            const bucket_ns = (try parseRfc3339ToSignedNs(decoded[0])) orelse continue;
            const inner_group = algebraic_mod.token.decodeTupleAlloc(alloc, decoded[1]) catch continue;
            defer {
                for (inner_group) |item| alloc.free(item);
                alloc.free(inner_group);
            }
            if (inner_group.len != count_plan.materialization.group_by.len) continue;
            if (!decodedGroupMatchesConstraints(index, count_plan.materialization, inner_group, constraints)) continue;

            for (request.date_ranges, 0..) |range_spec, range_idx| {
                const start_ns = if (range_spec.start) |start| (try parseRfc3339ToSignedNs(start)) orelse continue else null;
                const end_ns = if (range_spec.end) |end| (try parseRfc3339ToSignedNs(end)) orelse continue else null;
                if (!matchesDateRangeValue(bucket_ns, start_ns, end_ns)) continue;
                const bucket_accum = try ensureHistogramBucketAccumForOps(alloc, &buckets_accum, @intCast(range_idx), child_ops);
                bucket_accum.count += count;
                for (child_plans, 0..) |child_plan, child_idx| {
                    const raw = distributedPartialValue(merged.rows, partial.canonical_axis, child_plan.materialization.name) orelse continue;
                    try bucket_accum.child_folds[child_idx].addRaw(alloc, raw);
                }
            }
        }

        if (exceedsAlgebraicResultBucketLimit(index, request.date_ranges.len)) return error.AlgebraicResultBucketLimit;
        var buckets = try alloc.alloc(SearchAggregationBucket, request.date_ranges.len);
        var buckets_filled: usize = 0;
        errdefer {
            for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
            alloc.free(buckets);
        }
        for (request.date_ranges, 0..) |range_spec, idx| {
            const candidate_opt = findHistogramBucketInSlice(buckets_accum.items, @intCast(idx));
            buckets[idx] = .{
                .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
                .count = if (candidate_opt) |candidate| candidate.count else 0,
                .aggregations = if (candidate_opt) |candidate|
                    try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds)
                else
                    try emptyMetricResults(alloc, child_aggs.primary),
            };
            buckets_filled = idx + 1;
        }

        try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .buckets = buckets,
        };
    }

    return try algebraicDocFactDateRangeAggregationFromDistributedPartialsAlloc(alloc, index, request, merged);
}

pub fn algebraicDistributedDateRangeMaterializationsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?[][]const u8 {
    var plan_result = (try algebraicDistributedDateRangePlanAlloc(alloc, index, request, constraints)) orelse return null;
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    return try materializedExpressionNamesOwnedAlloc(alloc, count_plan, plan_result.child_metrics);
}

fn algebraicDistributedDateRangePlanAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?algebraic_mod.planner.PlanResult {
    if (request.field.len == 0 or request.date_ranges.len == 0 or request.ranges.len > 0 or request.distance_ranges.len > 0) return null;
    const time_field = index.fieldConfig(request.field, .time) orelse return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);

    for (index.config().materializations) |mat| {
        const op = algebraic_mod.algebra.Op.parse(mat.op) orelse continue;
        if (op != .count or mat.time == null or mat.bucket == null) continue;
        if (!std.mem.eql(u8, mat.time.?, time_field.name)) continue;
        const interval = dateIntervalFromBucketName(mat.bucket.?) orelse continue;
        if (!dateRangesAlignToInterval(request.date_ranges, interval)) continue;
        var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
            .kind = .date_histogram,
            .aggregation_name = request.name,
            .time_field = time_field.name,
            .time_bucket = mat.bucket.?,
            .constraints = constraints,
            .child_metrics = child_metrics,
        });
        if (plan_result.count_metric == null) {
            plan_result.deinit(alloc);
            continue;
        }
        return plan_result;
    }
    return null;
}

fn dateIntervalFromBucketName(bucket: []const u8) ?search_agg_mod.DateInterval {
    return search_agg_mod.parseDateInterval("", bucket, "") catch
        (search_agg_mod.parseDateInterval(bucket, "", "") catch null);
}

fn dateRangesAlignToInterval(ranges: []const DateRangeRequest, interval: search_agg_mod.DateInterval) bool {
    for (ranges) |range| {
        if (range.start) |start| {
            const ns = (parseRfc3339ToSignedNs(start) catch return false) orelse return false;
            if ((search_agg_mod.truncateSignedToInterval(ns, interval) catch return false) != ns) return false;
        }
        if (range.end) |end| {
            const ns = (parseRfc3339ToSignedNs(end) catch return false) orelse return false;
            if ((search_agg_mod.truncateSignedToInterval(ns, interval) catch return false) != ns) return false;
        }
    }
    return true;
}

pub fn algebraicHistogramAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (request.field.len == 0 or request.interval <= 0) return null;
    {
        const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
        defer child_aggs.deinit(alloc);
        if (termsChildAggsAllCardinality(child_aggs.primary)) {
            return try algebraicHistogramCardinalityAggregationFromDistributedPartialsAlloc(alloc, index, request, false, child_aggs.primary, child_aggs.pipeline, merged, .{});
        }
    }
    const bucket_field = index.fieldConfig(request.field, .group) orelse {
        if (index.fieldConfig(request.field, .measure) != null) {
            return try algebraicDocFactHistogramAggregationFromDistributedPartialsAlloc(alloc, index, request, merged);
        }
        if (std.mem.startsWith(u8, request.field, "/")) {
            return try algebraicDocFactHistogramAggregationFromDistributedPartialsAlloc(alloc, index, request, merged);
        }
        return null;
    };
    const bucket_kind = algebraic_mod.value.kindFromFieldType(bucket_field.type);
    if (bucket_kind != .number and bucket_kind != .integer) return null;
    if (constraintValueForField(index, constraints, bucket_field.name) != null) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field.name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    const child_plans = plan_result.child_metrics;
    const bucket_position = fieldPosition(count_plan.materialization.group_by, bucket_field.name) orelse return null;
    const child_ops = try childOpsForPlansAlloc(alloc, child_plans);
    defer if (child_ops.len > 0) alloc.free(child_ops);

    var buckets_accum = std.ArrayListUnmanaged(HistogramBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, count_plan.materialization.name)) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, partial.canonical_axis) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != count_plan.materialization.group_by.len) continue;
        if (!decodedGroupMatchesConstraints(index, count_plan.materialization, decoded, constraints)) continue;
        const key_text = index.scalarTokenTextAlloc(alloc, decoded[bucket_position]) catch continue;
        defer alloc.free(key_text);
        const numeric = std.fmt.parseFloat(f64, key_text) catch continue;
        const bucket_index: i64 = @intFromFloat(@floor(numeric / request.interval));
        const bucket_accum = try ensureHistogramBucketAccumForOps(alloc, &buckets_accum, bucket_index, child_ops);
        bucket_accum.count += count;
        for (child_plans, 0..) |child_plan, child_idx| {
            const raw = distributedPartialValue(merged.rows, partial.canonical_axis, child_plan.materialization.name) orelse continue;
            try bucket_accum.child_folds[child_idx].addRaw(alloc, raw);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(HistogramBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(HistogramBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: HistogramBucketAccum, rhs: HistogramBucketAccum) bool {
            return lhs.bucket_index < rhs.bucket_index;
        }
    }.lessThan);

    const keys = if (request.min_doc_count == 0 and candidates.len > 0)
        try fillHistogramBucketKeys(alloc, candidates[0].bucket_index, candidates[candidates.len - 1].bucket_index)
    else blk: {
        const owned = try alloc.alloc(i64, candidates.len);
        errdefer alloc.free(owned);
        for (candidates, 0..) |candidate, i| owned[i] = candidate.bucket_index;
        break :blk owned;
    };
    defer if (keys.len > 0) alloc.free(keys);
    if (exceedsAlgebraicResultBucketLimit(index, keys.len)) return error.AlgebraicResultBucketLimit;

    var buckets = try alloc.alloc(SearchAggregationBucket, keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (keys, 0..) |bucket_index, i| {
        const candidate_opt = findHistogramBucketInSlice(candidates, bucket_index);
        const nested = if (candidate_opt) |candidate|
            try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds)
        else
            try emptyMetricResults(alloc, child_aggs.primary);
        buckets[i] = .{
            .key_json = try std.fmt.allocPrint(alloc, "{d}", .{@as(f64, @floatFromInt(bucket_index)) * request.interval}),
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = nested,
        };
        buckets_filled = i + 1;
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn algebraicDocFactHistogramAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const child_ops = try childOpsForMetricsAlloc(alloc, child_metrics);
    defer if (child_ops.len > 0) alloc.free(child_ops);

    var buckets_accum = std.ArrayListUnmanaged(HistogramBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, request.name)) continue;
        if (partial.law_id != .count) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        const bucket_index = std.fmt.parseInt(i64, partial.canonical_axis, 10) catch continue;
        const bucket_accum = try ensureHistogramBucketAccumForOps(alloc, &buckets_accum, bucket_index, child_ops);
        bucket_accum.count += count;
    }
    for (child_metrics, 0..) |metric, child_idx| {
        const law_id = algebraic_mod.law.fromOp(metric.op);
        for (merged.rows) |partial| {
            if (!std.mem.eql(u8, partial.metric, metric.name)) continue;
            if (partial.law_id != law_id) continue;
            const bucket_index = std.fmt.parseInt(i64, partial.canonical_axis, 10) catch continue;
            const bucket_accum = try ensureHistogramBucketAccumForOps(alloc, &buckets_accum, bucket_index, child_ops);
            try bucket_accum.child_folds[child_idx].addRaw(alloc, partial.value);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(HistogramBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(HistogramBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: HistogramBucketAccum, rhs: HistogramBucketAccum) bool {
            return lhs.bucket_index < rhs.bucket_index;
        }
    }.lessThan);

    const keys = if (request.min_doc_count == 0 and candidates.len > 0)
        try fillHistogramBucketKeys(alloc, candidates[0].bucket_index, candidates[candidates.len - 1].bucket_index)
    else blk: {
        const owned = try alloc.alloc(i64, candidates.len);
        errdefer alloc.free(owned);
        for (candidates, 0..) |candidate, i| owned[i] = candidate.bucket_index;
        break :blk owned;
    };
    defer if (keys.len > 0) alloc.free(keys);
    if (exceedsAlgebraicResultBucketLimit(index, keys.len)) return error.AlgebraicResultBucketLimit;

    var buckets = try alloc.alloc(SearchAggregationBucket, keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (keys, 0..) |bucket_index, i| {
        const candidate_opt = findHistogramBucketInSlice(candidates, bucket_index);
        buckets[i] = .{
            .key_json = try std.fmt.allocPrint(alloc, "{d}", .{@as(f64, @floatFromInt(bucket_index)) * request.interval}),
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = if (candidate_opt) |candidate|
                try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds)
            else
                try emptyMetricResults(alloc, child_aggs.primary),
        };
        buckets_filled = i + 1;
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

pub fn algebraicDistributedHistogramMaterializationsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?[][]const u8 {
    if (request.field.len == 0 or request.interval <= 0) return null;
    const bucket_field = index.fieldConfig(request.field, .group) orelse return null;
    const bucket_kind = algebraic_mod.value.kindFromFieldType(bucket_field.type);
    if (bucket_kind != .number and bucket_kind != .integer) return null;
    if (constraintValueForField(index, constraints, bucket_field.name) != null) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field.name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    return try materializedExpressionNamesOwnedAlloc(alloc, count_plan, plan_result.child_metrics);
}

pub fn algebraicRangeAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (request.field.len == 0 or request.ranges.len == 0 or request.date_ranges.len > 0 or request.distance_ranges.len > 0) return null;
    {
        const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
        defer child_aggs.deinit(alloc);
        if (termsChildAggsAllCardinality(child_aggs.primary)) {
            return try algebraicRangeCardinalityAggregationFromDistributedPartialsAlloc(alloc, index, request, true, child_aggs.primary, child_aggs.pipeline, merged);
        }
    }
    const bucket_field = index.fieldConfig(request.field, .group) orelse {
        if (index.fieldConfig(request.field, .measure) != null) {
            return try algebraicDocFactRangeAggregationFromDistributedPartialsAlloc(alloc, index, request, merged);
        }
        if (std.mem.startsWith(u8, request.field, "/")) {
            return try algebraicDocFactRangeAggregationFromDistributedPartialsAlloc(alloc, index, request, merged);
        }
        return null;
    };
    const bucket_kind = algebraic_mod.value.kindFromFieldType(bucket_field.type);
    if (bucket_kind != .number and bucket_kind != .integer) return null;
    if (constraintValueForField(index, constraints, bucket_field.name) != null) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field.name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    const child_plans = plan_result.child_metrics;
    const bucket_position = fieldPosition(count_plan.materialization.group_by, bucket_field.name) orelse return null;
    const child_ops = try childOpsForPlansAlloc(alloc, child_plans);
    defer if (child_ops.len > 0) alloc.free(child_ops);

    var buckets_accum = std.ArrayListUnmanaged(HistogramBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, count_plan.materialization.name)) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, partial.canonical_axis) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != count_plan.materialization.group_by.len) continue;
        if (!decodedGroupMatchesConstraints(index, count_plan.materialization, decoded, constraints)) continue;
        const key_text = index.scalarTokenTextAlloc(alloc, decoded[bucket_position]) catch continue;
        defer alloc.free(key_text);
        const numeric = std.fmt.parseFloat(f64, key_text) catch continue;
        for (request.ranges, 0..) |range_spec, range_idx| {
            if (!matchesNumericRangeValue(numeric, range_spec)) continue;
            const bucket_accum = try ensureHistogramBucketAccumForOps(alloc, &buckets_accum, @intCast(range_idx), child_ops);
            bucket_accum.count += count;
            for (child_plans, 0..) |child_plan, child_idx| {
                const raw = distributedPartialValue(merged.rows, partial.canonical_axis, child_plan.materialization.name) orelse continue;
                try bucket_accum.child_folds[child_idx].addRaw(alloc, raw);
            }
        }
    }

    if (exceedsAlgebraicResultBucketLimit(index, request.ranges.len)) return error.AlgebraicResultBucketLimit;
    var buckets = try alloc.alloc(SearchAggregationBucket, request.ranges.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (request.ranges, 0..) |range_spec, idx| {
        const candidate_opt = findHistogramBucketInSlice(buckets_accum.items, @intCast(idx));
        buckets[idx] = .{
            .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = if (candidate_opt) |candidate|
                try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds)
            else
                try emptyMetricResults(alloc, child_aggs.primary),
        };
        buckets_filled = idx + 1;
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn algebraicDocFactRangeAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const child_ops = try childOpsForMetricsAlloc(alloc, child_metrics);
    defer if (child_ops.len > 0) alloc.free(child_ops);
    if (exceedsAlgebraicResultBucketLimit(index, request.ranges.len)) return error.AlgebraicResultBucketLimit;

    var buckets = try alloc.alloc(SearchAggregationBucket, request.ranges.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (request.ranges, 0..) |range_spec, idx| {
        const axis = try numericRangeAxisAlloc(alloc, range_spec);
        defer alloc.free(axis);
        const raw = distributedPartialValue(merged.rows, axis, request.name);
        const count = if (raw) |value| algebraic_mod.algebra.parseI64(value) catch 0 else 0;
        const child_folds = try alloc.alloc(AlgebraicMetricFold, child_ops.len);
        errdefer alloc.free(child_folds);
        for (child_ops, 0..) |op, child_idx| {
            child_folds[child_idx] = AlgebraicMetricFold.init(op);
            const metric = child_metrics[child_idx];
            const child_raw = distributedPartialValueByLaw(merged.rows, axis, metric.name, algebraic_mod.law.fromOp(metric.op)) orelse continue;
            try child_folds[child_idx].addRaw(alloc, child_raw);
        }
        defer {
            for (child_folds) |*fold| fold.deinit(alloc);
            if (child_folds.len > 0) alloc.free(child_folds);
        }
        buckets[idx] = .{
            .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
            .count = count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, child_folds),
        };
        buckets_filled = idx + 1;
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn numericRangeAxisAlloc(alloc: Allocator, range_spec: NumericRangeRequest) ![]u8 {
    const start_text = if (range_spec.start) |value| try std.fmt.allocPrint(alloc, "{d}", .{value}) else null;
    defer if (start_text) |bytes| alloc.free(bytes);
    const end_text = if (range_spec.end) |value| try std.fmt.allocPrint(alloc, "{d}", .{value}) else null;
    defer if (end_text) |bytes| alloc.free(bytes);
    return try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ start_text orelse "", end_text orelse "" });
}

fn algebraicDocFactDateRangeAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    if (request.field.len == 0 or request.date_ranges.len == 0 or request.ranges.len > 0 or request.distance_ranges.len > 0) return null;
    if (index.fieldConfig(request.field, .time) == null and !std.mem.startsWith(u8, request.field, "/")) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const child_ops = try childOpsForMetricsAlloc(alloc, child_metrics);
    defer if (child_ops.len > 0) alloc.free(child_ops);
    if (exceedsAlgebraicResultBucketLimit(index, request.date_ranges.len)) return error.AlgebraicResultBucketLimit;

    var buckets = try alloc.alloc(SearchAggregationBucket, request.date_ranges.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (request.date_ranges, 0..) |range_spec, idx| {
        const axis = try dateRangeAxisAlloc(alloc, range_spec);
        defer alloc.free(axis);
        const raw = distributedPartialValue(merged.rows, axis, request.name);
        const count = if (raw) |value| algebraic_mod.algebra.parseI64(value) catch 0 else 0;
        const child_folds = try alloc.alloc(AlgebraicMetricFold, child_ops.len);
        errdefer alloc.free(child_folds);
        for (child_ops, 0..) |op, child_idx| {
            child_folds[child_idx] = AlgebraicMetricFold.init(op);
            const metric = child_metrics[child_idx];
            const child_raw = distributedPartialValueByLaw(merged.rows, axis, metric.name, algebraic_mod.law.fromOp(metric.op)) orelse continue;
            try child_folds[child_idx].addRaw(alloc, child_raw);
        }
        defer {
            for (child_folds) |*fold| fold.deinit(alloc);
            if (child_folds.len > 0) alloc.free(child_folds);
        }
        buckets[idx] = .{
            .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
            .count = count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, child_folds),
        };
        buckets_filled = idx + 1;
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn dateRangeAxisAlloc(alloc: Allocator, range_spec: DateRangeRequest) ![]u8 {
    return try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ range_spec.start orelse "", range_spec.end orelse "" });
}

fn algebraicRangeCardinalityAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    numeric: bool,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
) !?SearchAggregationResult {
    _ = index;
    if (!termsChildAggsAllCardinality(child_requests)) return null;
    if (cardinalityChildrenRequireApproximate(child_requests)) return error.UnsupportedAggregation;
    const bucket_count = if (numeric) request.ranges.len else request.date_ranges.len;
    if (bucket_count == 0) return null;
    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_count);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (0..bucket_count) |idx| {
        const axis = if (numeric)
            try numericRangeAxisAlloc(alloc, request.ranges[idx])
        else
            try dateRangeAxisAlloc(alloc, request.date_ranges[idx]);
        defer alloc.free(axis);
        const canonical_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{axis});
        defer alloc.free(canonical_axis);
        const raw = distributedPartialValue(merged.rows, canonical_axis, request.name);
        const count = if (raw) |value| algebraic_mod.algebra.parseI64(value) catch 0 else 0;
        const child_results = try alloc.alloc(SearchAggregationResult, child_requests.len);
        var child_filled: usize = 0;
        errdefer {
            for (child_results[0..child_filled]) |*child| child.deinit(alloc);
            alloc.free(child_results);
        }
        for (child_requests, 0..) |child_request, child_idx| {
            var cardinality: u64 = 0;
            for (merged.rows) |row| {
                if (row.law_id != .count) continue;
                if (!std.mem.eql(u8, row.canonical_axis, canonical_axis)) continue;
                if (!(try distributedCardinalityMetricMatches(alloc, row.metric, child_request.name))) continue;
                cardinality += 1;
            }
            child_results[child_idx] = .{
                .name = child_request.name,
                .field = child_request.field,
                .type = child_request.type,
                .value_json = try cardinalityResultJsonAlloc(alloc, cardinality, null),
            };
            child_filled = child_idx + 1;
        }
        const range_name = if (numeric) request.ranges[idx].name else request.date_ranges[idx].name;
        buckets[idx] = .{
            .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_name}),
            .count = count,
            .aggregations = child_results,
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn algebraicHistogramCardinalityAggregationFromDistributedPartialsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    date: bool,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
    merged: algebraic_mod.distributed.MergeSet,
    ctx: Context,
) !?SearchAggregationResult {
    if (!termsChildAggsAllCardinality(child_requests)) return null;
    if (cardinalityChildrenRequireApproximate(child_requests)) return error.UnsupportedAggregation;
    const date_interval = if (date) parseDateInterval(request) catch return null else undefined;

    var buckets_accum = std.ArrayListUnmanaged(HistogramCardinalityBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (merged.rows) |partial| {
        if (!std.mem.eql(u8, partial.metric, request.name)) continue;
        if (partial.law_id != .count) continue;
        const count = algebraic_mod.algebra.parseI64(partial.value) catch continue;
        const axis = try distributedSingleAxisAlloc(alloc, partial.canonical_axis);
        defer alloc.free(axis);
        if (date) {
            _ = (try parseRfc3339ToSignedNs(axis)) orelse continue;
        } else {
            _ = std.fmt.parseInt(i64, axis, 10) catch continue;
        }
        const bucket = try ensureHistogramCardinalityBucketAccum(alloc, &buckets_accum, axis);
        bucket.count += count;
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(HistogramCardinalityBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    if (date) {
        std.mem.sortUnstable(HistogramCardinalityBucketAccum, candidates, {}, struct {
            fn lessThan(_: void, lhs: HistogramCardinalityBucketAccum, rhs: HistogramCardinalityBucketAccum) bool {
                return std.mem.order(u8, lhs.axis, rhs.axis) == .lt;
            }
        }.lessThan);
    } else {
        std.mem.sortUnstable(HistogramCardinalityBucketAccum, candidates, {}, struct {
            fn lessThan(_: void, lhs: HistogramCardinalityBucketAccum, rhs: HistogramCardinalityBucketAccum) bool {
                const left = std.fmt.parseInt(i64, lhs.axis, 10) catch 0;
                const right = std.fmt.parseInt(i64, rhs.axis, 10) catch 0;
                return left < right;
            }
        }.lessThan);
    }

    const numeric_keys = if (!date and request.min_doc_count == 0 and candidates.len > 0) blk: {
        const first = std.fmt.parseInt(i64, candidates[0].axis, 10) catch return null;
        const last = std.fmt.parseInt(i64, candidates[candidates.len - 1].axis, 10) catch return null;
        break :blk try fillHistogramBucketKeys(alloc, first, last);
    } else try alloc.alloc(i64, 0);
    defer if (numeric_keys.len > 0) alloc.free(numeric_keys);
    const date_keys = if (date and request.min_doc_count == 0 and candidates.len > 0) blk: {
        const first_ns = (try parseRfc3339ToSignedNs(candidates[0].axis)) orelse return null;
        const last_ns = (try parseRfc3339ToSignedNs(candidates[candidates.len - 1].axis)) orelse return null;
        break :blk try fillDateHistogramBucketKeys(alloc, first_ns, last_ns, date_interval);
    } else try alloc.alloc(i128, 0);
    defer if (date_keys.len > 0) alloc.free(date_keys);

    const bucket_count = if (date)
        (if (date_keys.len > 0) date_keys.len else candidates.len)
    else
        (if (numeric_keys.len > 0) numeric_keys.len else candidates.len);
    if (exceedsAlgebraicResultBucketLimit(index, bucket_count)) return error.AlgebraicResultBucketLimit;

    if (date) try reserveDateHistogramOutput(request, bucket_count, ctx);
    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_count);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (0..bucket_count) |i| {
        const axis = if (date) blk: {
            if (date_keys.len > 0) break :blk try formatRfc3339Bucket(alloc, date_keys[i]);
            break :blk try alloc.dupe(u8, candidates[i].axis);
        } else blk: {
            if (numeric_keys.len > 0) break :blk try std.fmt.allocPrint(alloc, "{d}", .{numeric_keys[i]});
            break :blk try alloc.dupe(u8, candidates[i].axis);
        };
        defer alloc.free(axis);
        const candidate_opt = findHistogramCardinalityBucket(candidates, axis);
        const child_results = try alloc.alloc(SearchAggregationResult, child_requests.len);
        var child_filled: usize = 0;
        errdefer {
            for (child_results[0..child_filled]) |*child| child.deinit(alloc);
            alloc.free(child_results);
        }
        const canonical_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{axis});
        defer alloc.free(canonical_axis);
        for (child_requests, 0..) |child_request, child_idx| {
            var cardinality: u64 = 0;
            for (merged.rows) |row| {
                if (row.law_id != .count) continue;
                if (!std.mem.eql(u8, row.canonical_axis, canonical_axis)) continue;
                if (!(try distributedCardinalityMetricMatches(alloc, row.metric, child_request.name))) continue;
                cardinality += 1;
            }
            child_results[child_idx] = .{
                .name = child_request.name,
                .field = child_request.field,
                .type = child_request.type,
                .value_json = try cardinalityResultJsonAlloc(alloc, cardinality, null),
            };
            child_filled = child_idx + 1;
        }
        buckets[i] = .{
            .key_json = if (date)
                try std.json.Stringify.valueAlloc(alloc, axis, .{})
            else blk: {
                const bucket_index = std.fmt.parseInt(i64, axis, 10) catch 0;
                break :blk try std.fmt.allocPrint(alloc, "{d}", .{@as(f64, @floatFromInt(bucket_index)) * request.interval});
            },
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = child_results,
        };
        buckets_filled = i + 1;
    }
    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

const HistogramCardinalityBucketAccum = struct {
    axis: []u8,
    count: i64 = 0,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.axis);
        self.* = undefined;
    }
};

fn ensureHistogramCardinalityBucketAccum(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(HistogramCardinalityBucketAccum),
    axis: []const u8,
) !*HistogramCardinalityBucketAccum {
    for (buckets_accum.items) |*bucket| {
        if (std.mem.eql(u8, bucket.axis, axis)) return bucket;
    }
    try buckets_accum.append(alloc, .{ .axis = try alloc.dupe(u8, axis) });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn findHistogramCardinalityBucket(
    candidates: []const HistogramCardinalityBucketAccum,
    axis: []const u8,
) ?HistogramCardinalityBucketAccum {
    for (candidates) |candidate| {
        if (std.mem.eql(u8, candidate.axis, axis)) return candidate;
    }
    return null;
}

fn distributedSingleAxisAlloc(alloc: Allocator, canonical_axis: []const u8) ![]u8 {
    const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, canonical_axis) catch return error.UnsupportedAggregation;
    defer {
        for (decoded) |item| alloc.free(item);
        if (decoded.len > 0) alloc.free(decoded);
    }
    if (decoded.len != 1) return error.UnsupportedAggregation;
    return try alloc.dupe(u8, decoded[0]);
}

pub fn algebraicDistributedRangeMaterializationsAlloc(
    alloc: Allocator,
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
) !?[][]const u8 {
    if (request.field.len == 0 or request.ranges.len == 0 or request.date_ranges.len > 0 or request.distance_ranges.len > 0) return null;
    const bucket_field = index.fieldConfig(request.field, .group) orelse return null;
    const bucket_kind = algebraic_mod.value.kindFromFieldType(bucket_field.type);
    if (bucket_kind != .number and bucket_kind != .integer) return null;
    if (constraintValueForField(index, constraints, bucket_field.name) != null) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field.name,
        .constraints = constraints,
        .child_metrics = child_metrics,
    });
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse return null;
    return try materializedExpressionNamesOwnedAlloc(alloc, count_plan, plan_result.child_metrics);
}

fn childOpsForPlansAlloc(
    alloc: Allocator,
    child_plans: []const algebraic_mod.planner.MetricPlan,
) ![]algebraic_mod.algebra.Op {
    const ops = try alloc.alloc(algebraic_mod.algebra.Op, child_plans.len);
    errdefer if (ops.len > 0) alloc.free(ops);
    for (child_plans, 0..) |child_plan, i| ops[i] = child_plan.op;
    return ops;
}

fn childOpsForMetricsAlloc(
    alloc: Allocator,
    child_metrics: []const algebraic_mod.ir.Metric,
) ![]algebraic_mod.algebra.Op {
    const ops = try alloc.alloc(algebraic_mod.algebra.Op, child_metrics.len);
    errdefer if (ops.len > 0) alloc.free(ops);
    for (child_metrics, 0..) |metric, i| ops[i] = metric.op;
    return ops;
}

const AdaptiveTermsParentCandidate = struct {
    bucket_key: []u8,
    group_key: []u8,
    count: i64,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.bucket_key);
        alloc.free(self.group_key);
        self.* = undefined;
    }
};

const AdaptiveTermsParentCandidates = struct {
    items: []AdaptiveTermsParentCandidate,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        for (self.items) |*item| item.deinit(alloc);
        if (self.items.len > 0) alloc.free(self.items);
        self.* = undefined;
    }
};

fn adaptiveTermsParentCandidatesAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    entries: []const algebraic_mod.index.FoldEntry,
    constraints: []const FixedConstraint,
    request: SearchAggregationRequest,
) !AdaptiveTermsParentCandidates {
    var candidates = std.ArrayListUnmanaged(AdaptiveTermsParentCandidate).empty;
    errdefer {
        for (candidates.items) |*item| item.deinit(alloc);
        candidates.deinit(alloc);
    }
    const bucket_position: usize = 0;
    for (entries) |entry| {
        const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != constraints.len + 1) continue;
        if (!decodedAdaptiveGroupMatchesConstraints(index, decoded, constraints, 1)) continue;
        const key = decoded[bucket_position];
        const key_text = index.scalarTokenTextAlloc(alloc, key) catch continue;
        defer alloc.free(key_text);
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key_text, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key_text))) continue;
        var bucket_key = try alloc.dupe(u8, key);
        errdefer if (bucket_key.len > 0) alloc.free(bucket_key);
        var group_key = try alloc.dupe(u8, entry.group_key);
        errdefer if (group_key.len > 0) alloc.free(group_key);
        try candidates.append(alloc, .{
            .bucket_key = bucket_key,
            .group_key = group_key,
            .count = count,
        });
        bucket_key = &.{};
        group_key = &.{};
    }
    return .{
        .items = try candidates.toOwnedSlice(alloc),
    };
}

fn computeAdaptiveTermsAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    bucket_field_name: []const u8,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
) !?SearchAggregationResult {
    const query = algebraic_mod.ir.Query{
        .kind = .terms,
        .aggregation_name = request.name,
        .bucket_field = bucket_field_name,
        .constraints = constraints,
    };
    const recommendation = try algebraic_mod.adaptive.recommendationAlloc(alloc, query);
    defer alloc.free(recommendation);
    const count_materialization_id = (try index.readyAdaptiveMaterializationIdAlloc(store, recommendation)) orelse return null;
    defer index.alloc.free(count_materialization_id);
    if (!proveAdaptiveTensorRead(count_materialization_id, .count, adaptiveTensorOutputDims(.terms, true, false))) return null;
    const entries = (try index.scanAdaptiveTensorEntriesForRecommendation(store, recommendation)) orelse return null;
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }
    var parent_candidates = try adaptiveTermsParentCandidatesAlloc(alloc, index, entries, constraints, request);
    defer parent_candidates.deinit(alloc);
    const child_adaptive = (try adaptiveChildMetricPlansAlloc(alloc, index, store, .terms, bucket_field_name, null, null, constraints, child_requests)) orelse return null;
    defer child_adaptive.deinit(alloc, index.alloc);
    const scan_budget = index.config().max_planner_scan_rows orelse 4096;
    const estimated_child_scan_rows = try estimateAdaptiveChildScanRowsUpTo(index, store, child_adaptive, scan_budget +| 1);
    const child_read_plan = adaptiveChildReadPlan(adaptiveChildReadCosts(index, parent_candidates.items.len, child_adaptive.ops.len, estimated_child_scan_rows));
    var child_entries: ?AdaptiveChildEntrySets = null;
    switch (child_read_plan) {
        .indexed_scan => {
            child_entries = (try adaptiveChildEntrySetsAlloc(alloc, index, store, child_adaptive)) orelse return null;
        },
        .point_lookup => {},
    }
    defer if (child_entries) |sets| sets.deinit(alloc, index.alloc);

    var buckets_accum = std.ArrayListUnmanaged(TermsBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }
    for (parent_candidates.items) |candidate| {
        const bucket_accum = try ensureAdaptiveTermsBucketAccum(alloc, &buckets_accum, candidate.bucket_key, child_adaptive.ops);
        bucket_accum.count += candidate.count;
        for (child_adaptive.ops, 0..) |_, child_idx| {
            if (child_entries) |sets| {
                if (sets.valueFor(child_idx, candidate.group_key)) |bytes| {
                    try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
                }
            } else if (try adaptiveChildRawPointLookupAlloc(index, store, child_adaptive, child_idx, candidate.group_key, null)) |raw_result| {
                var owned_raw = raw_result;
                defer owned_raw.deinit(index.alloc);
                if (owned_raw.raw) |bytes| {
                    try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
                }
            }
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(TermsBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }
    std.mem.sortUnstable(TermsBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: TermsBucketAccum, rhs: TermsBucketAccum) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < candidates.len) @intCast(request.size) else candidates.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (candidates[0..limit], 0..) |candidate, idx| {
        buckets[idx] = .{
            .key_json = try index.scalarTokenJsonAlloc(alloc, candidate.key),
            .count = candidate.count,
            .aggregations = try algebraicNestedMetricFoldResults(alloc, child_requests, candidate.child_folds),
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn distributedPartialValue(rows: []const algebraic_mod.distributed.Merged, canonical_axis: []const u8, metric: []const u8) ?[]const u8 {
    for (rows) |row| {
        if (std.mem.eql(u8, row.metric, metric) and std.mem.eql(u8, row.canonical_axis, canonical_axis)) return row.value;
    }
    return null;
}

fn distributedPartialValueByLaw(rows: []const algebraic_mod.distributed.Merged, canonical_axis: []const u8, metric: []const u8, law_id: algebraic_mod.law.Id) ?[]const u8 {
    for (rows) |row| {
        if (row.law_id == law_id and std.mem.eql(u8, row.metric, metric) and std.mem.eql(u8, row.canonical_axis, canonical_axis)) return row.value;
    }
    return null;
}

fn materializedExpressionNamesAlloc(
    alloc: Allocator,
    count_plan: algebraic_mod.planner.MetricPlan,
    child_plans: []const algebraic_mod.planner.MetricPlan,
) ![][]const u8 {
    const names = try alloc.alloc([]const u8, child_plans.len + 1);
    names[0] = count_plan.materialization.name;
    for (child_plans, 0..) |child_plan, i| names[i + 1] = child_plan.materialization.name;
    return names;
}

fn materializedExpressionNamesFromTensorProgramOutputsAlloc(
    alloc: Allocator,
    program_plan: algebraic_mod.planner.TensorProgramQueryPlan,
) ![][]const u8 {
    const proof = try algebraic_mod.ir.tensorProgramProof(alloc, program_plan.access_paths, program_plan.asProgram());
    if (!proof.safe()) return error.UnsupportedAggregation;
    const single_output = [_]algebraic_mod.ir.TensorProgramRef{program_plan.output};
    const output_refs = if (program_plan.outputs.len > 0) program_plan.outputs else single_output[0..];
    const names = try alloc.alloc([]const u8, output_refs.len);
    errdefer if (names.len > 0) alloc.free(names);
    for (output_refs, 0..) |output_ref, i| {
        const step_idx = switch (output_ref) {
            .step => |idx| idx,
            .input => return error.UnsupportedAggregation,
        };
        if (step_idx >= program_plan.steps.len) return error.UnsupportedAggregation;
        const expr = program_plan.steps[step_idx].expr;
        if (expr.layout == null or expr.layout.? != .materialized_tensor) return error.UnsupportedAggregation;
        if (expr.fragment != .reduce and expr.fragment != .join) return error.UnsupportedAggregation;
        if (expr.law_id == null) return error.UnsupportedAggregation;
        names[i] = expr.semantic_id orelse expr.owner orelse return error.UnsupportedAggregation;
    }
    return names;
}

fn materializedExpressionNamesOwnedAlloc(
    alloc: Allocator,
    count_plan: algebraic_mod.planner.MetricPlan,
    child_plans: []const algebraic_mod.planner.MetricPlan,
) ![][]const u8 {
    const names = try alloc.alloc([]const u8, child_plans.len + 1);
    var initialized: usize = 0;
    errdefer {
        for (names[0..initialized]) |name| alloc.free(@constCast(name));
        alloc.free(names);
    }
    names[0] = try alloc.dupe(u8, count_plan.materialization.name);
    initialized = 1;
    for (child_plans, 0..) |child_plan, i| {
        names[i + 1] = try alloc.dupe(u8, child_plan.materialization.name);
        initialized = i + 2;
    }
    return names;
}

pub fn freeAlgebraicDistributedMaterializations(alloc: Allocator, names: []const []const u8) void {
    for (names) |name| alloc.free(@constCast(name));
    if (names.len > 0) alloc.free(@constCast(names));
}

fn ensureTermsBucketAccum(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(TermsBucketAccum),
    key: []const u8,
    child_plans: []const algebraic_mod.planner.MetricPlan,
) !*TermsBucketAccum {
    for (buckets_accum.items) |*item| {
        if (std.mem.eql(u8, item.key, key)) return item;
    }
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_plans.len);
    errdefer alloc.free(child_folds);
    for (child_plans, 0..) |child_plan, i| child_folds[i] = AlgebraicMetricFold.init(child_plan.op);
    try buckets_accum.append(alloc, .{
        .key = try alloc.dupe(u8, key),
        .count = 0,
        .child_folds = child_folds,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn ensureTermsCardinalityBucketAccum(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(TermsCardinalityBucketAccum),
    key: []const u8,
) !*TermsCardinalityBucketAccum {
    for (buckets_accum.items) |*item| {
        if (std.mem.eql(u8, item.key, key)) return item;
    }
    try buckets_accum.append(alloc, .{
        .key = try alloc.dupe(u8, key),
        .count = 0,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn findTermsBucketAccum(
    buckets_accum: *std.ArrayListUnmanaged(TermsBucketAccum),
    key: []const u8,
) ?*TermsBucketAccum {
    for (buckets_accum.items) |*item| {
        if (std.mem.eql(u8, item.key, key)) return item;
    }
    return null;
}

fn ensureTermsBucketAccumForOps(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(TermsBucketAccum),
    key: []const u8,
    child_ops: []const algebraic_mod.algebra.Op,
) !*TermsBucketAccum {
    if (findTermsBucketAccum(buckets_accum, key)) |item| return item;
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_ops.len);
    errdefer alloc.free(child_folds);
    for (child_ops, 0..) |op, i| child_folds[i] = AlgebraicMetricFold.init(op);
    try buckets_accum.append(alloc, .{
        .key = try alloc.dupe(u8, key),
        .count = 0,
        .child_folds = child_folds,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn ensureDateBucketAccum(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(DateBucketAccum),
    bucket_start: []const u8,
    child_plans: []const algebraic_mod.planner.MetricPlan,
) !*DateBucketAccum {
    for (buckets_accum.items) |*item| {
        if (std.mem.eql(u8, item.bucket_start, bucket_start)) return item;
    }
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_plans.len);
    errdefer alloc.free(child_folds);
    for (child_plans, 0..) |child_plan, i| child_folds[i] = AlgebraicMetricFold.init(child_plan.op);
    try buckets_accum.append(alloc, .{
        .bucket_start = try alloc.dupe(u8, bucket_start),
        .count = 0,
        .child_folds = child_folds,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn findDateBucketAccum(
    buckets_accum: *std.ArrayListUnmanaged(DateBucketAccum),
    bucket_start: []const u8,
) ?*DateBucketAccum {
    for (buckets_accum.items) |*item| {
        if (std.mem.eql(u8, item.bucket_start, bucket_start)) return item;
    }
    return null;
}

fn findHistogramBucketAccum(
    buckets_accum: *std.ArrayListUnmanaged(HistogramBucketAccum),
    bucket_index: i64,
) ?*HistogramBucketAccum {
    for (buckets_accum.items) |*item| {
        if (item.bucket_index == bucket_index) return item;
    }
    return null;
}

fn ensureHistogramBucketAccumForOps(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(HistogramBucketAccum),
    bucket_index: i64,
    child_ops: []const algebraic_mod.algebra.Op,
) !*HistogramBucketAccum {
    if (findHistogramBucketAccum(buckets_accum, bucket_index)) |item| return item;
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_ops.len);
    errdefer alloc.free(child_folds);
    for (child_ops, 0..) |op, i| child_folds[i] = AlgebraicMetricFold.init(op);
    try buckets_accum.append(alloc, .{
        .bucket_index = bucket_index,
        .count = 0,
        .child_folds = child_folds,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn ensureDateBucketAccumForOps(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(DateBucketAccum),
    bucket_start: []const u8,
    child_ops: []const algebraic_mod.algebra.Op,
) !*DateBucketAccum {
    if (findDateBucketAccum(buckets_accum, bucket_start)) |item| return item;
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_ops.len);
    errdefer alloc.free(child_folds);
    for (child_ops, 0..) |op, i| child_folds[i] = AlgebraicMetricFold.init(op);
    try buckets_accum.append(alloc, .{
        .bucket_start = try alloc.dupe(u8, bucket_start),
        .count = 0,
        .child_folds = child_folds,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

const AdaptiveChildMetricPlans = struct {
    materialization_ids: [][]u8,
    recommendations: [][]u8,
    ops: []algebraic_mod.algebra.Op,

    pub fn deinit(self: AdaptiveChildMetricPlans, alloc: Allocator, index_alloc: Allocator) void {
        for (self.materialization_ids) |materialization_id| index_alloc.free(materialization_id);
        for (self.recommendations) |recommendation| alloc.free(recommendation);
        if (self.materialization_ids.len > 0) alloc.free(self.materialization_ids);
        if (self.recommendations.len > 0) alloc.free(self.recommendations);
        if (self.ops.len > 0) alloc.free(self.ops);
    }
};

const AdaptiveChildReadCosts = struct {
    parent_candidate_count: usize,
    child_metric_count: usize,
    estimated_point_lookup_rows: usize,
    estimated_child_scan_rows: usize,
    scan_budget: usize,
};

const AdaptiveChildReadPlan = enum {
    point_lookup,
    indexed_scan,
};

fn adaptiveChildReadCosts(
    index: *const algebraic_mod.index.Index,
    parent_candidate_count: usize,
    child_metric_count: usize,
    estimated_child_scan_rows: usize,
) AdaptiveChildReadCosts {
    return .{
        .parent_candidate_count = parent_candidate_count,
        .child_metric_count = child_metric_count,
        .estimated_point_lookup_rows = saturatingMul(parent_candidate_count, child_metric_count),
        .estimated_child_scan_rows = estimated_child_scan_rows,
        .scan_budget = index.config().max_planner_scan_rows orelse 4096,
    };
}

fn estimateAdaptiveChildScanRowsUpTo(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    plans: AdaptiveChildMetricPlans,
    limit: usize,
) !usize {
    var total: usize = 0;
    for (plans.recommendations) |recommendation| {
        const remaining = limit -| total;
        if (remaining == 0) return limit;
        const child_rows = (try index.countAdaptiveTensorRowsForRecommendationUpTo(store, recommendation, remaining)) orelse return limit;
        total = saturatingAdd(total, child_rows);
        if (total >= limit) return limit;
    }
    return total;
}

fn adaptiveChildReadPlan(
    costs: AdaptiveChildReadCosts,
) AdaptiveChildReadPlan {
    if (costs.child_metric_count == 0) return .point_lookup;
    if (costs.parent_candidate_count == 0) return .point_lookup;
    if (costs.estimated_point_lookup_rows <= costs.estimated_child_scan_rows) return .point_lookup;
    if (costs.estimated_child_scan_rows > costs.scan_budget) return .point_lookup;
    return .indexed_scan;
}

test "adaptive child read planner avoids scans over budget" {
    try std.testing.expectEqual(AdaptiveChildReadPlan.point_lookup, adaptiveChildReadPlan(.{
        .parent_candidate_count = 10,
        .child_metric_count = 2,
        .estimated_point_lookup_rows = 20,
        .estimated_child_scan_rows = 101,
        .scan_budget = 100,
    }));
    try std.testing.expectEqual(AdaptiveChildReadPlan.indexed_scan, adaptiveChildReadPlan(.{
        .parent_candidate_count = 10,
        .child_metric_count = 2,
        .estimated_point_lookup_rows = 20,
        .estimated_child_scan_rows = 19,
        .scan_budget = 100,
    }));
}

fn saturatingMul(lhs: usize, rhs: usize) usize {
    return std.math.mul(usize, lhs, rhs) catch std.math.maxInt(usize);
}

fn saturatingAdd(lhs: usize, rhs: usize) usize {
    return std.math.add(usize, lhs, rhs) catch std.math.maxInt(usize);
}

fn adaptiveChildRawPointLookupAlloc(
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    plans: AdaptiveChildMetricPlans,
    child_idx: usize,
    group_key: []const u8,
    bucket: ?[]const u8,
) !?algebraic_mod.index.AdaptiveRawResult {
    if (child_idx >= plans.materialization_ids.len or child_idx >= plans.recommendations.len) return null;
    if (try index.adaptiveMaterializedExpressionRawValueForRecommendationAlloc(
        store,
        plans.recommendations[child_idx],
        group_key,
        bucket,
    )) |expr_raw| {
        return expr_raw;
    }
    return .{
        .raw = try index.adaptiveTensorRawValueAlloc(
            store,
            plans.materialization_ids[child_idx],
            group_key,
            bucket,
        ),
    };
}

const AdaptiveChildEntrySets = struct {
    entries: [][]algebraic_mod.index.FoldEntry,
    maps: []std.StringHashMapUnmanaged([]const u8),

    pub fn deinit(self: AdaptiveChildEntrySets, alloc: Allocator, index_alloc: Allocator) void {
        for (self.maps) |*map| map.deinit(alloc);
        if (self.maps.len > 0) alloc.free(self.maps);
        for (self.entries) |entries| {
            for (entries) |*entry| entry.deinit(index_alloc);
            if (entries.len > 0) index_alloc.free(entries);
        }
        if (self.entries.len > 0) alloc.free(self.entries);
    }

    fn valueFor(self: AdaptiveChildEntrySets, child_idx: usize, group_key: []const u8) ?[]const u8 {
        if (child_idx >= self.entries.len) return null;
        return self.maps[child_idx].get(group_key);
    }
};

fn adaptiveChildEntrySetsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    plans: AdaptiveChildMetricPlans,
) !?AdaptiveChildEntrySets {
    const entries = try alloc.alloc([]algebraic_mod.index.FoldEntry, plans.recommendations.len);
    var filled: usize = 0;
    errdefer {
        for (entries[0..filled]) |child_entries| {
            for (child_entries) |*entry| entry.deinit(index.alloc);
            if (child_entries.len > 0) index.alloc.free(child_entries);
        }
        if (entries.len > 0) alloc.free(entries);
    }
    const maps = try alloc.alloc(std.StringHashMapUnmanaged([]const u8), plans.recommendations.len);
    var maps_filled: usize = 0;
    for (maps) |*map| map.* = .empty;
    errdefer {
        for (maps[0..maps_filled]) |*map| map.deinit(alloc);
        if (maps.len > 0) alloc.free(maps);
    }
    for (plans.recommendations, 0..) |recommendation, i| {
        entries[i] = (try index.scanAdaptiveTensorEntriesForRecommendation(store, recommendation)) orelse {
            for (maps[0..maps_filled]) |*map| map.deinit(alloc);
            if (maps.len > 0) alloc.free(maps);
            for (entries[0..filled]) |child_entries| {
                for (child_entries) |*entry| entry.deinit(index.alloc);
                if (child_entries.len > 0) index.alloc.free(child_entries);
            }
            if (entries.len > 0) alloc.free(entries);
            return null;
        };
        filled = i + 1;
        maps_filled = i + 1;
        for (entries[i]) |entry| {
            try maps[i].put(alloc, entry.group_key, entry.value);
        }
    }
    return .{ .entries = entries, .maps = maps };
}

fn adaptiveChildMetricPlansAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    kind: algebraic_mod.ir.QueryKind,
    bucket_field: ?[]const u8,
    time_field: ?[]const u8,
    time_bucket: ?[]const u8,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
) !?AdaptiveChildMetricPlans {
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_requests);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const materialization_ids = try alloc.alloc([]u8, child_metrics.len);
    var filled: usize = 0;
    errdefer {
        for (materialization_ids[0..filled]) |materialization_id| index.alloc.free(materialization_id);
        if (materialization_ids.len > 0) alloc.free(materialization_ids);
    }
    const recommendations = try alloc.alloc([]u8, child_metrics.len);
    var recommendations_filled: usize = 0;
    errdefer {
        for (recommendations[0..recommendations_filled]) |recommendation| alloc.free(recommendation);
        if (recommendations.len > 0) alloc.free(recommendations);
    }
    const ops = try alloc.alloc(algebraic_mod.algebra.Op, child_metrics.len);
    errdefer if (ops.len > 0) alloc.free(ops);

    for (child_metrics, 0..) |child, i| {
        const op = child.op;
        ops[i] = op;
        const recommendation = try algebraic_mod.adaptive.recommendationAlloc(alloc, .{
            .kind = kind,
            .aggregation_name = child.name,
            .bucket_field = bucket_field,
            .time_field = time_field,
            .time_bucket = time_bucket,
            .constraints = constraints,
            .metric = .{ .name = child.name, .op = op, .field = child.field },
        });
        recommendations[i] = recommendation;
        recommendations_filled = i + 1;
        materialization_ids[i] = (try index.readyAdaptiveMaterializationIdAlloc(store, recommendation)) orelse {
            for (recommendations[0..recommendations_filled]) |owned_recommendation| alloc.free(owned_recommendation);
            for (materialization_ids[0..filled]) |materialization_id| index.alloc.free(materialization_id);
            if (materialization_ids.len > 0) alloc.free(materialization_ids);
            if (recommendations.len > 0) alloc.free(recommendations);
            if (ops.len > 0) alloc.free(ops);
            return null;
        };
        if (!proveAdaptiveTensorRead(
            materialization_ids[i],
            op,
            adaptiveTensorOutputDims(kind, bucket_field != null or constraints.len > 0, time_field != null),
        )) {
            index.alloc.free(materialization_ids[i]);
            for (recommendations[0..recommendations_filled]) |owned_recommendation| alloc.free(owned_recommendation);
            for (materialization_ids[0..filled]) |materialization_id| index.alloc.free(materialization_id);
            if (materialization_ids.len > 0) alloc.free(materialization_ids);
            if (recommendations.len > 0) alloc.free(recommendations);
            if (ops.len > 0) alloc.free(ops);
            return null;
        }
        filled = i + 1;
    }
    return .{ .materialization_ids = materialization_ids, .recommendations = recommendations, .ops = ops };
}

fn ensureAdaptiveTermsBucketAccum(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(TermsBucketAccum),
    key: []const u8,
    child_ops: []const algebraic_mod.algebra.Op,
) !*TermsBucketAccum {
    for (buckets_accum.items) |*item| {
        if (std.mem.eql(u8, item.key, key)) return item;
    }
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_ops.len);
    errdefer alloc.free(child_folds);
    for (child_ops, 0..) |op, i| child_folds[i] = AlgebraicMetricFold.init(op);
    try buckets_accum.append(alloc, .{
        .key = try alloc.dupe(u8, key),
        .count = 0,
        .child_folds = child_folds,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn ensureAdaptiveDateBucketAccum(
    alloc: Allocator,
    buckets_accum: *std.ArrayListUnmanaged(DateBucketAccum),
    bucket_start: []const u8,
    child_ops: []const algebraic_mod.algebra.Op,
) !*DateBucketAccum {
    for (buckets_accum.items) |*item| {
        if (std.mem.eql(u8, item.bucket_start, bucket_start)) return item;
    }
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_ops.len);
    errdefer alloc.free(child_folds);
    for (child_ops, 0..) |op, i| child_folds[i] = AlgebraicMetricFold.init(op);
    try buckets_accum.append(alloc, .{
        .bucket_start = try alloc.dupe(u8, bucket_start),
        .count = 0,
        .child_folds = child_folds,
    });
    return &buckets_accum.items[buckets_accum.items.len - 1];
}

fn computeDerivedJoinHistogramAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    child_requests: []const SearchAggregationRequest,
    derived: algebraic_mod.index.DerivedJoinFoldRequest,
    child_derived: []const algebraic_mod.index.DerivedJoinFoldRequest,
    generation: ?u64,
) !?SearchAggregationResult {
    if (derived.op != .count or derived.group_by.len != 0 or derived.measure != null) return null;
    if (derived.histogram_field == null or derived.histogram_role == null or derived.histogram_interval <= 0) return null;
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_requests);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    if (child_metrics.len != child_derived.len) return null;
    const child_ops = try alloc.alloc(algebraic_mod.algebra.Op, child_derived.len);
    defer if (child_ops.len > 0) alloc.free(child_ops);
    for (child_derived, 0..) |child, i| {
        if (child.group_by.len != 0) return null;
        if (!optionalStringEql(child.histogram_field, derived.histogram_field) or child.histogram_role != derived.histogram_role or child.histogram_interval != derived.histogram_interval) return null;
        child_ops[i] = child.op;
    }

    const entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(alloc, index, store, derived, request.name, generation)) orelse return null;
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }

    var buckets_accum = std.ArrayListUnmanaged(HistogramBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (entries) |entry| {
        const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
        const bucket_index = std.fmt.parseInt(i64, entry.group_key, 10) catch continue;
        const bucket_accum = try ensureHistogramBucketAccumForOps(alloc, &buckets_accum, bucket_index, child_ops);
        bucket_accum.count += count;
    }
    for (child_derived, 0..) |child, child_idx| {
        const child_entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(alloc, index, store, child, child_metrics[child_idx].name, generation)) orelse continue;
        defer {
            for (child_entries) |*entry| entry.deinit(index.alloc);
            if (child_entries.len > 0) index.alloc.free(child_entries);
        }
        for (child_entries) |entry| {
            const bucket_index = std.fmt.parseInt(i64, entry.group_key, 10) catch continue;
            const bucket_accum = findHistogramBucketAccum(&buckets_accum, bucket_index) orelse continue;
            try bucket_accum.child_folds[child_idx].addRaw(alloc, entry.value);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(HistogramBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(HistogramBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: HistogramBucketAccum, rhs: HistogramBucketAccum) bool {
            return lhs.bucket_index < rhs.bucket_index;
        }
    }.lessThan);

    const keys = if (request.min_doc_count == 0 and candidates.len > 0)
        try fillHistogramBucketKeys(alloc, candidates[0].bucket_index, candidates[candidates.len - 1].bucket_index)
    else blk: {
        const owned = try alloc.alloc(i64, candidates.len);
        errdefer alloc.free(owned);
        for (candidates, 0..) |candidate, i| owned[i] = candidate.bucket_index;
        break :blk owned;
    };
    defer if (keys.len > 0) alloc.free(keys);
    if (exceedsAlgebraicResultBucketLimit(index, keys.len)) return error.AlgebraicResultBucketLimit;

    var buckets = try alloc.alloc(SearchAggregationBucket, keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (keys, 0..) |bucket_index, i| {
        const candidate_opt = findHistogramBucketInSlice(candidates, bucket_index);
        const nested = if (candidate_opt) |candidate|
            try algebraicNestedMetricFoldResults(alloc, child_requests, candidate.child_folds)
        else
            try emptyMetricResults(alloc, child_requests);
        buckets[i] = .{
            .key_json = try std.fmt.allocPrint(alloc, "{d}", .{@as(f64, @floatFromInt(bucket_index)) * request.interval}),
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = nested,
        };
        buckets_filled = i + 1;
    }
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn findHistogramBucketInSlice(candidates: []const HistogramBucketAccum, bucket_index: i64) ?HistogramBucketAccum {
    for (candidates) |candidate| {
        if (candidate.bucket_index == bucket_index) return candidate;
    }
    return null;
}

fn computeAlgebraicHistogramAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?SearchAggregationResult {
    if (request.field.len == 0 or request.interval <= 0) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    if (termsChildAggsAllCardinality(child_aggs.primary)) {
        const children = try alloc.alloc(algebraic_mod.index.CardinalityChildRequest, child_aggs.primary.len);
        defer if (children.len > 0) alloc.free(children);
        for (child_aggs.primary, 0..) |child, i| {
            children[i] = .{
                .name = child.name,
                .field = child.field,
            };
        }
        const partials = (try index.scanDistributedHistogramCardinalityPartials(
            store,
            request.name,
            request.field,
            .numeric,
            request.interval,
            "",
            children,
            constraints,
            generation,
        )) orelse return null;
        defer algebraic_mod.distributed.freePartials(index.alloc, partials);
        var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
        defer merged.deinit(alloc);
        return try algebraicHistogramCardinalityAggregationFromDistributedPartialsAlloc(alloc, index, request, false, child_aggs.primary, child_aggs.pipeline, merged, .{});
    }
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    if (request.algebraic_join != null) {
        const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
        defer if (child_metrics.len > 0) alloc.free(child_metrics);
        var plan = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, .{
            .kind = .histogram,
            .aggregation_name = request.name,
            .bucket_field = request.field,
            .bucket_interval = request.interval,
            .constraints = constraints,
            .child_metrics = child_metrics,
            .join = request.algebraic_join,
        });
        defer plan.deinit(alloc);
        if (plan.derived_join_fold) |derived| {
            return try computeDerivedJoinHistogramAggregation(
                alloc,
                index,
                store,
                request,
                child_aggs.primary,
                derived,
                plan.derived_child_join_folds,
                generation,
            );
        }
        return null;
    }
    const measure_field = index.fieldConfig(request.field, .measure);
    const group_field = index.fieldConfig(request.field, .group);
    if (measure_field != null and group_field != null) return null;
    const field = measure_field orelse group_field orelse return null;
    const role: algebraic_mod.fact.Role = if (measure_field != null) .measure else .group;
    const kind = algebraic_mod.value.kindFromFieldType(field.type);
    if (kind != .number and kind != .integer) return null;

    const entries = try index.scalarDocFactEntriesForFieldAlloc(store, role, field.name);
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }

    var grouped = std.AutoHashMap(i64, std.ArrayListUnmanaged([]const u8)).init(alloc);
    defer {
        var it_grouped = grouped.iterator();
        while (it_grouped.next()) |entry| entry.value_ptr.deinit(alloc);
        grouped.deinit();
    }
    for (entries) |entry| {
        const scalar = algebraic_mod.value.parseScalarAlloc(alloc, entry.scalar) catch continue;
        defer algebraic_mod.value.deinitScalar(alloc, scalar);
        if (scalar.kind != .number and scalar.kind != .integer) continue;
        const numeric = std.fmt.parseFloat(f64, scalar.canonical) catch continue;
        const bucket_index: i64 = @intFromFloat(@floor(numeric / request.interval));
        const grouped_entry = try grouped.getOrPut(bucket_index);
        if (!grouped_entry.found_existing) grouped_entry.value_ptr.* = .empty;
        try grouped_entry.value_ptr.append(alloc, entry.doc_id);
    }

    var candidates = std.ArrayListUnmanaged(HistogramBucketAccum).empty;
    defer {
        for (candidates.items) |*candidate| candidate.deinit(alloc);
        candidates.deinit(alloc);
    }
    var grouped_it = grouped.iterator();
    while (grouped_it.next()) |entry| {
        const constrained_ids = try algebraicConstrainedDocIdsAlloc(index, store, entry.value_ptr.items, constraints, generation);
        defer if (constrained_ids) |ids| index.freeDocIds(ids);
        const effective_ids: []const []const u8 = if (constrained_ids) |ids| ids else entry.value_ptr.items;
        const count: i64 = @intCast(effective_ids.len);
        if (request.min_doc_count > 0 and count < request.min_doc_count) continue;
        if (count == 0) continue;

        const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
        defer if (child_metrics.len > 0) alloc.free(child_metrics);
        const child_folds = try alloc.alloc(AlgebraicMetricFold, child_metrics.len);
        errdefer alloc.free(child_folds);
        for (child_metrics, 0..) |child, i| {
            child_folds[i] = AlgebraicMetricFold.init(child.op);
            const raw = if (child.op == .count)
                try index.rawMetricForDocIdsAlloc(store, child.op, child.field, effective_ids)
            else blk: {
                const resolved = index.resolveMeasureField(child.field) orelse return error.UnsupportedAggregation;
                break :blk try index.rawMetricForResolvedDocIdsAlloc(store, child.op, resolved, effective_ids);
            };
            defer if (raw) |bytes| index.alloc.free(bytes);
            if (raw) |bytes| try child_folds[i].addRaw(alloc, bytes);
        }
        try candidates.append(alloc, .{
            .bucket_index = entry.key_ptr.*,
            .count = count,
            .child_folds = child_folds,
        });
    }
    if (exceedsAlgebraicResultBucketLimit(index, candidates.items.len)) return error.AlgebraicResultBucketLimit;

    std.mem.sortUnstable(HistogramBucketAccum, candidates.items, {}, struct {
        fn lessThan(_: void, lhs: HistogramBucketAccum, rhs: HistogramBucketAccum) bool {
            return lhs.bucket_index < rhs.bucket_index;
        }
    }.lessThan);

    const keys = if (request.min_doc_count == 0 and candidates.items.len > 0)
        try fillHistogramBucketKeys(alloc, candidates.items[0].bucket_index, candidates.items[candidates.items.len - 1].bucket_index)
    else blk: {
        const owned = try alloc.alloc(i64, candidates.items.len);
        errdefer alloc.free(owned);
        for (candidates.items, 0..) |candidate, i| owned[i] = candidate.bucket_index;
        break :blk owned;
    };
    defer if (keys.len > 0) alloc.free(keys);
    if (exceedsAlgebraicResultBucketLimit(index, keys.len)) return error.AlgebraicResultBucketLimit;

    var buckets = try alloc.alloc(SearchAggregationBucket, keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (keys, 0..) |bucket_index, i| {
        var candidate_opt: ?*HistogramBucketAccum = null;
        for (candidates.items) |*candidate| {
            if (candidate.bucket_index == bucket_index) {
                candidate_opt = candidate;
                break;
            }
        }
        const nested = if (candidate_opt) |candidate|
            try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds)
        else
            try emptyMetricResults(alloc, child_aggs.primary);
        buckets[i] = .{
            .key_json = try std.fmt.allocPrint(alloc, "{d}", .{@as(f64, @floatFromInt(bucket_index)) * request.interval}),
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = nested,
        };
        buckets_filled = i + 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeAlgebraicRangeAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    generation: ?u64,
) !?SearchAggregationResult {
    if (request.field.len == 0) return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicDocIdMetricType(child.type)) return null;
    }
    if (request.distance_ranges.len > 0) return null;

    const has_numeric = request.ranges.len > 0;
    const has_date = request.date_ranges.len > 0;
    if ((@intFromBool(has_numeric) + @intFromBool(has_date)) != 1) return null;

    const bucket_count = if (has_numeric) request.ranges.len else request.date_ranges.len;
    if (exceedsAlgebraicResultBucketLimit(index, bucket_count)) return error.AlgebraicResultBucketLimit;

    if (request.algebraic_join != null) {
        return try computeDerivedJoinRangeAggregation(alloc, index, store, request, child_aggs.primary, child_aggs.pipeline, constraints, has_numeric, generation);
    }

    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_count);
    var filled: usize = 0;
    errdefer {
        for (buckets[0..filled]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }

    if (has_numeric) {
        for (request.ranges, 0..) |range_spec, idx| {
            const filter_json = try algebraicNumericRangeFilterJsonAlloc(alloc, request.field, range_spec);
            defer alloc.free(filter_json);
            const doc_ids = (try index.docIdsForFilterJsonAlloc(store, filter_json)) orelse {
                for (buckets[0..filled]) |*bucket| bucket.deinit(alloc);
                alloc.free(buckets);
                return null;
            };
            defer index.freeDocIds(doc_ids);
            const constrained_ids = try algebraicConstrainedDocIdsAlloc(index, store, doc_ids, constraints, generation);
            defer if (constrained_ids) |ids| index.freeDocIds(ids);
            const effective_ids: []const []const u8 = if (constrained_ids) |ids| ids else doc_ids;
            const nested = try algebraicDocIdMetricResultsAlloc(alloc, index, store, child_aggs.primary, effective_ids);
            errdefer {
                for (nested) |*agg| agg.deinit(alloc);
                if (nested.len > 0) alloc.free(nested);
            }
            buckets[idx] = .{
                .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
                .count = @intCast(effective_ids.len),
                .aggregations = nested,
            };
            filled = idx + 1;
        }
    } else {
        for (request.date_ranges, 0..) |range_spec, idx| {
            const filter_json = try algebraicDateRangeFilterJsonAlloc(alloc, request.field, range_spec);
            defer alloc.free(filter_json);
            const doc_ids = (try index.docIdsForFilterJsonAlloc(store, filter_json)) orelse {
                for (buckets[0..filled]) |*bucket| bucket.deinit(alloc);
                alloc.free(buckets);
                return null;
            };
            defer index.freeDocIds(doc_ids);
            const constrained_ids = try algebraicConstrainedDocIdsAlloc(index, store, doc_ids, constraints, generation);
            defer if (constrained_ids) |ids| index.freeDocIds(ids);
            const effective_ids: []const []const u8 = if (constrained_ids) |ids| ids else doc_ids;
            const nested = try algebraicDocIdMetricResultsAlloc(alloc, index, store, child_aggs.primary, effective_ids);
            errdefer {
                for (nested) |*agg| agg.deinit(alloc);
                if (nested.len > 0) alloc.free(nested);
            }
            buckets[idx] = .{
                .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
                .count = @intCast(effective_ids.len),
                .aggregations = nested,
            };
            filled = idx + 1;
        }
    }

    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

const DerivedJoinRangeField = struct {
    name: []const u8,
    role: algebraic_mod.fact.Role,
    kind: algebraic_mod.index.DerivedJoinRangeKind,
};

fn computeDerivedJoinRangeAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    child_requests: []const SearchAggregationRequest,
    pipeline_requests: []const SearchAggregationRequest,
    constraints: []const FixedConstraint,
    numeric: bool,
    generation: ?u64,
) !?SearchAggregationResult {
    const range_field = derivedJoinRangeField(index, request.field, if (numeric) .numeric else .date) orelse return null;
    const bucket_count = if (numeric) request.ranges.len else request.date_ranges.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_count);
    var filled: usize = 0;
    errdefer {
        for (buckets[0..filled]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }

    if (numeric) {
        for (request.ranges, 0..) |range_spec, idx| {
            const start_text: ?[]u8 = if (range_spec.start) |start| try std.fmt.allocPrint(alloc, "{d}", .{start}) else null;
            defer if (start_text) |text| alloc.free(text);
            const end_text: ?[]u8 = if (range_spec.end) |end| try std.fmt.allocPrint(alloc, "{d}", .{end}) else null;
            defer if (end_text) |text| alloc.free(text);
            buckets[idx] = try computeDerivedJoinRangeBucket(
                alloc,
                index,
                store,
                request,
                child_requests,
                constraints,
                range_field,
                range_spec.name,
                start_text,
                end_text,
                generation,
            ) orelse return null;
            filled = idx + 1;
        }
    } else {
        for (request.date_ranges, 0..) |range_spec, idx| {
            buckets[idx] = try computeDerivedJoinRangeBucket(
                alloc,
                index,
                store,
                request,
                child_requests,
                constraints,
                range_field,
                range_spec.name,
                range_spec.start,
                range_spec.end,
                generation,
            ) orelse return null;
            filled = idx + 1;
        }
    }

    try applyPipelineAggregations(alloc, pipeline_requests, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeDerivedJoinRangeBucket(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    child_requests: []const SearchAggregationRequest,
    constraints: []const FixedConstraint,
    range_field: DerivedJoinRangeField,
    range_name: []const u8,
    range_start: ?[]const u8,
    range_end: ?[]const u8,
    generation: ?u64,
) !?SearchAggregationBucket {
    const count_fold = derivedJoinRangeFoldRequest(index, request, constraints, range_field, .{ .name = request.name, .op = .count }, range_start, range_end) orelse return null;
    const count_raw = try algebraicDerivedJoinMetricRawAlloc(index, store, count_fold, generation);
    defer if (count_raw) |raw| index.alloc.free(raw);
    const count = if (count_raw) |raw| try algebraic_mod.algebra.parseI64(raw) else 0;

    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_requests);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const child_folds = try alloc.alloc(AlgebraicMetricFold, child_metrics.len);
    var initialized: usize = 0;
    defer {
        for (child_folds[0..initialized]) |*fold| fold.deinit(alloc);
        if (child_folds.len > 0) alloc.free(child_folds);
    }
    for (child_metrics, 0..) |child, child_idx| {
        child_folds[child_idx] = AlgebraicMetricFold.init(child.op);
        initialized = child_idx + 1;
        const child_fold_request = derivedJoinRangeFoldRequest(
            index,
            request,
            constraints,
            range_field,
            child,
            range_start,
            range_end,
        ) orelse return null;
        const child_raw = try algebraicDerivedJoinMetricRawAlloc(index, store, child_fold_request, generation);
        defer if (child_raw) |raw| index.alloc.free(raw);
        if (child_raw) |raw| try child_folds[child_idx].addRaw(alloc, raw);
    }
    return .{
        .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_name}),
        .count = count,
        .aggregations = try algebraicNestedMetricFoldResults(alloc, child_requests, child_folds),
    };
}

fn derivedJoinRangeFoldRequest(
    index: *const algebraic_mod.index.Index,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    range_field: DerivedJoinRangeField,
    metric: algebraic_mod.ir.Metric,
    range_start: ?[]const u8,
    range_end: ?[]const u8,
) ?algebraic_mod.index.DerivedJoinFoldRequest {
    const join_ref = request.algebraic_join orelse return null;
    const join_cfg = algebraicJoinConfigByName(index, join_ref.name) orelse return null;
    const law_id = algebraic_mod.law.fromOp(metric.op);
    if (!algebraic_mod.join.queryRewriteProof(join_cfg, join_ref, .{
        .kind = .derived_distributive_fold,
        .law_id = law_id,
        .bounded_fanout = join_cfg.max_fanout != null,
    }).safe()) return null;
    const measure = switch (metric.op) {
        .count => null,
        .sum, .sumsquares, .min, .max, .avg => blk: {
            const field = index.fieldConfig(metric.field, .measure) orelse return null;
            break :blk field.name;
        },
    };
    return .{
        .join = join_ref,
        .op = metric.op,
        .range_field = range_field.name,
        .range_role = range_field.role,
        .range_kind = range_field.kind,
        .range_start = range_start,
        .range_end = range_end,
        .measure = measure,
        .constraints = constraints,
    };
}

fn algebraicJoinConfigByName(index: *const algebraic_mod.index.Index, name: []const u8) ?algebraic_mod.index.JoinConfig {
    for (index.config().joins) |join_cfg| {
        if (std.mem.eql(u8, join_cfg.name, name)) return join_cfg;
    }
    return null;
}

fn derivedJoinRangeField(
    index: *const algebraic_mod.index.Index,
    field_name: []const u8,
    kind: algebraic_mod.index.DerivedJoinRangeKind,
) ?DerivedJoinRangeField {
    var found: ?DerivedJoinRangeField = null;
    switch (kind) {
        .numeric => {
            if (index.fieldConfig(field_name, .measure)) |field| {
                const field_kind = algebraic_mod.value.kindFromFieldType(field.type);
                if (field_kind == .number or field_kind == .integer) found = .{ .name = field.name, .role = .measure, .kind = kind };
            }
            if (index.fieldConfig(field_name, .group)) |field| {
                const field_kind = algebraic_mod.value.kindFromFieldType(field.type);
                if (field_kind == .number or field_kind == .integer) {
                    if (found != null) return null;
                    found = .{ .name = field.name, .role = .group, .kind = kind };
                }
            }
        },
        .date => {
            if (index.fieldConfig(field_name, .time)) |field| {
                const field_kind = algebraic_mod.value.kindFromFieldType(field.type);
                if (field_kind == .datetime) found = .{ .name = field.name, .role = .time, .kind = kind };
            }
            if (index.fieldConfig(field_name, .group)) |field| {
                const field_kind = algebraic_mod.value.kindFromFieldType(field.type);
                if (field_kind == .datetime) {
                    if (found != null) return null;
                    found = .{ .name = field.name, .role = .group, .kind = kind };
                }
            }
        },
    }
    return found;
}

fn computeAlgebraicDateHistogramAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    constraints: []const FixedConstraint,
    generation: ?u64,
    ctx: Context,
) !?SearchAggregationResult {
    if (request.field.len == 0) return null;
    const time_field = index.fieldConfig(request.field, .time) orelse return null;
    const bucket_name = algebraicBucketName(request) orelse return null;
    const interval = parseDateInterval(request) catch return null;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    for (child_aggs.primary) |child| {
        if (!isAlgebraicFoldMetricType(child.type)) return null;
    }
    if (generation != null and request.algebraic_join == null) {
        return try computeAlgebraicDateHistogramFromVisibleDocFactsAlloc(
            alloc,
            index,
            store,
            request,
            time_field.name,
            interval,
            constraints,
            child_aggs.primary,
            child_aggs.pipeline,
            generation,
            ctx,
        );
    }
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_aggs.primary);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    const query = algebraic_mod.ir.Query{
        .kind = .date_histogram,
        .aggregation_name = request.name,
        .time_field = time_field.name,
        .time_bucket = bucket_name,
        .constraints = constraints,
        .child_metrics = child_metrics,
        .join = request.algebraic_join,
    };
    var plan_result = try algebraic_mod.planner.planBucketQueryAlloc(alloc, index, query);
    defer plan_result.deinit(alloc);
    const count_plan = plan_result.count_metric orelse {
        if (plan_result.derived_join_fold) |derived| {
            return try computeDerivedJoinDateHistogramAggregation(
                alloc,
                index,
                store,
                request,
                interval,
                child_aggs.primary,
                derived,
                plan_result.derived_child_join_folds,
                generation,
                ctx,
            );
        }
        return try computeAdaptiveDateHistogramAggregation(alloc, index, store, request, time_field.name, bucket_name, interval, constraints, child_aggs.primary, child_aggs.pipeline, ctx);
    };
    const child_plans = plan_result.child_metrics;
    if (try algebraicMaterializationExceedsScanBudget(index, store, count_plan.materialization.name)) return error.AlgebraicPlannerScanTooLarge;

    var buckets_accum = std.ArrayListUnmanaged(DateBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }
    var tensor_program = (try algebraic_mod.planner.planBucketQueryMultiOutputTensorProgramAlloc(alloc, index, query)) orelse return null;
    defer tensor_program.deinit(alloc);
    const row_names = try materializedExpressionNamesFromTensorProgramOutputsAlloc(alloc, tensor_program);
    defer if (row_names.len > 0) alloc.free(row_names);
    const rows_opt = try index.scanMaterializedExpressionRows(store, row_names);
    if (rows_opt) |rows| {
        defer {
            for (rows) |*row| row.deinit(index.alloc);
            if (rows.len > 0) index.alloc.free(rows);
        }
        for (rows) |row| {
            const count_raw = row.values[0] orelse continue;
            const count = algebraic_mod.algebra.parseI64(count_raw) catch continue;
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, row.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != 2) continue;
            _ = (try parseRfc3339ToSignedNs(decoded[0])) orelse continue;
            const inner_group = algebraic_mod.token.decodeTupleAlloc(alloc, decoded[1]) catch continue;
            defer {
                for (inner_group) |item| alloc.free(item);
                alloc.free(inner_group);
            }
            if (inner_group.len != count_plan.materialization.group_by.len) continue;
            if (!decodedGroupMatchesConstraints(index, count_plan.materialization, inner_group, constraints)) continue;

            const bucket_accum = try ensureDateBucketAccum(alloc, &buckets_accum, decoded[0], child_plans);
            bucket_accum.count += count;
            for (child_plans, 0..) |_, child_idx| {
                if (row.values[child_idx + 1]) |bytes| try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
            }
        }
    } else {
        const entries = try index.scanMaterializedExpressionEntriesForMaterialization(store, count_plan.materialization.name);
        defer {
            for (entries) |*entry| entry.deinit(index.alloc);
            if (entries.len > 0) index.alloc.free(entries);
        }
        for (entries) |entry| {
            const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != 2) continue;
            _ = (try parseRfc3339ToSignedNs(decoded[0])) orelse continue;
            const inner_group = algebraic_mod.token.decodeTupleAlloc(alloc, decoded[1]) catch continue;
            defer {
                for (inner_group) |item| alloc.free(item);
                alloc.free(inner_group);
            }
            if (inner_group.len != count_plan.materialization.group_by.len) continue;
            if (!decodedGroupMatchesConstraints(index, count_plan.materialization, inner_group, constraints)) continue;

            const bucket_accum = try ensureDateBucketAccum(alloc, &buckets_accum, decoded[0], child_plans);
            bucket_accum.count += count;
            for (child_plans, 0..) |child_plan, child_idx| {
                const raw = try index.rawValueAlloc(store, child_plan.materialization.name, entry.group_key);
                defer if (raw) |bytes| index.alloc.free(bytes);
                if (raw) |bytes| try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
            }
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(DateBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }

    std.mem.sortUnstable(DateBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: DateBucketAccum, rhs: DateBucketAccum) bool {
            return @import("../../datetime.zig").parseRfc3339ToSignedNs(lhs.bucket_start).? < @import("../../datetime.zig").parseRfc3339ToSignedNs(rhs.bucket_start).?;
        }
    }.lessThan);

    const bucket_keys = if (request.min_doc_count == 0 and candidates.len > 0) blk: {
        const first_ns = (try parseRfc3339ToSignedNs(candidates[0].bucket_start)) orelse return null;
        const last_ns = (try parseRfc3339ToSignedNs(candidates[candidates.len - 1].bucket_start)) orelse return null;
        break :blk try fillDateHistogramBucketKeys(alloc, first_ns, last_ns, interval);
    } else blk: {
        const keys = try alloc.alloc(i128, candidates.len);
        errdefer alloc.free(keys);
        for (candidates, 0..) |candidate, i| {
            keys[i] = (try parseRfc3339ToSignedNs(candidate.bucket_start)) orelse return null;
        }
        break :blk keys;
    };
    defer if (bucket_keys.len > 0) alloc.free(bucket_keys);
    try reserveLegacyHistogramOutput(alloc, request, bucket_keys, ctx);

    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    var candidate_index: usize = 0;
    for (bucket_keys, 0..) |bucket_key, idx| {
        const formatted = try formatRfc3339Bucket(alloc, bucket_key);
        defer alloc.free(formatted);
        const key_json = try std.json.Stringify.valueAlloc(alloc, formatted, .{});
        errdefer alloc.free(key_json);
        var candidate_opt: ?DateBucketAccum = null;
        while (candidate_index < candidates.len) {
            const candidate = candidates[candidate_index];
            const candidate_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(candidate.bucket_start) orelse return error.InvalidAggregation;
            if (candidate_ns < bucket_key) {
                candidate_index += 1;
                continue;
            }
            if (candidate_ns == bucket_key) candidate_opt = candidate;
            break;
        }
        const nested = if (candidate_opt) |candidate|
            try algebraicNestedMetricFoldResults(alloc, child_aggs.primary, candidate.child_folds)
        else
            try alloc.alloc(SearchAggregationResult, 0);
        buckets[idx] = .{
            .key_json = key_json,
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
    }
    try completeLegacyHistogramBuckets(alloc, request, child_aggs.primary, &buckets, ctx);
    buckets_filled = buckets.len;
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeAlgebraicDateHistogramFromVisibleDocFactsAlloc(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    time_field_name: []const u8,
    interval: search_agg_mod.DateInterval,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
    pipeline_requests: []const SearchAggregationRequest,
    generation: ?u64,
    ctx: Context,
) !?SearchAggregationResult {
    const entries = try index.scalarDocFactEntriesForFieldAlloc(store, .time, time_field_name);
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }

    var grouped = std.AutoHashMap(i128, std.ArrayListUnmanaged([]const u8)).init(alloc);
    defer {
        var it_grouped = grouped.iterator();
        while (it_grouped.next()) |entry| entry.value_ptr.deinit(alloc);
        grouped.deinit();
    }

    for (entries) |entry| {
        const text = try index.scalarTokenTextAlloc(alloc, entry.scalar);
        defer alloc.free(text);
        const ns = (try parseRfc3339ToSignedNs(text)) orelse (std.fmt.parseInt(i128, text, 10) catch continue);
        const bucket_key = try search_agg_mod.truncateSignedToInterval(ns, interval);
        const grouped_entry = try grouped.getOrPut(bucket_key);
        if (!grouped_entry.found_existing) grouped_entry.value_ptr.* = .empty;
        try appendUniqueDocIdRef(alloc, grouped_entry.value_ptr, entry.doc_id);
    }

    var present_keys = std.ArrayListUnmanaged(i128).empty;
    defer present_keys.deinit(alloc);
    var grouped_it = grouped.iterator();
    while (grouped_it.next()) |entry| {
        const constrained_ids = try algebraicConstrainedDocIdsAlloc(index, store, entry.value_ptr.items, constraints, generation);
        defer if (constrained_ids) |ids| index.freeDocIds(ids);
        const effective_ids: []const []const u8 = if (constrained_ids) |ids| ids else entry.value_ptr.items;
        const count: i64 = @intCast(effective_ids.len);
        if (count == 0) continue;
        if (request.min_doc_count > 0 and count < request.min_doc_count) continue;
        try present_keys.append(alloc, entry.key_ptr.*);
    }
    std.mem.sortUnstable(i128, present_keys.items, {}, struct {
        fn lessThan(_: void, lhs: i128, rhs: i128) bool {
            return lhs < rhs;
        }
    }.lessThan);

    const bucket_keys = if (request.min_doc_count == 0 and present_keys.items.len > 0)
        try fillDateHistogramBucketKeys(alloc, present_keys.items[0], present_keys.items[present_keys.items.len - 1], interval)
    else
        try alloc.dupe(i128, present_keys.items);
    defer if (bucket_keys.len > 0) alloc.free(bucket_keys);
    try reserveLegacyHistogramOutput(alloc, request, bucket_keys, ctx);
    if (exceedsAlgebraicResultBucketLimit(index, bucket_keys.len)) return error.AlgebraicResultBucketLimit;

    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (bucket_keys, 0..) |bucket_key, idx| {
        const formatted = try formatRfc3339Bucket(alloc, bucket_key);
        defer alloc.free(formatted);
        const key_json = try std.json.Stringify.valueAlloc(alloc, formatted, .{});
        errdefer alloc.free(key_json);
        var nested: []SearchAggregationResult = &.{};
        var count: i64 = 0;
        if (grouped.get(bucket_key)) |doc_ids| {
            const constrained_ids = try algebraicConstrainedDocIdsAlloc(index, store, doc_ids.items, constraints, generation);
            defer if (constrained_ids) |ids| index.freeDocIds(ids);
            const effective_ids: []const []const u8 = if (constrained_ids) |ids| ids else doc_ids.items;
            count = @intCast(effective_ids.len);
            if (count > 0) {
                nested = try algebraicDocIdMetricResultsAlloc(alloc, index, store, child_requests, effective_ids);
            }
        }
        if (nested.len == 0) {
            nested = try alloc.alloc(SearchAggregationResult, 0);
        }
        buckets[idx] = .{
            .key_json = key_json,
            .count = count,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
    }
    try completeLegacyHistogramBuckets(alloc, request, child_requests, &buckets, ctx);
    buckets_filled = buckets.len;
    try applyPipelineAggregations(alloc, pipeline_requests, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeDerivedJoinDateHistogramAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    interval: search_agg_mod.DateInterval,
    child_requests: []const SearchAggregationRequest,
    derived: algebraic_mod.index.DerivedJoinFoldRequest,
    child_derived: []const algebraic_mod.index.DerivedJoinFoldRequest,
    generation: ?u64,
    ctx: Context,
) !?SearchAggregationResult {
    if (derived.op != .count or derived.group_by.len != 0 or derived.measure != null) return null;
    if (derived.time_field == null or derived.time_bucket == null) return null;
    const child_metrics = try algebraicChildMetricsAlloc(alloc, child_requests);
    defer if (child_metrics.len > 0) alloc.free(child_metrics);
    if (child_metrics.len != child_derived.len) return null;
    const child_ops = try alloc.alloc(algebraic_mod.algebra.Op, child_derived.len);
    defer if (child_ops.len > 0) alloc.free(child_ops);
    for (child_derived, 0..) |child, i| {
        if (child.group_by.len != 0) return null;
        if (!optionalStringEql(child.time_field, derived.time_field) or !optionalStringEql(child.time_bucket, derived.time_bucket)) return null;
        child_ops[i] = child.op;
    }

    const entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(alloc, index, store, derived, request.name, generation)) orelse return null;
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }

    var buckets_accum = std.ArrayListUnmanaged(DateBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }

    for (entries) |entry| {
        const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != 2) continue;
        _ = (try parseRfc3339ToSignedNs(decoded[0])) orelse continue;
        const inner_group = algebraic_mod.token.decodeTupleAlloc(alloc, decoded[1]) catch continue;
        defer {
            for (inner_group) |item| alloc.free(item);
            alloc.free(inner_group);
        }
        if (inner_group.len != 0) continue;
        const bucket_accum = try ensureDateBucketAccumForOps(alloc, &buckets_accum, decoded[0], child_ops);
        bucket_accum.count += count;
    }
    for (child_derived, 0..) |child, child_idx| {
        const child_entries = (try scanDerivedJoinFoldEntriesWithProgramAlloc(alloc, index, store, child, child_metrics[child_idx].name, generation)) orelse continue;
        defer {
            for (child_entries) |*entry| entry.deinit(index.alloc);
            if (child_entries.len > 0) index.alloc.free(child_entries);
        }
        for (child_entries) |entry| {
            const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
            defer {
                for (decoded) |item| alloc.free(item);
                alloc.free(decoded);
            }
            if (decoded.len != 2) continue;
            const bucket_accum = findDateBucketAccum(&buckets_accum, decoded[0]) orelse continue;
            try bucket_accum.child_folds[child_idx].addRaw(alloc, entry.value);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(DateBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }
    std.mem.sortUnstable(DateBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: DateBucketAccum, rhs: DateBucketAccum) bool {
            return @import("../../datetime.zig").parseRfc3339ToSignedNs(lhs.bucket_start).? < @import("../../datetime.zig").parseRfc3339ToSignedNs(rhs.bucket_start).?;
        }
    }.lessThan);

    const bucket_keys = if (request.min_doc_count == 0 and candidates.len > 0) blk: {
        const first_ns = (try parseRfc3339ToSignedNs(candidates[0].bucket_start)) orelse return null;
        const last_ns = (try parseRfc3339ToSignedNs(candidates[candidates.len - 1].bucket_start)) orelse return null;
        break :blk try fillDateHistogramBucketKeys(alloc, first_ns, last_ns, interval);
    } else blk: {
        const keys = try alloc.alloc(i128, candidates.len);
        errdefer alloc.free(keys);
        for (candidates, 0..) |candidate, i| {
            keys[i] = (try parseRfc3339ToSignedNs(candidate.bucket_start)) orelse return null;
        }
        break :blk keys;
    };
    defer if (bucket_keys.len > 0) alloc.free(bucket_keys);
    try reserveLegacyHistogramOutput(alloc, request, bucket_keys, ctx);

    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    var candidate_index: usize = 0;
    for (bucket_keys, 0..) |bucket_key, idx| {
        const formatted = try formatRfc3339Bucket(alloc, bucket_key);
        defer alloc.free(formatted);
        const key_json = try std.json.Stringify.valueAlloc(alloc, formatted, .{});
        errdefer alloc.free(key_json);
        var candidate_opt: ?DateBucketAccum = null;
        while (candidate_index < candidates.len) {
            const candidate = candidates[candidate_index];
            const candidate_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(candidate.bucket_start) orelse return error.InvalidAggregation;
            if (candidate_ns < bucket_key) {
                candidate_index += 1;
                continue;
            }
            if (candidate_ns == bucket_key) candidate_opt = candidate;
            break;
        }
        const nested = if (candidate_opt) |candidate|
            try algebraicNestedMetricFoldResults(alloc, child_requests, candidate.child_folds)
        else
            try alloc.alloc(SearchAggregationResult, 0);
        buckets[idx] = .{
            .key_json = key_json,
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
    }
    try completeLegacyHistogramBuckets(alloc, request, child_requests, &buckets, ctx);
    buckets_filled = buckets.len;
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeAdaptiveDateHistogramAggregation(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    request: SearchAggregationRequest,
    time_field_name: []const u8,
    bucket_name: []const u8,
    interval: search_agg_mod.DateInterval,
    constraints: []const FixedConstraint,
    child_requests: []const SearchAggregationRequest,
    pipeline_aggs: []const SearchAggregationRequest,
    ctx: Context,
) !?SearchAggregationResult {
    const query = algebraic_mod.ir.Query{
        .kind = .date_histogram,
        .aggregation_name = request.name,
        .time_field = time_field_name,
        .time_bucket = bucket_name,
        .constraints = constraints,
    };
    const recommendation = try algebraic_mod.adaptive.recommendationAlloc(alloc, query);
    defer alloc.free(recommendation);
    const count_materialization_id = (try index.readyAdaptiveMaterializationIdAlloc(store, recommendation)) orelse return null;
    defer index.alloc.free(count_materialization_id);
    if (!proveAdaptiveTensorRead(count_materialization_id, .count, adaptiveTensorOutputDims(.date_histogram, false, true))) return null;
    const entries = (try index.scanAdaptiveTensorEntriesForRecommendation(store, recommendation)) orelse return null;
    defer {
        for (entries) |*entry| entry.deinit(index.alloc);
        if (entries.len > 0) index.alloc.free(entries);
    }
    const child_adaptive = (try adaptiveChildMetricPlansAlloc(alloc, index, store, .date_histogram, null, time_field_name, bucket_name, constraints, child_requests)) orelse return null;
    defer child_adaptive.deinit(alloc, index.alloc);

    var buckets_accum = std.ArrayListUnmanaged(DateBucketAccum).empty;
    defer {
        for (buckets_accum.items) |*item| item.deinit(alloc);
        buckets_accum.deinit(alloc);
    }
    for (entries) |entry| {
        const count = algebraic_mod.algebra.parseI64(entry.value) catch continue;
        const decoded = algebraic_mod.token.decodeTupleAlloc(alloc, entry.group_key) catch continue;
        defer {
            for (decoded) |item| alloc.free(item);
            alloc.free(decoded);
        }
        if (decoded.len != 2) continue;
        _ = (try parseRfc3339ToSignedNs(decoded[0])) orelse continue;
        const inner_group = algebraic_mod.token.decodeTupleAlloc(alloc, decoded[1]) catch continue;
        defer {
            for (inner_group) |item| alloc.free(item);
            alloc.free(inner_group);
        }
        if (inner_group.len != constraints.len) continue;
        if (!decodedAdaptiveGroupMatchesConstraints(index, inner_group, constraints, 0)) continue;
        const bucket_accum = try ensureAdaptiveDateBucketAccum(alloc, &buckets_accum, decoded[0], child_adaptive.ops);
        bucket_accum.count += count;
        for (child_adaptive.materialization_ids, 0..) |materialization_id, child_idx| {
            var raw_result = if (try index.adaptiveMaterializedExpressionRawValueForRecommendationAlloc(
                store,
                child_adaptive.recommendations[child_idx],
                decoded[1],
                decoded[0],
            )) |expr_raw|
                expr_raw
            else
                algebraic_mod.index.AdaptiveRawResult{ .raw = try index.adaptiveTensorRawValueAlloc(store, materialization_id, decoded[1], decoded[0]) };
            defer raw_result.deinit(index.alloc);
            if (raw_result.raw) |bytes| try bucket_accum.child_folds[child_idx].addRaw(alloc, bytes);
        }
    }

    var kept_count: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        kept_count += 1;
    }
    if (exceedsAlgebraicResultBucketLimit(index, kept_count)) return error.AlgebraicResultBucketLimit;
    var candidates = try alloc.alloc(DateBucketAccum, kept_count);
    defer if (candidates.len > 0) alloc.free(candidates);
    var kept_idx: usize = 0;
    for (buckets_accum.items) |bucket| {
        if (request.min_doc_count > 0 and bucket.count < request.min_doc_count) continue;
        candidates[kept_idx] = bucket;
        kept_idx += 1;
    }
    std.mem.sortUnstable(DateBucketAccum, candidates, {}, struct {
        fn lessThan(_: void, lhs: DateBucketAccum, rhs: DateBucketAccum) bool {
            return @import("../../datetime.zig").parseRfc3339ToSignedNs(lhs.bucket_start).? < @import("../../datetime.zig").parseRfc3339ToSignedNs(rhs.bucket_start).?;
        }
    }.lessThan);

    const bucket_keys = if (request.min_doc_count == 0 and candidates.len > 0) blk: {
        const first_ns = (try parseRfc3339ToSignedNs(candidates[0].bucket_start)) orelse return null;
        const last_ns = (try parseRfc3339ToSignedNs(candidates[candidates.len - 1].bucket_start)) orelse return null;
        break :blk try fillDateHistogramBucketKeys(alloc, first_ns, last_ns, interval);
    } else blk: {
        const keys = try alloc.alloc(i128, candidates.len);
        errdefer alloc.free(keys);
        for (candidates, 0..) |candidate, i| {
            keys[i] = (try parseRfc3339ToSignedNs(candidate.bucket_start)) orelse return null;
        }
        break :blk keys;
    };
    defer if (bucket_keys.len > 0) alloc.free(bucket_keys);
    try reserveLegacyHistogramOutput(alloc, request, bucket_keys, ctx);

    var buckets = try alloc.alloc(SearchAggregationBucket, bucket_keys.len);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    var candidate_index: usize = 0;
    for (bucket_keys, 0..) |bucket_key, idx| {
        const formatted = try formatRfc3339Bucket(alloc, bucket_key);
        defer alloc.free(formatted);
        const key_json = try std.json.Stringify.valueAlloc(alloc, formatted, .{});
        errdefer alloc.free(key_json);
        var candidate_opt: ?DateBucketAccum = null;
        while (candidate_index < candidates.len) {
            const candidate = candidates[candidate_index];
            const candidate_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(candidate.bucket_start) orelse return error.InvalidAggregation;
            if (candidate_ns < bucket_key) {
                candidate_index += 1;
                continue;
            }
            if (candidate_ns == bucket_key) candidate_opt = candidate;
            break;
        }
        buckets[idx] = .{
            .key_json = key_json,
            .count = if (candidate_opt) |candidate| candidate.count else 0,
            .aggregations = if (candidate_opt) |candidate|
                try algebraicNestedMetricFoldResults(alloc, child_requests, candidate.child_folds)
            else
                try emptyMetricResults(alloc, child_requests),
        };
        buckets_filled = idx + 1;
    }
    try completeLegacyHistogramBuckets(alloc, request, child_requests, &buckets, ctx);
    buckets_filled = buckets.len;
    try applyPipelineAggregations(alloc, pipeline_aggs, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

pub fn algebraicBucketName(request: SearchAggregationRequest) ?[]const u8 {
    return contract.algebraicBucketName(request);
}

fn algebraicNestedMetricResults(
    alloc: Allocator,
    index: *algebraic_mod.index.Index,
    store: *docstore_mod.DocStore,
    requests: []const SearchAggregationRequest,
    plans: []const algebraic_mod.planner.MetricPlan,
    group_key: []const u8,
) ![]SearchAggregationResult {
    var out = try alloc.alloc(SearchAggregationResult, requests.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*result| result.deinit(alloc);
        alloc.free(out);
    }
    for (requests, plans, 0..) |request, plan, i| {
        const raw = try index.rawValueAlloc(store, plan.materialization.name, group_key);
        defer if (raw) |bytes| index.alloc.free(bytes);
        out[i] = .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = try algebraicMetricValueJsonAlloc(alloc, plan.op, raw),
        };
        filled = i + 1;
    }
    return out;
}

fn algebraicNestedMetricFoldResults(
    alloc: Allocator,
    requests: []const SearchAggregationRequest,
    folds: []const AlgebraicMetricFold,
) ![]SearchAggregationResult {
    var out = try alloc.alloc(SearchAggregationResult, requests.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*result| result.deinit(alloc);
        alloc.free(out);
    }
    var fold_idx: usize = 0;
    for (requests, 0..) |request, i| {
        if (std.mem.eql(u8, request.type, "stats")) {
            if (fold_idx + 4 > folds.len) return error.UnsupportedAggregation;
            const avg_raw = try folds[fold_idx].rawAlloc(alloc);
            defer if (avg_raw) |bytes| alloc.free(bytes);
            const min_raw = try folds[fold_idx + 1].rawAlloc(alloc);
            defer if (min_raw) |bytes| alloc.free(bytes);
            const max_raw = try folds[fold_idx + 2].rawAlloc(alloc);
            defer if (max_raw) |bytes| alloc.free(bytes);
            const sum_squares_raw = try folds[fold_idx + 3].rawAlloc(alloc);
            defer if (sum_squares_raw) |bytes| alloc.free(bytes);
            out[i] = .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = (try algebraicStatsValueJsonAlloc(alloc, avg_raw, min_raw, max_raw, sum_squares_raw)) orelse return error.UnsupportedAggregation,
            };
            fold_idx += 4;
        } else {
            if (fold_idx >= folds.len) return error.UnsupportedAggregation;
            out[i] = .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = try folds[fold_idx].valueJsonAlloc(alloc),
            };
            fold_idx += 1;
        }
        filled = i + 1;
    }
    return out;
}

fn emptyMetricResults(
    alloc: Allocator,
    requests: []const SearchAggregationRequest,
) ![]SearchAggregationResult {
    var out = try alloc.alloc(SearchAggregationResult, requests.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*result| result.deinit(alloc);
        alloc.free(out);
    }
    for (requests, 0..) |request, i| {
        if (std.mem.eql(u8, request.type, "stats")) {
            out[i] = .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = (try algebraicStatsValueJsonAlloc(alloc, null, null, null, null)).?,
            };
        } else {
            const op = algebraic_mod.algebra.Op.parse(request.type) orelse return error.UnsupportedAggregation;
            out[i] = .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = try algebraicMetricValueJsonAlloc(alloc, op, null),
            };
        }
        filled = i + 1;
    }
    return out;
}

const NumericMetricKind = enum { sum, min, max, avg, stats, sumsquares };

fn computeNumericMetricAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    kind: NumericMetricKind,
) !SearchAggregationResult {
    if (request.field.len == 0) return error.InvalidAggregation;

    var metric: NumericMetric = .{};
    for (hits) |hit| {
        const stored = hit.stored_data orelse continue;
        try metric.add(alloc, request.field, stored);
    }
    return metric.finish(alloc, request, kind);
}

/// One accumulator per requested metric, independent of row or batch count.
/// Reuse the ordinary source-value parser and serializer in both paths.
pub const NumericMetric = struct {
    sum: f64 = 0,
    sum_squares: f64 = 0,
    count: i64 = 0,
    min_value: f64 = std.math.inf(f64),
    max_value: f64 = -std.math.inf(f64),

    pub fn supports(requests: []const SearchAggregationRequest) bool {
        if (requests.len == 0 or !supportsStatementRows(requests)) return false;
        for (requests) |request| {
            if (request.aggregations.len != 0 or request.field.len == 0 or std.meta.stringToEnum(NumericMetricKind, request.type) == null) return false;
        }
        return true;
    }

    pub fn add(self: *@This(), alloc: Allocator, path: []const u8, stored: []const u8) !void {
        var field = try storedFieldValue(alloc, stored, path) orelse return;
        defer field.deinit();
        accumulateNumericJsonValue(field.value, &self.sum, &self.sum_squares, &self.count, &self.min_value, &self.max_value);
    }

    pub const Batch = @import("query/projected_batch.zig").ScalarBatch(f64, jsonValueToF64, .decline);

    pub fn drain(batch: *Batch, metrics: []NumericMetric) void {
        for (metrics, batch.slots) |*metric, slot| {
            for (batch.columns[slot][0..batch.used]) |value| {
                if (value) |number| accumulateNumericJsonValue(.{ .float = number }, &metric.sum, &metric.sum_squares, &metric.count, &metric.min_value, &metric.max_value);
            }
        }
        batch.used = 0;
    }

    pub fn results(alloc: Allocator, requests: []const SearchAggregationRequest, metrics: []const NumericMetric) ![]SearchAggregationResult {
        const out = try alloc.alloc(SearchAggregationResult, metrics.len);
        var initialized: usize = 0;
        errdefer {
            for (out[0..initialized]) |*item| item.deinit(alloc);
            alloc.free(out);
        }
        for (requests, metrics, out) |request, metric, *item| {
            const kind = std.meta.stringToEnum(NumericMetricKind, request.type) orelse return error.InvalidAggregation;
            item.* = try metric.finish(alloc, request, kind);
            initialized += 1;
            try cloneSearchAggregationResultLabelsDeep(alloc, item);
        }
        return out;
    }

    fn finish(self: @This(), alloc: Allocator, request: SearchAggregationRequest, kind: NumericMetricKind) !SearchAggregationResult {
        const sum = self.sum;
        const sum_squares = self.sum_squares;
        const count = self.count;
        const min_value = self.min_value;
        const max_value = self.max_value;
        const value_json = switch (kind) {
            .sum => try std.fmt.allocPrint(alloc, "{d}", .{sum}),
            .min => if (count == 0) try alloc.dupe(u8, "null") else try std.fmt.allocPrint(alloc, "{d}", .{min_value}),
            .max => if (count == 0) try alloc.dupe(u8, "null") else try std.fmt.allocPrint(alloc, "{d}", .{max_value}),
            .avg => if (count == 0)
                try alloc.dupe(u8, "{\"count\":0,\"sum\":0,\"avg\":0}")
            else
                try std.fmt.allocPrint(alloc, "{{\"count\":{d},\"sum\":{d},\"avg\":{d}}}", .{ count, sum, sum / @as(f64, @floatFromInt(count)) }),
            .sumsquares => try std.fmt.allocPrint(alloc, "{d}", .{sum_squares}),
            .stats => blk: {
                if (count == 0) break :blk try alloc.dupe(u8, "{\"count\":0,\"sum\":0,\"avg\":0,\"min\":null,\"max\":null,\"sum_squares\":0,\"variance\":0,\"std_dev\":0}");
                const avg = sum / @as(f64, @floatFromInt(count));
                const variance = (sum_squares / @as(f64, @floatFromInt(count))) - (avg * avg);
                const non_negative_variance = if (variance < 0) 0 else variance;
                break :blk try std.fmt.allocPrint(
                    alloc,
                    "{{\"count\":{d},\"sum\":{d},\"avg\":{d},\"min\":{d},\"max\":{d},\"sum_squares\":{d},\"variance\":{d},\"std_dev\":{d}}}",
                    .{ count, sum, avg, min_value, max_value, sum_squares, non_negative_variance, @sqrt(non_negative_variance) },
                );
            },
        };
        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = value_json,
        };
    }
};

fn computeCardinalityAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
) !SearchAggregationResult {
    if (request.field.len == 0) return error.InvalidAggregation;
    if (request.cardinality_mode == .approximate) return error.UnsupportedAggregation;

    var seen = std.StringHashMap(void).init(alloc);
    defer {
        var it = seen.keyIterator();
        while (it.next()) |key| alloc.free(key.*);
        seen.deinit();
    }

    for (hits) |hit| {
        const stored = hit.stored_data orelse continue;
        var field = try storedFieldValue(alloc, stored, request.field) orelse continue;
        defer field.deinit();
        const value = field.value;
        try collectCardinalityValues(alloc, &seen, value);
    }

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .value_json = try cardinalityResultJsonAlloc(alloc, seen.count(), null),
    };
}

fn computeTermsAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
) anyerror!SearchAggregationResult {
    if (request.fields.len > 1) return try computeCompositeTermsAggregation(alloc, request, hits, ctx);
    if (request.field.len == 0) return error.InvalidAggregation;

    var counts = std.StringHashMap(i64).init(alloc);
    defer {
        var it = counts.keyIterator();
        while (it.next()) |key| alloc.free(key.*);
        counts.deinit();
    }
    var grouped = std.StringHashMap(std.ArrayListUnmanaged(types.SearchHit)).init(alloc);
    defer {
        var it = grouped.iterator();
        while (it.next()) |entry| entry.value_ptr.deinit(alloc);
        grouped.deinit();
    }
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);

    for (hits) |hit| {
        try ctx.control.check();
        const stored = hit.stored_data orelse continue;
        var field = try storedFieldValue(alloc, stored, request.field) orelse continue;
        defer field.deinit();
        const value = field.value;
        try appendTermAggregationValues(alloc, &counts, &grouped, hit, value, request.exclude_null);
    }

    var entries = std.ArrayList(struct { key: []const u8, count: i64 }).empty;
    defer entries.deinit(alloc);
    var it = counts.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const count = entry.value_ptr.*;
        if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, key, request.term_prefix)) continue;
        if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, key))) continue;
        if (request.min_doc_count > 0 and count < request.min_doc_count) continue;
        try entries.append(alloc, .{ .key = key, .count = count });
    }
    std.mem.sortUnstable(@TypeOf(entries.items[0]), entries.items, {}, struct {
        fn lessThan(_: void, lhs: @TypeOf(entries.items[0]), rhs: @TypeOf(entries.items[0])) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < entries.items.len) @intCast(request.size) else entries.items.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (entries.items[0..limit], 0..) |entry, idx| {
        try ctx.control.check();
        const grouped_hits = grouped.get(entry.key).?.items;
        const nested = blk: {
            if (child_aggs.primary.len == 0) break :blk try alloc.alloc(SearchAggregationResult, 0);
            break :blk try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
                .alloc = alloc,
                .hits = grouped_hits,
                .total_hits = @intCast(grouped_hits.len),
            }, ctx, false);
        };
        errdefer deinitResults(alloc, nested);
        buckets[idx] = .{
            .key_json = try std.json.Stringify.valueAlloc(alloc, entry.key, .{}),
            .count = entry.count,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

const CompositeTermComponents = struct {
    items: [][]u8,

    pub fn deinit(self: *CompositeTermComponents, alloc: Allocator) void {
        for (self.items) |item| alloc.free(item);
        if (self.items.len > 0) alloc.free(self.items);
        self.* = undefined;
    }
};

fn computeCompositeTermsAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
) anyerror!SearchAggregationResult {
    if (request.fields.len < 2) return error.InvalidAggregation;
    if (request.term_prefix.len > 0 or request.term_pattern.len > 0) return error.UnsupportedAggregation;

    var counts = std.StringHashMap(i64).init(alloc);
    defer {
        var it = counts.keyIterator();
        while (it.next()) |key| alloc.free(key.*);
        counts.deinit();
    }
    var grouped = std.StringHashMap(std.ArrayListUnmanaged(types.SearchHit)).init(alloc);
    defer {
        var it = grouped.iterator();
        while (it.next()) |entry| entry.value_ptr.deinit(alloc);
        grouped.deinit();
    }
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);

    for (hits) |hit| {
        try ctx.control.check();
        const stored = hit.stored_data orelse continue;
        var components = try alloc.alloc(CompositeTermComponents, request.fields.len);
        var components_filled: usize = 0;
        defer {
            for (components[0..components_filled]) |*component| component.deinit(alloc);
            if (components.len > 0) alloc.free(components);
        }
        var missing_field = false;
        for (request.fields, 0..) |field, i| {
            var stored_field = try storedFieldValue(alloc, stored, field) orelse {
                missing_field = true;
                break;
            };
            defer stored_field.deinit();
            components[i] = try compositeTermComponentsAlloc(alloc, stored_field.value, request.exclude_null);
            components_filled = i + 1;
            if (components[i].items.len == 0) {
                missing_field = true;
                break;
            }
        }
        if (missing_field) continue;
        try appendCompositeTermAggregationValues(alloc, &counts, &grouped, hit, components);
    }

    var entries = std.ArrayList(struct { key: []const u8, count: i64 }).empty;
    defer entries.deinit(alloc);
    var it = counts.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const count = entry.value_ptr.*;
        if (request.min_doc_count > 0 and count < request.min_doc_count) continue;
        try entries.append(alloc, .{ .key = key, .count = count });
    }
    std.mem.sortUnstable(@TypeOf(entries.items[0]), entries.items, {}, struct {
        fn lessThan(_: void, lhs: @TypeOf(entries.items[0]), rhs: @TypeOf(entries.items[0])) bool {
            if (lhs.count == rhs.count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            return lhs.count > rhs.count;
        }
    }.lessThan);

    const limit: usize = if (request.size > 0 and @as(usize, @intCast(request.size)) < entries.items.len) @intCast(request.size) else entries.items.len;
    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (entries.items[0..limit], 0..) |entry, idx| {
        try ctx.control.check();
        const grouped_hits = grouped.get(entry.key).?.items;
        const nested = blk: {
            if (child_aggs.primary.len == 0) break :blk try alloc.alloc(SearchAggregationResult, 0);
            break :blk try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
                .alloc = alloc,
                .hits = grouped_hits,
                .total_hits = @intCast(grouped_hits.len),
            }, ctx, false);
        };
        errdefer deinitResults(alloc, nested);
        buckets[idx] = .{
            .key_json = try alloc.dupe(u8, entry.key),
            .count = entry.count,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = if (request.field.len > 0) request.field else request.fields[0],
        .type = request.type,
        .buckets = buckets,
    };
}

// Keep borrowed tokens out of the owning maps, including on OOM.
fn insertOwnedTerm(comptime Value: type, alloc: Allocator, map: *std.StringHashMap(Value), term: []const u8, initial: Value) !*Value {
    if (map.getPtr(term)) |slot| return slot;
    const key = try alloc.dupe(u8, term);
    errdefer alloc.free(key);
    try map.putNoClobber(key, initial);
    return map.getPtr(key).?;
}

fn computeSignificantTermsAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
) anyerror!SearchAggregationResult {
    if (request.field.len == 0) return error.InvalidAggregation;
    const size: usize = @intCast(if (request.size > 0) request.size else 10);
    const candidate_limit = try significantTermsCandidateLimit(size);
    const manager = ctx.index_manager;
    if (ctx.statement_texts.len != 0 and (manager != null or ctx.distributed_text_stats.len != 0 or ctx.distributed_background_text_stats.len != 0))
        return error.UnsupportedAggregation;
    // Even an implicit whole-index background must obey statement visibility.
    const background: ?BackgroundQuery = if ((ctx.statement_background or ctx.statement_texts.len > 1 or (ctx.statement_texts.len == 1 and ctx.statement_texts[0].scope != null)) and request.background_query == null)
        .{ .match_all = {} }
    else
        request.background_query;
    var analyzer_fields_buf: [2][]const u8 = undefined;
    analyzer_fields_buf[0] = request.field;
    var analyzer_field_count: usize = 1;
    if (background) |background_query| switch (background_query) {
        .match => |match| if (!std.mem.eql(u8, match.field, request.field)) {
            analyzer_fields_buf[1] = match.field;
            analyzer_field_count = 2;
        },
        else => {},
    };
    var text_lease = if (manager) |mgr|
        try mgr.acquireTextQueryLease(alloc, ctx.full_text_index_name, analyzer_fields_buf[0..analyzer_field_count])
    else
        null;
    defer if (text_lease) |*lease| lease.deinit();
    const snapshot: ?*const @import("../../index.zig").IndexSnapshot = if (text_lease) |*lease| lease.snapshot else if (ctx.statement_texts.len != 0) ctx.statement_texts[0].snapshot else null;
    const field_analyzer = if (text_lease) |*lease|
        lease.analyzerForField(request.field) orelse return error.InvalidIndexConfig
    else
        try aggregationAnalyzerForField(ctx, request.field);
    const distributed_stats = findDistributedTextStats(ctx.distributed_text_stats, request.field);
    const distributed_background_stats: ?DistributedBackgroundTextStats = if (ctx.statement_background) blk: {
        const slot = request.statement_background_slot orelse return error.InvalidAggregation;
        if (slot >= ctx.distributed_background_text_stats.len) return error.InvalidAggregation;
        break :blk ctx.distributed_background_text_stats[slot];
    } else findDistributedBackgroundTextStats(ctx.distributed_background_text_stats, request.name, request.field);
    if (snapshot == null and distributed_stats == null and distributed_background_stats == null) return error.UnsupportedAggregation;

    var foreground = std.StringHashMap(i64).init(alloc);
    defer {
        var it = foreground.keyIterator();
        while (it.next()) |key| alloc.free(key.*);
        foreground.deinit();
    }
    const min_doc_count: i64 = if (request.min_doc_count > 0) request.min_doc_count else 1;
    const foreground_doc_count: i64 = @intCast(hits.len);
    var background_counts = std.StringHashMap(i64).init(alloc);
    defer {
        var it = background_counts.keyIterator();
        while (it.next()) |key| alloc.free(key.*);
        background_counts.deinit();
    }
    var background_doc_count: i64 = if (distributed_stats) |stats|
        @intCast(stats.global_doc_count)
    else if (snapshot) |snap|
        @intCast(snap.liveDocCount())
    else
        0;

    if (background != null) {
        if (distributed_background_stats) |stats| {
            background_doc_count = @intCast(stats.background_doc_count);
            for (stats.term_doc_freqs) |term| {
                if (!background_counts.contains(term.term) and background_counts.count() >= (if (ctx.statement_background) contract.max_significant_terms_candidates else candidate_limit))
                    return error.QueryCandidateBudgetExceeded;
                const slot = try insertOwnedTerm(i64, alloc, &background_counts, term.term, 0);
                slot.* = @intCast(term.doc_freq);
            }
        } else _ = snapshot orelse return error.UnsupportedAggregation;
    }

    var foreground_memberships: usize = 0;
    for (hits) |hit| {
        try ctx.control.check();
        const stored = hit.stored_data orelse continue;
        var field = try storedFieldValue(alloc, stored, request.field) orelse continue;
        defer field.deinit();
        const value = field.value;

        var seen_terms = std.StringHashMap(void).init(alloc);
        defer {
            var it = seen_terms.keyIterator();
            while (it.next()) |key| alloc.free(key.*);
            seen_terms.deinit();
        }
        try collectSignificantTermsFromValue(
            alloc,
            value,
            field_analyzer,
            candidate_limit,
            &seen_terms,
        );

        var it = seen_terms.keyIterator();
        while (it.next()) |term_ptr| {
            const term = term_ptr.*;
            if (request.term_prefix.len > 0 and !std.mem.startsWith(u8, term, request.term_prefix)) continue;
            if (request.term_pattern.len > 0 and !(try regexMatches(alloc, request.term_pattern, term))) continue;

            if (!foreground.contains(term) and foreground.count() >= candidate_limit)
                return error.QueryCandidateBudgetExceeded;
            foreground_memberships = std.math.add(usize, foreground_memberships, 1) catch
                return error.QueryCandidateBudgetExceeded;
            if (foreground_memberships > max_significant_terms_memberships)
                return error.QueryCandidateBudgetExceeded;
            const slot = try insertOwnedTerm(i64, alloc, &foreground, term, 0);
            slot.* += 1;
        }
    }

    if (background) |background_query| {
        if (distributed_background_stats == null) {
            const single = [_]StatementText{.{ .snapshot = snapshot orelse return error.UnsupportedAggregation }};
            const domains = if (ctx.statement_texts.len != 0) ctx.statement_texts else &single;
            const background_analyzer: ?*const analysis_mod.Analyzer = switch (background_query) {
                .match => |match| if (text_lease) |*lease|
                    lease.analyzerForField(match.field) orelse return error.InvalidIndexConfig
                else
                    try aggregationAnalyzerForField(ctx, match.field),
                else => null,
            };
            // Consume one local bitmap at a time. Aggregate counts, never
            // ordinal IDs, before computing a single global significance score.
            background_doc_count = 0;
            for (domains) |domain| {
                try ctx.control.check();
                const snap = domain.snapshot;
                var background_docs = try domain.backgroundBitmap(alloc, background_query, background_analyzer, ctx.control);
                defer background_docs.deinit();
                background_doc_count += @intCast(background_docs.cardinality());

                var foreground_it = foreground.keyIterator();
                while (foreground_it.next()) |term_ptr| {
                    try ctx.control.check();
                    const term = term_ptr.*;
                    if ((foreground.get(term) orelse 0) < min_doc_count) continue;
                    const count = try snap.countFilterIntersection(alloc, .{ .term = .{
                        .field = request.field,
                        .term = term,
                    } }, &background_docs);
                    const slot = try insertOwnedTerm(i64, alloc, &background_counts, term, 0);
                    slot.* += @intCast(count);
                }
            }
        }
    }

    const ScoredTerm = struct {
        key: []const u8,
        fg_count: i64,
        bg_count: i64,
        score: f64,
    };
    var scored = std.ArrayList(ScoredTerm).empty;
    defer scored.deinit(alloc);

    var it = foreground.iterator();
    while (it.next()) |entry| {
        try ctx.control.check();
        const term = entry.key_ptr.*;
        const fg_count = entry.value_ptr.*;
        if (fg_count < min_doc_count) continue;

        const bg_count: i64 = if (background != null)
            background_counts.get(term) orelse (if (ctx.statement_background) return error.InvalidAggregation else 0)
        else blk: {
            var whole_bg_count: i64 = if (distributed_stats) |stats|
                @intCast(stats.termDocFreq(term) orelse 0)
            else blk2: {
                const snap = snapshot orelse return error.UnsupportedAggregation;
                // Dictionary frequencies used by BM25 include superseded
                // postings until compaction. Bucket counts must use the same
                // live documents as the denominator, even without a filter.
                break :blk2 @intCast(try snap.countFilter(alloc, .{ .term = .{
                    .field = request.field,
                    .term = term,
                } }));
            };
            if (distributed_stats != null and whole_bg_count == 0) whole_bg_count = fg_count;
            break :blk whole_bg_count;
        };

        const score = calculateSignificanceScore(
            if (request.significance_algorithm.len > 0) request.significance_algorithm else "jlh",
            fg_count,
            foreground_doc_count,
            bg_count,
            background_doc_count,
        );
        try scored.append(alloc, .{
            .key = term,
            .fg_count = fg_count,
            .bg_count = bg_count,
            .score = score,
        });
    }

    std.mem.sortUnstable(ScoredTerm, scored.items, {}, struct {
        fn lessThan(_: void, lhs: ScoredTerm, rhs: ScoredTerm) bool {
            if (lhs.score == rhs.score) {
                if (lhs.fg_count == rhs.fg_count) return std.mem.order(u8, lhs.key, rhs.key) == .lt;
                return lhs.fg_count > rhs.fg_count;
            }
            return lhs.score > rhs.score;
        }
    }.lessThan);

    const limit = @min(size, scored.items.len);
    var grouped = std.StringHashMap(std.ArrayListUnmanaged(types.SearchHit)).init(alloc);
    defer {
        var grouped_it = grouped.iterator();
        while (grouped_it.next()) |entry| entry.value_ptr.deinit(alloc);
        grouped.deinit();
    }
    if (request.aggregations.len > 0 and limit > 0) {
        for (scored.items[0..limit]) |entry| try grouped.put(entry.key, .empty);
        var selected_memberships: usize = 0;
        for (hits) |hit| {
            try ctx.control.check();
            const stored = hit.stored_data orelse continue;
            var field = try storedFieldValue(alloc, stored, request.field) orelse continue;
            defer field.deinit();
            const value = field.value;
            var seen_terms = std.StringHashMap(void).init(alloc);
            defer {
                var seen_it = seen_terms.keyIterator();
                while (seen_it.next()) |key| alloc.free(key.*);
                seen_terms.deinit();
            }
            try collectSignificantTermsFromValue(alloc, value, field_analyzer, candidate_limit, &seen_terms);
            var term_it = seen_terms.keyIterator();
            while (term_it.next()) |term| {
                const bucket_hits = grouped.getPtr(term.*) orelse continue;
                selected_memberships = std.math.add(usize, selected_memberships, 1) catch
                    return error.QueryCandidateBudgetExceeded;
                if (selected_memberships > max_significant_terms_memberships)
                    return error.QueryCandidateBudgetExceeded;
                try bucket_hits.append(alloc, hit);
            }
        }
    }

    var buckets = try alloc.alloc(SearchAggregationBucket, limit);
    var buckets_filled: usize = 0;
    errdefer {
        for (buckets[0..@min(buckets_filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (scored.items[0..limit], 0..) |entry, idx| {
        const grouped_hits: []types.SearchHit = if (request.aggregations.len > 0)
            grouped.get(entry.key).?.items
        else
            @constCast((&[_]types.SearchHit{})[0..]);
        const key_json = try std.json.Stringify.valueAlloc(alloc, entry.key, .{});
        const nested = (if (request.aggregations.len == 0)
            alloc.alloc(SearchAggregationResult, 0)
        else
            computeSearchAggregationsAtDepth(alloc, request.aggregations, .{
                .alloc = alloc,
                .hits = grouped_hits,
                .total_hits = @intCast(grouped_hits.len),
            }, ctx, false)) catch |err| {
            alloc.free(key_json);
            return err;
        };
        buckets[idx] = .{
            .key_json = key_json,
            .count = entry.fg_count,
            .score = entry.score,
            .bg_count = entry.bg_count,
            .aggregations = nested,
        };
        buckets_filled = idx + 1;
    }

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .metadata_json = try std.fmt.allocPrint(
            alloc,
            "{{\"algorithm\":\"{s}\",\"fg_doc_count\":{d},\"bg_doc_count\":{d},\"unique_terms\":{d},\"significant_terms\":{d}}}",
            .{
                if (request.significance_algorithm.len > 0) request.significance_algorithm else "jlh",
                foreground_doc_count,
                background_doc_count,
                foreground.count(),
                limit,
            },
        ),
        .buckets = buckets,
    };
}

pub fn significantTermsCandidateLimit(size: usize) !usize {
    if (size > max_significant_terms_candidates) return error.QueryCandidateBudgetExceeded;
    const scaled = std.math.mul(usize, size, significant_terms_candidate_multiplier) catch
        max_significant_terms_candidates;
    return @min(max_significant_terms_candidates, @max(min_significant_terms_candidates, scaled));
}

fn aggregationAnalyzerForField(ctx: Context, field: []const u8) !*const analysis_mod.Analyzer {
    if (ctx.statement_texts.len == 0) return analyzerForConfig(ctx.text_analysis, field);
    const first = try analyzerForConfig(ctx.statement_texts[0].analysis, field);
    for (ctx.statement_texts[1..]) |domain| {
        try ctx.control.check();
        if (try analyzerForConfig(domain.analysis, field) != first) return error.InvalidIndexConfig;
    }
    return first;
}

fn analyzerForConfig(config: ?*const introducer_mod.TextAnalysisConfig, field: []const u8) !*const analysis_mod.Analyzer {
    const cfg = config orelse return &analysis_mod.default_analyzer;
    var analyzer_name: ?[]const u8 = null;
    for (cfg.field_analyzers) |item| {
        if (!std.mem.eql(u8, item.field_name, field)) continue;
        if (analyzer_name) |existing| {
            if (!std.mem.eql(u8, existing, item.analyzer_name)) return error.InvalidIndexConfig;
        } else {
            analyzer_name = item.analyzer_name;
        }
    }
    return introducer_mod.resolveAnalyzerName(analyzer_name orelse "standard", cfg.*) orelse
        error.InvalidIndexConfig;
}

fn findDistributedTextStats(
    items: []const distributed_stats_mod.TextFieldStats,
    field: []const u8,
) ?distributed_stats_mod.TextFieldStats {
    for (items) |item| {
        if (std.mem.eql(u8, item.field, field)) return item;
    }
    return null;
}

fn findDistributedBackgroundTextStats(
    items: []const DistributedBackgroundTextStats,
    aggregation_name: []const u8,
    field: []const u8,
) ?DistributedBackgroundTextStats {
    for (items) |item| {
        if (std.mem.eql(u8, item.aggregation_name, aggregation_name) and std.mem.eql(u8, item.field, field)) return item;
    }
    return null;
}

fn executeBackgroundQueryBitmap(
    alloc: Allocator,
    snapshot: *const @import("../../index.zig").IndexSnapshot,
    query: BackgroundQuery,
    match_analyzer: ?*const analysis_mod.Analyzer,
) !roaring.RoaringBitmap {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const search_query: search_mod.SearchQuery = switch (query) {
        .match_all => .{ .match_all = {} },
        .match => |match| .{ .match = .{
            .field = match.field,
            .text = match.text,
            .analyzer = match_analyzer orelse return error.InvalidIndexConfig,
        } },
        .term => |term| .{ .term = .{
            .field = term.field,
            .term = term.term,
        } },
    };
    const filter = try search_mod.searchQueryToFilterArena(arena.allocator(), search_query);
    return try snapshot.executeFilterBitmap(alloc, filter);
}

fn computeHistogramAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
) anyerror!SearchAggregationResult {
    if (request.field.len == 0 or request.interval <= 0) return error.InvalidAggregation;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);

    var bucket_counts = std.AutoHashMap(i64, i64).init(alloc);
    defer bucket_counts.deinit();
    var grouped = std.AutoHashMap(i64, std.ArrayListUnmanaged(types.SearchHit)).init(alloc);
    defer {
        var it_grouped = grouped.iterator();
        while (it_grouped.next()) |entry| entry.value_ptr.deinit(alloc);
        grouped.deinit();
    }

    for (hits) |hit| {
        try ctx.control.check();
        const stored = hit.stored_data orelse continue;
        var field = try storedFieldValue(alloc, stored, request.field) orelse continue;
        defer field.deinit();
        const value = field.value;
        if (jsonValueToF64(value)) |numeric| {
            const bucket_index = @as(i64, @intFromFloat(@floor(numeric / request.interval)));
            const entry = try bucket_counts.getOrPut(bucket_index);
            if (entry.found_existing) entry.value_ptr.* += 1 else entry.value_ptr.* = 1;
            const grouped_entry = try grouped.getOrPut(bucket_index);
            if (!grouped_entry.found_existing) grouped_entry.value_ptr.* = .empty;
            try grouped_entry.value_ptr.append(alloc, hit);
        }
    }

    var present_keys = try alloc.alloc(i64, bucket_counts.count());
    defer if (present_keys.len > 0) alloc.free(present_keys);
    var iter = bucket_counts.iterator();
    var present_count: usize = 0;
    while (iter.next()) |entry| {
        if (request.min_doc_count > 0 and entry.value_ptr.* < request.min_doc_count) continue;
        present_keys[present_count] = entry.key_ptr.*;
        present_count += 1;
    }
    std.mem.sortUnstable(i64, present_keys[0..present_count], {}, struct {
        fn lessThan(_: void, lhs: i64, rhs: i64) bool {
            return lhs < rhs;
        }
    }.lessThan);

    const keys = if (request.min_doc_count == 0 and present_count > 0)
        try fillHistogramBucketKeys(alloc, present_keys[0], present_keys[present_count - 1])
    else
        try alloc.dupe(i64, present_keys[0..present_count]);
    defer if (keys.len > 0) alloc.free(keys);

    var buckets = try alloc.alloc(SearchAggregationBucket, keys.len);
    var filled: usize = 0;
    errdefer {
        for (buckets[0..@min(filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (keys, 0..) |bucket_index, i| {
        try ctx.control.check();
        const nested = blk: {
            if (child_aggs.primary.len == 0) break :blk try alloc.alloc(SearchAggregationResult, 0);
            if (grouped.get(bucket_index)) |list| {
                break :blk try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
                    .alloc = alloc,
                    .hits = list.items,
                    .total_hits = @intCast(list.items.len),
                }, ctx, false);
            }
            break :blk try alloc.alloc(SearchAggregationResult, 0);
        };
        errdefer deinitResults(alloc, nested);
        buckets[i] = .{
            .key_json = try std.fmt.allocPrint(alloc, "{d}", .{@as(f64, @floatFromInt(bucket_index)) * request.interval}),
            .count = bucket_counts.get(bucket_index) orelse 0,
            .aggregations = nested,
        };
        filled += 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

/// An arena-owned, additive reduction over visible primary rows. Only the
/// boundary keys and occupied cells survive a row. Use the ordinary histogram
/// extractor and interval code so replay coverage never changes the answer.
pub const ExactDateHistograms = struct {
    const Cell = struct { instant: i128, count: u64 };
    const Control = @import("../../search/query.zig").ExecutionControl;

    arena: Allocator,
    requests: []const SearchAggregationRequest,
    bins: []search_agg_mod.SignedDateHistogramAgg,
    control: Control,
    budget: contract.HistogramOutputBudget = .{},
    first: []const u8 = "",
    last: std.ArrayListUnmanaged(u8) = .empty,

    pub fn init(arena: Allocator, requests: []const SearchAggregationRequest, control: Control) !@This() {
        if (requests.len == 0) return error.StatementScanRequired;
        for (requests) |h| {
            if (!std.mem.eql(u8, h.type, "date_histogram") or h.field.len == 0 or
                h.min_doc_count != 1 or h.sort_order.len != 0 or h.size != 0 or h.from != 0 or
                h.date_bounds_start.len != 0 or h.date_bounds_end.len != 0 or
                h.algebraic_join != null or h.aggregations.len != 0) return error.StatementScanRequired;
        }
        try contract.validateTemporalRequests(requests);
        const bins = try arena.alloc(search_agg_mod.SignedDateHistogramAgg, requests.len);
        for (bins, requests) |*bin, h| bin.* = .init(arena, try parseDateInterval(h));
        return .{ .arena = arena, .requests = requests, .bins = bins, .control = control };
    }

    fn acceptKey(self: *@This(), id: []const u8) !void {
        // The coordinator can prove disjointness from two keys only when
        // every owner observes strictly increasing logical document IDs.
        if (id.len == 0 or std.mem.order(u8, self.last.items, id) != .lt) return error.StatementScanRequired;
        if (self.first.len == 0) self.first = try self.arena.dupe(u8, id);
        self.last.clearRetainingCapacity();
        try self.last.appendSlice(self.arena, id);
    }

    fn add(self: *@This(), bin: *search_agg_mod.SignedDateHistogramAgg, ns: i128) !i128 {
        const before = bin.buckets.count();
        const key = try bin.collectWithKey(ns);
        if (bin.buckets.count() != before) try self.budget.charge(1, 0);
        return key;
    }

    /// Combine repeats within a projected page. Only UTC intervals that divide
    /// the full timestamp domain can reuse both validation and truncation.
    /// Charge a new bucket in row order. A map resize cannot invalidate a key.
    fn addColumn(self: *@This(), bin: *search_agg_mod.SignedDateHistogramAgg, values: []const ?i128) !usize {
        const width: i128 = switch (bin.interval) {
            .minute => std.time.ns_per_min,
            .hour => std.time.ns_per_hour,
            .day => std.time.ns_per_day,
            else => 0,
        };
        var local: [4]Cell = undefined;
        var used: usize = 0;
        defer {
            for (local[0..used]) |cell| {
                if (cell.count != 0) bin.buckets.getPtr(cell.instant).?.* += cell.count;
            }
        }
        var combine = width != 0;
        var reused: usize = 0;
        rows: for (values) |value| {
            const ns = value orelse continue;
            if (combine) {
                for (local[0..used]) |*cell| {
                    if (ns >= cell.instant and ns < cell.instant + width) {
                        cell.count += 1;
                        reused += 1;
                        continue :rows;
                    }
                }
            }
            const key = try self.add(bin, ns);
            if (!combine) continue;
            if (used == local.len) {
                combine = false;
                continue;
            }
            local[used] = .{ .instant = key, .count = 0 };
            used += 1;
        }
        return reused;
    }

    pub fn collect(self: *@This(), scratch: Allocator, id: []const u8, stored: []const u8) !void {
        try self.acceptKey(id);
        for (self.requests, self.bins) |h, *bin| {
            try self.control.check();
            const ns = try extractTimestampFieldFromStoredJson(scratch, stored, h.field) orelse continue;
            _ = try self.add(bin, ns);
        }
    }

    /// One typed column per distinct timestamp path, reused for the next
    /// visible page. The row arena and borrowed documents can be released
    /// immediately after projection, including for repeated intervals.
    pub const ProjectedBatch = struct {
        const Rows = @import("query/projected_batch.zig").TimestampBatch(timestampFromValue);
        pub const capacity = Rows.capacity;
        rows: Rows,
        reused_cells: if (@import("builtin").is_test) usize else void = if (@import("builtin").is_test) 0 else {},

        pub fn init(a: Allocator, fold: *ExactDateHistograms, filters: anytype) !?@This() {
            return .{ .rows = try Rows.init(a, fold.arena, fold.requests, filters) orelse return null };
        }

        pub fn deinit(self: *@This()) void {
            self.rows.deinit();
        }

        pub fn project(self: *@This(), fold: *ExactDateHistograms, filters: anytype, scratch: Allocator, id: []const u8, stored: []const u8) !?bool {
            try fold.control.check();
            const matched = try self.rows.project(filters, scratch, id, stored) orelse return null;
            if (matched) try fold.acceptKey(id);
            return matched;
        }

        pub fn drain(self: *@This(), fold: *ExactDateHistograms) !void {
            for (fold.bins, self.rows.slots) |*bin, slot| {
                try fold.control.check();
                const reused = try fold.addColumn(bin, self.rows.columns[slot][0..self.rows.used]);
                if (@import("builtin").is_test) self.reused_cells += reused;
            }
            self.rows.reset();
        }
    };

    pub fn finish(self: *@This()) ![]const []const Cell {
        const histograms = try self.arena.alloc([]const Cell, self.bins.len);
        for (self.bins, histograms) |*bin, *histogram| {
            try self.control.check();
            const keys = try bin.sortedKeys(self.arena);
            const cells = try self.arena.alloc(Cell, keys.len);
            for (cells, keys) |*cell, instant| {
                try self.control.check();
                cell.* = .{ .instant = instant, .count = bin.getCount(instant) };
            }
            histogram.* = cells;
        }
        return histograms;
    }
};

test "time series projected batches preserve scoped exact predicates and hourly bins across scratch resets" {
    const Matcher = @import("query/graph_exec.zig").PreparedPatternFilter;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var include = try Matcher.init(a,
        \\{"range":{"amount":{"gt":9007199254740992}}}
    );
    defer include.deinit();
    var exclude = try Matcher.init(a,
        \\{"term":{"/meta/status":"blocked"}}
    );
    defer exclude.deinit();
    const filters = try Matcher.RowFilters.init(arena.allocator(), &include, &exclude);
    const requests = [_]SearchAggregationRequest{
        .{ .name = "hours", .type = "date_histogram", .field = "at", .calendar_interval = "hour", .min_doc_count = 1 },
        .{ .name = "days", .type = "date_histogram", .field = "at", .calendar_interval = "day", .min_doc_count = 1 },
        .{ .name = "other_hours", .type = "date_histogram", .field = "other", .calendar_interval = "hour", .min_doc_count = 1 },
    };
    var actual = try ExactDateHistograms.init(arena.allocator(), &requests, .{});
    var expected = try ExactDateHistograms.init(arena.allocator(), &requests, .{});
    var batch = (try ExactDateHistograms.ProjectedBatch.init(a, &actual, &filters)).?;
    defer batch.deinit();
    try std.testing.expectEqual(2, batch.rows.columns.len);
    const rows = [_][]const u8{
        \\{"at":"2026-12-01T00:15:00Z","amount":9007199254740992}
        ,
        \\{"at":"2026-12-01T00:15:00Z","other":-1,"amount":9007199254740993}
        ,
        \\{"at":0,"meta":{"status":"blocked"},"amount":9007199254740993}
        ,
        \\{"at":"2026-12-01T01:15:00Z","amount":9007199254740993}
        ,
        \\{"other":0,"amount":9007199254740993}
        ,
    };
    for (rows, 0..) |row, i| {
        const id = "abcde"[i..][0..1];
        const temp = scratch.allocator();
        const matched = try filters.matchesStored(temp, id, row);
        if (matched) try expected.collect(temp, id, row);
        try std.testing.expectEqual(matched, (try batch.project(&actual, &filters, temp, id, row)).?);
        _ = scratch.reset(.free_all);
        if (i == 2) try batch.drain(&actual);
    }
    try batch.drain(&actual);
    try std.testing.expectEqualStrings("b", actual.first);
    try std.testing.expectEqualStrings("e", actual.last.items);
    const bins = try actual.finish();
    try std.testing.expectEqual(2, bins[0].len);
    try std.testing.expectEqual(2, bins[1][0].count);
    try std.testing.expectEqual(2, bins[2].len);
    try std.testing.expectEqualDeep(try expected.finish(), bins);
}

test "time series projected batches share the hourly range instant only with its histogram field" {
    const Matcher = @import("query/graph_exec.zig").PreparedPatternFilter;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    var include = try Matcher.init(a,
        \\{"bool":{"must":[{"date_range":{"path":"/at","start_ns":1796083200000000000,"end_ns":1796169600000000000}},
        \\{"term":{"path":"/other","value":"2026-12-01T00:00:00Z"}}]}}
    );
    defer include.deinit();
    var exclude = try Matcher.init(a,
        \\{"term":{"path":"/other","value":"2026-12-01T01:00:00Z"}}
    );
    defer exclude.deinit();
    const filters = try Matcher.RowFilters.init(aa, &include, &exclude);
    const requests = [_]SearchAggregationRequest{
        .{ .name = "h", .type = "date_histogram", .field = "at", .calendar_interval = "hour", .min_doc_count = 1 },
        .{ .name = "x", .type = "date_histogram", .field = "other", .calendar_interval = "hour", .min_doc_count = 1 },
    };
    var actual = try ExactDateHistograms.init(aa, &requests, .{});
    var expected = try ExactDateHistograms.init(aa, &requests, .{});
    var batch = (try ExactDateHistograms.ProjectedBatch.init(a, &actual, &filters)).?;
    defer batch.deinit();
    const suffix = ",\"other\":\"2026-12-01T00:00:00Z\"}";
    const rows = [_][]const u8{
        "{\"at\":\"2026-12-01T11:00:00Z\"" ++ suffix,
        "{\"at\":\"invalid\"" ++ suffix,
        "{\"at\":\"2026-12-01\"" ++ suffix,
        "{\"at\":\"2026-12-01T13:02:03.456+02:00\"" ++ suffix,
        "{\"at\":\"2026-12-02T00:00:00Z\"" ++ suffix,
        // Arrays and integral floats can pass a predicate but do not
        // contribute an instant to the exact histogram.
        "{\"at\":[\"2026-12-01T09:00:00Z\"]" ++ suffix,
        "{\"at\":1796083200000000000.0" ++ suffix,
        "{\"at\":\"2026-12-01T03:00:00Z\",\"other\":[\"2026-12-01T00:00:00Z\",\"2026-12-01T01:00:00Z\"]}",
    };
    for (rows, "abcdefgh", [_]bool{ true, false, true, true, false, true, true, false }) |row, id, matched| {
        const key = [_]u8{id};
        if (matched) try expected.collect(aa, &key, row);
        try std.testing.expectEqual(matched, (try batch.project(&actual, &filters, aa, &key, row)).?);
    }
    // Under exclusion an invalid timestamp passes the filter. The row
    // still contributes to the other field's histogram.
    const complement = try Matcher.RowFilters.init(aa, null, &include);
    try std.testing.expect((try batch.project(&actual, &complement, aa, "i", rows[1])).?);
    try expected.collect(aa, "i", rows[1]);
    try batch.drain(&actual);
    const bins = try actual.finish();
    try std.testing.expectEqualDeep(try expected.finish(), bins);
    try std.testing.expectEqual(2, bins[0].len);
    try std.testing.expectEqual(2, bins[0][1].count);
    try std.testing.expectEqual(6, bins[1][0].count);
}

test "time series projected batches preserve date-only UTC midnight before the epoch" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const filters = try @import("query/graph_exec.zig").PreparedPatternFilter.RowFilters.init(aa, null, null);
    const requests = [_]SearchAggregationRequest{
        .{ .name = "hours", .type = "date_histogram", .field = "at", .calendar_interval = "hour", .min_doc_count = 1 },
    };
    var expected = try ExactDateHistograms.init(aa, &requests, .{});
    var actual = try ExactDateHistograms.init(aa, &requests, .{});
    var batch = (try ExactDateHistograms.ProjectedBatch.init(a, &actual, &filters)).?;
    defer batch.deinit();
    try std.testing.expect(batch.rows.scalar_object);
    const row =
        \\{"at":"1969-12-31"}
    ;
    try expected.collect(aa, "key", row);
    try std.testing.expect((try batch.project(&actual, &filters, std.testing.failing_allocator, "key", row)).?);
    try batch.drain(&actual);
    const got = try actual.finish();
    try std.testing.expectEqualDeep(try expected.finish(), got);
    try std.testing.expectEqual(1, got[0].len);
    try std.testing.expectEqual(-@as(i128, std.time.ns_per_day), got[0][0].instant);
    try std.testing.expectEqual(1, got[0][0].count);
}

test "time series projected batches share nested fields without array fanout" {
    const Matcher = @import("query/graph_exec.zig").PreparedPatternFilter;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const filters = try Matcher.RowFilters.init(aa, null, null);
    const requests = [_]SearchAggregationRequest{
        .{ .name = "hours", .type = "date_histogram", .field = "nested.at", .calendar_interval = "hour", .min_doc_count = 1 },
        .{ .name = "days", .type = "date_histogram", .field = "nested.at", .calendar_interval = "day", .min_doc_count = 1 },
        .{ .name = "backup", .type = "date_histogram", .field = "nested.extra.at", .calendar_interval = "hour", .min_doc_count = 1 },
    };
    var actual = try ExactDateHistograms.init(aa, &requests, .{});
    var expected = try ExactDateHistograms.init(aa, &requests, .{});
    var batch = (try ExactDateHistograms.ProjectedBatch.init(a, &actual, &filters)).?;
    defer batch.deinit();
    try std.testing.expectEqual(2, batch.rows.columns.len);
    const rows = [_][]const u8{
        "{\"nested\":{\"at\":0,\"extra\":{\"at\":-1}}}",
        "{\"nested.at\":100,\"nested\":{\"at\":\"2026-12-01T01:30:00Z\"}}",
        "{\"nested\":[{\"at\":123}]}",
        "{\"nested\":null}",
        "{\"nested\":{\"extra\":{\"at\":0}}}",
        "{\"nested\":{\"\\u0061t\":0}}",
    };
    for (rows, 0..) |row, i| {
        const id = [_]u8{@intCast('a' + i)};
        try expected.collect(aa, &id, row);
        try std.testing.expect((try batch.project(&actual, &filters, aa, &id, row)).?);
    }
    try batch.drain(&actual);
    const got = try actual.finish();
    try std.testing.expectEqualDeep(try expected.finish(), got);
    try std.testing.expectEqual(2, got[0].len);
    try std.testing.expectEqual(2, got[2].len);
}

test "time series projected batches decline unsupported paths and scalar roots before counting" {
    const Matcher = @import("query/graph_exec.zig").PreparedPatternFilter;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const filters = try Matcher.RowFilters.init(arena.allocator(), null, null);
    var nested = try ExactDateHistograms.init(arena.allocator(), &.{.{ .name = "h", .type = "date_histogram", .field = "nested..at", .calendar_interval = "hour", .min_doc_count = 1 }}, .{});
    try std.testing.expect(try ExactDateHistograms.ProjectedBatch.init(a, &nested, &filters) == null);
    var scalar = try ExactDateHistograms.init(arena.allocator(), &.{.{ .name = "h", .type = "date_histogram", .field = "body", .calendar_interval = "hour", .min_doc_count = 1 }}, .{});
    var batch = (try ExactDateHistograms.ProjectedBatch.init(a, &scalar, &filters)).?;
    defer batch.deinit();
    try std.testing.expect(try batch.project(&scalar, &filters, arena.allocator(), "a", "0") == null);
    try std.testing.expectEqual(0, batch.rows.used);
    try scalar.collect(arena.allocator(), "a", "0");
    try std.testing.expectEqual(1, (try scalar.finish())[0][0].count);
}

test "time series projected batches check cancellation and owner order on repeated timestamps" {
    const Matcher = @import("query/graph_exec.zig").PreparedPatternFilter;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const filters = try Matcher.RowFilters.init(aa, null, null);
    var stop = std.atomic.Value(bool).init(false);
    var fold = try ExactDateHistograms.init(aa, &.{.{ .name = "h", .type = "date_histogram", .field = "at", .fixed_interval = "1h", .min_doc_count = 1 }}, .{ .worker_stop = &stop });
    var batch = (try ExactDateHistograms.ProjectedBatch.init(a, &fold, &filters)).?;
    defer batch.deinit();
    const row = "{\"at\":0}";
    try std.testing.expect((try batch.project(&fold, &filters, aa, "a", row)).?);
    stop.store(true, .release);
    try std.testing.expectError(error.Cancelled, batch.project(&fold, &filters, aa, "b", row));
    try std.testing.expectEqual(1, batch.rows.used);
    stop.store(false, .release);
    try std.testing.expect((try batch.project(&fold, &filters, aa, "b", row)).?);
    try std.testing.expectEqual(1, batch.rows.dictionary.hits);
    try batch.drain(&fold);
    try std.testing.expectEqual(0, batch.rows.dictionary.count);
    try std.testing.expectEqual(2, (try fold.finish())[0][0].count);
    try std.testing.expect((try batch.project(&fold, &filters, aa, "c", row)).?);
    try std.testing.expectError(error.StatementScanRequired, batch.project(&fold, &filters, aa, "c", row));
}

test "time series primary histogram reduction keeps ordered boundaries even for missing dates" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const requests = [_]SearchAggregationRequest{.{ .name = "hours", .type = "date_histogram", .field = "when", .fixed_interval = "1h", .min_doc_count = 1 }};
    var fold = try ExactDateHistograms.init(a, &requests, .{});
    try fold.collect(a, "a", "{}");
    try fold.collect(a, "b", "{\"when\":0}");
    try fold.collect(a, "c", "{\"when\":1}");
    try fold.collect(a, "d", "{\"when\":-1}");
    try fold.collect(a, "e", "{}");
    try std.testing.expectError(error.StatementScanRequired, fold.collect(a, "e", "{}"));
    try std.testing.expectError(error.StatementScanRequired, fold.collect(a, "b", "{}"));
    try std.testing.expectEqualStrings("a", fold.first);
    try std.testing.expectEqualStrings("e", fold.last.items);
    const cells = (try fold.finish())[0];
    try std.testing.expectEqual(2, cells.len);
    try std.testing.expectEqual(-@as(i128, std.time.ns_per_hour), cells[0].instant);
    try std.testing.expectEqual(1, cells[0].count);
    try std.testing.expectEqual(0, cells[1].instant);
    try std.testing.expectEqual(2, cells[1].count);
}

test "time series primary histogram reduction respects cancellation, shape and shared output bounds" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var hour = SearchAggregationRequest{ .name = "by_hour", .type = "date_histogram", .field = "ts", .fixed_interval = "1h" };
    try std.testing.expectError(error.StatementScanRequired, ExactDateHistograms.init(a, &.{hour}, .{}));
    hour.min_doc_count = 1;
    const stopped = std.atomic.Value(bool).init(true);
    var cancelled = try ExactDateHistograms.init(a, &.{hour}, .{ .worker_stop = &stopped });
    try std.testing.expectError(error.Cancelled, cancelled.collect(a, "a", "{\"ts\":0}"));
    try std.testing.expectError(error.Cancelled, cancelled.finish());
    var day = hour;
    day.name = "by_day";
    day.fixed_interval = "24h";
    var limited = try ExactDateHistograms.init(a, &.{ hour, day }, .{});
    limited.budget.remaining_cells = 2;
    try limited.collect(a, "a", "{\"ts\":0}");
    try limited.collect(a, "b", "{\"ts\":1}");
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, limited.collect(a, "c", "{\"ts\":3600000000000}"));
}

fn computeDateHistogramAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
) anyerror!SearchAggregationResult {
    if (request.field.len == 0) return error.InvalidAggregation;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    const interval = try parseDateInterval(request);
    var agg = search_agg_mod.SignedDateHistogramAgg.init(alloc, interval);
    defer agg.deinit();
    var grouped = std.AutoHashMap(i128, std.ArrayListUnmanaged(types.SearchHit)).init(alloc);
    defer {
        var it_grouped = grouped.iterator();
        while (it_grouped.next()) |entry| entry.value_ptr.deinit(alloc);
        grouped.deinit();
    }

    for (hits) |hit| {
        try ctx.control.check();
        const stored = hit.stored_data orelse continue;
        const value = try extractTimestampFieldFromStoredJson(alloc, stored, request.field);
        if (value) |ns| {
            try agg.collect(ns);
            // Pipelines consume the completed buckets. Only primary
            // children require retaining every matching row by hour.
            if (child_aggs.primary.len == 0) continue;
            const bucket_key = try search_agg_mod.truncateSignedToInterval(ns, interval);
            const entry = try grouped.getOrPut(bucket_key);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.append(alloc, hit);
        }
    }

    const present_keys = try agg.sortedKeys(alloc);
    defer if (present_keys.len > 0) alloc.free(present_keys);

    var kept: usize = 0;
    for (present_keys) |key| {
        const count = agg.getCount(key);
        if (request.min_doc_count > 0 and count < @as(u64, @intCast(request.min_doc_count))) continue;
        kept += 1;
    }

    const filtered = try alloc.alloc(i128, kept);
    defer alloc.free(filtered);
    var filtered_count: usize = 0;
    for (present_keys) |key| {
        if (request.min_doc_count > 0 and agg.getCount(key) < @as(u64, @intCast(request.min_doc_count))) continue;
        filtered[filtered_count] = key;
        filtered_count += 1;
    }
    const keys = try dateHistogramExtentKeysAlloc(alloc, request, filtered, ctx);
    defer if (keys.len > 0) alloc.free(keys);

    var buckets = try alloc.alloc(SearchAggregationBucket, keys.len);
    var filled: usize = 0;
    errdefer {
        for (buckets[0..@min(filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (keys, 0..) |key, idx| {
        try ctx.control.check();
        const formatted = try formatRfc3339Bucket(alloc, key);
        defer alloc.free(formatted);
        const key_json = try std.json.Stringify.valueAlloc(alloc, formatted, .{});
        errdefer alloc.free(key_json);
        const nested = if (child_aggs.primary.len > 0) try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
            .alloc = alloc,
            .hits = if (grouped.get(key)) |list| list.items else &.{},
            .total_hits = if (grouped.get(key)) |list| @intCast(list.items.len) else 0,
        }, ctx, false) else try alloc.alloc(SearchAggregationResult, 0);
        buckets[idx] = .{ .key_json = key_json, .count = @intCast(agg.getCount(key)), .aggregations = nested };
        filled += 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);

    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeRangeAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
) anyerror!SearchAggregationResult {
    if (request.field.len == 0) return error.InvalidAggregation;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);
    const has_numeric = request.ranges.len > 0;
    const has_date = request.date_ranges.len > 0;
    const has_distance = request.distance_ranges.len > 0;
    if ((@intFromBool(has_numeric) + @intFromBool(has_date) + @intFromBool(has_distance)) != 1) return error.InvalidAggregation;

    if (has_numeric) {
        var buckets = try alloc.alloc(SearchAggregationBucket, request.ranges.len);
        var filled: usize = 0;
        errdefer {
            for (buckets[0..@min(filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
            alloc.free(buckets);
        }
        for (request.ranges, 0..) |range_spec, idx| {
            try ctx.control.check();
            var count: i64 = 0;
            var matched = std.ArrayListUnmanaged(types.SearchHit).empty;
            defer matched.deinit(alloc);
            for (hits) |hit| {
                try ctx.control.check();
                const stored = hit.stored_data orelse continue;
                const value = try extractNumericFieldFromStoredJson(alloc, stored, request.field);
                if (value) |numeric| {
                    if (matchesNumericRangeValue(numeric, range_spec)) {
                        count += 1;
                        try matched.append(alloc, hit);
                    }
                }
            }
            const nested = if (child_aggs.primary.len > 0) try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
                .alloc = alloc,
                .hits = matched.items,
                .total_hits = @intCast(matched.items.len),
            }, ctx, false) else try alloc.alloc(SearchAggregationResult, 0);
            errdefer deinitResults(alloc, nested);
            buckets[idx] = .{
                .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
                .count = count,
                .aggregations = nested,
            };
            filled += 1;
        }
        try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .buckets = buckets,
        };
    }

    if (has_date) {
        var buckets = try alloc.alloc(SearchAggregationBucket, request.date_ranges.len);
        var filled: usize = 0;
        errdefer {
            for (buckets[0..@min(filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
            alloc.free(buckets);
        }
        for (request.date_ranges, 0..) |range_spec, idx| {
            try ctx.control.check();
            var count: i64 = 0;
            var matched = std.ArrayListUnmanaged(types.SearchHit).empty;
            defer matched.deinit(alloc);
            const start_ns = if (range_spec.start) |start| try parseRfc3339ToSignedNs(start) else null;
            const end_ns = if (range_spec.end) |end| try parseRfc3339ToSignedNs(end) else null;
            for (hits) |hit| {
                try ctx.control.check();
                const stored = hit.stored_data orelse continue;
                const value = try extractTimestampFieldFromStoredJson(alloc, stored, request.field);
                if (value) |timestamp| {
                    if (matchesDateRangeValue(timestamp, start_ns, end_ns)) {
                        count += 1;
                        try matched.append(alloc, hit);
                    }
                }
            }
            const nested = if (child_aggs.primary.len > 0) try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
                .alloc = alloc,
                .hits = matched.items,
                .total_hits = @intCast(matched.items.len),
            }, ctx, false) else try alloc.alloc(SearchAggregationResult, 0);
            errdefer deinitResults(alloc, nested);
            buckets[idx] = .{
                .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
                .count = count,
                .aggregations = nested,
            };
            filled += 1;
        }
        try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
        return .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .buckets = buckets,
        };
    }

    var bands = try alloc.alloc(search_agg_mod.GeoDistanceRange, request.distance_ranges.len);
    defer alloc.free(bands);
    for (request.distance_ranges, 0..) |range_spec, idx| {
        try ctx.control.check();
        bands[idx] = .{
            .from = if (range_spec.from) |from| try distanceToMeters(from, request.distance_unit) else null,
            .to = if (range_spec.to) |to| try distanceToMeters(to, request.distance_unit) else null,
        };
    }

    var agg = try search_agg_mod.GeoDistanceAgg.init(alloc, .{
        .lat = request.center_lat,
        .lon = request.center_lon,
    }, bands);
    defer agg.deinit();

    for (hits) |hit| {
        try ctx.control.check();
        const stored = hit.stored_data orelse continue;
        const point = try extractGeoPointFieldFromStoredJson(alloc, stored, request.field);
        if (point) |geo_point| {
            agg.collect(geo_point);
        }
    }

    var buckets = try alloc.alloc(SearchAggregationBucket, request.distance_ranges.len);
    var filled: usize = 0;
    errdefer {
        for (buckets[0..@min(filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (request.distance_ranges, 0..) |range_spec, idx| {
        try ctx.control.check();
        var matched = std.ArrayListUnmanaged(types.SearchHit).empty;
        defer matched.deinit(alloc);
        const from_meters = if (range_spec.from) |from| try distanceToMeters(from, request.distance_unit) else null;
        const to_meters = if (range_spec.to) |to| try distanceToMeters(to, request.distance_unit) else null;
        for (hits) |hit| {
            try ctx.control.check();
            const stored = hit.stored_data orelse continue;
            const point = try extractGeoPointFieldFromStoredJson(alloc, stored, request.field);
            if (point) |geo_point| {
                const dist = geo_mod.haversineDistance(.{ .lat = request.center_lat, .lon = request.center_lon }, geo_point);
                if (matchesGeoDistanceValue(dist, from_meters, to_meters)) try matched.append(alloc, hit);
            }
        }
        const nested = if (child_aggs.primary.len > 0) try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
            .alloc = alloc,
            .hits = matched.items,
            .total_hits = @intCast(matched.items.len),
        }, ctx, false) else try alloc.alloc(SearchAggregationResult, 0);
        errdefer deinitResults(alloc, nested);
        buckets[idx] = .{
            .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{range_spec.name}),
            .count = @intCast(agg.bands[idx].count),
            .aggregations = nested,
        };
        filled += 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

fn computeGeohashGridAggregation(
    alloc: Allocator,
    request: SearchAggregationRequest,
    hits: []const types.SearchHit,
    ctx: Context,
) anyerror!SearchAggregationResult {
    if (request.field.len == 0 or request.geohash_precision == 0 or request.geohash_precision > 12) return error.InvalidAggregation;
    const child_aggs = try splitAggregationRequests(alloc, request.aggregations);
    defer child_aggs.deinit(alloc);

    var agg = search_agg_mod.GeohashGridAgg.init(alloc, request.geohash_precision);
    defer agg.deinit();
    var grouped = std.StringHashMap(std.ArrayListUnmanaged(types.SearchHit)).init(alloc);
    defer {
        var it = grouped.iterator();
        while (it.next()) |entry| {
            alloc.free(entry.key_ptr.*);
            entry.value_ptr.deinit(alloc);
        }
        grouped.deinit();
    }

    for (hits) |hit| {
        try ctx.control.check();
        const stored = hit.stored_data orelse continue;
        const point = try extractGeoPointFieldFromStoredJson(alloc, stored, request.field);
        if (point) |geo_point| {
            try agg.collect(geo_point);
            const hash = geo_mod.encode(geo_point, request.geohash_precision);
            const key = hash[0..request.geohash_precision];
            const gop = try grouped.getOrPut(key);
            if (!gop.found_existing) {
                errdefer _ = grouped.remove(key);
                gop.key_ptr.* = try alloc.dupe(u8, key);
                gop.value_ptr.* = .empty;
            }
            try gop.value_ptr.append(alloc, hit);
        }
    }

    const limit_u32: u32 = if (request.size > 0) @intCast(request.size) else 100;
    const entries = try agg.topK(alloc, limit_u32);
    defer alloc.free(entries);

    var buckets = try alloc.alloc(SearchAggregationBucket, entries.len);
    var filled: usize = 0;
    errdefer {
        for (buckets[0..@min(filled, buckets.len)]) |*bucket| bucket.deinit(alloc);
        alloc.free(buckets);
    }
    for (entries, 0..) |entry, idx| {
        try ctx.control.check();
        const nested = blk: {
            if (child_aggs.primary.len == 0) break :blk try alloc.alloc(SearchAggregationResult, 0);
            const grouped_hits = grouped.get(entry.geohash) orelse break :blk try alloc.alloc(SearchAggregationResult, 0);
            break :blk try computeSearchAggregationsAtDepth(alloc, child_aggs.primary, .{
                .alloc = alloc,
                .hits = grouped_hits.items,
                .total_hits = @intCast(grouped_hits.items.len),
            }, ctx, false);
        };
        errdefer deinitResults(alloc, nested);
        buckets[idx] = .{
            .key_json = try std.fmt.allocPrint(alloc, "\"{s}\"", .{entry.geohash}),
            .count = @intCast(entry.count),
            .aggregations = nested,
        };
        filled += 1;
    }
    try applyPipelineAggregations(alloc, child_aggs.pipeline, &buckets);
    return .{
        .name = request.name,
        .field = request.field,
        .type = request.type,
        .buckets = buckets,
    };
}

const SplitAggregationRequests = struct {
    primary: []SearchAggregationRequest,
    pipeline: []SearchAggregationRequest,

    pub fn deinit(self: SplitAggregationRequests, alloc: Allocator) void {
        if (self.primary.len > 0) alloc.free(self.primary);
        if (self.pipeline.len > 0) alloc.free(self.pipeline);
    }
};

fn splitAggregationRequests(alloc: Allocator, requests: []const SearchAggregationRequest) !SplitAggregationRequests {
    var primary_count: usize = 0;
    var pipeline_count: usize = 0;
    for (requests) |request| {
        if (isPipelineAggregation(request.type))
            pipeline_count += 1
        else
            primary_count += 1;
    }
    const primary = try alloc.alloc(SearchAggregationRequest, primary_count);
    errdefer if (primary.len > 0) alloc.free(primary);
    const pipeline = try alloc.alloc(SearchAggregationRequest, pipeline_count);
    errdefer if (pipeline.len > 0) alloc.free(pipeline);
    var primary_idx: usize = 0;
    var pipeline_idx: usize = 0;
    for (requests) |request| {
        if (isPipelineAggregation(request.type)) {
            pipeline[pipeline_idx] = request;
            pipeline_idx += 1;
        } else {
            primary[primary_idx] = request;
            primary_idx += 1;
        }
    }
    return .{ .primary = primary, .pipeline = pipeline };
}

pub fn isPipelineAggregation(agg_type: []const u8) bool {
    return std.mem.eql(u8, agg_type, "bucket_sort") or
        std.mem.eql(u8, agg_type, "moving_avg") or
        std.mem.eql(u8, agg_type, "cumulative_sum") or
        std.mem.eql(u8, agg_type, "derivative") or
        std.mem.eql(u8, agg_type, "sum_bucket") or
        std.mem.eql(u8, agg_type, "avg_bucket") or
        std.mem.eql(u8, agg_type, "min_bucket") or
        std.mem.eql(u8, agg_type, "max_bucket") or
        std.mem.eql(u8, agg_type, "stats_bucket") or
        std.mem.eql(u8, agg_type, "extended_stats_bucket") or
        std.mem.eql(u8, agg_type, "percentiles_bucket");
}

pub fn computeRootPipelineAggregations(
    alloc: Allocator,
    pipeline_requests: []const SearchAggregationRequest,
    primary_results: []const SearchAggregationResult,
) ![]SearchAggregationResult {
    var out = try alloc.alloc(SearchAggregationResult, pipeline_requests.len);
    var out_filled: usize = 0;
    errdefer {
        for (out[0..out_filled]) |*agg| agg.deinit(alloc);
        alloc.free(out);
    }
    for (pipeline_requests, 0..) |request, i| {
        if (request.aggregations.len > 0) return error.UnsupportedAggregation;
        if (request.bucket_path.len == 0) return error.InvalidAggregation;

        if (std.mem.eql(u8, request.type, "sum_bucket") or
            std.mem.eql(u8, request.type, "avg_bucket") or
            std.mem.eql(u8, request.type, "min_bucket") or
            std.mem.eql(u8, request.type, "max_bucket") or
            std.mem.eql(u8, request.type, "stats_bucket") or
            std.mem.eql(u8, request.type, "extended_stats_bucket") or
            std.mem.eql(u8, request.type, "percentiles_bucket"))
        {
            const path_sep = std.mem.indexOfScalar(u8, request.bucket_path, '>') orelse return error.InvalidAggregation;
            const agg_name = request.bucket_path[0..path_sep];
            const bucket_metric_path = request.bucket_path[path_sep + 1 ..];
            if (agg_name.len == 0 or bucket_metric_path.len == 0) return error.InvalidAggregation;
            const source = findAggregationByName(primary_results, agg_name) orelse return error.InvalidAggregation;
            if (source.buckets.len == 0) return error.InvalidAggregation;

            var sum: f64 = 0;
            var sum_squares: f64 = 0;
            var min_value = std.math.inf(f64);
            var max_value = -std.math.inf(f64);
            var values = std.ArrayListUnmanaged(f64).empty;
            defer values.deinit(alloc);
            for (source.buckets) |bucket| {
                const value = try resolvePipelineBucketValue(alloc, bucket, bucket_metric_path);
                try values.append(alloc, value);
                sum += value;
                sum_squares += value * value;
                if (value < min_value) min_value = value;
                if (value > max_value) max_value = value;
            }
            const avg = sum / @as(f64, @floatFromInt(source.buckets.len));
            const value_json = if (std.mem.eql(u8, request.type, "sum_bucket"))
                try std.fmt.allocPrint(alloc, "{d}", .{sum})
            else if (std.mem.eql(u8, request.type, "avg_bucket"))
                try std.fmt.allocPrint(alloc, "{d}", .{avg})
            else if (std.mem.eql(u8, request.type, "min_bucket"))
                try std.fmt.allocPrint(alloc, "{d}", .{min_value})
            else if (std.mem.eql(u8, request.type, "max_bucket"))
                try std.fmt.allocPrint(alloc, "{d}", .{max_value})
            else if (std.mem.eql(u8, request.type, "extended_stats_bucket")) blk: {
                const variance = if (values.items.len == 0)
                    0
                else blk_var: {
                    const mean = avg;
                    var total_variance: f64 = 0;
                    for (values.items) |value| {
                        const diff = value - mean;
                        total_variance += diff * diff;
                    }
                    break :blk_var total_variance / @as(f64, @floatFromInt(values.items.len));
                };
                const std_dev = @sqrt(if (variance < 0) 0 else variance);
                break :blk try std.fmt.allocPrint(
                    alloc,
                    "{{\"count\":{d},\"sum\":{d},\"avg\":{d},\"min\":{d},\"max\":{d},\"sum_of_squares\":{d},\"variance\":{d},\"std_deviation\":{d}}}",
                    .{ values.items.len, sum, avg, min_value, max_value, sum_squares, variance, std_dev },
                );
            } else if (std.mem.eql(u8, request.type, "percentiles_bucket"))
                try buildPercentilesBucketValueJson(alloc, values.items)
            else
                try std.fmt.allocPrint(
                    alloc,
                    "{{\"count\":{d},\"sum\":{d},\"avg\":{d},\"min\":{d},\"max\":{d}}}",
                    .{ source.buckets.len, sum, avg, min_value, max_value },
                );
            out[i] = .{
                .name = request.name,
                .field = request.field,
                .type = request.type,
                .value_json = value_json,
            };
            out_filled = i + 1;
        } else {
            return error.UnsupportedAggregation;
        }
    }
    return out;
}

fn buildPercentilesBucketValueJson(alloc: Allocator, values: []const f64) ![]u8 {
    if (values.len == 0) return try alloc.dupe(u8, "{}");

    const percentiles = [_]f64{ 1, 5, 25, 50, 75, 95, 99 };
    const sorted = try alloc.dupe(f64, values);
    defer alloc.free(sorted);
    stable_sort.sort(f64, sorted, {}, struct {
        fn lessThan(_: void, lhs: f64, rhs: f64) bool {
            return lhs < rhs;
        }
    }.lessThan);

    var list = std.ArrayListUnmanaged(u8).empty;
    errdefer list.deinit(alloc);
    try list.append(alloc, '{');
    for (percentiles, 0..) |p, i| {
        if (i > 0) try list.append(alloc, ',');
        const value = percentileValue(sorted, p);
        const entry = try std.fmt.allocPrint(alloc, "\"{d}\":{d}", .{ p, value });
        defer alloc.free(entry);
        try list.appendSlice(alloc, entry);
    }
    try list.append(alloc, '}');
    return try list.toOwnedSlice(alloc);
}

fn percentileValue(sorted: []const f64, percentile: f64) f64 {
    if (sorted.len == 0) return 0;
    if (sorted.len == 1) return sorted[0];

    const rank = (percentile / 100.0) * @as(f64, @floatFromInt(sorted.len - 1));
    const lower_index: usize = @intFromFloat(@floor(rank));
    const upper_index: usize = @intFromFloat(@ceil(rank));
    if (lower_index == upper_index) return sorted[lower_index];

    const lower = sorted[lower_index];
    const upper = sorted[upper_index];
    const fraction = rank - @as(f64, @floatFromInt(lower_index));
    return lower + ((upper - lower) * fraction);
}

fn findAggregationByName(results: []const SearchAggregationResult, name: []const u8) ?SearchAggregationResult {
    for (results) |result| {
        if (std.mem.eql(u8, result.name, name)) return result;
    }
    return null;
}

fn applyPipelineAggregations(
    alloc: Allocator,
    pipeline_requests: []const SearchAggregationRequest,
    buckets: *[]SearchAggregationBucket,
) !void {
    for (pipeline_requests) |request| {
        if (request.aggregations.len > 0) return error.UnsupportedAggregation;
        if (request.bucket_path.len == 0) return error.InvalidAggregation;

        if (std.mem.eql(u8, request.type, "bucket_sort")) {
            try applyBucketSort(alloc, request, buckets);
        } else if (std.mem.eql(u8, request.type, "moving_avg")) {
            try applyMovingAverage(alloc, request, buckets);
        } else if (std.mem.eql(u8, request.type, "cumulative_sum")) {
            var running: f64 = 0;
            for (buckets.*) |*bucket| {
                const value = try resolvePipelineBucketValue(alloc, bucket.*, request.bucket_path);
                running += value;
                try appendBucketAggregation(alloc, bucket, .{
                    .name = request.name,
                    .field = request.field,
                    .type = request.type,
                    .value_json = try std.fmt.allocPrint(alloc, "{d}", .{running}),
                });
            }
        } else if (std.mem.eql(u8, request.type, "derivative")) {
            var previous: ?f64 = null;
            for (buckets.*) |*bucket| {
                const value = try resolvePipelineBucketValue(alloc, bucket.*, request.bucket_path);
                const derivative_json = if (previous) |prev|
                    try std.fmt.allocPrint(alloc, "{d}", .{value - prev})
                else
                    try alloc.dupe(u8, "null");
                previous = value;
                try appendBucketAggregation(alloc, bucket, .{
                    .name = request.name,
                    .field = request.field,
                    .type = request.type,
                    .value_json = derivative_json,
                });
            }
        } else {
            return error.UnsupportedAggregation;
        }
    }
}

fn applyMovingAverage(
    alloc: Allocator,
    request: SearchAggregationRequest,
    buckets_ptr: *[]SearchAggregationBucket,
) !void {
    if (request.window <= 0) return error.InvalidAggregation;
    const insert_zeros = if (request.gap_policy.len == 0 or std.mem.eql(u8, request.gap_policy, "skip"))
        false
    else if (std.mem.eql(u8, request.gap_policy, "insert_zeros"))
        true
    else
        return error.InvalidAggregation;

    const window: usize = @intCast(request.window);
    var values = try alloc.alloc(?f64, buckets_ptr.*.len);
    defer alloc.free(values);
    var found_any_value = false;
    for (buckets_ptr.*, 0..) |bucket, i| {
        values[i] = resolvePipelineBucketValueOptional(alloc, bucket, request.bucket_path) catch |err| switch (err) {
            error.InvalidAggregation => null,
            else => return err,
        };
        if (values[i] != null) found_any_value = true;
    }
    if (!found_any_value) return error.InvalidAggregation;

    for (buckets_ptr.*, 0..) |*bucket, idx| {
        const start = if (idx + 1 > window) idx + 1 - window else 0;
        var sum: f64 = 0;
        var count: usize = 0;
        for (values[start .. idx + 1]) |maybe_value| {
            if (maybe_value) |value| {
                sum += value;
                count += 1;
            } else if (insert_zeros) {
                count += 1;
            }
        }
        const value_json = if (count == 0)
            try alloc.dupe(u8, "null")
        else
            try std.fmt.allocPrint(alloc, "{d}", .{sum / @as(f64, @floatFromInt(count))});
        try appendBucketAggregation(alloc, bucket, .{
            .name = request.name,
            .field = request.field,
            .type = request.type,
            .value_json = value_json,
        });
    }
}

fn applyBucketSort(
    alloc: Allocator,
    request: SearchAggregationRequest,
    buckets_ptr: *[]SearchAggregationBucket,
) !void {
    if (request.bucket_path.len == 0) return error.InvalidAggregation;
    if (request.from < 0) return error.InvalidAggregation;

    const descending = if (request.sort_order.len == 0)
        false
    else if (std.mem.eql(u8, request.sort_order, "asc"))
        false
    else if (std.mem.eql(u8, request.sort_order, "desc"))
        true
    else
        return error.InvalidAggregation;

    var sort_values = try alloc.alloc(f64, buckets_ptr.*.len);
    defer alloc.free(sort_values);
    for (buckets_ptr.*, 0..) |bucket, i| {
        sort_values[i] = try resolvePipelineBucketValue(alloc, bucket, request.bucket_path);
    }

    const SortContext = struct {
        descending: bool,
        sort_values: []const f64,
        buckets: []const SearchAggregationBucket,

        fn lessThan(ctx: @This(), lhs: usize, rhs: usize) bool {
            const lhs_value = ctx.sort_values[lhs];
            const rhs_value = ctx.sort_values[rhs];
            if (lhs_value == rhs_value) {
                return std.mem.order(u8, ctx.buckets[lhs].key_json, ctx.buckets[rhs].key_json) == .lt;
            }
            return if (ctx.descending) lhs_value > rhs_value else lhs_value < rhs_value;
        }
    };

    const permutation = try alloc.alloc(usize, buckets_ptr.*.len);
    defer alloc.free(permutation);
    for (permutation, 0..) |*entry, i| entry.* = i;
    std.mem.sortUnstable(usize, permutation, SortContext{
        .descending = descending,
        .sort_values = sort_values,
        .buckets = buckets_ptr.*,
    }, SortContext.lessThan);

    // Allocate only the retained output. Every fallible operation precedes
    // ownership transfer, so callers can safely clean up the original on OOM.
    const original = buckets_ptr.*;
    const start = @min(original.len, std.math.cast(usize, request.from) orelse original.len);
    const requested = if (request.size > 0) std.math.cast(usize, request.size) orelse original.len else original.len;
    const end = @min(original.len, start +| requested);
    const retained = try alloc.alloc(SearchAggregationBucket, end - start);
    for (permutation[start..end], 0..) |old_index, new_index| retained[new_index] = original[old_index];
    for (permutation[0..start]) |old_index| original[old_index].deinit(alloc);
    for (permutation[end..]) |old_index| original[old_index].deinit(alloc);
    alloc.free(original);
    buckets_ptr.* = retained;
}

fn resolvePipelineBucketValue(
    alloc: Allocator,
    bucket: SearchAggregationBucket,
    bucket_path: []const u8,
) !f64 {
    if (std.mem.eql(u8, bucket_path, "_count")) return @floatFromInt(bucket.count);
    for (bucket.aggregations) |aggregation| {
        if (!std.mem.eql(u8, aggregation.name, bucket_path)) continue;
        if (aggregation.value_json) |value_json| return try parseAggregationNumericValue(alloc, value_json);
        return error.InvalidAggregation;
    }
    return error.InvalidAggregation;
}

fn resolvePipelineBucketValueOptional(
    alloc: Allocator,
    bucket: SearchAggregationBucket,
    bucket_path: []const u8,
) !?f64 {
    if (std.mem.eql(u8, bucket_path, "_count")) return @floatFromInt(bucket.count);
    for (bucket.aggregations) |aggregation| {
        if (!std.mem.eql(u8, aggregation.name, bucket_path)) continue;
        if (aggregation.value_json) |value_json| {
            if (std.mem.eql(u8, value_json, "null")) return null;
            return try parseAggregationNumericValue(alloc, value_json);
        }
        return null;
    }
    return error.InvalidAggregation;
}

fn parseAggregationNumericValue(alloc: Allocator, raw: []const u8) !f64 {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    return switch (parsed.value) {
        .integer => |v| @floatFromInt(v),
        .float => |v| v,
        .object => |obj| blk: {
            if (obj.get("value")) |value| break :blk try jsonValueRequireF64(value);
            if (obj.get("avg")) |value| break :blk try jsonValueRequireF64(value);
            if (obj.get("sum")) |value| break :blk try jsonValueRequireF64(value);
            break :blk error.InvalidAggregation;
        },
        else => error.InvalidAggregation,
    };
}

const StatsJsonExpectation = struct {
    count: f64,
    sum: f64,
    avg: f64,
    min: f64,
    max: f64,
    sum_squares: f64,
    variance: f64,
    std_dev: f64,
};

fn expectStatsJsonApprox(alloc: Allocator, raw: []const u8, expected: StatsJsonExpectation) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidAggregation,
    };
    try std.testing.expectApproxEqAbs(expected.count, try jsonValueRequireF64(object.get("count") orelse return error.InvalidAggregation), 1e-9);
    try std.testing.expectApproxEqAbs(expected.sum, try jsonValueRequireF64(object.get("sum") orelse return error.InvalidAggregation), 1e-9);
    try std.testing.expectApproxEqAbs(expected.avg, try jsonValueRequireF64(object.get("avg") orelse return error.InvalidAggregation), 1e-9);
    try std.testing.expectApproxEqAbs(expected.min, try jsonValueRequireF64(object.get("min") orelse return error.InvalidAggregation), 1e-9);
    try std.testing.expectApproxEqAbs(expected.max, try jsonValueRequireF64(object.get("max") orelse return error.InvalidAggregation), 1e-9);
    try std.testing.expectApproxEqAbs(expected.sum_squares, try jsonValueRequireF64(object.get("sum_squares") orelse return error.InvalidAggregation), 1e-9);
    try std.testing.expectApproxEqAbs(expected.variance, try jsonValueRequireF64(object.get("variance") orelse return error.InvalidAggregation), 1e-9);
    try std.testing.expectApproxEqAbs(expected.std_dev, try jsonValueRequireF64(object.get("std_dev") orelse return error.InvalidAggregation), 1e-9);
}

fn findAggregationBucketByKey(buckets: []const SearchAggregationBucket, key_json: []const u8) ?SearchAggregationBucket {
    for (buckets) |bucket| {
        if (std.mem.eql(u8, bucket.key_json, key_json)) return bucket;
    }
    return null;
}

fn regexMatches(alloc: Allocator, pattern: []const u8, candidate: []const u8) !bool {
    var regex = try regex_mod.compile(alloc, pattern);
    defer regex.deinit();
    return regex_mod.matchesCompiled(pattern, &regex, candidate);
}

fn jsonValueRequireF64(value: std.json.Value) !f64 {
    return switch (value) {
        .integer => |v| @floatFromInt(v),
        .float => |v| v,
        else => error.InvalidAggregation,
    };
}

fn appendBucketAggregation(
    alloc: Allocator,
    bucket: *SearchAggregationBucket,
    aggregation: SearchAggregationResult,
) !void {
    var owned = aggregation;
    errdefer owned.deinit(alloc);
    const existing_len = bucket.aggregations.len;
    const next = try alloc.alloc(SearchAggregationResult, existing_len + 1);
    errdefer alloc.free(next);
    if (existing_len > 0) {
        @memcpy(next[0..existing_len], bucket.aggregations);
        alloc.free(bucket.aggregations);
    }
    next[existing_len] = aggregation;
    bucket.aggregations = next;
}

fn calculateSignificanceScore(
    algorithm: []const u8,
    fg_count: i64,
    fg_total: i64,
    bg_count: i64,
    bg_total: i64,
) f64 {
    if (std.mem.eql(u8, algorithm, "mutual_information")) {
        return calculateMutualInformation(fg_count, fg_total, bg_count, bg_total);
    }
    if (std.mem.eql(u8, algorithm, "chi_squared")) {
        return calculateChiSquared(fg_count, fg_total, bg_count, bg_total);
    }
    if (std.mem.eql(u8, algorithm, "percentage")) {
        return calculatePercentage(fg_count, fg_total, bg_count, bg_total);
    }
    return calculateJLH(fg_count, fg_total, bg_count, bg_total);
}

fn calculateJLH(fg_count: i64, fg_total: i64, bg_count: i64, bg_total: i64) f64 {
    if (fg_total == 0 or bg_total == 0 or bg_count == 0) return 0;
    const fg_rate = @as(f64, @floatFromInt(fg_count)) / @as(f64, @floatFromInt(fg_total));
    const bg_rate = @as(f64, @floatFromInt(bg_count)) / @as(f64, @floatFromInt(bg_total));
    if (bg_rate == 0 or fg_rate <= bg_rate) return 0;
    return fg_rate * std.math.log2(fg_rate / bg_rate);
}

fn calculateMutualInformation(fg_count: i64, fg_total: i64, bg_count: i64, bg_total: i64) f64 {
    const N = @as(f64, @floatFromInt(bg_total));
    if (N == 0) return 0;

    const fixed_bg = if (bg_count < fg_count) fg_count else bg_count;
    const N11 = @as(f64, @floatFromInt(fg_count));
    const N10 = @as(f64, @floatFromInt(fixed_bg - fg_count));
    const N01 = @as(f64, @floatFromInt(fg_total - fg_count));
    const N00 = N - N11 - N10 - N01;
    if (N11 <= 0 or N10 < 0 or N01 < 0 or N00 < 0) return 0;
    if (N10 == 0 or N01 == 0) return @as(f64, @floatFromInt(fg_count)) / @as(f64, @floatFromInt(fg_total));

    const score = (N11 / N) * std.math.log2((N * N11) / ((N11 + N10) * (N11 + N01)));
    if (std.math.isNan(score) or std.math.isInf(score)) return 0;
    return score;
}

fn calculateChiSquared(fg_count: i64, fg_total: i64, bg_count: i64, bg_total: i64) f64 {
    if (fg_total == 0 or bg_total == 0) return 0;
    const N = @as(f64, @floatFromInt(bg_total));
    const observed = @as(f64, @floatFromInt(fg_count));
    const expected = (@as(f64, @floatFromInt(fg_total)) * @as(f64, @floatFromInt(bg_count))) / N;
    if (expected == 0) return 0;
    const chi = std.math.pow(f64, observed - expected, 2) / expected;
    if (std.math.isNan(chi) or std.math.isInf(chi)) return 0;
    return chi;
}

fn calculatePercentage(fg_count: i64, fg_total: i64, bg_count: i64, bg_total: i64) f64 {
    if (fg_total == 0 or bg_total == 0 or bg_count == 0) return 0;
    const fg_rate = @as(f64, @floatFromInt(fg_count)) / @as(f64, @floatFromInt(fg_total));
    const bg_rate = @as(f64, @floatFromInt(bg_count)) / @as(f64, @floatFromInt(bg_total));
    if (bg_rate == 0) return 0;
    const score = (fg_rate / bg_rate) - 1.0;
    if (std.math.isNan(score) or std.math.isInf(score)) return 0;
    return score;
}

fn collectSignificantTermsFromValue(
    alloc: Allocator,
    value: std.json.Value,
    analyzer: *const analysis_mod.Analyzer,
    candidate_limit: usize,
    seen_terms: *std.StringHashMap(void),
) !void {
    switch (value) {
        .array => |arr| for (arr.items) |item| try collectSignificantTermsFromValue(
            alloc,
            item,
            analyzer,
            candidate_limit,
            seen_terms,
        ),
        .string => {
            const tokens = try analyzer.analyze(alloc, value.string);
            defer analysis_mod.Analyzer.freeTokens(alloc, tokens);
            for (tokens) |tok| {
                if (!seen_terms.contains(tok.term) and seen_terms.count() >= candidate_limit)
                    return error.QueryCandidateBudgetExceeded;
                _ = try insertOwnedTerm(void, alloc, seen_terms, tok.term, {});
            }
        },
        else => {},
    }
}

test "published text query pins owned term allocation and candidate limits" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var counts = std.StringHashMap(i64).init(a);
            defer {
                var keys = counts.keyIterator();
                while (keys.next()) |key| a.free(key.*);
                counts.deinit();
            }
            const count = try insertOwnedTerm(i64, a, &counts, "one", 3);
            try std.testing.expectEqual(count, try insertOwnedTerm(i64, a, &counts, "one", 9));
            try std.testing.expectEqual(@as(i64, 3), count.*);
            var hits = [_]types.SearchHit{.{ .id = @constCast("a"), .stored_data = @constCast("{\"v\":1}") }};
            const results = try reduceStatementRows(a, &.{.{ .name = "metric", .type = "sum", .field = "v" }}, .{ .alloc = a, .hits = &hits, .total_hits = 1 }, .{});
            defer deinitResults(a, results);
            try std.testing.expect(results[0].owns_labels);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, significantTermsCandidateLimit(max_significant_terms_candidates + 1));
}

fn matchesNumericRangeValue(value: f64, range_spec: NumericRangeRequest) bool {
    if (range_spec.start) |start| {
        if (value < start) return false;
    }
    if (range_spec.end) |end| {
        if (value >= end) return false;
    }
    return true;
}

fn matchesDateRangeValue(value: i128, start_ns: ?i128, end_ns: ?i128) bool {
    if (start_ns) |start| {
        if (value < start) return false;
    }
    if (end_ns) |end| {
        if (value >= end) return false;
    }
    return true;
}

fn matchesGeoDistanceValue(value_meters: f64, from_meters: ?f64, to_meters: ?f64) bool {
    if (from_meters) |from| {
        if (value_meters < from) return false;
    }
    if (to_meters) |to| {
        if (value_meters >= to) return false;
    }
    return true;
}

test "significant_terms can use distributed text stats without a local text index" {
    const alloc = std.testing.allocator;

    const hits = try alloc.alloc(types.SearchHit, 2);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .stored_data = try alloc.dupe(u8, "{\"body\":\"alpha beta\"}"),
    };
    hits[1] = .{
        .id = try alloc.dupe(u8, "doc:b"),
        .stored_data = try alloc.dupe(u8, "{\"body\":\"alpha\"}"),
    };

    var term_doc_freqs = [_]distributed_stats_mod.TermDocFreq{
        .{ .term = try alloc.dupe(u8, "alpha"), .doc_freq = 3 },
        .{ .term = try alloc.dupe(u8, "beta"), .doc_freq = 1 },
    };
    defer for (&term_doc_freqs) |*item| item.deinit(alloc);

    const requests = [_]SearchAggregationRequest{.{
        .name = "sig_terms",
        .type = "significant_terms",
        .field = "body",
        .size = 2,
    }};

    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    };

    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .distributed_text_stats = &.{.{
            .field = "body",
            .global_doc_count = 4,
            .global_total_field_len = 0,
            .term_doc_freqs = &term_doc_freqs,
        }},
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expect(aggregations[0].metadata_json != null);
    try std.testing.expect(std.mem.indexOf(u8, aggregations[0].metadata_json.?, "\"bg_doc_count\":4") != null);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[0].bg_count.?);
    try std.testing.expectEqual(@as(i64, 3), aggregations[0].buckets[1].bg_count.?);
}

test "significant_terms can use distributed background stats without a local text index" {
    const alloc = std.testing.allocator;

    const hits = try alloc.alloc(types.SearchHit, 2);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .stored_data = try alloc.dupe(u8, "{\"body\":\"alpha beta\"}"),
    };
    hits[1] = .{
        .id = try alloc.dupe(u8, "doc:b"),
        .stored_data = try alloc.dupe(u8, "{\"body\":\"alpha\"}"),
    };

    var term_doc_freqs = [_]distributed_stats_mod.TermDocFreq{
        .{ .term = try alloc.dupe(u8, "alpha"), .doc_freq = 2 },
        .{ .term = try alloc.dupe(u8, "beta"), .doc_freq = 1 },
    };
    defer for (&term_doc_freqs) |*item| item.deinit(alloc);

    const requests = [_]SearchAggregationRequest{.{
        .name = "sig_terms",
        .type = "significant_terms",
        .field = "body",
        .size = 2,
        .background_query = .{ .match = .{ .field = "body", .text = "alpha" } },
    }};

    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    };

    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .distributed_background_text_stats = &.{.{
            .aggregation_name = "sig_terms",
            .field = "body",
            .background_doc_count = 2,
            .term_doc_freqs = &term_doc_freqs,
        }},
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expect(aggregations[0].metadata_json != null);
    try std.testing.expect(std.mem.indexOf(u8, aggregations[0].metadata_json.?, "\"bg_doc_count\":2") != null);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].bg_count.?);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].bg_count.?);
}

test "significant_terms local background stats use postings without stored index source" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const relative_path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const cwd = try std.process.currentPathAlloc(io_impl.io(), alloc);
    defer alloc.free(cwd);
    const path = try std.fs.path.resolve(alloc, &.{ cwd, relative_path });
    defer alloc.free(path);
    const path_z = try alloc.dupeSentinel(u8, path, 0);
    defer alloc.free(path_z);

    var store = try docstore_mod.DocStore.open(alloc, path_z, .{});
    defer store.close();
    var manager = try index_manager_mod.IndexManager.init(alloc, path);
    defer manager.deinit();
    manager.updateRange(.{ .start = "", .end = "" });
    try manager.addAllNoBackfill(&store, &.{.{
        .name = "full_text_index_v0",
        .kind = .full_text,
        .config_json = "{}",
    }});

    const writes = [_]types.BatchWrite{
        .{ .key = "doc:a", .value = "{\"body\":\"alpha beta\"}" },
        .{ .key = "doc:b", .value = "{\"body\":\"alpha\"}" },
        .{ .key = "doc:c", .value = "{\"body\":\"beta\"}" },
    };
    try manager.indexBatch(&store, &writes);

    const snapshot = manager.textIndex("full_text_index_v0").?.snapshot();
    const stored = (try snapshot.storedDocDecompressed(alloc, 0)).?;
    defer alloc.free(stored.data);
    try std.testing.expectEqualStrings("{}", stored.data);

    const hits = try alloc.alloc(types.SearchHit, 2);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .stored_data = try alloc.dupe(u8, writes[0].value),
    };
    hits[1] = .{
        .id = try alloc.dupe(u8, "doc:b"),
        .stored_data = try alloc.dupe(u8, writes[1].value),
    };

    const requests = [_]SearchAggregationRequest{.{
        .name = "sig_terms",
        .type = "significant_terms",
        .field = "body",
        .size = 2,
        .background_query = .{ .match = .{ .field = "body", .text = "alpha" } },
    }};
    const aggregations = try computeSearchAggregations(alloc, &requests, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    }, .{
        .index_manager = &manager,
        .full_text_index_name = "full_text_index_v0",
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"alpha\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].bg_count.?);
    try std.testing.expectEqualStrings("\"beta\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].bg_count.?);
}

test "significant_terms uses the configured field analyzer for foreground and background" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/configured-analyzer", .{tmp.sub_path});
    defer alloc.free(path);
    const path_z = try alloc.dupeSentinel(u8, path, 0);
    defer alloc.free(path_z);
    var store = try docstore_mod.DocStore.open(alloc, path_z, .{});
    defer store.close();
    var manager = try index_manager_mod.IndexManager.init(alloc, path);
    defer manager.deinit();
    manager.updateRange(.{ .start = "", .end = "" });
    try manager.addAllNoBackfill(&store, &.{.{
        .name = "full_text_index_v0",
        .kind = .full_text,
        .config_json = "{\"analysis_config\":{\"field_analyzers\":{\"body\":\"keyword\"}}}",
    }});

    const writes = [_]types.BatchWrite{
        .{ .key = "doc:a", .value = "{\"body\":\"New \\\"York\"}" },
        .{ .key = "doc:b", .value = "{\"body\":\"Boston\"}" },
    };
    try manager.indexBatch(&store, &writes);

    const hits = try alloc.alloc(types.SearchHit, writes.len);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    for (writes, 0..) |write, i| {
        hits[i] = .{
            .id = try alloc.dupe(u8, write.key),
            .stored_data = try alloc.dupe(u8, write.value),
        };
    }

    const requests = [_]SearchAggregationRequest{.{
        .name = "sig_terms",
        .type = "significant_terms",
        .field = "body",
        .size = 10,
        .background_query = .{ .match_all = {} },
    }};
    const aggregations = try computeSearchAggregations(alloc, &requests, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = @intCast(hits.len),
    }, .{
        .index_manager = &manager,
        .full_text_index_name = "full_text_index_v0",
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"Boston\"", aggregations[0].buckets[0].key_json);
    var parsed_key = try std.json.parseFromSlice(std.json.Value, alloc, aggregations[0].buckets[1].key_json, .{});
    defer parsed_key.deinit();
    try std.testing.expectEqualStrings("New \"York", parsed_key.value.string);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[0].bg_count.?);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].bg_count.?);
}

test "nested statement histogram and grouped reductions unwind allocation failures" {
    const Fixture = struct {
        const hits = [_]types.SearchHit{
            .{ .id = @constCast("a"), .stored_data = @constCast("{\"n\":1,\"s\":\"alpha\",\"p\":{\"lat\":40,\"lon\":10}}") },
            .{ .id = @constCast("b"), .stored_data = @constCast("{\"n\":2,\"s\":\"beta\",\"p\":{\"lat\":-20,\"lon\":30}}") },
        };
        fn run(a: Allocator, req: SearchAggregationRequest) !void {
            var result = if (std.mem.eql(u8, req.type, "terms"))
                try computeTermsAggregation(a, req, &hits, .{})
            else if (std.mem.eql(u8, req.type, "range"))
                try computeRangeAggregation(a, req, &hits, .{})
            else if (std.mem.eql(u8, req.type, "histogram"))
                try computeHistogramAggregation(a, req, &hits, .{})
            else
                try computeGeohashGridAggregation(a, req, &hits, .{});
            defer result.deinit(a);
            try std.testing.expectEqual(@as(usize, 2), result.buckets.len);
        }
    };
    try std.testing.expectError(error.InvalidAggregation, computeGeohashGridAggregation(std.testing.allocator, .{ .name = "cells", .type = "geohash_grid", .field = "p", .geohash_precision = 13 }, &Fixture.hits, .{}));
    for ([_]SearchAggregationRequest{
        .{ .name = "numbers", .type = "histogram", .field = "n", .interval = 1 },
        .{ .name = "terms", .type = "terms", .field = "s" },
        .{ .name = "pairs", .type = "terms", .field = "s", .fields = &.{ "s", "n" } },
        .{ .name = "ranges", .type = "range", .field = "n", .ranges = &.{ .{ .name = "low", .end = 2 }, .{ .name = "high", .start = 2 } } },
        .{ .name = "cells", .type = "geohash_grid", .field = "p", .geohash_precision = 3 },
    }) |parent| {
        var request = parent;
        request.aggregations = &.{.{ .name = "labels", .type = "terms", .field = "s" }};
        try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{request});
    }
}

test "nested statement histogram unwinds after partial child reduction" {
    const a = std.testing.allocator;
    var hits: [258]types.SearchHit = undefined;
    var rows: [hits.len][64]u8 = undefined;
    for (&hits, &rows, 0..) |*hit, *row, i| {
        hit.* = .{ .id = @constCast("doc"), .stored_data = try std.fmt.bufPrint(row, "{{\"n\":{d},\"body\":\"term{d}\"}}", .{ @intFromBool(i != 0), i }) };
    }
    const request: SearchAggregationRequest = .{ .name = "numbers", .type = "histogram", .field = "n", .interval = 1, .aggregations = &.{.{ .name = "sig", .type = "significant_terms", .field = "body", .size = 10 }} };
    var ctx: Context = .{ .distributed_text_stats = &.{.{ .field = "body", .global_doc_count = hits.len, .global_total_field_len = 0, .term_doc_freqs = &.{} }} };
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeHistogramAggregation(a, request, &hits, ctx));
    const Counter = struct {
        left: usize,
        fn cancelled(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.left == 0) return true;
            self.left -= 1;
            return false;
        }
    };
    var canceled: usize = 0;
    for (0..64) |stop| {
        var counter = Counter{ .left = stop };
        ctx.control = .{ .cancellation = .{ .ptr = &counter, .is_cancelled_fn = Counter.cancelled } };
        var result = computeHistogramAggregation(a, request, hits[0..2], ctx) catch |err| {
            try std.testing.expectEqual(error.Canceled, err);
            canceled += 1;
            continue;
        };
        defer result.deinit(a);
        try std.testing.expectEqual(@as(usize, 2), result.buckets.len);
        break;
    }
    try std.testing.expect(canceled >= 4 and canceled < 64);
}

test "significant_terms rejects candidate growth at the admission boundary" {
    const alloc = std.testing.allocator;
    var seen_terms = std.StringHashMap(void).init(alloc);
    defer {
        var it = seen_terms.keyIterator();
        while (it.next()) |term| alloc.free(term.*);
        seen_terms.deinit();
    }

    try std.testing.expectError(
        error.QueryCandidateBudgetExceeded,
        collectSignificantTermsFromValue(
            alloc,
            .{ .string = "one two" },
            &analysis_mod.default_analyzer,
            1,
            &seen_terms,
        ),
    );
    try std.testing.expectEqual(@as(usize, 1), seen_terms.count());
}

test "algebraic distributed partials build exact terms response" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"count_by_customer","op":"count","group_by":["customer"]},
        \\    {"name":"sum_by_customer","op":"sum","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "l3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":3}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":7}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"carol\",\"amount\":5}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const materializations = [_][]const u8{ "count_by_customer", "sum_by_customer" };
    const left_partials = try left_idx.scanDistributedPartials(&left_store, materializations[0..]);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, materializations[0..]);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const nested = [_]SearchAggregationRequest{
        .{
            .name = "total_amount",
            .type = "sum",
            .field = "amount",
        },
        .{
            .name = "running_total",
            .type = "cumulative_sum",
            .field = "",
            .bucket_path = "total_amount",
        },
    };
    const request = SearchAggregationRequest{
        .name = "by_customer",
        .type = "terms",
        .field = "customer",
        .size = 1,
        .aggregations = nested[0..],
    };
    const planned_materializations = (try algebraicDistributedTermsMaterializationsAlloc(alloc, &left_idx, request, &.{})) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 2), planned_materializations.len);
    try std.testing.expectEqualStrings("count_by_customer", planned_materializations[0]);
    try std.testing.expectEqualStrings("sum_by_customer", planned_materializations[1]);

    var aggregation = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), aggregation.buckets[0].count);
    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets[0].aggregations.len);
    try std.testing.expectEqualStrings("total_amount", aggregation.buckets[0].aggregations[0].name);
    try std.testing.expectEqualStrings("37", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("running_total", aggregation.buckets[0].aggregations[1].name);
    try std.testing.expectEqualStrings("37", aggregation.buckets[0].aggregations[1].value_json.?);
}

test "algebraic distributed partials build exact terms response with nested stats" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"count_by_customer","op":"count","group_by":["customer"]},
        \\    {"name":"avg_amount","op":"avg","group_by":["customer"],"measure":"amount"},
        \\    {"name":"min_amount","op":"min","group_by":["customer"],"measure":"amount"},
        \\    {"name":"max_amount","op":"max","group_by":["customer"],"measure":"amount"},
        \\    {"name":"sum_squares_amount","op":"sumsquares","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":3}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"carol\",\"amount\":5}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const nested = [_]SearchAggregationRequest{.{
        .name = "amount_stats",
        .type = "stats",
        .field = "amount",
    }};
    const request = SearchAggregationRequest{
        .name = "by_customer",
        .type = "terms",
        .field = "customer",
        .size = 1,
        .aggregations = nested[0..],
    };
    const planned_materializations = (try algebraicDistributedTermsMaterializationsAlloc(alloc, &left_idx, request, &.{})) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 5), planned_materializations.len);
    try std.testing.expectEqualStrings("count_by_customer", planned_materializations[0]);
    try std.testing.expectEqualStrings("avg_amount", planned_materializations[1]);
    try std.testing.expectEqualStrings("min_amount", planned_materializations[2]);
    try std.testing.expectEqualStrings("max_amount", planned_materializations[3]);
    try std.testing.expectEqualStrings("sum_squares_amount", planned_materializations[4]);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[0].count);
    try std.testing.expectEqual(@as(usize, 1), aggregation.buckets[0].aggregations.len);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregation.buckets[0].aggregations[0].value_json.?);
}

test "algebraic distributed partials merge canonical axes across independent shard dictionaries" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"count_by_customer","op":"count","group_by":["customer"]},
        \\    {"name":"sum_by_customer","op":"sum","group_by":["customer"],"measure":"amount"},
        \\    {"name":"avg_amount","op":"avg","group_by":["customer"],"measure":"amount"},
        \\    {"name":"min_amount","op":"min","group_by":["customer"],"measure":"amount"},
        \\    {"name":"max_amount","op":"max","group_by":["customer"],"measure":"amount"},
        \\    {"name":"sum_squares_amount","op":"sumsquares","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l0", .action = .upsert, .cleaned_value = "{\"customer\":\"left_only\",\"amount\":1}" },
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":15}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r0", .action = .upsert, .cleaned_value = "{\"customer\":\"right_only\",\"amount\":4}" },
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":5}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const alice_token = try left_idx.constraintTokenAlloc(alloc, "customer", "alice");
    defer alloc.free(alice_token);
    const alice_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{alice_token});
    defer alloc.free(alice_axis);
    const left_only_token = try left_idx.constraintTokenAlloc(alloc, "customer", "left_only");
    defer alloc.free(left_only_token);
    const left_only_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{left_only_token});
    defer alloc.free(left_only_axis);
    const right_only_token = try right_idx.constraintTokenAlloc(alloc, "customer", "right_only");
    defer alloc.free(right_only_token);
    const right_only_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{right_only_token});
    defer alloc.free(right_only_axis);
    const left_only_symbol = (try left_idx.symbolValueAlloc(&left_store, left_only_axis)) orelse return error.TestUnexpectedResult;
    defer alloc.free(left_only_symbol);
    const right_only_symbol = (try right_idx.symbolValueAlloc(&right_store, right_only_axis)) orelse return error.TestUnexpectedResult;
    defer alloc.free(right_only_symbol);

    const nested = [_]SearchAggregationRequest{.{
        .name = "amount_stats",
        .type = "stats",
        .field = "amount",
    }};
    const request = SearchAggregationRequest{
        .name = "by_customer",
        .type = "terms",
        .field = "customer",
        .size = 1,
        .aggregations = nested[0..],
    };
    const planned_materializations = (try algebraicDistributedTermsMaterializationsAlloc(alloc, &left_idx, request, &.{})) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var saw_left_alice = false;
    var saw_right_alice = false;
    for (left_partials) |partial| {
        if (std.mem.eql(u8, partial.canonical_axis, alice_axis)) saw_left_alice = true;
    }
    for (right_partials) |partial| {
        if (std.mem.eql(u8, partial.canonical_axis, alice_axis)) saw_right_alice = true;
    }
    try std.testing.expect(saw_left_alice);
    try std.testing.expect(saw_right_alice);

    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 4), aggregation.buckets[0].count);
    try std.testing.expectEqual(@as(usize, 1), aggregation.buckets[0].aggregations.len);
    try expectStatsJsonApprox(alloc, aggregation.buckets[0].aggregations[0].value_json.?, .{
        .count = 4,
        .sum = 50,
        .avg = 12.5,
        .min = 5,
        .max = 20,
        .sum_squares = 750,
        .variance = 31.25,
        .std_dev = 5.5901699437494745,
    });
}

test "algebraic distributed partials build exact constrained metric response" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"sum_by_customer","op":"sum","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":3}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":7}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const request = SearchAggregationRequest{
        .name = "total_amount",
        .type = "sum",
        .field = "amount",
    };
    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const planned_materializations = (try algebraicDistributedMetricMaterializationsAlloc(alloc, &left_idx, request, constraints[0..])) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 1), planned_materializations.len);
    try std.testing.expectEqualStrings("sum_by_customer", planned_materializations[0]);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicMetricAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, constraints[0..], merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqualStrings("total_amount", aggregation.name);
    try std.testing.expectEqualStrings("37", aggregation.value_json.?);
}

test "algebraic distributed partials build exact constrained stats response" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"avg_amount","op":"avg","group_by":["customer"],"measure":"amount"},
        \\    {"name":"min_amount","op":"min","group_by":["customer"],"measure":"amount"},
        \\    {"name":"max_amount","op":"max","group_by":["customer"],"measure":"amount"},
        \\    {"name":"sum_squares_amount","op":"sumsquares","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":3}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\"}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const stats_request = SearchAggregationRequest{
        .name = "amount_stats",
        .type = "stats",
        .field = "amount",
    };
    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const planned_materializations = (try algebraicDistributedStatsMaterializationsAlloc(alloc, &left_idx, stats_request, constraints[0..])) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 4), planned_materializations.len);
    try std.testing.expectEqualStrings("avg_amount", planned_materializations[0]);
    try std.testing.expectEqualStrings("min_amount", planned_materializations[1]);
    try std.testing.expectEqualStrings("max_amount", planned_materializations[2]);
    try std.testing.expectEqualStrings("sum_squares_amount", planned_materializations[3]);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var stats_aggregation = (try algebraicStatsAggregationFromDistributedPartialsAlloc(alloc, &left_idx, stats_request, constraints[0..], merged)) orelse return error.TestUnexpectedResult;
    defer stats_aggregation.deinit(alloc);
    try std.testing.expectEqualStrings("amount_stats", stats_aggregation.name);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", stats_aggregation.value_json.?);

    const sumsquares_request = SearchAggregationRequest{
        .name = "amount_squares",
        .type = "sumsquares",
        .field = "amount",
    };
    var sumsquares_aggregation = (try algebraicMetricAggregationFromDistributedPartialsAlloc(alloc, &left_idx, sumsquares_request, constraints[0..], merged)) orelse return error.TestUnexpectedResult;
    defer sumsquares_aggregation.deinit(alloc);
    try std.testing.expectEqualStrings("500", sumsquares_aggregation.value_json.?);
}

test "algebraic distributed partials build exact date histogram response" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created","path":"created_at","type":"timestamp"}],
        \\  "materializations": [
        \\    {"name":"orders_by_day","op":"count","group_by":[],"time":"created","bucket":"day"},
        \\    {"name":"amount_by_day","op":"sum","group_by":[],"measure":"amount","time":"created","bucket":"day"},
        \\    {"name":"avg_amount_by_day","op":"avg","group_by":[],"measure":"amount","time":"created","bucket":"day"},
        \\    {"name":"min_amount_by_day","op":"min","group_by":[],"measure":"amount","time":"created","bucket":"day"},
        \\    {"name":"max_amount_by_day","op":"max","group_by":[],"measure":"amount","time":"created","bucket":"day"},
        \\    {"name":"sum_squares_amount_by_day","op":"sumsquares","group_by":[],"measure":"amount","time":"created","bucket":"day"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-01T10:00:00Z\",\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-02T09:00:00Z\",\"amount\":5}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-01T11:00:00Z\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-01T12:00:00Z\",\"amount\":7}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const nested = [_]SearchAggregationRequest{
        .{
            .name = "amount_by_day",
            .type = "sum",
            .field = "amount",
        },
        .{
            .name = "amount_stats",
            .type = "stats",
            .field = "amount",
        },
        .{
            .name = "running_amount",
            .type = "cumulative_sum",
            .field = "",
            .bucket_path = "amount_by_day",
        },
    };
    const request = SearchAggregationRequest{
        .name = "orders_by_day",
        .type = "date_histogram",
        .field = "created_at",
        .calendar_interval = "day",
        .aggregations = nested[0..],
    };
    const planned_materializations = (try algebraicDistributedDateHistogramMaterializationsAlloc(alloc, &left_idx, request, &.{})) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 6), planned_materializations.len);
    try std.testing.expectEqualStrings("orders_by_day", planned_materializations[0]);
    try std.testing.expectEqualStrings("amount_by_day", planned_materializations[1]);
    try std.testing.expectEqualStrings("avg_amount_by_day", planned_materializations[2]);
    try std.testing.expectEqualStrings("min_amount_by_day", planned_materializations[3]);
    try std.testing.expectEqualStrings("max_amount_by_day", planned_materializations[4]);
    try std.testing.expectEqualStrings("sum_squares_amount_by_day", planned_materializations[5]);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicDateHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"2026-05-01T00:00:00Z\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), aggregation.buckets[0].count);
    try std.testing.expectEqual(@as(usize, 3), aggregation.buckets[0].aggregations.len);
    try std.testing.expectEqualStrings("37", aggregation.buckets[0].aggregations[0].value_json.?);
    try expectStatsJsonApprox(alloc, aggregation.buckets[0].aggregations[1].value_json.?, .{
        .count = 3,
        .sum = 37,
        .avg = 12.333333333333334,
        .min = 7,
        .max = 20,
        .sum_squares = 549,
        .variance = 30.888888888888886,
        .std_dev = 5.557777333511022,
    });
    try std.testing.expectEqualStrings("37", aggregation.buckets[0].aggregations[2].value_json.?);
    try std.testing.expectEqualStrings("\"2026-05-02T00:00:00Z\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[1].count);
    try std.testing.expectEqual(@as(usize, 3), aggregation.buckets[1].aggregations.len);
    try std.testing.expectEqualStrings("5", aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":5,\"avg\":5,\"min\":5,\"max\":5,\"sum_squares\":25,\"variance\":0,\"std_dev\":0}", aggregation.buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("42", aggregation.buckets[1].aggregations[2].value_json.?);

    const primary = [_]SearchAggregationResult{aggregation};
    const pipeline_requests = [_]SearchAggregationRequest{.{
        .name = "all_days_amount",
        .type = "sum_bucket",
        .field = "",
        .bucket_path = "orders_by_day>amount_by_day",
    }};
    const pipeline = try computeRootPipelineAggregations(alloc, pipeline_requests[0..], primary[0..]);
    defer {
        for (pipeline) |*result| result.deinit(alloc);
        if (pipeline.len > 0) alloc.free(pipeline);
    }
    try std.testing.expectEqual(@as(usize, 1), pipeline.len);
    try std.testing.expectEqualStrings("all_days_amount", pipeline[0].name);
    try std.testing.expectEqualStrings("42", pipeline[0].value_json.?);
}

test "algebraic distributed partials build exact numeric histogram response" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"score","path":"score","type":"integer"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"count_by_score","op":"count","group_by":["score"]},
        \\    {"name":"amount_by_score","op":"sum","group_by":["score"],"measure":"amount"},
        \\    {"name":"avg_amount_by_score","op":"avg","group_by":["score"],"measure":"amount"},
        \\    {"name":"min_amount_by_score","op":"min","group_by":["score"],"measure":"amount"},
        \\    {"name":"max_amount_by_score","op":"max","group_by":["score"],"measure":"amount"},
        \\    {"name":"sum_squares_amount_by_score","op":"sumsquares","group_by":["score"],"measure":"amount"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"score\":5,\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"score\":15,\"amount\":20}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"score\":15,\"amount\":7}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"score\":25,\"amount\":5}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const nested = [_]SearchAggregationRequest{
        .{
            .name = "amount_sum",
            .type = "sum",
            .field = "amount",
        },
        .{
            .name = "amount_stats",
            .type = "stats",
            .field = "amount",
        },
    };
    const request = SearchAggregationRequest{
        .name = "score_histogram",
        .type = "histogram",
        .field = "score",
        .interval = 10,
        .aggregations = nested[0..],
    };
    const planned_materializations = (try algebraicDistributedHistogramMaterializationsAlloc(alloc, &left_idx, request, &.{})) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 6), planned_materializations.len);
    try std.testing.expectEqualStrings("count_by_score", planned_materializations[0]);
    try std.testing.expectEqualStrings("amount_by_score", planned_materializations[1]);
    try std.testing.expectEqualStrings("avg_amount_by_score", planned_materializations[2]);
    try std.testing.expectEqualStrings("min_amount_by_score", planned_materializations[3]);
    try std.testing.expectEqualStrings("max_amount_by_score", planned_materializations[4]);
    try std.testing.expectEqualStrings("sum_squares_amount_by_score", planned_materializations[5]);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), aggregation.buckets.len);
    try std.testing.expectEqualStrings("0", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("10", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":10,\"avg\":10,\"min\":10,\"max\":10,\"sum_squares\":100,\"variance\":0,\"std_dev\":0}", aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("10", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("27", aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":27,\"avg\":13.5,\"min\":7,\"max\":20,\"sum_squares\":449,\"variance\":42.25,\"std_dev\":6.5}", aggregation.buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", aggregation.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[2].count);
    try std.testing.expectEqualStrings("5", aggregation.buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":5,\"avg\":5,\"min\":5,\"max\":5,\"sum_squares\":25,\"variance\":0,\"std_dev\":0}", aggregation.buckets[2].aggregations[1].value_json.?);
}

test "algebraic distributed partials build measure histogram from docfact tensor program" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"tenant","path":"tenant","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": []
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"amount\":7}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"amount\":20}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"amount\":25}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t2\",\"amount\":27}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const constraints = [_]algebraic_mod.ir.Constraint{.{ .field = "tenant", .value = "t1" }};
    var program_plan = (try algebraic_mod.planner.planDocFactBucketFoldTensorProgramAlloc(alloc, &left_idx, .{
        .kind = .histogram,
        .op = .count,
        .bucket_field = "amount",
        .bucket_role = .measure,
        .histogram_interval = 10,
        .constraints = constraints[0..],
    }, "amount_histogram")) orelse return error.TestUnexpectedResult;
    defer program_plan.deinit(alloc);
    const program = program_plan.asProgram();

    const left_partials = (try left_idx.scanDistributedPartialsForTensorProgram(&left_store, program_plan.access_paths, program)) orelse return error.TestUnexpectedResult;
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = (try right_idx.scanDistributedPartialsForTensorProgram(&right_store, program_plan.access_paths, program)) orelse return error.TestUnexpectedResult;
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const request = SearchAggregationRequest{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "amount",
        .interval = 10,
    };
    var aggregation = (try algebraicHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), aggregation.buckets.len);
    try std.testing.expectEqualStrings("0", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("10", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 0), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("20", aggregation.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[2].count);
}

test "algebraic distributed partials build schemaless histogram from pathfact tensor program" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{"version":1,"table":"orders","materializations":[]}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"amount\":7}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"amount\":\"20\"}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"amount\":25}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const folds = [_]algebraic_mod.index.PathFactBucketFoldRequest{
        .{
            .kind = .histogram,
            .op = .count,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .histogram_interval = 10,
        },
        .{
            .kind = .histogram,
            .op = .sum,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .histogram,
            .op = .avg,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .histogram,
            .op = .min,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .histogram,
            .op = .max,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .histogram,
            .op = .sumsquares,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .histogram,
            .op = .count,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .histogram_interval = 10,
        },
        .{
            .kind = .histogram,
            .op = .sum,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .histogram,
            .op = .avg,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .histogram,
            .op = .min,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .histogram,
            .op = .max,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .histogram,
            .op = .sumsquares,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .histogram_interval = 10,
            .measure_path = "/amount",
            .measure_kind = .string,
        },
    };
    var partials_list = std.ArrayListUnmanaged(algebraic_mod.distributed.Partial).empty;
    defer {
        for (partials_list.items) |partial| {
            alloc.free(@constCast(partial.canonical_axis));
            if (partial.metric.len > 0) alloc.free(@constCast(partial.metric));
            alloc.free(@constCast(partial.value));
        }
        partials_list.deinit(alloc);
    }
    const access_paths = [_]algebraic_mod.ir.PhysicalAccessPath{algebraic_mod.ir.pathFactAccessPath(left_idx.name)};
    for (folds) |fold| {
        const metadata = try algebraic_mod.index.pathFactBucketFoldMetadataAlloc(alloc, fold);
        defer alloc.free(metadata);
        const semantic_id = switch (fold.op) {
            .count => "amount_histogram",
            .sum => "amount_sum",
            .avg, .min, .max, .sumsquares => "amount_stats",
        };
        const steps = [_]algebraic_mod.ir.TensorProgramStep{
            .{ .expr = .{
                .fragment = .slice,
                .output_dims = &.{ .doc, .path, .kind, .scalar },
                .owner = left_idx.name,
                .layout = .pathfact_rows,
            } },
            .{
                .expr = .{
                    .fragment = .reduce,
                    .input_dims = &.{ .doc, .path, .kind, .scalar },
                    .output_dims = &.{ .bucket, .scalar },
                    .semantic_id = semantic_id,
                    .law_id = algebraic_mod.law.fromOp(fold.op),
                    .metadata = metadata,
                },
                .inputs = &.{.{ .step = 0 }},
            },
        };
        const program = algebraic_mod.ir.TensorProgram{
            .steps = steps[0..],
            .output = .{ .step = 1 },
        };
        const left_partials = (try left_idx.scanDistributedPartialsForTensorProgram(&left_store, access_paths[0..], program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(left_partials);
        try partials_list.appendSlice(alloc, left_partials);
        const right_partials = (try right_idx.scanDistributedPartialsForTensorProgram(&right_store, access_paths[0..], program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(right_partials);
        try partials_list.appendSlice(alloc, right_partials);
    }
    const partials = try alloc.alloc(algebraic_mod.distributed.Partial, partials_list.items.len);
    defer alloc.free(partials);
    @memcpy(partials, partials_list.items);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const request = SearchAggregationRequest{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "/amount",
        .interval = 10,
        .aggregations = &.{
            .{
                .name = "amount_sum",
                .type = "sum",
                .field = "/amount",
            },
            .{
                .name = "amount_stats",
                .type = "stats",
                .field = "/amount",
            },
        },
    };
    var aggregation = (try algebraicHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), aggregation.buckets.len);
    try std.testing.expectEqualStrings("0", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("7", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", aggregation.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[2].count);
    try std.testing.expectEqualStrings("45", aggregation.buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":45,\"avg\":22.5,\"min\":20,\"max\":25,\"sum_squares\":1025,\"variance\":6.25,\"std_dev\":2.5}", aggregation.buckets[2].aggregations[1].value_json.?);
}

test "algebraic distributed partials build schemaless range from pathfact tensor program" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{"version":1,"table":"orders","materializations":[]}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"amount\":7}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"amount\":\"20\"}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"amount\":25}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const folds = [_]algebraic_mod.index.PathFactBucketFoldRequest{
        .{
            .kind = .range,
            .op = .count,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "0",
            .range_end = "20",
        },
        .{
            .kind = .range,
            .op = .sum,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .avg,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .min,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .max,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .sumsquares,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .count,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "0",
            .range_end = "20",
        },
        .{
            .kind = .range,
            .op = .sum,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .avg,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .min,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .max,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .sumsquares,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "0",
            .range_end = "20",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .count,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "20",
            .range_end = "30",
        },
        .{
            .kind = .range,
            .op = .sum,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .avg,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .min,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .max,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .sumsquares,
            .bucket_path = "/amount",
            .bucket_kind = .number,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .number,
        },
        .{
            .kind = .range,
            .op = .count,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "20",
            .range_end = "30",
        },
        .{
            .kind = .range,
            .op = .sum,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .avg,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .min,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .max,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
        .{
            .kind = .range,
            .op = .sumsquares,
            .bucket_path = "/amount",
            .bucket_kind = .string,
            .range_start = "20",
            .range_end = "30",
            .measure_path = "/amount",
            .measure_kind = .string,
        },
    };
    var partials_list = std.ArrayListUnmanaged(algebraic_mod.distributed.Partial).empty;
    defer {
        for (partials_list.items) |partial| {
            alloc.free(@constCast(partial.canonical_axis));
            if (partial.metric.len > 0) alloc.free(@constCast(partial.metric));
            alloc.free(@constCast(partial.value));
        }
        partials_list.deinit(alloc);
    }
    const access_paths = [_]algebraic_mod.ir.PhysicalAccessPath{algebraic_mod.ir.pathFactAccessPath(left_idx.name)};
    for (folds) |fold| {
        const metadata = try algebraic_mod.index.pathFactBucketFoldMetadataAlloc(alloc, fold);
        defer alloc.free(metadata);
        const semantic_id = switch (fold.op) {
            .count => "amount_ranges",
            .sum => "amount_sum",
            .avg, .min, .max, .sumsquares => "amount_stats",
        };
        const steps = [_]algebraic_mod.ir.TensorProgramStep{
            .{ .expr = .{
                .fragment = .slice,
                .output_dims = &.{ .doc, .path, .kind, .scalar },
                .owner = left_idx.name,
                .layout = .pathfact_rows,
            } },
            .{
                .expr = .{
                    .fragment = .reduce,
                    .input_dims = &.{ .doc, .path, .kind, .scalar },
                    .output_dims = &.{ .bucket, .scalar },
                    .semantic_id = semantic_id,
                    .law_id = algebraic_mod.law.fromOp(fold.op),
                    .metadata = metadata,
                },
                .inputs = &.{.{ .step = 0 }},
            },
        };
        const program = algebraic_mod.ir.TensorProgram{
            .steps = steps[0..],
            .output = .{ .step = 1 },
        };
        const left_partials = (try left_idx.scanDistributedPartialsForTensorProgram(&left_store, access_paths[0..], program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(left_partials);
        try partials_list.appendSlice(alloc, left_partials);
        const right_partials = (try right_idx.scanDistributedPartialsForTensorProgram(&right_store, access_paths[0..], program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(right_partials);
        try partials_list.appendSlice(alloc, right_partials);
    }
    const partials = try alloc.alloc(algebraic_mod.distributed.Partial, partials_list.items.len);
    defer alloc.free(partials);
    @memcpy(partials, partials_list.items);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const request = SearchAggregationRequest{
        .name = "amount_ranges",
        .type = "range",
        .field = "/amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 20 },
            .{ .name = "high", .start = 20, .end = 30 },
        },
        .aggregations = &.{
            .{
                .name = "amount_sum",
                .type = "sum",
                .field = "/amount",
            },
            .{
                .name = "amount_stats",
                .type = "stats",
                .field = "/amount",
            },
        },
    };
    var aggregation = (try algebraicRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"low\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("7", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"high\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("45", aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":45,\"avg\":22.5,\"min\":20,\"max\":25,\"sum_squares\":1025,\"variance\":6.25,\"std_dev\":2.5}", aggregation.buckets[1].aggregations[1].value_json.?);
}

test "algebraic distributed partials build measure range from docfact tensor program" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"tenant","path":"tenant","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": []
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"amount\":7}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"amount\":20}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"amount\":25}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t2\",\"amount\":27}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const constraints = [_]algebraic_mod.ir.Constraint{.{ .field = "tenant", .value = "t1" }};
    const folds = [_]algebraic_mod.index.DocFactBucketFoldRequest{
        .{
            .kind = .range,
            .op = .count,
            .bucket_field = "amount",
            .bucket_role = .measure,
            .range_start = "0",
            .range_end = "20",
            .constraints = constraints[0..],
        },
        .{
            .kind = .range,
            .op = .count,
            .bucket_field = "amount",
            .bucket_role = .measure,
            .range_start = "20",
            .range_end = "30",
            .constraints = constraints[0..],
        },
    };
    var left_partials_list = std.ArrayListUnmanaged(algebraic_mod.distributed.Partial).empty;
    defer {
        for (left_partials_list.items) |partial| {
            alloc.free(@constCast(partial.canonical_axis));
            if (partial.metric.len > 0) alloc.free(@constCast(partial.metric));
            alloc.free(@constCast(partial.value));
        }
        left_partials_list.deinit(alloc);
    }
    var right_partials_list = std.ArrayListUnmanaged(algebraic_mod.distributed.Partial).empty;
    defer {
        for (right_partials_list.items) |partial| {
            alloc.free(@constCast(partial.canonical_axis));
            if (partial.metric.len > 0) alloc.free(@constCast(partial.metric));
            alloc.free(@constCast(partial.value));
        }
        right_partials_list.deinit(alloc);
    }
    for (folds) |fold| {
        var plan = (try algebraic_mod.planner.planDocFactBucketFoldTensorProgramAlloc(alloc, &left_idx, fold, "amount_ranges")) orelse return error.TestUnexpectedResult;
        defer plan.deinit(alloc);
        const program = plan.asProgram();
        const left_partials = (try left_idx.scanDistributedPartialsForTensorProgram(&left_store, plan.access_paths, program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(left_partials);
        try left_partials_list.appendSlice(alloc, left_partials);
        const right_partials = (try right_idx.scanDistributedPartialsForTensorProgram(&right_store, plan.access_paths, program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(right_partials);
        try right_partials_list.appendSlice(alloc, right_partials);
    }
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials_list.items.len + right_partials_list.items.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials_list.items.len], left_partials_list.items);
    @memcpy(partials[left_partials_list.items.len..], right_partials_list.items);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const request = SearchAggregationRequest{
        .name = "amount_ranges",
        .type = "range",
        .field = "amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 20 },
            .{ .name = "high", .start = 20, .end = 30 },
        },
    };
    var aggregation = (try algebraicRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"low\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("\"high\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[1].count);
}

test "algebraic distributed partials build date range from docfact tensor program" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"tenant","path":"tenant","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created_at","path":"created_at","type":"datetime"}],
        \\  "materializations": []
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"created_at\":\"2026-05-01T13:00:00Z\",\"amount\":5}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"created_at\":\"2026-05-02T10:00:00Z\",\"amount\":\"10\"}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"created_at\":\"2026-05-02T12:00:00Z\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t2\",\"created_at\":\"2026-05-02T12:00:00Z\",\"amount\":30}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const constraints = [_]algebraic_mod.ir.Constraint{.{ .field = "tenant", .value = "t1" }};
    const folds = [_]algebraic_mod.index.DocFactBucketFoldRequest{
        .{
            .kind = .date_range,
            .op = .count,
            .bucket_field = "created_at",
            .bucket_role = .time,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sum,
            .bucket_field = "created_at",
            .bucket_role = .time,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure = "amount",
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .count,
            .bucket_field = "created_at",
            .bucket_role = .time,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sum,
            .bucket_field = "created_at",
            .bucket_role = .time,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure = "amount",
            .constraints = constraints[0..],
        },
    };
    var left_partials_list = std.ArrayListUnmanaged(algebraic_mod.distributed.Partial).empty;
    defer {
        for (left_partials_list.items) |partial| {
            alloc.free(@constCast(partial.canonical_axis));
            if (partial.metric.len > 0) alloc.free(@constCast(partial.metric));
            alloc.free(@constCast(partial.value));
        }
        left_partials_list.deinit(alloc);
    }
    var right_partials_list = std.ArrayListUnmanaged(algebraic_mod.distributed.Partial).empty;
    defer {
        for (right_partials_list.items) |partial| {
            alloc.free(@constCast(partial.canonical_axis));
            if (partial.metric.len > 0) alloc.free(@constCast(partial.metric));
            alloc.free(@constCast(partial.value));
        }
        right_partials_list.deinit(alloc);
    }
    for (folds) |fold| {
        const semantic_id = if (fold.op == .count) "created_ranges" else "amount_sum";
        var plan = (try algebraic_mod.planner.planDocFactBucketFoldTensorProgramAlloc(alloc, &left_idx, fold, semantic_id)) orelse return error.TestUnexpectedResult;
        defer plan.deinit(alloc);
        const program = plan.asProgram();
        const left_partials = (try left_idx.scanDistributedPartialsForTensorProgram(&left_store, plan.access_paths, program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(left_partials);
        try left_partials_list.appendSlice(alloc, left_partials);
        const right_partials = (try right_idx.scanDistributedPartialsForTensorProgram(&right_store, plan.access_paths, program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(right_partials);
        try right_partials_list.appendSlice(alloc, right_partials);
    }
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials_list.items.len + right_partials_list.items.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials_list.items.len], left_partials_list.items);
    @memcpy(partials[left_partials_list.items.len..], right_partials_list.items);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const request = SearchAggregationRequest{
        .name = "created_ranges",
        .type = "date_range",
        .field = "created_at",
        .date_ranges = &.{
            .{ .name = "first", .start = "2026-05-01T12:00:00Z", .end = "2026-05-02T00:00:00Z" },
            .{ .name = "second", .start = "2026-05-02T00:00:00Z", .end = "2026-05-03T00:00:00Z" },
        },
        .aggregations = &.{.{
            .name = "amount_sum",
            .type = "sum",
            .field = "amount",
        }},
    };
    var aggregation = (try algebraicDateRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"first\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("5", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"second\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("30", aggregation.buckets[1].aggregations[0].value_json.?);
}

test "algebraic distributed partials build schemaless date range from pathfact tensor program" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{"version":1,"table":"orders","materializations":[]}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"created_at\":\"2026-05-01T13:00:00Z\",\"amount\":5}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"created_at\":\"2026-05-02T10:00:00Z\",\"amount\":\"10\"}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"tenant\":\"t1\",\"created_at\":\"2026-05-02T12:00:00Z\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"tenant\":\"t2\",\"created_at\":\"2026-05-02T12:00:00Z\",\"amount\":30}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const constraints = [_]algebraic_mod.ir.Constraint{.{ .field = "/tenant", .value = "t1" }};
    const folds = [_]algebraic_mod.index.PathFactBucketFoldRequest{
        .{
            .kind = .date_range,
            .op = .count,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sum,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .avg,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .min,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .max,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sumsquares,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sum,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .avg,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .min,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .max,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sumsquares,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-01T12:00:00Z",
            .range_end = "2026-05-02T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .count,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sum,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .avg,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .min,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .max,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sumsquares,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .number,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sum,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .avg,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .min,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .max,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
        .{
            .kind = .date_range,
            .op = .sumsquares,
            .bucket_path = "/created_at",
            .bucket_kind = .string,
            .range_start = "2026-05-02T00:00:00Z",
            .range_end = "2026-05-03T00:00:00Z",
            .measure_path = "/amount",
            .measure_kind = .string,
            .constraints = constraints[0..],
        },
    };
    var partials_list = std.ArrayListUnmanaged(algebraic_mod.distributed.Partial).empty;
    defer {
        for (partials_list.items) |partial| {
            alloc.free(@constCast(partial.canonical_axis));
            if (partial.metric.len > 0) alloc.free(@constCast(partial.metric));
            alloc.free(@constCast(partial.value));
        }
        partials_list.deinit(alloc);
    }
    const access_paths = [_]algebraic_mod.ir.PhysicalAccessPath{algebraic_mod.ir.pathFactAccessPath(left_idx.name)};
    for (folds) |fold| {
        const metadata = try algebraic_mod.index.pathFactBucketFoldMetadataAlloc(alloc, fold);
        defer alloc.free(metadata);
        const semantic_id = switch (fold.op) {
            .count => "created_ranges",
            .sum => "amount_sum",
            .avg, .min, .max, .sumsquares => "amount_stats",
        };
        const steps = [_]algebraic_mod.ir.TensorProgramStep{
            .{ .expr = .{
                .fragment = .slice,
                .output_dims = &.{ .doc, .path, .kind, .scalar },
                .owner = left_idx.name,
                .layout = .pathfact_rows,
            } },
            .{
                .expr = .{
                    .fragment = .reduce,
                    .input_dims = &.{ .doc, .path, .kind, .scalar },
                    .output_dims = &.{ .bucket, .scalar },
                    .semantic_id = semantic_id,
                    .law_id = algebraic_mod.law.fromOp(fold.op),
                    .metadata = metadata,
                },
                .inputs = &.{.{ .step = 0 }},
            },
        };
        const program = algebraic_mod.ir.TensorProgram{
            .steps = steps[0..],
            .output = .{ .step = 1 },
        };
        const left_partials = (try left_idx.scanDistributedPartialsForTensorProgram(&left_store, access_paths[0..], program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(left_partials);
        try partials_list.appendSlice(alloc, left_partials);
        const right_partials = (try right_idx.scanDistributedPartialsForTensorProgram(&right_store, access_paths[0..], program)) orelse return error.TestUnexpectedResult;
        defer alloc.free(right_partials);
        try partials_list.appendSlice(alloc, right_partials);
    }
    const partials = try alloc.alloc(algebraic_mod.distributed.Partial, partials_list.items.len);
    defer alloc.free(partials);
    @memcpy(partials, partials_list.items);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const request = SearchAggregationRequest{
        .name = "created_ranges",
        .type = "date_range",
        .field = "/created_at",
        .date_ranges = &.{
            .{ .name = "first", .start = "2026-05-01T12:00:00Z", .end = "2026-05-02T00:00:00Z" },
            .{ .name = "second", .start = "2026-05-02T00:00:00Z", .end = "2026-05-03T00:00:00Z" },
        },
        .aggregations = &.{
            .{
                .name = "amount_sum",
                .type = "sum",
                .field = "/amount",
            },
            .{
                .name = "amount_stats",
                .type = "stats",
                .field = "/amount",
            },
        },
    };
    var aggregation = (try algebraicDateRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"first\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("5", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":5,\"avg\":5,\"min\":5,\"max\":5,\"sum_squares\":25,\"variance\":0,\"std_dev\":0}", aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"second\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("30", aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregation.buckets[1].aggregations[1].value_json.?);
}

test "algebraic distributed partials build schemaless terms from pathfact tensor program" {
    const alloc = std.testing.allocator;

    var idx = try algebraic_mod.index.Index.open(alloc, "alg_path_terms_response",
        \\{"version":1,"materializations":[]}
    );
    defer idx.close();

    const gold_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "string", "gold" });
    defer alloc.free(gold_axis);
    const silver_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "string", "silver" });
    defer alloc.free(silver_axis);
    const bool_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "bool", "true" });
    defer alloc.free(bool_axis);
    const null_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "null", "" });
    defer alloc.free(null_axis);
    const object_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "object", "" });
    defer alloc.free(object_axis);
    const array_axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "array", "" });
    defer alloc.free(array_axis);
    const partials = [_]algebraic_mod.distributed.Partial{
        .{ .canonical_axis = gold_axis, .metric = "tiers", .law_id = .count, .value = "1" },
        .{ .canonical_axis = silver_axis, .metric = "tiers", .law_id = .count, .value = "1" },
        .{ .canonical_axis = gold_axis, .metric = "tiers", .law_id = .count, .value = "1" },
        .{ .canonical_axis = bool_axis, .metric = "tiers", .law_id = .count, .value = "1" },
        .{ .canonical_axis = null_axis, .metric = "tiers", .law_id = .count, .value = "1" },
        .{ .canonical_axis = object_axis, .metric = "tiers", .law_id = .count, .value = "1" },
        .{ .canonical_axis = array_axis, .metric = "tiers", .law_id = .count, .value = "1" },
    };
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials[0..]);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &idx, .{
        .name = "tiers",
        .type = "terms",
        .field = "/tier",
    }, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 6), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"gold\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[0].count);

    var saw_silver = false;
    var saw_bool = false;
    var saw_null = false;
    var saw_object = false;
    var saw_array = false;
    for (aggregation.buckets[1..]) |bucket| {
        if (std.mem.eql(u8, bucket.key_json, "\"silver\"")) {
            saw_silver = true;
            try std.testing.expectEqual(@as(i64, 1), bucket.count);
        } else if (std.mem.eql(u8, bucket.key_json, "true")) {
            saw_bool = true;
            try std.testing.expectEqual(@as(i64, 1), bucket.count);
        } else if (std.mem.eql(u8, bucket.key_json, "null")) {
            saw_null = true;
            try std.testing.expectEqual(@as(i64, 1), bucket.count);
        } else if (std.mem.eql(u8, bucket.key_json, "{\"kind\":\"object\",\"structural\":true}")) {
            saw_object = true;
            try std.testing.expectEqual(@as(i64, 1), bucket.count);
        } else if (std.mem.eql(u8, bucket.key_json, "{\"kind\":\"array\",\"structural\":true}")) {
            saw_array = true;
            try std.testing.expectEqual(@as(i64, 1), bucket.count);
        }
    }
    try std.testing.expect(saw_silver);
    try std.testing.expect(saw_bool);
    try std.testing.expect(saw_null);
    try std.testing.expect(saw_object);
    try std.testing.expect(saw_array);

    var prefixed = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &idx, .{
        .name = "tiers",
        .type = "terms",
        .field = "/tier",
        .term_prefix = "g",
    }, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer prefixed.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), prefixed.buckets.len);
    try std.testing.expectEqualStrings("\"gold\"", prefixed.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), prefixed.buckets[0].count);
}

test "algebraic distributed partials build exact numeric range response" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"score","path":"score","type":"integer"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"count_by_score","op":"count","group_by":["score"]},
        \\    {"name":"amount_by_score","op":"sum","group_by":["score"],"measure":"amount"},
        \\    {"name":"avg_amount_by_score","op":"avg","group_by":["score"],"measure":"amount"},
        \\    {"name":"min_amount_by_score","op":"min","group_by":["score"],"measure":"amount"},
        \\    {"name":"max_amount_by_score","op":"max","group_by":["score"],"measure":"amount"},
        \\    {"name":"sum_squares_amount_by_score","op":"sumsquares","group_by":["score"],"measure":"amount"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"score\":5,\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"score\":15,\"amount\":20}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"score\":15,\"amount\":7}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"score\":25,\"amount\":5}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const nested = [_]SearchAggregationRequest{
        .{
            .name = "amount_sum",
            .type = "sum",
            .field = "amount",
        },
        .{
            .name = "amount_stats",
            .type = "stats",
            .field = "amount",
        },
    };
    const request = SearchAggregationRequest{
        .name = "score_ranges",
        .type = "range",
        .field = "score",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 10 },
            .{ .name = "mid", .start = 10, .end = 20 },
            .{ .name = "all", .start = 0, .end = 30 },
        },
        .aggregations = nested[0..],
    };
    const planned_materializations = (try algebraicDistributedRangeMaterializationsAlloc(alloc, &left_idx, request, &.{})) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 6), planned_materializations.len);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"low\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("10", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":10,\"avg\":10,\"min\":10,\"max\":10,\"sum_squares\":100,\"variance\":0,\"std_dev\":0}", aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"mid\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("27", aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":27,\"avg\":13.5,\"min\":7,\"max\":20,\"sum_squares\":449,\"variance\":42.25,\"std_dev\":6.5}", aggregation.buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"all\"", aggregation.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 4), aggregation.buckets[2].count);
    try std.testing.expectEqualStrings("42", aggregation.buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":4,\"sum\":42,\"avg\":10.5,\"min\":5,\"max\":20,\"sum_squares\":574,\"variance\":33.25,\"std_dev\":5.766281297335398}", aggregation.buckets[2].aggregations[1].value_json.?);
}

test "algebraic distributed partials build exact aligned date range response" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created","path":"created_at","type":"timestamp"}],
        \\  "materializations": [
        \\    {"name":"orders_by_day","op":"count","group_by":[],"time":"created","bucket":"day"},
        \\    {"name":"amount_by_day","op":"sum","group_by":[],"measure":"amount","time":"created","bucket":"day"}
        \\  ]
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-01T10:00:00Z\",\"amount\":10}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-02T09:00:00Z\",\"amount\":5}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-01T11:00:00Z\",\"amount\":20}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"created_at\":\"2026-05-03T12:00:00Z\",\"amount\":7}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const nested = [_]SearchAggregationRequest{.{
        .name = "amount_sum",
        .type = "sum",
        .field = "amount",
    }};
    const request = SearchAggregationRequest{
        .name = "created_ranges",
        .type = "date_range",
        .field = "created_at",
        .date_ranges = &.{
            .{ .name = "first_two_days", .start = "2026-05-01T00:00:00Z", .end = "2026-05-03T00:00:00Z" },
            .{ .name = "all_days", .start = "2026-05-01T00:00:00Z", .end = "2026-05-04T00:00:00Z" },
        },
        .aggregations = nested[0..],
    };
    const planned_materializations = (try algebraicDistributedDateRangeMaterializationsAlloc(alloc, &left_idx, request, &.{})) orelse return error.TestUnexpectedResult;
    defer freeAlgebraicDistributedMaterializations(alloc, planned_materializations);
    try std.testing.expectEqual(@as(usize, 2), planned_materializations.len);
    try std.testing.expectEqualStrings("orders_by_day", planned_materializations[0]);
    try std.testing.expectEqualStrings("amount_by_day", planned_materializations[1]);

    const unaligned = SearchAggregationRequest{
        .name = "created_ranges",
        .type = "date_range",
        .field = "created_at",
        .date_ranges = &.{.{ .name = "partial_day", .start = "2026-05-01T12:00:00Z", .end = "2026-05-03T00:00:00Z" }},
    };
    try std.testing.expect((try algebraicDistributedDateRangeMaterializationsAlloc(alloc, &left_idx, unaligned, &.{})) == null);

    const left_partials = try left_idx.scanDistributedPartials(&left_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = try right_idx.scanDistributedPartials(&right_store, planned_materializations);
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    var aggregation = (try algebraicDateRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"first_two_days\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("35", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"all_days\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 4), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("42", aggregation.buckets[1].aggregations[0].value_json.?);
}

test "algebraic aggregation planner answers unfiltered terms with nested metric" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"customers","op":"count","group_by":["customer"]},
        \\    {"name":"amount","op":"sum","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":7}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{.{
        .name = "customers",
        .type = "terms",
        .field = "customer",
        .aggregations = &.{.{
            .name = "amount",
            .type = "sum",
            .field = "amount",
        }},
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"bob\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
}

test "algebraic aggregation planner answers multi field composite terms" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"customer_product_count","op":"count","group_by":["customer","product"]},
        \\    {"name":"customer_product_amount","op":"sum","group_by":["customer","product"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":5}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":7}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const composite_fields = [_][]const u8{ "customer", "product" };
    const requests = [_]SearchAggregationRequest{.{
        .name = "by_customer_product",
        .type = "terms",
        .field = "customer",
        .fields = composite_fields[0..],
        .aggregations = &.{.{
            .name = "amount",
            .type = "sum",
            .field = "amount",
        }},
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 3), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("[\"alice\",\"book\"]", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("25", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("[\"alice\",\"pen\"]", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("10", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("[\"bob\",\"pen\"]", aggregations[0].buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[2].count);
    try std.testing.expectEqualStrings("7", aggregations[0].buckets[2].aggregations[0].value_json.?);

    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic multi field composite terms sort ties by public key json" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"tenant","path":"tenant_id","type":"string"},
        \\    {"name":"region","path":"region","type":"string"},
        \\    {"name":"product","path":"product","type":"string"},
        \\    {"name":"customer","path":"customer_id","type":"integer"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"wide_orders","op":"count","group_by":["tenant","region","product","customer"]},
        \\    {"name":"wide_amount","op":"sum","group_by":["tenant","region","product","customer"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"tenant_id\":\"t000\",\"region\":\"r000\",\"product\":\"p10\",\"customer_id\":2,\"amount\":5}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"tenant_id\":\"t000\",\"region\":\"r000\",\"product\":\"p10\",\"customer_id\":2,\"amount\":7}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"tenant_id\":\"t000\",\"region\":\"r000\",\"product\":\"p2\",\"customer_id\":10,\"amount\":11}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"tenant_id\":\"t000\",\"region\":\"r000\",\"product\":\"p2\",\"customer_id\":2,\"amount\":13}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const composite_fields = [_][]const u8{ "tenant_id", "region", "product", "customer_id" };
    const requests = [_]SearchAggregationRequest{.{
        .name = "wide_composite",
        .type = "terms",
        .field = "tenant_id",
        .fields = composite_fields[0..],
        .aggregations = &.{.{
            .name = "wide_amount",
            .type = "sum",
            .field = "amount",
        }},
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 3), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("[\"t000\",\"r000\",\"p10\",2]", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("12", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("[\"t000\",\"r000\",\"p2\",10]", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("[\"t000\",\"r000\",\"p2\",2]", aggregations[0].buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[2].count);

    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "terms aggregation computes multi field composite fallback" {
    const alloc = std.testing.allocator;

    const docs = [_][]const u8{
        "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10}",
        "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20}",
        "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":5}",
        "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":7}",
    };
    var hits = try alloc.alloc(types.SearchHit, docs.len);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    for (docs, 0..) |doc, i| {
        hits[i] = .{
            .id = try std.fmt.allocPrint(alloc, "doc:{d}", .{i}),
            .stored_data = try alloc.dupe(u8, doc),
        };
    }

    const composite_fields = [_][]const u8{ "customer", "product" };
    const requests = [_]SearchAggregationRequest{.{
        .name = "by_customer_product",
        .type = "terms",
        .field = "customer",
        .fields = composite_fields[0..],
        .aggregations = &.{.{
            .name = "amount",
            .type = "sum",
            .field = "amount",
        }},
    }};
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = @intCast(hits.len),
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{});
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 3), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("[\"alice\",\"book\"]", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("25", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("[\"alice\",\"pen\"]", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("10", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("[\"bob\",\"pen\"]", aggregations[0].buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[2].count);
    try std.testing.expectEqualStrings("7", aggregations[0].buckets[2].aggregations[0].value_json.?);
}

test "terms aggregation escapes string bucket keys in fallback" {
    const alloc = std.testing.allocator;

    const docs = [_][]const u8{
        "{\"extension\":\".go\",\"file_type\":\"source\\\"code\"}",
        "{\"extension\":\".go\",\"file_type\":\"source\\\"code\"}",
    };
    var hits = try alloc.alloc(types.SearchHit, docs.len);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    for (docs, 0..) |doc, i| {
        hits[i] = .{
            .id = try std.fmt.allocPrint(alloc, "doc:{d}", .{i}),
            .stored_data = try alloc.dupe(u8, doc),
        };
    }

    const requests = [_]SearchAggregationRequest{.{
        .name = "file_types",
        .type = "terms",
        .field = "file_type",
        .size = 10,
    }};
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = @intCast(hits.len),
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{});
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 1), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"source\\\"code\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
}

test "algebraic aggregation planner answers schemaless structural path terms" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "docs",
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"meta\":{\"tier\":\"gold\"},\"tags\":[\"new\",\"vip\",\"new\"],\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"meta\":{\"tier\":\"silver\"},\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"tags\":[\"returning\"],\"amount\":30}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"meta\":{\"tier\":\"gold\"},\"tags\":[\"vip\"],\"amount\":5}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{
        .{
            .name = "meta_presence",
            .type = "terms",
            .field = "/meta",
            .aggregations = &.{ .{
                .name = "amount_sum",
                .type = "sum",
                .field = "/amount",
            }, .{
                .name = "amount_stats",
                .type = "stats",
                .field = "/amount",
            } },
        },
        .{
            .name = "tags_presence",
            .type = "terms",
            .field = "/tags",
            .aggregations = &.{.{
                .name = "amount_sum",
                .type = "sum",
                .field = "/amount",
            }},
        },
    };
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 2), aggregations.len);
    try std.testing.expectEqual(@as(usize, 1), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("{\"kind\":\"object\",\"structural\":true}", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("35", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try expectStatsJsonApprox(alloc, aggregations[0].buckets[0].aggregations[1].value_json.?, .{
        .count = 3,
        .sum = 35,
        .avg = 35.0 / 3.0,
        .min = 5,
        .max = 20,
        .sum_squares = 525,
        .variance = 38.888888888888886,
        .std_dev = 6.236095644623235,
    });
    try std.testing.expectEqual(@as(usize, 3), aggregations[1].buckets.len);
    try std.testing.expectEqualStrings("\"vip\"", aggregations[1].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[1].buckets[0].count);
    try std.testing.expectEqualStrings("15", aggregations[1].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"new\"", aggregations[1].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[1].buckets[1].count);
    try std.testing.expectEqualStrings("10", aggregations[1].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"returning\"", aggregations[1].buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[1].buckets[2].count);
    try std.testing.expectEqualStrings("30", aggregations[1].buckets[2].aggregations[0].value_json.?);
}

test "algebraic aggregation planner applies pathfact predicate constraints" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "docs",
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"tenant\":\"alpha\",\"meta\":{\"tier\":\"gold\"},\"tags\":[\"new\",\"vip\"],\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"tenant\":\"alpine\",\"meta\":{\"tier\":\"gold\"},\"tags\":[\"vip\"],\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"tenant\":\"beta\",\"meta\":{\"tier\":\"silver\"},\"tags\":[\"vip\",\"sale\"],\"amount\":30}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"tenant\":\"delta\",\"meta\":{\"tier\":\"bronze\"},\"tags\":[\"clearance\"],\"amount\":40}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{.{
        .name = "tags_for_alpha_tenants",
        .type = "terms",
        .field = "/tags",
        .aggregations = &.{.{
            .name = "amount_sum",
            .type = "sum",
            .field = "/amount",
        }},
    }};
    const prefix_value = try algebraic_mod.index.pathFactStringPrefixConstraintValueAlloc(alloc, "alp");
    defer alloc.free(prefix_value);
    const constraints = [_]FixedConstraint{.{ .field = "/tenant", .value = prefix_value }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"vip\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"new\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("10", aggregations[0].buckets[1].aggregations[0].value_json.?);

    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic aggregation planner answers exact cardinality from fact rows" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10,\"meta\":{\"tier\":\"gold\"},\"tags\":[\"new\",\"vip\",\"new\"]}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20,\"meta\":{\"tier\":\"gold\"},\"tags\":[\"vip\"]}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":7,\"meta\":{\"tier\":\"silver\"},\"tags\":[\"sale\"]}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{
        .{ .name = "customer_cardinality", .type = "cardinality", .field = "customer" },
        .{ .name = "tier_cardinality", .type = "cardinality", .field = "/meta/tier" },
        .{ .name = "meta_cardinality", .type = "cardinality", .field = "/meta" },
        .{ .name = "tag_cardinality", .type = "cardinality", .field = "/tags" },
    };
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 4), aggregations.len);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":0,\"approximate\":false}", aggregations[2].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", aggregations[3].value_json.?);

    const constrained_requests = [_]SearchAggregationRequest{.{
        .name = "alice_product_cardinality",
        .type = "cardinality",
        .field = "product",
    }};
    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const constrained = try computeSearchAggregations(alloc, &constrained_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, constrained);

    try std.testing.expectEqual(@as(usize, 1), constrained.len);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", constrained[0].value_json.?);
}

test "algebraic aggregation planner constrains root cardinality by document role" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"}
        \\  ],
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"alice\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"bob\"}" },
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"alice\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"charlie\"}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{.{
        .name = "customer_cardinality",
        .type = "cardinality",
        .field = "customer",
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };

    const unconstrained = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, unconstrained);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", unconstrained[0].value_json.?);

    const constraints = [_]FixedConstraint{.{ .field = "kind", .value = "order" }};
    const constrained = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, constrained);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", constrained[0].value_json.?);
}

test "algebraic distributed cardinality merges canonical distinct values" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": []
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10,\"meta\":{\"tier\":\"gold\"},\"tags\":[\"new\",\"vip\",\"new\"]}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"book\",\"amount\":20,\"meta\":{\"tier\":\"silver\"},\"tags\":[\"sale\"]}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"notebook\",\"amount\":7,\"meta\":{\"tier\":\"gold\"},\"tags\":[\"vip\",\"clearance\"]}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"carol\",\"product\":\"pen\",\"amount\":5,\"meta\":{\"tier\":\"bronze\"},\"tags\":[\"new\"]}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const customer_request = SearchAggregationRequest{
        .name = "customer_cardinality",
        .type = "cardinality",
        .field = "customer",
    };
    const left_customer_partials = (try left_idx.scanDistributedCardinalityPartials(&left_store, customer_request.name, customer_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_customer_partials);
    const right_customer_partials = (try right_idx.scanDistributedCardinalityPartials(&right_store, customer_request.name, customer_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_customer_partials);
    var customer_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_customer_partials.len + right_customer_partials.len);
    defer alloc.free(customer_partials);
    @memcpy(customer_partials[0..left_customer_partials.len], left_customer_partials);
    @memcpy(customer_partials[left_customer_partials.len..], right_customer_partials);
    var customer_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, customer_partials);
    defer customer_merged.deinit(alloc);
    var customer_agg = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, customer_request, customer_merged)) orelse return error.TestUnexpectedResult;
    defer customer_agg.deinit(alloc);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", customer_agg.value_json.?);

    const tier_request = SearchAggregationRequest{
        .name = "tier_cardinality",
        .type = "cardinality",
        .field = "/meta/tier",
    };
    const left_tier_partials = (try left_idx.scanDistributedCardinalityPartials(&left_store, tier_request.name, tier_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_tier_partials);
    const right_tier_partials = (try right_idx.scanDistributedCardinalityPartials(&right_store, tier_request.name, tier_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_tier_partials);
    var tier_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_tier_partials.len + right_tier_partials.len);
    defer alloc.free(tier_partials);
    @memcpy(tier_partials[0..left_tier_partials.len], left_tier_partials);
    @memcpy(tier_partials[left_tier_partials.len..], right_tier_partials);
    var tier_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, tier_partials);
    defer tier_merged.deinit(alloc);
    var tier_agg = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, tier_request, tier_merged)) orelse return error.TestUnexpectedResult;
    defer tier_agg.deinit(alloc);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", tier_agg.value_json.?);

    const meta_request = SearchAggregationRequest{
        .name = "meta_cardinality",
        .type = "cardinality",
        .field = "/meta",
    };
    const left_meta_partials = (try left_idx.scanDistributedCardinalityPartials(&left_store, meta_request.name, meta_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_meta_partials);
    const right_meta_partials = (try right_idx.scanDistributedCardinalityPartials(&right_store, meta_request.name, meta_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_meta_partials);
    var meta_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_meta_partials.len + right_meta_partials.len);
    defer alloc.free(meta_partials);
    @memcpy(meta_partials[0..left_meta_partials.len], left_meta_partials);
    @memcpy(meta_partials[left_meta_partials.len..], right_meta_partials);
    var meta_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, meta_partials);
    defer meta_merged.deinit(alloc);
    var meta_agg = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, meta_request, meta_merged)) orelse return error.TestUnexpectedResult;
    defer meta_agg.deinit(alloc);
    try std.testing.expectEqualStrings("{\"value\":0,\"approximate\":false}", meta_agg.value_json.?);

    const tags_request = SearchAggregationRequest{
        .name = "tags_cardinality",
        .type = "cardinality",
        .field = "/tags",
    };
    const left_tags_partials = (try left_idx.scanDistributedCardinalityPartials(&left_store, tags_request.name, tags_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_tags_partials);
    const right_tags_partials = (try right_idx.scanDistributedCardinalityPartials(&right_store, tags_request.name, tags_request.field, &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_tags_partials);
    var tags_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_tags_partials.len + right_tags_partials.len);
    defer alloc.free(tags_partials);
    @memcpy(tags_partials[0..left_tags_partials.len], left_tags_partials);
    @memcpy(tags_partials[left_tags_partials.len..], right_tags_partials);
    var tags_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, tags_partials);
    defer tags_merged.deinit(alloc);
    var tags_agg = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, tags_request, tags_merged)) orelse return error.TestUnexpectedResult;
    defer tags_agg.deinit(alloc);
    try std.testing.expectEqualStrings("{\"value\":4,\"approximate\":false}", tags_agg.value_json.?);

    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const product_request = SearchAggregationRequest{
        .name = "alice_product_cardinality",
        .type = "cardinality",
        .field = "product",
    };
    const left_product_partials = (try left_idx.scanDistributedCardinalityPartials(&left_store, product_request.name, product_request.field, constraints[0..], null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_product_partials);
    const right_product_partials = (try right_idx.scanDistributedCardinalityPartials(&right_store, product_request.name, product_request.field, constraints[0..], null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_product_partials);
    var product_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_product_partials.len + right_product_partials.len);
    defer alloc.free(product_partials);
    @memcpy(product_partials[0..left_product_partials.len], left_product_partials);
    @memcpy(product_partials[left_product_partials.len..], right_product_partials);
    var product_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, product_partials);
    defer product_merged.deinit(alloc);
    var product_agg = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, product_request, product_merged)) orelse return error.TestUnexpectedResult;
    defer product_agg.deinit(alloc);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", product_agg.value_json.?);

    const gold_value = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "string", "gold" });
    defer alloc.free(gold_value);
    const path_constraints = [_]FixedConstraint{.{ .field = "/meta/tier", .value = gold_value }};
    const gold_product_request = SearchAggregationRequest{
        .name = "gold_product_cardinality",
        .type = "cardinality",
        .field = "product",
    };
    const left_gold_product_partials = (try left_idx.scanDistributedCardinalityPartials(&left_store, gold_product_request.name, gold_product_request.field, path_constraints[0..], null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_gold_product_partials);
    const right_gold_product_partials = (try right_idx.scanDistributedCardinalityPartials(&right_store, gold_product_request.name, gold_product_request.field, path_constraints[0..], null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_gold_product_partials);
    var gold_product_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_gold_product_partials.len + right_gold_product_partials.len);
    defer alloc.free(gold_product_partials);
    @memcpy(gold_product_partials[0..left_gold_product_partials.len], left_gold_product_partials);
    @memcpy(gold_product_partials[left_gold_product_partials.len..], right_gold_product_partials);
    var gold_product_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, gold_product_partials);
    defer gold_product_merged.deinit(alloc);
    var gold_product_agg = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, gold_product_request, gold_product_merged)) orelse return error.TestUnexpectedResult;
    defer gold_product_agg.deinit(alloc);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", gold_product_agg.value_json.?);
}

test "algebraic distributed approximate cardinality merges HLL partials" {
    const alloc = std.testing.allocator;
    const axis = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{});
    defer alloc.free(axis);
    const metric = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "cardinality-hll:v1", "customers" });
    defer alloc.free(metric);
    const left = try algebraic_mod.hll.singletonEncodedAlloc(alloc, 14, "alice");
    defer alloc.free(left);
    const right = try algebraic_mod.hll.singletonEncodedAlloc(alloc, 14, "bob");
    defer alloc.free(right);
    const partials = [_]algebraic_mod.distributed.Partial{
        .{ .canonical_axis = axis, .metric = metric, .law_id = .hll, .value = left },
        .{ .canonical_axis = axis, .metric = metric, .law_id = .hll, .value = right },
    };
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials[0..]);
    defer merged.deinit(alloc);
    var result = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, .{
        .name = "customers",
        .type = "cardinality",
        .field = "customer",
        .cardinality_mode = .approximate,
    }, merged)) orelse return error.TestUnexpectedResult;
    defer result.deinit(alloc);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, result.value_json.?, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("value").?.integer);
    try std.testing.expect(parsed.value.object.get("approximate").?.bool);
    try std.testing.expect(parsed.value.object.get("relative_error").?.float > 0);

    var auto_result = (try algebraicCardinalityAggregationFromDistributedPartialsAlloc(alloc, .{
        .name = "customers",
        .type = "cardinality",
        .field = "customer",
        .cardinality_mode = .auto,
    }, merged)) orelse return error.TestUnexpectedResult;
    defer auto_result.deinit(alloc);
    var auto_parsed = try std.json.parseFromSlice(std.json.Value, alloc, auto_result.value_json.?, .{});
    defer auto_parsed.deinit();
    try std.testing.expect(auto_parsed.value.object.get("approximate").?.bool);
}

test "algebraic distributed terms cardinality preserves mode and prefers grouped HLL" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();
    const cfg =
        \\{"version":1,"table":"orders","group_fields":[{"name":"customer","path":"customer","type":"string"},{"name":"product","path":"product","type":"string"}],"hll_cardinalities":[{"name":"products_by_customer","group_by":["customer"],"value_field":"product","precision":14}]}
    ;
    var index = try algebraic_mod.index.Index.open(alloc, "alg_distributed_grouped_hll", cfg);
    defer index.close();
    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const partial_children = [_]algebraic_mod.index.CardinalityChildRequest{.{
        .name = "product_cardinality",
        .field = "product",
        .mode = .auto,
    }};
    var plan = (try algebraic_mod.planner.planTermsCardinalityPartialsTensorProgramAlloc(
        alloc,
        &index,
        "by_customer",
        "customer",
        partial_children[0..],
        &.{},
    )) orelse return error.TestUnexpectedResult;
    defer plan.deinit(alloc);
    const partials = (try index.scanDistributedPartialsForTensorProgram(
        &store,
        plan.access_paths,
        plan.asProgram(),
    )) orelse return error.TestUnexpectedResult;
    defer algebraic_mod.distributed.freePartials(alloc, partials);

    // Auto mode must reject this entire optimized shard route when the HLL is
    // unavailable; emitting exact rows here would under-count if another shard
    // emitted HLL rows for the same child.
    var no_hll = try algebraic_mod.index.Index.open(alloc, "alg_distributed_grouped_hll",
        \\{"version":1,"table":"orders","group_fields":[{"name":"customer","path":"customer","type":"string"},{"name":"product","path":"product","type":"string"}]}
    );
    defer no_hll.close();
    try std.testing.expectError(
        error.HllCardinalityUnavailable,
        no_hll.scanDistributedPartialsForTensorProgram(&store, plan.access_paths, plan.asProgram()),
    );

    var bounded_hll = try algebraic_mod.index.Index.open(alloc, "alg_distributed_grouped_hll",
        \\{"version":1,"table":"orders","max_distributed_hll_partial_bytes":1,"group_fields":[{"name":"customer","path":"customer","type":"string"},{"name":"product","path":"product","type":"string"}],"hll_cardinalities":[{"name":"products_by_customer","group_by":["customer"],"value_field":"product","precision":14}]}
    );
    defer bounded_hll.close();
    try std.testing.expectError(
        error.HllCardinalityUnavailable,
        bounded_hll.scanDistributedPartialsForTensorProgram(&store, plan.access_paths, plan.asProgram()),
    );

    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const children = [_]SearchAggregationRequest{.{
        .name = "product_cardinality",
        .type = "cardinality",
        .field = "product",
        .cardinality_mode = .auto,
    }};
    var result = (try algebraicTermsCardinalityAggregationFromDistributedPartialsAlloc(
        alloc,
        &index,
        .{ .name = "by_customer", .type = "terms", .field = "customer" },
        "customer",
        children[0..],
        &.{},
        merged,
    )) orelse return error.TestUnexpectedResult;
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), result.buckets.len);
    for (result.buckets, 0..) |bucket, i| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, bucket.aggregations[0].value_json.?, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(i64, if (i == 0) 2 else 1), parsed.value.object.get("value").?.integer);
        try std.testing.expect(parsed.value.object.get("approximate").?.bool);
        try std.testing.expect(parsed.value.object.get("relative_error").?.float > 0);
    }

    var hll_row: ?algebraic_mod.distributed.Partial = null;
    for (partials) |partial| {
        if (partial.law_id == .hll) {
            hll_row = partial;
            break;
        }
    }
    const selected_hll = hll_row orelse return error.TestUnexpectedResult;
    var bucket_count_row: ?algebraic_mod.distributed.Partial = null;
    for (partials) |partial| {
        if (partial.law_id == .count and
            std.mem.eql(u8, partial.metric, "by_customer") and
            std.mem.eql(u8, partial.canonical_axis, selected_hll.canonical_axis))
        {
            bucket_count_row = partial;
            break;
        }
    }
    const selected_bucket_count = bucket_count_row orelse return error.TestUnexpectedResult;
    const exact_value_token = try index.constraintTokenAlloc(alloc, "product", "pen");
    defer alloc.free(exact_value_token);
    const exact_metric = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{ "cardinality:v1", "product_cardinality", exact_value_token });
    defer alloc.free(exact_metric);
    const mixed_partials = [_]algebraic_mod.distributed.Partial{
        selected_bucket_count,
        selected_hll,
        .{ .canonical_axis = selected_hll.canonical_axis, .metric = exact_metric, .law_id = .count, .value = "1" },
    };
    var mixed = try algebraic_mod.distributed.mergePartialsAlloc(alloc, mixed_partials[0..]);
    defer mixed.deinit(alloc);
    try std.testing.expectError(
        error.InvalidDistributedAlgebraicMerge,
        algebraicTermsCardinalityAggregationFromDistributedPartialsAlloc(
            alloc,
            &index,
            .{ .name = "by_customer", .type = "terms", .field = "customer" },
            "customer",
            children[0..],
            &.{},
            mixed,
        ),
    );
}

test "algebraic terms aggregation answers nested exact cardinality from fact rows" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10,\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20,\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":7,\"meta\":{\"tier\":\"silver\"}}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const nested = [_]SearchAggregationRequest{
        .{ .name = "product_cardinality", .type = "cardinality", .field = "product" },
        .{ .name = "tier_cardinality", .type = "cardinality", .field = "/meta/tier" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "by_customer",
        .type = "terms",
        .field = "customer",
        .aggregations = nested[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"bob\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[1].aggregations[1].value_json.?);
}

test "algebraic terms aggregation answers path terms with nested exact cardinality" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"product","path":"product","type":"string"}],
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"product\":\"pen\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"product\":\"book\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "l3", .action = .upsert, .cleaned_value = "{\"product\":\"pen\",\"meta\":{\"tier\":\"silver\"}}" },
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"product\":\"pen\",\"meta\":{\"tier\":\"silver\"}}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"product\":\"notebook\",\"meta\":{\"tier\":\"silver\"}}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const nested = [_]SearchAggregationRequest{
        .{ .name = "product_cardinality", .type = "cardinality", .field = "product" },
        .{ .name = "tier_cardinality", .type = "cardinality", .field = "/meta/tier" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "by_tier",
        .type = "terms",
        .field = "/meta/tier",
        .aggregations = nested[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"silver\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"gold\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[1].aggregations[1].value_json.?);
}

test "algebraic terms aggregation answers array path terms with nested exact cardinality" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"product","path":"product","type":"string"}],
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"product\":\"pen\",\"tags\":[\"new\",\"vip\",\"new\"]}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"product\":\"book\",\"tags\":[\"vip\"]}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"product\":\"pen\",\"tags\":[\"sale\"]}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const nested = [_]SearchAggregationRequest{
        .{ .name = "product_cardinality", .type = "cardinality", .field = "product" },
        .{ .name = "tag_cardinality", .type = "cardinality", .field = "/tags" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "by_tag",
        .type = "terms",
        .field = "/tags",
        .aggregations = nested[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 3), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"vip\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"new\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"sale\"", aggregations[0].buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[2].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[2].aggregations[1].value_json.?);
}

test "algebraic histogram aggregation answers nested exact cardinality from fact rows" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":35}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const nested = [_]SearchAggregationRequest{
        .{ .name = "customer_cardinality", .type = "cardinality", .field = "customer" },
        .{ .name = "product_cardinality", .type = "cardinality", .field = "product" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "amount",
        .interval = 20,
        .aggregations = nested[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("0", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregations[0].buckets[1].aggregations[1].value_json.?);

    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic distributed terms aggregation merges nested exact cardinality" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"meta\":{\"tier\":\"gold\"},\"tags\":[\"new\",\"vip\",\"new\"]}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"meta\":{\"tier\":\"gold\"},\"tags\":[\"vip\"]}" },
        .{ .key = "l3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"meta\":{\"tier\":\"silver\"},\"tags\":[\"sale\"]}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"meta\":{\"tier\":\"silver\"},\"tags\":[\"vip\",\"clearance\"]}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"notebook\",\"meta\":{\"tier\":\"silver\"},\"tags\":[\"new\"]}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const child_exports = [_]algebraic_mod.index.CardinalityChildRequest{
        .{ .name = "product_cardinality", .field = "product" },
        .{ .name = "tier_cardinality", .field = "/meta/tier" },
    };
    const left_partials = (try left_idx.scanDistributedTermsCardinalityPartials(&left_store, "by_customer", "customer", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_partials);
    const right_partials = (try right_idx.scanDistributedTermsCardinalityPartials(&right_store, "by_customer", "customer", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_partials);
    var partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_partials.len + right_partials.len);
    defer alloc.free(partials);
    @memcpy(partials[0..left_partials.len], left_partials);
    @memcpy(partials[left_partials.len..], right_partials);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, partials);
    defer merged.deinit(alloc);

    const nested = [_]SearchAggregationRequest{
        .{ .name = "product_cardinality", .type = "cardinality", .field = "product" },
        .{ .name = "tier_cardinality", .type = "cardinality", .field = "/meta/tier" },
    };
    const request = SearchAggregationRequest{
        .name = "by_customer",
        .type = "terms",
        .field = "customer",
        .aggregations = nested[0..],
    };
    var aggregation = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &left_idx, request, &.{}, merged)) orelse return error.TestUnexpectedResult;
    defer aggregation.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"bob\"", aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", aggregation.buckets[1].aggregations[1].value_json.?);

    const left_tier_partials = (try left_idx.scanDistributedTermsCardinalityPartials(&left_store, "by_tier", "/meta/tier", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_tier_partials);
    const right_tier_partials = (try right_idx.scanDistributedTermsCardinalityPartials(&right_store, "by_tier", "/meta/tier", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_tier_partials);
    var tier_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_tier_partials.len + right_tier_partials.len);
    defer alloc.free(tier_partials);
    @memcpy(tier_partials[0..left_tier_partials.len], left_tier_partials);
    @memcpy(tier_partials[left_tier_partials.len..], right_tier_partials);
    var merged_tiers = try algebraic_mod.distributed.mergePartialsAlloc(alloc, tier_partials);
    defer merged_tiers.deinit(alloc);

    const tier_request = SearchAggregationRequest{
        .name = "by_tier",
        .type = "terms",
        .field = "/meta/tier",
        .aggregations = nested[0..],
    };
    var tier_aggregation = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &left_idx, tier_request, &.{}, merged_tiers)) orelse return error.TestUnexpectedResult;
    defer tier_aggregation.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), tier_aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"silver\"", tier_aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), tier_aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", tier_aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", tier_aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"gold\"", tier_aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), tier_aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", tier_aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", tier_aggregation.buckets[1].aggregations[1].value_json.?);

    const tag_child_exports = [_]algebraic_mod.index.CardinalityChildRequest{
        .{ .name = "product_cardinality", .field = "product" },
        .{ .name = "tag_cardinality", .field = "/tags" },
    };
    const left_tag_partials = (try left_idx.scanDistributedTermsCardinalityPartials(&left_store, "by_tag", "/tags", tag_child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_tag_partials);
    const right_tag_partials = (try right_idx.scanDistributedTermsCardinalityPartials(&right_store, "by_tag", "/tags", tag_child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_tag_partials);
    var tag_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_tag_partials.len + right_tag_partials.len);
    defer alloc.free(tag_partials);
    @memcpy(tag_partials[0..left_tag_partials.len], left_tag_partials);
    @memcpy(tag_partials[left_tag_partials.len..], right_tag_partials);
    var merged_tags = try algebraic_mod.distributed.mergePartialsAlloc(alloc, tag_partials);
    defer merged_tags.deinit(alloc);

    const tag_nested = [_]SearchAggregationRequest{
        .{ .name = "product_cardinality", .type = "cardinality", .field = "product" },
        .{ .name = "tag_cardinality", .type = "cardinality", .field = "/tags" },
    };
    const tag_request = SearchAggregationRequest{
        .name = "by_tag",
        .type = "terms",
        .field = "/tags",
        .aggregations = tag_nested[0..],
    };
    var tag_aggregation = (try algebraicTermsAggregationFromDistributedPartialsAlloc(alloc, &left_idx, tag_request, &.{}, merged_tags)) orelse return error.TestUnexpectedResult;
    defer tag_aggregation.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 4), tag_aggregation.buckets.len);
    try std.testing.expectEqualStrings("\"vip\"", tag_aggregation.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), tag_aggregation.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", tag_aggregation.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", tag_aggregation.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"new\"", tag_aggregation.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), tag_aggregation.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", tag_aggregation.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", tag_aggregation.buckets[1].aggregations[1].value_json.?);
    const clearance_bucket = findAggregationBucketByKey(tag_aggregation.buckets, "\"clearance\"") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(i64, 1), clearance_bucket.count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", clearance_bucket.aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", clearance_bucket.aggregations[1].value_json.?);
    const sale_bucket = findAggregationBucketByKey(tag_aggregation.buckets, "\"sale\"") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(i64, 1), sale_bucket.count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", sale_bucket.aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", sale_bucket.aggregations[1].value_json.?);
}

test "algebraic distributed range aggregations merge nested exact cardinality" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created_at","path":"created_at","type":"datetime"}],
        \\  "materializations": []
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10,\"created_at\":\"2026-01-02T00:00:00Z\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20,\"created_at\":\"2026-01-03T00:00:00Z\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "l3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":30,\"created_at\":\"2026-01-04T00:00:00Z\",\"meta\":{\"tier\":\"silver\"}}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const left_doc_keys = [_][]const u8{ "l1", "l2", "l3" };
    var left_identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer {
        for (left_identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        left_identity_writes.deinit(alloc);
    }
    try doc_identity.appendBatchIdentityMetadataAlloc(
        alloc,
        &left_store,
        0,
        0,
        1,
        &left_identity_writes,
        left_doc_keys[0..],
        &.{},
        null,
    );
    try left_store.putBatchWithReplay(null, left_identity_writes.items, &.{}, null);
    {
        var txn = try left_store.beginWriteTxn();
        errdefer txn.abort();
        try doc_identity.markDeletedTxn(alloc, &txn, 3, "l3");
        try txn.commit();
    }
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"carol\",\"product\":\"book\",\"amount\":15,\"created_at\":\"2026-01-03T12:00:00Z\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"notebook\",\"amount\":35,\"created_at\":\"2026-01-05T00:00:00Z\",\"meta\":{\"tier\":\"bronze\"}}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const child_exports = [_]algebraic_mod.index.CardinalityChildRequest{
        .{ .name = "customer_cardinality", .field = "customer" },
        .{ .name = "tier_cardinality", .field = "/meta/tier" },
    };
    const range_exports = [_]algebraic_mod.index.CardinalityRangeRequest{
        .{ .name = "low", .start = "0", .end = "20" },
        .{ .name = "high", .start = "20", .end = "40" },
    };
    const left_range_partials = (try left_idx.scanDistributedRangeCardinalityPartials(&left_store, "amount_ranges", "amount", .numeric, range_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_range_partials);
    const right_range_partials = (try right_idx.scanDistributedRangeCardinalityPartials(&right_store, "amount_ranges", "amount", .numeric, range_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_range_partials);
    var range_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_range_partials.len + right_range_partials.len);
    defer alloc.free(range_partials);
    @memcpy(range_partials[0..left_range_partials.len], left_range_partials);
    @memcpy(range_partials[left_range_partials.len..], right_range_partials);
    var range_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, range_partials);
    defer range_merged.deinit(alloc);

    const nested = [_]SearchAggregationRequest{
        .{ .name = "customer_cardinality", .type = "cardinality", .field = "customer" },
        .{ .name = "tier_cardinality", .type = "cardinality", .field = "/meta/tier" },
    };
    const range_request = SearchAggregationRequest{
        .name = "amount_ranges",
        .type = "range",
        .field = "amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 20 },
            .{ .name = "high", .start = 20, .end = 40 },
        },
        .aggregations = nested[0..],
    };
    var range_agg = (try algebraicRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, range_request, &.{}, range_merged)) orelse return error.TestUnexpectedResult;
    defer range_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), range_agg.buckets.len);
    try std.testing.expectEqualStrings("\"low\"", range_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), range_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", range_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", range_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"high\"", range_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 3), range_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", range_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", range_agg.buckets[1].aggregations[1].value_json.?);

    const left_live_range_partials = (try left_idx.scanDistributedRangeCardinalityPartials(&left_store, "amount_ranges", "amount", .numeric, range_exports[0..], child_exports[0..], &.{}, 3)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_live_range_partials);
    var left_live_range_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, left_live_range_partials);
    defer left_live_range_merged.deinit(alloc);
    var left_live_range_agg = (try algebraicRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, range_request, &.{}, left_live_range_merged)) orelse return error.TestUnexpectedResult;
    defer left_live_range_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), left_live_range_agg.buckets.len);
    try std.testing.expectEqualStrings("\"low\"", left_live_range_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), left_live_range_agg.buckets[0].count);
    try std.testing.expectEqualStrings("\"high\"", left_live_range_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), left_live_range_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", left_live_range_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", left_live_range_agg.buckets[1].aggregations[1].value_json.?);

    const left_path_range_partials = (try left_idx.scanDistributedRangeCardinalityPartials(&left_store, "path_amount_ranges", "/amount", .numeric, range_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_path_range_partials);
    const right_path_range_partials = (try right_idx.scanDistributedRangeCardinalityPartials(&right_store, "path_amount_ranges", "/amount", .numeric, range_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_path_range_partials);
    var path_range_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_path_range_partials.len + right_path_range_partials.len);
    defer alloc.free(path_range_partials);
    @memcpy(path_range_partials[0..left_path_range_partials.len], left_path_range_partials);
    @memcpy(path_range_partials[left_path_range_partials.len..], right_path_range_partials);
    var path_range_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, path_range_partials);
    defer path_range_merged.deinit(alloc);

    const path_range_request = SearchAggregationRequest{
        .name = "path_amount_ranges",
        .type = "range",
        .field = "/amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 20 },
            .{ .name = "high", .start = 20, .end = 40 },
        },
        .aggregations = nested[0..],
    };
    var path_range_agg = (try algebraicRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, path_range_request, &.{}, path_range_merged)) orelse return error.TestUnexpectedResult;
    defer path_range_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), path_range_agg.buckets.len);
    try std.testing.expectEqualStrings("\"low\"", path_range_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), path_range_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_range_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_range_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"high\"", path_range_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 3), path_range_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_range_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", path_range_agg.buckets[1].aggregations[1].value_json.?);

    const date_exports = [_]algebraic_mod.index.CardinalityRangeRequest{
        .{ .name = "early", .start = "2026-01-02T00:00:00Z", .end = "2026-01-04T00:00:00Z" },
        .{ .name = "late", .start = "2026-01-04T00:00:00Z", .end = "2026-01-06T00:00:00Z" },
    };
    const left_date_partials = (try left_idx.scanDistributedRangeCardinalityPartials(&left_store, "created_ranges", "created_at", .date, date_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_date_partials);
    const right_date_partials = (try right_idx.scanDistributedRangeCardinalityPartials(&right_store, "created_ranges", "created_at", .date, date_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_date_partials);
    var date_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_date_partials.len + right_date_partials.len);
    defer alloc.free(date_partials);
    @memcpy(date_partials[0..left_date_partials.len], left_date_partials);
    @memcpy(date_partials[left_date_partials.len..], right_date_partials);
    var date_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, date_partials);
    defer date_merged.deinit(alloc);

    const date_request = SearchAggregationRequest{
        .name = "created_ranges",
        .type = "date_range",
        .field = "created_at",
        .date_ranges = &.{
            .{ .name = "early", .start = "2026-01-02T00:00:00Z", .end = "2026-01-04T00:00:00Z" },
            .{ .name = "late", .start = "2026-01-04T00:00:00Z", .end = "2026-01-06T00:00:00Z" },
        },
        .aggregations = nested[0..],
    };
    var date_agg = (try algebraicDateRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, date_request, &.{}, date_merged)) orelse return error.TestUnexpectedResult;
    defer date_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), date_agg.buckets.len);
    try std.testing.expectEqualStrings("\"early\"", date_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), date_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", date_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"late\"", date_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), date_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", date_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", date_agg.buckets[1].aggregations[1].value_json.?);

    const left_path_date_partials = (try left_idx.scanDistributedRangeCardinalityPartials(&left_store, "path_created_ranges", "/created_at", .date, date_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_path_date_partials);
    const right_path_date_partials = (try right_idx.scanDistributedRangeCardinalityPartials(&right_store, "path_created_ranges", "/created_at", .date, date_exports[0..], child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_path_date_partials);
    var path_date_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_path_date_partials.len + right_path_date_partials.len);
    defer alloc.free(path_date_partials);
    @memcpy(path_date_partials[0..left_path_date_partials.len], left_path_date_partials);
    @memcpy(path_date_partials[left_path_date_partials.len..], right_path_date_partials);
    var path_date_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, path_date_partials);
    defer path_date_merged.deinit(alloc);

    const path_date_request = SearchAggregationRequest{
        .name = "path_created_ranges",
        .type = "date_range",
        .field = "/created_at",
        .date_ranges = &.{
            .{ .name = "early", .start = "2026-01-02T00:00:00Z", .end = "2026-01-04T00:00:00Z" },
            .{ .name = "late", .start = "2026-01-04T00:00:00Z", .end = "2026-01-06T00:00:00Z" },
        },
        .aggregations = nested[0..],
    };
    var path_date_agg = (try algebraicDateRangeAggregationFromDistributedPartialsAlloc(alloc, &left_idx, path_date_request, &.{}, path_date_merged)) orelse return error.TestUnexpectedResult;
    defer path_date_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), path_date_agg.buckets.len);
    try std.testing.expectEqualStrings("\"early\"", path_date_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), path_date_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_date_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"late\"", path_date_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), path_date_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_date_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_date_agg.buckets[1].aggregations[1].value_json.?);
}

test "algebraic distributed histogram aggregations merge nested exact cardinality" {
    const alloc = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer right_backend.close();
    const left_runtime = try left_backend.runtimeStore(alloc, .{});
    const right_runtime = try right_backend.runtimeStore(alloc, .{});
    var left_store = try docstore_mod.DocStore.openRuntime(alloc, left_runtime);
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(alloc, right_runtime);
    defer right_store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created_at","path":"created_at","type":"datetime"}],
        \\  "materializations": []
        \\}
    ;
    var left_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer left_idx.close();
    var right_idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer right_idx.close();

    const left_docs = [_]derived_types.DerivedDocument{
        .{ .key = "l1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10,\"created_at\":\"2026-01-02T00:00:00Z\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "l2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20,\"created_at\":\"2026-01-03T00:00:00Z\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "l3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":30,\"created_at\":\"2026-01-04T00:00:00Z\",\"meta\":{\"tier\":\"silver\"}}" },
    };
    try left_idx.applyBatch(&left_store, .{ .documents = left_docs[0..] });
    const right_docs = [_]derived_types.DerivedDocument{
        .{ .key = "r1", .action = .upsert, .cleaned_value = "{\"customer\":\"carol\",\"product\":\"book\",\"amount\":15,\"created_at\":\"2026-01-03T12:00:00Z\",\"meta\":{\"tier\":\"gold\"}}" },
        .{ .key = "r2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"notebook\",\"amount\":35,\"created_at\":\"2026-01-05T00:00:00Z\",\"meta\":{\"tier\":\"bronze\"}}" },
    };
    try right_idx.applyBatch(&right_store, .{ .documents = right_docs[0..] });

    const child_exports = [_]algebraic_mod.index.CardinalityChildRequest{
        .{ .name = "customer_cardinality", .field = "customer" },
        .{ .name = "tier_cardinality", .field = "/meta/tier" },
    };
    const left_histogram_partials = (try left_idx.scanDistributedHistogramCardinalityPartials(&left_store, "amount_histogram", "amount", .numeric, 10, "", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_histogram_partials);
    const right_histogram_partials = (try right_idx.scanDistributedHistogramCardinalityPartials(&right_store, "amount_histogram", "amount", .numeric, 10, "", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_histogram_partials);
    var histogram_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_histogram_partials.len + right_histogram_partials.len);
    defer alloc.free(histogram_partials);
    @memcpy(histogram_partials[0..left_histogram_partials.len], left_histogram_partials);
    @memcpy(histogram_partials[left_histogram_partials.len..], right_histogram_partials);
    var histogram_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, histogram_partials);
    defer histogram_merged.deinit(alloc);

    const nested = [_]SearchAggregationRequest{
        .{ .name = "customer_cardinality", .type = "cardinality", .field = "customer" },
        .{ .name = "tier_cardinality", .type = "cardinality", .field = "/meta/tier" },
    };
    const histogram_request = SearchAggregationRequest{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "amount",
        .interval = 10,
        .aggregations = nested[0..],
    };
    var histogram_agg = (try algebraicHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, histogram_request, &.{}, histogram_merged)) orelse return error.TestUnexpectedResult;
    defer histogram_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), histogram_agg.buckets.len);
    try std.testing.expectEqualStrings("10", histogram_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), histogram_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", histogram_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", histogram_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", histogram_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), histogram_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", histogram_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", histogram_agg.buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("30", histogram_agg.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 2), histogram_agg.buckets[2].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", histogram_agg.buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", histogram_agg.buckets[2].aggregations[1].value_json.?);

    const left_path_histogram_partials = (try left_idx.scanDistributedHistogramCardinalityPartials(&left_store, "path_amount_histogram", "/amount", .numeric, 10, "", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_path_histogram_partials);
    const right_path_histogram_partials = (try right_idx.scanDistributedHistogramCardinalityPartials(&right_store, "path_amount_histogram", "/amount", .numeric, 10, "", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_path_histogram_partials);
    var path_histogram_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_path_histogram_partials.len + right_path_histogram_partials.len);
    defer alloc.free(path_histogram_partials);
    @memcpy(path_histogram_partials[0..left_path_histogram_partials.len], left_path_histogram_partials);
    @memcpy(path_histogram_partials[left_path_histogram_partials.len..], right_path_histogram_partials);
    var path_histogram_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, path_histogram_partials);
    defer path_histogram_merged.deinit(alloc);

    const path_histogram_request = SearchAggregationRequest{
        .name = "path_amount_histogram",
        .type = "histogram",
        .field = "/amount",
        .interval = 10,
        .aggregations = nested[0..],
    };
    var path_histogram_agg = (try algebraicHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, path_histogram_request, &.{}, path_histogram_merged)) orelse return error.TestUnexpectedResult;
    defer path_histogram_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), path_histogram_agg.buckets.len);
    try std.testing.expectEqualStrings("10", path_histogram_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), path_histogram_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_histogram_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_histogram_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", path_histogram_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), path_histogram_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_histogram_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_histogram_agg.buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("30", path_histogram_agg.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 2), path_histogram_agg.buckets[2].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_histogram_agg.buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_histogram_agg.buckets[2].aggregations[1].value_json.?);

    const left_date_partials = (try left_idx.scanDistributedHistogramCardinalityPartials(&left_store, "orders_by_day", "created_at", .date, 0, "day", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_date_partials);
    const right_date_partials = (try right_idx.scanDistributedHistogramCardinalityPartials(&right_store, "orders_by_day", "created_at", .date, 0, "day", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_date_partials);
    var date_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_date_partials.len + right_date_partials.len);
    defer alloc.free(date_partials);
    @memcpy(date_partials[0..left_date_partials.len], left_date_partials);
    @memcpy(date_partials[left_date_partials.len..], right_date_partials);
    var date_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, date_partials);
    defer date_merged.deinit(alloc);

    const date_request = SearchAggregationRequest{
        .name = "orders_by_day",
        .type = "date_histogram",
        .field = "created_at",
        .calendar_interval = "day",
        .aggregations = nested[0..],
    };
    var date_agg = (try algebraicDateHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, date_request, &.{}, date_merged)) orelse return error.TestUnexpectedResult;
    defer date_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 4), date_agg.buckets.len);
    try std.testing.expectEqualStrings("\"2026-01-02T00:00:00Z\"", date_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), date_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-01-03T00:00:00Z\"", date_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), date_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", date_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-01-04T00:00:00Z\"", date_agg.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), date_agg.buckets[2].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[2].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-01-05T00:00:00Z\"", date_agg.buckets[3].key_json);
    try std.testing.expectEqual(@as(i64, 1), date_agg.buckets[3].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[3].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", date_agg.buckets[3].aggregations[1].value_json.?);

    const left_path_date_partials = (try left_idx.scanDistributedHistogramCardinalityPartials(&left_store, "path_orders_by_day", "/created_at", .date, 0, "day", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, left_path_date_partials);
    const right_path_date_partials = (try right_idx.scanDistributedHistogramCardinalityPartials(&right_store, "path_orders_by_day", "/created_at", .date, 0, "day", child_exports[0..], &.{}, null)).?;
    defer algebraic_mod.distributed.freePartials(alloc, right_path_date_partials);
    var path_date_partials = try alloc.alloc(algebraic_mod.distributed.Partial, left_path_date_partials.len + right_path_date_partials.len);
    defer alloc.free(path_date_partials);
    @memcpy(path_date_partials[0..left_path_date_partials.len], left_path_date_partials);
    @memcpy(path_date_partials[left_path_date_partials.len..], right_path_date_partials);
    var path_date_merged = try algebraic_mod.distributed.mergePartialsAlloc(alloc, path_date_partials);
    defer path_date_merged.deinit(alloc);

    const path_date_request = SearchAggregationRequest{
        .name = "path_orders_by_day",
        .type = "date_histogram",
        .field = "/created_at",
        .calendar_interval = "day",
        .aggregations = nested[0..],
    };
    var path_date_agg = (try algebraicDateHistogramAggregationFromDistributedPartialsAlloc(alloc, &left_idx, path_date_request, &.{}, path_date_merged)) orelse return error.TestUnexpectedResult;
    defer path_date_agg.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 4), path_date_agg.buckets.len);
    try std.testing.expectEqualStrings("\"2026-01-02T00:00:00Z\"", path_date_agg.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), path_date_agg.buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-01-03T00:00:00Z\"", path_date_agg.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), path_date_agg.buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", path_date_agg.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-01-04T00:00:00Z\"", path_date_agg.buckets[2].key_json);
    try std.testing.expectEqual(@as(i64, 1), path_date_agg.buckets[2].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[2].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[2].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-01-05T00:00:00Z\"", path_date_agg.buckets[3].key_json);
    try std.testing.expectEqual(@as(i64, 1), path_date_agg.buckets[3].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[3].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", path_date_agg.buckets[3].aggregations[1].value_json.?);
}

test "algebraic aggregation planner can use configured implicit join materialization" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"integer"},
        \\    {"name":"segment","path":"segment","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer"}
        \\  ],
        \\  "materializations": [
        \\    {"name":"joined_segment_count","op":"count","join":"orders_customers","group_by":["segment"],"group_side":"right","measure_side":"left","implicit_query":true},
        \\    {"name":"joined_segment_amount","op":"sum","join":"orders_customers","group_by":["segment"],"measure":"amount","group_side":"right","measure_side":"left","implicit_query":true}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":1,\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":1,\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":2,\"amount\":7}" },
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":1,\"segment\":\"enterprise\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":2,\"segment\":\"startup\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{.{
        .name = "segments",
        .type = "terms",
        .field = "segment",
        .aggregations = &.{.{
            .name = "amount",
            .type = "sum",
            .field = "amount",
        }},
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"enterprise\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"startup\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("7", aggregations[0].buckets[1].aggregations[0].value_json.?);
    const status_value = index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);

    if (try computeAlgebraicAggregation(alloc, requests[0], .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 1,
    })) |unexpected| {
        var owned = unexpected;
        defer owned.deinit(alloc);
        return error.TestUnexpectedResult;
    }
}

test "algebraic aggregation planner can execute derived bounded join metric plan" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"region","path":"region","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var index = try algebraic_mod.index.Index.open(alloc, "alg_derived_metric", cfg);
    defer index.close();

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\",\"region\":\"west\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const plan = algebraic_mod.planner.planMetricQuery(&index, .{
        .kind = .metric,
        .aggregation_name = "joined_amount",
        .metric = .{ .name = "joined_amount", .op = .sum, .field = "amount" },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    });
    try std.testing.expectEqual(algebraic_mod.planner.PlanKind.derived_join_fold, plan.kind);
    const raw = (try algebraicDerivedJoinMetricRawAlloc(&index, &store, plan.derived_join_fold.?, null)).?;
    defer alloc.free(raw);
    try std.testing.expectEqual(@as(f64, 30), try algebraic_mod.algebra.parseF64(raw));

    const avg_plan = algebraic_mod.planner.planMetricQuery(&index, .{
        .kind = .metric,
        .aggregation_name = "joined_amount_avg",
        .metric = .{ .name = "joined_amount_avg", .op = .avg, .field = "amount" },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    });
    try std.testing.expectEqual(algebraic_mod.planner.PlanKind.derived_join_fold, avg_plan.kind);
    const avg_raw = (try algebraicDerivedJoinMetricRawAlloc(&index, &store, avg_plan.derived_join_fold.?, null)).?;
    defer alloc.free(avg_raw);
    const avg = try algebraic_mod.algebra.parseAvg(avg_raw);
    try std.testing.expectEqual(@as(f64, 30), avg.sum);
    try std.testing.expectEqual(@as(i64, 2), avg.count);
}

test "algebraic cardinality over a join folds HLL sketches across matched pairs" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ]
        \\}
    ;
    var index = try algebraic_mod.index.Index.open(alloc, "alg_join_card", cfg);
    defer index.close();

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"product\":\"A\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"product\":\"B\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"product\":\"A\"}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"product\":\"A\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    // The order->customer join matches {o1,o2}->c1 and {o3,o4}->c2; folding a
    // singleton sketch of each matched order's product and unioning yields the
    // distinct products across the join: {A, B} == 2.
    const plan = algebraic_mod.planner.planMetricQuery(&index, .{
        .kind = .metric,
        .aggregation_name = "distinct_products",
        .metric = .{ .name = "distinct_products", .op = .count, .field = "product" },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    });
    try std.testing.expectEqual(algebraic_mod.planner.PlanKind.derived_join_fold, plan.kind);

    const estimate = (try algebraicDerivedJoinCardinalityTotalAlloc(&index, &store, plan.derived_join_fold.?, "product", null)) orelse
        return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 2), estimate);
}

test "cardinality over a join with guaranteed fanout blowup fails fast, not a join-free count" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":1}
        \\  ],
        \\  "hll_cardinalities": [
        \\    {"name":"customers","group_by":[],"value_field":"customer","precision":14}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    // Three customer-side facts over two distinct keys: average right fanout
    // (1.5) exceeds max_fanout (1). No order is ingested (a matching order would
    // trip the ingest-time guard); the pre-gate estimates from the customer NDV
    // sketch and the fact count alone.
    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1a", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c1b", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const request = SearchAggregationRequest{
        .name = "distinct_products",
        .type = "cardinality",
        .field = "product",
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    };
    // The fold is guaranteed to blow up, so it raises the fanout error rather
    // than silently falling through to a join-free distinct count over all docs.
    try std.testing.expectError(error.AlgebraicJoinFanoutExceeded, computeAlgebraicAggregation(alloc, request, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    }));
}

test "metric over a join with zero matched pairs folds to the identity, not an error" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"integer"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    // The order references customer 99, which has no customer-side fact, so the
    // join matches nothing. The fold is empty (not declined), so it must yield
    // the identity value — never the UnsupportedAggregation a real decline gets.
    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":1}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":99,\"amount\":10}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const request = SearchAggregationRequest{
        .name = "total_amount",
        .type = "sum",
        .field = "amount",
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    };
    var result = (try computeAlgebraicAggregation(alloc, request, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    })) orelse return error.TestUnexpectedResult;
    defer result.deinit(alloc);
    try std.testing.expect(result.value_json != null);
}

test "algebraic aggregation planner can execute derived bounded join terms plan" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"region","path":"region","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var index = try algebraic_mod.index.Index.open(alloc, "alg_derived_terms", cfg);
    defer index.close();

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\",\"region\":\"west\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\",\"region\":\"east\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":7}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    var plan = try algebraic_mod.planner.planBucketQueryAlloc(alloc, &index, .{
        .kind = .terms,
        .aggregation_name = "regions",
        .bucket_field = "region",
        .child_metrics = &.{
            .{ .name = "amount", .op = .sum, .field = "amount" },
            .{ .name = "amount_stats", .op = .avg, .field = "amount" },
            .{ .name = "amount_stats", .op = .min, .field = "amount" },
            .{ .name = "amount_stats", .op = .max, .field = "amount" },
            .{ .name = "amount_stats", .op = .sumsquares, .field = "amount" },
        },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(algebraic_mod.planner.PlanKind.derived_join_fold, plan.kind);

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const request = SearchAggregationRequest{
        .name = "regions",
        .type = "terms",
        .field = "region",
        .aggregations = child_requests[0..],
    };
    var result = (try computeDerivedJoinTermsAggregation(
        alloc,
        &index,
        &store,
        request,
        child_requests[0..],
        plan.derived_join_fold.?,
        plan.derived_child_join_folds,
        null,
    )).?;
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), result.buckets.len);
    try std.testing.expectEqualStrings("\"west\"", result.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), result.buckets[0].count);
    try std.testing.expectEqualStrings("30", result.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", result.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"east\"", result.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), result.buckets[1].count);
    try std.testing.expectEqualStrings("7", result.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", result.buckets[1].aggregations[1].value_json.?);

    const constraints = [_]algebraic_mod.ir.Constraint{.{ .field = "customer", .value = "c1" }};
    var constrained_plan = try algebraic_mod.planner.planBucketQueryAlloc(alloc, &index, .{
        .kind = .terms,
        .aggregation_name = "regions",
        .bucket_field = "region",
        .constraints = constraints[0..],
        .child_metrics = &.{
            .{ .name = "amount", .op = .sum, .field = "amount" },
        },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    });
    defer constrained_plan.deinit(alloc);
    try std.testing.expectEqual(algebraic_mod.planner.PlanKind.derived_join_fold, constrained_plan.kind);
    const constrained_child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount", .type = "sum", .field = "amount" },
    };
    var constrained_result = (try computeDerivedJoinTermsAggregation(
        alloc,
        &index,
        &store,
        request,
        constrained_child_requests[0..],
        constrained_plan.derived_join_fold.?,
        constrained_plan.derived_child_join_folds,
        null,
    )).?;
    defer constrained_result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), constrained_result.buckets.len);
    try std.testing.expectEqualStrings("\"west\"", constrained_result.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), constrained_result.buckets[0].count);
    try std.testing.expectEqualStrings("30", constrained_result.buckets[0].aggregations[0].value_json.?);
}

test "algebraic aggregation planner can execute derived bounded join date histogram plan" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"region","path":"region","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created_at","path":"created_at","type":"datetime"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var index = try algebraic_mod.index.Index.open(alloc, "alg_derived_date", cfg);
    defer index.close();

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10,\"created_at\":\"2026-05-01T10:00:00Z\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20,\"created_at\":\"2026-05-01T12:00:00Z\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":7,\"created_at\":\"2026-05-02T09:00:00Z\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    var plan = try algebraic_mod.planner.planBucketQueryAlloc(alloc, &index, .{
        .kind = .date_histogram,
        .aggregation_name = "orders_by_day",
        .time_field = "created_at",
        .time_bucket = "day",
        .child_metrics = &.{
            .{ .name = "amount", .op = .sum, .field = "amount" },
            .{ .name = "amount_stats", .op = .avg, .field = "amount" },
            .{ .name = "amount_stats", .op = .min, .field = "amount" },
            .{ .name = "amount_stats", .op = .max, .field = "amount" },
            .{ .name = "amount_stats", .op = .sumsquares, .field = "amount" },
        },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(algebraic_mod.planner.PlanKind.derived_join_fold, plan.kind);

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const request = SearchAggregationRequest{
        .name = "orders_by_day",
        .type = "date_histogram",
        .field = "created_at",
        .calendar_interval = "day",
        .aggregations = child_requests[0..],
    };
    var result = (try computeDerivedJoinDateHistogramAggregation(
        alloc,
        &index,
        &store,
        request,
        try parseDateInterval(request),
        child_requests[0..],
        plan.derived_join_fold.?,
        plan.derived_child_join_folds,
        null,
        .{},
    )).?;
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), result.buckets.len);
    try std.testing.expectEqualStrings("\"2026-05-01T00:00:00Z\"", result.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), result.buckets[0].count);
    try std.testing.expectEqualStrings("30", result.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", result.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-05-02T00:00:00Z\"", result.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), result.buckets[1].count);
    try std.testing.expectEqualStrings("7", result.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", result.buckets[1].aggregations[1].value_json.?);
}

test "algebraic aggregation planner can execute derived bounded join histogram plan" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"region","path":"region","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var index = try algebraic_mod.index.Index.open(alloc, "alg_derived_histogram", cfg);
    defer index.close();

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":35}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    var plan = try algebraic_mod.planner.planBucketQueryAlloc(alloc, &index, .{
        .kind = .histogram,
        .aggregation_name = "amount_histogram",
        .bucket_field = "amount",
        .bucket_interval = 20,
        .child_metrics = &.{
            .{ .name = "amount_sum", .op = .sum, .field = "amount" },
            .{ .name = "amount_stats", .op = .avg, .field = "amount" },
            .{ .name = "amount_stats", .op = .min, .field = "amount" },
            .{ .name = "amount_stats", .op = .max, .field = "amount" },
            .{ .name = "amount_stats", .op = .sumsquares, .field = "amount" },
        },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(algebraic_mod.planner.PlanKind.derived_join_fold, plan.kind);

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount_sum", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const request = SearchAggregationRequest{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "amount",
        .interval = 20,
        .aggregations = child_requests[0..],
    };
    var result = (try computeDerivedJoinHistogramAggregation(
        alloc,
        &index,
        &store,
        request,
        child_requests[0..],
        plan.derived_join_fold.?,
        plan.derived_child_join_folds,
        null,
    )).?;
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), result.buckets.len);
    try std.testing.expectEqualStrings("0", result.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), result.buckets[0].count);
    try std.testing.expectEqualStrings("10", result.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":10,\"avg\":10,\"min\":10,\"max\":10,\"sum_squares\":100,\"variance\":0,\"std_dev\":0}", result.buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", result.buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), result.buckets[1].count);
    try std.testing.expectEqualStrings("55", result.buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":55,\"avg\":27.5,\"min\":20,\"max\":35,\"sum_squares\":1625,\"variance\":56.25,\"std_dev\":7.5}", result.buckets[1].aggregations[1].value_json.?);
}

test "algebraic aggregation public request can execute explicit derived join metric" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg_public_derived_metric", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":7}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{
        .{
            .name = "joined_amount",
            .type = "sum",
            .field = "amount",
            .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        },
        .{
            .name = "joined_amount_avg",
            .type = "avg",
            .field = "amount",
            .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        },
    };
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 2), aggregations.len);
    try std.testing.expectEqualStrings("37", aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":3,\"sum\":37,\"avg\":12.333333333333334}", aggregations[1].value_json.?);

    const status_value = index.status();
    try std.testing.expectEqual(@as(u64, 2), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic aggregation public request can execute explicit derived join terms" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"region","path":"region","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg_public_derived_join", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\",\"region\":\"west\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\",\"region\":\"east\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":7}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "regions",
        .type = "terms",
        .field = "region",
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        .aggregations = child_requests[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"west\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"east\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("7", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", aggregations[0].buckets[1].aggregations[1].value_json.?);
}

test "algebraic terms over a join answers per-bucket cardinality from HLL folds" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"region","path":"region","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ]
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{ .name = "alg", .kind = .algebraic, .config_json = cfg });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg_join_terms_card", cfg);
    try manager.algebraic_indexes.append(alloc, .{ .apply_mutex = mutex, .config = config, .index = alg_index });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\",\"region\":\"west\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\",\"region\":\"east\"}" },
        .{ .key = "c3", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c3\",\"region\":\"west\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"product\":\"A\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"product\":\"B\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"product\":\"A\"}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c3\",\"product\":\"A\"}" },
        .{ .key = "o5", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c3\",\"product\":\"A\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    // terms(region) over the join, with cardinality(product) per bucket. West
    // (c1,c3) matches 4 orders across products {A,B} -> 2 distinct; east (c2)
    // matches 1 order, product {A} -> 1 distinct.
    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "distinct_products", .type = "cardinality", .field = "product" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "regions",
        .type = "terms",
        .field = "region",
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        .aggregations = child_requests[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"west\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 4), aggregations[0].buckets[0].count);
    try expectApproxCardinality(aggregations[0].buckets[0].aggregations[0].value_json.?, 2);
    try std.testing.expectEqualStrings("\"east\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try expectApproxCardinality(aggregations[0].buckets[1].aggregations[0].value_json.?, 1);
}

test "algebraic aggregation public request can execute explicit derived join date histogram" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created_at","path":"created_at","type":"datetime"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg_public_derived_date", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10,\"created_at\":\"2026-05-01T10:00:00Z\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20,\"created_at\":\"2026-05-01T12:00:00Z\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":7,\"created_at\":\"2026-05-02T09:00:00Z\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "orders_by_day",
        .type = "date_histogram",
        .field = "created_at",
        .calendar_interval = "day",
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        .aggregations = child_requests[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"2026-05-01T00:00:00Z\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-05-02T00:00:00Z\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("7", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", aggregations[0].buckets[1].aggregations[1].value_json.?);

    const status_value = index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic aggregation public request can execute explicit derived join histogram" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg_public_derived_histogram", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":35}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount_sum", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "amount",
        .interval = 20,
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        .aggregations = child_requests[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("0", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("10", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":10,\"avg\":10,\"min\":10,\"max\":10,\"sum_squares\":100,\"variance\":0,\"std_dev\":0}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("55", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":55,\"avg\":27.5,\"min\":20,\"max\":35,\"sum_squares\":1625,\"variance\":56.25,\"std_dev\":7.5}", aggregations[0].buckets[1].aggregations[1].value_json.?);

    const status_value = index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic aggregation public request can execute explicit derived join range" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"region","path":"region","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg_public_derived_range", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\",\"region\":\"west\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\",\"region\":\"east\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":35}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount_sum", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "amount_ranges",
        .type = "range",
        .field = "amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 20 },
            .{ .name = "high", .start = 20, .end = 40 },
        },
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        .aggregations = child_requests[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = &.{.{ .field = "region", .value = "west" }},
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"low\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("10", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":10,\"avg\":10,\"min\":10,\"max\":10,\"sum_squares\":100,\"variance\":0,\"std_dev\":0}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"high\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("20", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":20,\"avg\":20,\"min\":20,\"max\":20,\"sum_squares\":400,\"variance\":0,\"std_dev\":0}", aggregations[0].buckets[1].aggregations[1].value_json.?);

    const status_value = index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic aggregation public request can execute explicit derived join date range" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "mixed",
        \\  "group_fields": [
        \\    {"name":"kind","path":"kind","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created_at","path":"created_at","type":"datetime"}],
        \\  "joins": [
        \\    {"name":"orders_customers","left_fields":["customer"],"right_fields":["customer"],"left_type_field":"kind","left_type_value":"order","right_type_field":"kind","right_type_value":"customer","max_fanout":8}
        \\  ],
        \\  "materializations": []
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg_public_derived_date_range", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "c1", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c1\"}" },
        .{ .key = "c2", .action = .upsert, .cleaned_value = "{\"kind\":\"customer\",\"customer\":\"c2\"}" },
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":10,\"created_at\":\"2026-05-01T10:00:00Z\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c1\",\"amount\":20,\"created_at\":\"2026-05-01T12:00:00Z\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"kind\":\"order\",\"customer\":\"c2\",\"amount\":7,\"created_at\":\"2026-05-02T09:00:00Z\"}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    const child_requests = [_]SearchAggregationRequest{
        .{ .name = "amount_sum", .type = "sum", .field = "amount" },
        .{ .name = "amount_stats", .type = "stats", .field = "amount" },
    };
    const requests = [_]SearchAggregationRequest{.{
        .name = "created_ranges",
        .type = "date_range",
        .field = "created_at",
        .date_ranges = &.{
            .{ .name = "may_1", .start = "2026-05-01T00:00:00Z", .end = "2026-05-02T00:00:00Z" },
            .{ .name = "may_2", .start = "2026-05-02T00:00:00Z", .end = "2026-05-03T00:00:00Z" },
        },
        .algebraic_join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
        .aggregations = child_requests[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"may_1\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregations[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"may_2\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("7", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", aggregations[0].buckets[1].aggregations[1].value_json.?);

    const status_value = index.status();
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "algebraic aggregation planner answers constrained root and terms metrics" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"},
        \\    {"name":"day","path":"day","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"products","op":"count","group_by":["customer","product","day"]},
        \\    {"name":"amount_by_customer_product","op":"sum","group_by":["customer","product","day"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"day\":\"2026-05-01\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"day\":\"2026-05-01\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pencil\",\"day\":\"2026-05-01\",\"amount\":30}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pencil\",\"day\":\"2026-05-02\",\"amount\":20}" },
        .{ .key = "o5", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"day\":\"2026-05-01\",\"amount\":7}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{
        .{
            .name = "amount_by_customer",
            .type = "sum",
            .field = "amount",
        },
        .{
            .name = "products",
            .type = "terms",
            .field = "product",
            .aggregations = &.{ .{
                .name = "amount_by_customer_product",
                .type = "sum",
                .field = "amount",
            }, .{
                .name = "top_product",
                .type = "bucket_sort",
                .field = "",
                .bucket_path = "amount_by_customer_product",
                .sort_order = "desc",
                .size = 1,
            } },
        },
    };
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 2), aggregations.len);
    try std.testing.expectEqualStrings("80", aggregations[0].value_json.?);
    try std.testing.expectEqual(@as(usize, 1), aggregations[1].buckets.len);
    try std.testing.expectEqualStrings("\"pencil\"", aggregations[1].buckets[0].key_json);
    try std.testing.expectEqualStrings("50", aggregations[1].buckets[0].aggregations[0].value_json.?);
}

test "algebraic aggregation planner answers constrained stats from law folds" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"avg_amount","op":"avg","group_by":["customer"],"measure":"amount"},
        \\    {"name":"min_amount","op":"min","group_by":["customer"],"measure":"amount"},
        \\    {"name":"max_amount","op":"max","group_by":["customer"],"measure":"amount"},
        \\    {"name":"sum_squares_amount","op":"sumsquares","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\"}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":50}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{
        .{
            .name = "amount_stats",
            .type = "stats",
            .field = "amount",
        },
        .{
            .name = "amount_squares",
            .type = "sumsquares",
            .field = "amount",
        },
    };
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 2), aggregations.len);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("500", aggregations[1].value_json.?);
    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expectEqual(@as(u64, 2), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
    try std.testing.expectEqualStrings("selected", status_value.planner_last_decision.?);
}

test "algebraic aggregation planner answers terms with nested stats from law folds" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"count_by_customer","op":"count","group_by":["customer"]},
        \\    {"name":"avg_amount","op":"avg","group_by":["customer"],"measure":"amount"},
        \\    {"name":"min_amount","op":"min","group_by":["customer"],"measure":"amount"},
        \\    {"name":"max_amount","op":"max","group_by":["customer"],"measure":"amount"},
        \\    {"name":"sum_squares_amount","op":"sumsquares","group_by":["customer"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":50}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const nested = [_]SearchAggregationRequest{.{
        .name = "amount_stats",
        .type = "stats",
        .field = "amount",
    }};
    const requests = [_]SearchAggregationRequest{.{
        .name = "customers",
        .type = "terms",
        .field = "customer",
        .aggregations = nested[0..],
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const aggregations = try computeSearchAggregations(alloc, requests[0..], result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"bob\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":50,\"avg\":50,\"min\":50,\"max\":50,\"sum_squares\":2500,\"variance\":0,\"std_dev\":0}", aggregations[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqual(@as(u64, 1), manager.algebraic_indexes.items[0].index.status().planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 0), manager.algebraic_indexes.items[0].index.status().planner_fallback_count);
}

test "algebraic aggregation planner falls back when rollup scan budget is exceeded" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "max_planner_scan_rows": 1,
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"amount_by_customer_product","op":"sum","group_by":["customer","product"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"amount\":7}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{.{
        .name = "amount_by_customer",
        .type = "sum",
        .field = "amount",
    }};
    const hits = try alloc.alloc(types.SearchHit, 2);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    hits[0] = .{
        .id = try alloc.dupe(u8, "o1"),
        .stored_data = try alloc.dupe(u8, "{\"customer\":\"alice\",\"product\":\"pen\",\"amount\":10}"),
    };
    hits[1] = .{
        .id = try alloc.dupe(u8, "o2"),
        .stored_data = try alloc.dupe(u8, "{\"customer\":\"alice\",\"product\":\"book\",\"amount\":20}"),
    };
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = @intCast(hits.len),
    };
    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqualStrings("30", aggregations[0].value_json.?);
    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 1), status_value.planner_fallback_count);
    try std.testing.expectEqualStrings("fallback", status_value.planner_last_decision.?);
    try std.testing.expectEqualStrings("metric_rollup_too_many_rows", status_value.planner_last_fallback_reason.?);
    try std.testing.expect(status_value.planner_lifecycle_ready);
    try std.testing.expect(status_value.planner_lifecycle_blocking_reason == null);
}

test "algebraic aggregation planner applies typed numeric constraints" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"store_id","path":"store_id","type":"integer"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "materializations": [
        \\    {"name":"amount_by_store","op":"sum","group_by":["store_id"],"measure":"amount"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"store_id\":42,\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"store_id\":42,\"amount\":15}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"store_id\":7,\"amount\":99}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{.{
        .name = "amount_by_store",
        .type = "sum",
        .field = "amount",
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const constraints = [_]FixedConstraint{.{ .field = "store_id", .value = "42" }};
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqualStrings("25", aggregations[0].value_json.?);
}

test "algebraic aggregation planner answers range buckets from scalar facts" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created_at","path":"created_at","type":"datetime"}],
        \\  "materializations": [
        \\    {"name":"count_by_customer","op":"count","group_by":["customer"]}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":10,\"created_at\":\"2026-01-02T00:00:00Z\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":20,\"created_at\":\"2026-01-03T00:00:00Z\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"amount\":30,\"created_at\":\"2026-01-04T00:00:00Z\"}" },
    };
    const doc_keys = [_][]const u8{ "o1", "o2", "o3" };
    var identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer {
        for (identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        identity_writes.deinit(alloc);
    }
    try doc_identity.appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        1,
        &identity_writes,
        doc_keys[0..],
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, identity_writes.items, &.{}, null);
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };

    const range_requests = [_]SearchAggregationRequest{.{
        .name = "amount_ranges",
        .type = "range",
        .field = "amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 20 },
            .{ .name = "high", .start = 20, .end = 40 },
        },
        .aggregations = &.{
            .{ .name = "amount_sum", .type = "sum", .field = "amount" },
            .{ .name = "amount_stats", .type = "stats", .field = "amount" },
            .{ .name = "customer_cardinality", .type = "cardinality", .field = "customer" },
        },
    }};
    const range_aggs = try computeSearchAggregations(alloc, &range_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, range_aggs);
    try std.testing.expectEqual(@as(usize, 1), range_aggs.len);
    try std.testing.expectEqual(@as(usize, 2), range_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("\"low\"", range_aggs[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), range_aggs[0].buckets[0].count);
    try std.testing.expectEqualStrings("10", range_aggs[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":10,\"avg\":10,\"min\":10,\"max\":10,\"sum_squares\":100,\"variance\":0,\"std_dev\":0}", range_aggs[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", range_aggs[0].buckets[0].aggregations[2].value_json.?);
    try std.testing.expectEqualStrings("\"high\"", range_aggs[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), range_aggs[0].buckets[1].count);
    try std.testing.expectEqualStrings("50", range_aggs[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":50,\"avg\":25,\"min\":20,\"max\":30,\"sum_squares\":1300,\"variance\":25,\"std_dev\":5}", range_aggs[0].buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", range_aggs[0].buckets[1].aggregations[2].value_json.?);

    const histogram_requests = [_]SearchAggregationRequest{.{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "amount",
        .interval = 20,
        .aggregations = &.{
            .{ .name = "amount_sum", .type = "sum", .field = "amount" },
            .{ .name = "amount_stats", .type = "stats", .field = "amount" },
        },
    }};
    const histogram_aggs = try computeSearchAggregations(alloc, &histogram_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, histogram_aggs);
    try std.testing.expectEqual(@as(usize, 1), histogram_aggs.len);
    try std.testing.expectEqual(@as(usize, 2), histogram_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("0", histogram_aggs[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), histogram_aggs[0].buckets[0].count);
    try std.testing.expectEqualStrings("10", histogram_aggs[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":10,\"avg\":10,\"min\":10,\"max\":10,\"sum_squares\":100,\"variance\":0,\"std_dev\":0}", histogram_aggs[0].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("20", histogram_aggs[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 2), histogram_aggs[0].buckets[1].count);
    try std.testing.expectEqualStrings("50", histogram_aggs[0].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":50,\"avg\":25,\"min\":20,\"max\":30,\"sum_squares\":1300,\"variance\":25,\"std_dev\":5}", histogram_aggs[0].buckets[1].aggregations[1].value_json.?);

    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const constrained = [_]SearchAggregationRequest{.{
        .name = "alice_amounts",
        .type = "range",
        .field = "amount",
        .ranges = &.{.{ .name = "all", .start = 0, .end = 40 }},
    }};
    const constrained_aggs = try computeSearchAggregations(alloc, &constrained, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, constrained_aggs);
    try std.testing.expectEqual(@as(i64, 2), constrained_aggs[0].buckets[0].count);

    const date_requests = [_]SearchAggregationRequest{.{
        .name = "created_ranges",
        .type = "date_range",
        .field = "created_at",
        .date_ranges = &.{.{ .name = "recent", .start = "2026-01-03T00:00:00Z", .end = "2026-01-05T00:00:00Z" }},
        .aggregations = &.{.{ .name = "customer_cardinality", .type = "cardinality", .field = "customer" }},
    }};
    const date_aggs = try computeSearchAggregations(alloc, &date_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, date_aggs);
    try std.testing.expectEqual(@as(i64, 2), date_aggs[0].buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", date_aggs[0].buckets[0].aggregations[0].value_json.?);

    const extra_docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"amount\":40,\"created_at\":\"2026-01-05T00:00:00Z\"}" },
    };
    const extra_doc_keys = [_][]const u8{"o4"};
    var extra_identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer {
        for (extra_identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        extra_identity_writes.deinit(alloc);
    }
    try doc_identity.appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        1,
        &extra_identity_writes,
        extra_doc_keys[0..],
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, extra_identity_writes.items, &.{}, null);
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = extra_docs[0..] });

    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try doc_identity.markDeletedTxn(alloc, &txn, 2, "o3");
        try doc_identity.markDeletedTxn(alloc, &txn, 2, "o4");
        try txn.commit();
    }
    const stale_root_cardinality_requests = [_]SearchAggregationRequest{.{
        .name = "live_customers",
        .type = "cardinality",
        .field = "customer",
    }};
    const live_root_cardinality_aggs = try computeSearchAggregations(alloc, &stale_root_cardinality_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 2,
    });
    defer deinitResults(alloc, live_root_cardinality_aggs);
    try std.testing.expectEqual(@as(usize, 1), live_root_cardinality_aggs.len);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", live_root_cardinality_aggs[0].value_json.?);

    const stale_root_metric_requests = [_]SearchAggregationRequest{
        .{ .name = "live_order_count", .type = "count", .field = "" },
        .{ .name = "live_amount_sum", .type = "sum", .field = "amount" },
        .{ .name = "live_amount_stats", .type = "stats", .field = "amount" },
    };
    const live_root_metric_aggs = try computeSearchAggregations(alloc, &stale_root_metric_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 2,
    });
    defer deinitResults(alloc, live_root_metric_aggs);
    try std.testing.expectEqual(@as(usize, 3), live_root_metric_aggs.len);
    try std.testing.expectEqualStrings("2", live_root_metric_aggs[0].value_json.?);
    try std.testing.expectEqualStrings("30", live_root_metric_aggs[1].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", live_root_metric_aggs[2].value_json.?);

    const stale_posting_requests = [_]SearchAggregationRequest{.{
        .name = "amount_ranges_live",
        .type = "range",
        .field = "amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 20 },
            .{ .name = "high", .start = 20, .end = 40 },
        },
    }};
    const live_range_aggs = try computeSearchAggregations(alloc, &stale_posting_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 2,
    });
    defer deinitResults(alloc, live_range_aggs);
    try std.testing.expectEqual(@as(usize, 2), live_range_aggs[0].buckets.len);
    try std.testing.expectEqual(@as(i64, 1), live_range_aggs[0].buckets[0].count);
    try std.testing.expectEqual(@as(i64, 1), live_range_aggs[0].buckets[1].count);

    const stale_cardinality_histogram_requests = [_]SearchAggregationRequest{.{
        .name = "amount_histogram_live",
        .type = "histogram",
        .field = "amount",
        .interval = 20,
        .aggregations = &.{.{ .name = "customer_cardinality", .type = "cardinality", .field = "customer" }},
    }};
    const live_histogram_aggs = try computeSearchAggregations(alloc, &stale_cardinality_histogram_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 2,
    });
    defer deinitResults(alloc, live_histogram_aggs);
    try std.testing.expectEqual(@as(usize, 2), live_histogram_aggs[0].buckets.len);
    try std.testing.expectEqual(@as(i64, 1), live_histogram_aggs[0].buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", live_histogram_aggs[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqual(@as(i64, 1), live_histogram_aggs[0].buckets[1].count);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", live_histogram_aggs[0].buckets[1].aggregations[0].value_json.?);

    const stale_cardinality_terms_requests = [_]SearchAggregationRequest{.{
        .name = "customer_terms_live",
        .type = "terms",
        .field = "customer",
        .aggregations = &.{.{ .name = "amount_cardinality", .type = "cardinality", .field = "amount" }},
    }};
    const live_terms_aggs = try computeSearchAggregations(alloc, &stale_cardinality_terms_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 2,
    });
    defer deinitResults(alloc, live_terms_aggs);
    try std.testing.expectEqual(@as(usize, 1), live_terms_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", live_terms_aggs[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), live_terms_aggs[0].buckets[0].count);
    try std.testing.expectEqualStrings("{\"value\":2,\"approximate\":false}", live_terms_aggs[0].buckets[0].aggregations[0].value_json.?);

    const stale_metric_terms_requests = [_]SearchAggregationRequest{.{
        .name = "customer_terms_metric_live",
        .type = "terms",
        .field = "customer",
        .aggregations = &.{.{ .name = "amount_sum", .type = "sum", .field = "amount" }},
    }};
    const live_metric_terms_aggs = try computeSearchAggregations(alloc, &stale_metric_terms_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 2,
    });
    defer deinitResults(alloc, live_metric_terms_aggs);
    try std.testing.expectEqual(@as(usize, 1), live_metric_terms_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", live_metric_terms_aggs[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), live_metric_terms_aggs[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", live_metric_terms_aggs[0].buckets[0].aggregations[0].value_json.?);

    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expect(status_value.planner_algebraic_selected >= 3);
}

test "algebraic aggregation planner answers cardinality from HLL materialization" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"region","path":"region","type":"string"},
        \\    {"name":"customer","path":"customer","type":"string"}
        \\  ],
        \\  "hll_cardinalities": [
        \\    {"name":"all_customers","group_by":[],"value_field":"customer","precision":14},
        \\    {"name":"customers_by_region","group_by":["region"],"value_field":"customer","precision":14}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{ .name = "alg", .kind = .algebraic, .config_json = cfg });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{ .apply_mutex = mutex, .config = config, .index = alg_index });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"region\":\"west\",\"customer\":\"a\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"region\":\"west\",\"customer\":\"b\"}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"region\":\"west\",\"customer\":\"c\"}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"region\":\"west\",\"customer\":\"a\"}" },
        .{ .key = "o5", .action = .upsert, .cleaned_value = "{\"region\":\"east\",\"customer\":\"a\"}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const ctx = Context{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    };

    // Root cardinality is served by its dedicated ungrouped HLL: distinct
    // {a,b,c} == 3. Grouped sketches are never union-scanned at query time.
    const root_requests = [_]SearchAggregationRequest{.{ .name = "unique_customers", .type = "cardinality", .field = "customer" }};
    const root_aggs = try computeSearchAggregations(alloc, &root_requests, result, ctx);
    defer deinitResults(alloc, root_aggs);
    try std.testing.expectEqual(@as(usize, 1), root_aggs.len);
    // Served from the sketch: value is exact at this tiny scale, and the result
    // is marked approximate (with a relative_error whose exact float formatting
    // we don't pin here).
    try expectApproxCardinality(root_aggs[0].value_json.?, 3);

    // terms(region) -> cardinality(customer) is served per bucket from the
    // per-region sketches: west has 3 distinct customers, east has 1.
    const terms_requests = [_]SearchAggregationRequest{.{
        .name = "regions",
        .type = "terms",
        .field = "region",
        .aggregations = &.{.{ .name = "unique_customers", .type = "cardinality", .field = "customer" }},
    }};
    const terms_aggs = try computeSearchAggregations(alloc, &terms_requests, result, ctx);
    defer deinitResults(alloc, terms_aggs);
    try std.testing.expectEqual(@as(usize, 1), terms_aggs.len);
    try std.testing.expectEqual(@as(usize, 2), terms_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("\"west\"", terms_aggs[0].buckets[0].key_json);
    try std.testing.expectEqualStrings("\"east\"", terms_aggs[0].buckets[1].key_json);
    try expectApproxCardinality(terms_aggs[0].buckets[0].aggregations[0].value_json.?, 3);
    try expectApproxCardinality(terms_aggs[0].buckets[1].aggregations[0].value_json.?, 1);

    // The nested mode contract is identical to the root contract: exact must
    // bypass a matching sketch rather than silently returning an estimate.
    const exact_terms_requests = [_]SearchAggregationRequest{.{
        .name = "regions_exact",
        .type = "terms",
        .field = "region",
        .aggregations = &.{.{ .name = "unique_customers", .type = "cardinality", .field = "customer", .cardinality_mode = .exact }},
    }};
    const exact_terms_aggs = try computeSearchAggregations(alloc, &exact_terms_requests, result, ctx);
    defer deinitResults(alloc, exact_terms_aggs);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", exact_terms_aggs[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"value\":1,\"approximate\":false}", exact_terms_aggs[0].buckets[1].aggregations[0].value_json.?);

    // cardinality_mode = .exact never consults the sketch — the result is exact
    // and reports approximate:false even though a matching sketch exists.
    const exact_requests = [_]SearchAggregationRequest{.{ .name = "unique_customers", .type = "cardinality", .field = "customer", .cardinality_mode = .exact }};
    const exact_aggs = try computeSearchAggregations(alloc, &exact_requests, result, ctx);
    defer deinitResults(alloc, exact_aggs);
    try std.testing.expectEqual(@as(usize, 1), exact_aggs.len);
    try std.testing.expectEqualStrings("{\"value\":3,\"approximate\":false}", exact_aggs[0].value_json.?);

    // cardinality_mode = .approximate is served from the sketch when one applies.
    const approx_requests = [_]SearchAggregationRequest{.{ .name = "unique_customers", .type = "cardinality", .field = "customer", .cardinality_mode = .approximate }};
    const approx_aggs = try computeSearchAggregations(alloc, &approx_requests, result, ctx);
    defer deinitResults(alloc, approx_aggs);
    try std.testing.expectEqual(@as(usize, 1), approx_aggs.len);
    try expectApproxCardinality(approx_aggs[0].value_json.?, 3);
}

test "terms bucket-count pre-gate rejects an over-limit aggregation from an NDV sketch" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    // An ungrouped (group_by:[]) sketch over `category` is the global NDV of the
    // field == the number of result buckets a terms(category) would produce.
    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "items",
        \\  "group_fields": [
        \\    {"name":"category","path":"category","type":"string"}
        \\  ],
        \\  "hll_cardinalities": [
        \\    {"name":"all_categories","group_by":[],"value_field":"category","precision":14}
        \\  ],
        \\  "max_result_buckets": 2
        \\}
    ;
    var idx = try algebraic_mod.index.Index.open(alloc, "alg", cfg);
    defer idx.close();

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "i1", .action = .upsert, .cleaned_value = "{\"category\":\"a\"}" },
        .{ .key = "i2", .action = .upsert, .cleaned_value = "{\"category\":\"b\"}" },
        .{ .key = "i3", .action = .upsert, .cleaned_value = "{\"category\":\"c\"}" },
        .{ .key = "i4", .action = .upsert, .cleaned_value = "{\"category\":\"d\"}" },
        .{ .key = "i5", .action = .upsert, .cleaned_value = "{\"category\":\"e\"}" },
    };
    try idx.applyBatch(&store, .{ .documents = docs[0..] });

    // The sketch reports ~5 distinct categories.
    const est = (try estimatedTermsBucketCount(&idx, &store, "category", &.{}, null)) orelse
        return error.TestUnexpectedResult;
    try std.testing.expect(est >= 4 and est <= 6);

    // 5 distinct > max_result_buckets (2): the pre-gate fast-fails with the same
    // error the post-scan check raises, before any materialization scan.
    try std.testing.expectError(
        error.AlgebraicResultBucketLimit,
        rejectTermsAboveEstimatedBucketLimit(&idx, &store, "category", &.{}, null),
    );

    // A field with no covering sketch yields no estimate and never pre-gates.
    try std.testing.expect((try estimatedTermsBucketCount(&idx, &store, "missing", &.{}, null)) == null);
    try rejectTermsAboveEstimatedBucketLimit(&idx, &store, "missing", &.{}, null);

    // MVCC-pinned reads decline the estimate (the sketch can't serve them), so
    // the pre-gate stays silent and the normal path runs.
    try std.testing.expect((try estimatedTermsBucketCount(&idx, &store, "category", &.{}, 7)) == null);
    try rejectTermsAboveEstimatedBucketLimit(&idx, &store, "category", &.{}, 7);
}

test "recurring terms query adaptively promotes an ungrouped NDV sketch" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "items",
        \\  "group_fields": [
        \\    {"name":"category","path":"category","type":"string"}
        \\  ],
        \\  "adaptive": {"observe": true, "lazy_materialization": true, "min_observations": 2}
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{ .name = "alg", .kind = .algebraic, .config_json = cfg });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{ .apply_mutex = mutex, .config = config, .index = alg_index });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "i1", .action = .upsert, .cleaned_value = "{\"category\":\"a\"}" },
        .{ .key = "i2", .action = .upsert, .cleaned_value = "{\"category\":\"b\"}" },
        .{ .key = "i3", .action = .upsert, .cleaned_value = "{\"category\":\"c\"}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 0 };
    const ctx = Context{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    };

    const index = manager.algebraic_indexes.items[0].index;
    const adaptive_name = try index.hllAdaptiveNameAlloc(null, "category");
    defer alloc.free(adaptive_name);

    const terms_requests = [_]SearchAggregationRequest{.{ .name = "cats", .type = "terms", .field = "category" }};

    // Two recurring terms(category) reads record observations through the terms
    // path but never promote on the read side.
    const a1 = try computeSearchAggregations(alloc, &terms_requests, result, ctx);
    deinitResults(alloc, a1);
    const a2 = try computeSearchAggregations(alloc, &terms_requests, result, ctx);
    deinitResults(alloc, a2);
    try std.testing.expect(!index.hllRegistryContains(adaptive_name));

    // Leader-gated maintenance promotes and backfills the ungrouped NDV sketch.
    try std.testing.expectEqual(@as(u64, 1), try index.evaluateHllCardinalityCandidates(&store));
    try std.testing.expect(index.hllRegistryContains(adaptive_name));

    // The promoted sketch now answers a root cardinality(category): 3 distinct.
    const est = (try index.approxCardinalityTotalForFieldAlloc(&store, "category", &.{}, null)) orelse
        return error.TestUnexpectedResult;
    try std.testing.expect(est >= 2 and est <= 4);
}

test "cardinality_mode approximate errors when no sketch applies" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    // Algebraic index with NO hll_cardinalities: approximate mode has nothing to
    // serve from and must surface an error rather than a silent exact scan.
    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}]
        \\}
    ;
    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{ .name = "alg", .kind = .algebraic, .config_json = cfg });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{ .apply_mutex = mutex, .config = config, .index = alg_index });

    const docs = [_]derived_types.DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"a\"}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"b\"}" },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const hits = try alloc.alloc(types.SearchHit, 2);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    hits[0] = .{ .id = try alloc.dupe(u8, "o1"), .stored_data = try alloc.dupe(u8, "{\"customer\":\"a\"}") };
    hits[1] = .{ .id = try alloc.dupe(u8, "o2"), .stored_data = try alloc.dupe(u8, "{\"customer\":\"b\"}") };
    const result = types.SearchResult{ .alloc = alloc, .hits = hits, .total_hits = 2 };
    const ctx = Context{ .index_manager = &manager, .doc_store = &store, .algebraic_scope = .root, .algebraic_available = true };

    const requests = [_]SearchAggregationRequest{.{ .name = "unique_customers", .type = "cardinality", .field = "customer", .cardinality_mode = .approximate }};
    try std.testing.expectError(error.UnsupportedAggregation, computeSearchAggregations(alloc, &requests, result, ctx));

    // Approximate nested requests also require a sketch; they cannot silently
    // degrade to the exact per-bucket scan.
    const nested_requests = [_]SearchAggregationRequest{.{
        .name = "customers",
        .type = "terms",
        .field = "customer",
        .aggregations = &.{.{ .name = "unique_customers", .type = "cardinality", .field = "customer", .cardinality_mode = .approximate }},
    }};
    try std.testing.expectError(error.UnsupportedAggregation, computeSearchAggregations(alloc, &nested_requests, result, ctx));
}

// Asserts a cardinality result was served approximately (from a sketch): it
// reports the expected value and is flagged approximate, without pinning the
// exact relative_error float formatting.
fn expectApproxCardinality(value_json: []const u8, expected_value: u64) !void {
    var buf: [48]u8 = undefined;
    const needle = try std.fmt.bufPrint(&buf, "\"value\":{d},\"approximate\":true", .{expected_value});
    try std.testing.expect(std.mem.indexOf(u8, value_json, needle) != null);
    try std.testing.expect(std.mem.indexOf(u8, value_json, "\"relative_error\":") != null);
}

test "algebraic bucket aggregations fall back when nested metrics are unsupported" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"amount","path":"amount","type":"integer"}],
        \\  "time_fields": [{"name":"created","path":"created_at","type":"timestamp"}],
        \\  "materializations": [
        \\    {"name":"orders_by_day","op":"count","time":"created","bucket":"day"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_][]const u8{
        "{\"amount\":10,\"created_at\":\"2026-01-02T00:00:00Z\"}",
        "{\"amount\":20,\"created_at\":\"2026-01-03T00:00:00Z\"}",
    };
    const derived_docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = docs[0] },
        .{ .key = "o2", .action = .upsert, .cleaned_value = docs[1] },
    };
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = derived_docs[0..] });

    var hits = try alloc.alloc(types.SearchHit, docs.len);
    defer {
        for (hits) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    for (docs, 0..) |doc, i| {
        hits[i] = .{
            .id = try std.fmt.allocPrint(alloc, "o{d}", .{i + 1}),
            .stored_data = try alloc.dupe(u8, doc),
        };
    }
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = @intCast(hits.len),
    };

    const histogram_requests = [_]SearchAggregationRequest{.{
        .name = "amount_histogram",
        .type = "histogram",
        .field = "amount",
        .interval = 10,
        .aggregations = &.{.{ .name = "amount_sum", .type = "sum", .field = "amount" }},
    }};
    const histogram_aggs = try computeSearchAggregations(alloc, &histogram_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, histogram_aggs);
    try std.testing.expectEqual(@as(usize, 2), histogram_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("10", histogram_aggs[0].buckets[0].key_json);
    try std.testing.expectEqualStrings("10", histogram_aggs[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("20", histogram_aggs[0].buckets[1].key_json);
    try std.testing.expectEqualStrings("20", histogram_aggs[0].buckets[1].aggregations[0].value_json.?);

    const range_requests = [_]SearchAggregationRequest{.{
        .name = "amount_ranges",
        .type = "range",
        .field = "amount",
        .ranges = &.{
            .{ .name = "low", .start = 0, .end = 15 },
            .{ .name = "high", .start = 15, .end = 25 },
        },
        .aggregations = &.{.{ .name = "amount_sum", .type = "sum", .field = "amount" }},
    }};
    const range_aggs = try computeSearchAggregations(alloc, &range_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, range_aggs);
    try std.testing.expectEqual(@as(usize, 2), range_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("\"low\"", range_aggs[0].buckets[0].key_json);
    try std.testing.expectEqualStrings("10", range_aggs[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"high\"", range_aggs[0].buckets[1].key_json);
    try std.testing.expectEqualStrings("20", range_aggs[0].buckets[1].aggregations[0].value_json.?);

    const date_histogram_requests = [_]SearchAggregationRequest{.{
        .name = "orders_by_day",
        .type = "date_histogram",
        .field = "created_at",
        .calendar_interval = "day",
        .aggregations = &.{.{ .name = "amount_sum", .type = "sum", .field = "amount" }},
    }};
    const date_histogram_aggs = try computeSearchAggregations(alloc, &date_histogram_requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, date_histogram_aggs);
    try std.testing.expectEqual(@as(usize, 2), date_histogram_aggs[0].buckets.len);
    try std.testing.expectEqualStrings("\"2026-01-02T00:00:00Z\"", date_histogram_aggs[0].buckets[0].key_json);
    try std.testing.expectEqualStrings("10", date_histogram_aggs[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"2026-01-03T00:00:00Z\"", date_histogram_aggs[0].buckets[1].key_json);
    try std.testing.expectEqualStrings("20", date_histogram_aggs[0].buckets[1].aggregations[0].value_json.?);

    const status_value = manager.algebraic_indexes.items[0].index.status();
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_algebraic_selected);
    try std.testing.expectEqual(@as(u64, 3), status_value.planner_fallback_count);
    try std.testing.expectEqualStrings("fallback", status_value.planner_last_decision.?);
    try std.testing.expectEqualStrings("date_histogram_unsupported", status_value.planner_last_fallback_reason.?);
}

test "algebraic aggregation planner rolls up date cylinders across extra dimensions" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [
        \\    {"name":"customer","path":"customer","type":"string"},
        \\    {"name":"product","path":"product","type":"string"}
        \\  ],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created","path":"created_at","type":"timestamp"}],
        \\  "materializations": [
        \\    {"name":"orders_by_day","op":"count","group_by":["customer","product"],"time":"created","bucket":"day"},
        \\    {"name":"amount_by_day","op":"sum","group_by":["customer","product"],"measure":"amount","time":"created","bucket":"day"}
        \\  ]
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"created_at\":\"2026-05-01T10:00:00Z\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"book\",\"created_at\":\"2026-05-01T11:00:00Z\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"product\":\"pen\",\"created_at\":\"2026-05-02T09:00:00Z\",\"amount\":5}" },
        .{ .key = "o4", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"product\":\"pen\",\"created_at\":\"2026-05-01T10:00:00Z\",\"amount\":7}" },
    };
    const doc_keys = [_][]const u8{ "o1", "o2", "o3", "o4" };
    var identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    defer {
        for (identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        identity_writes.deinit(alloc);
    }
    try doc_identity.appendBatchIdentityMetadataAlloc(
        alloc,
        &store,
        0,
        0,
        1,
        &identity_writes,
        doc_keys[0..],
        &.{},
        null,
    );
    try store.putBatchWithReplay(null, identity_writes.items, &.{}, null);
    try manager.algebraic_indexes.items[0].index.applyBatch(&store, .{ .documents = docs[0..] });

    const requests = [_]SearchAggregationRequest{.{
        .name = "orders_by_day",
        .type = "date_histogram",
        .field = "created_at",
        .calendar_interval = "day",
        .aggregations = &.{.{
            .name = "amount_by_day",
            .type = "sum",
            .field = "amount",
        }},
    }};
    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const constraints = [_]FixedConstraint{.{ .field = "customer", .value = "alice" }};
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .algebraic_constraints = constraints[0..],
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 1), aggregations.len);
    try std.testing.expectEqual(@as(usize, 2), aggregations[0].buckets.len);
    try std.testing.expectEqualStrings("\"2026-05-01T00:00:00Z\"", aggregations[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"2026-05-02T00:00:00Z\"", aggregations[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[0].buckets[1].count);
    try std.testing.expectEqualStrings("5", aggregations[0].buckets[1].aggregations[0].value_json.?);

    const unfiltered = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, unfiltered);

    try std.testing.expectEqual(@as(usize, 1), unfiltered.len);
    try std.testing.expectEqual(@as(usize, 2), unfiltered[0].buckets.len);
    try std.testing.expectEqualStrings("\"2026-05-01T00:00:00Z\"", unfiltered[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 3), unfiltered[0].buckets[0].count);
    try std.testing.expectEqualStrings("37", unfiltered[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"2026-05-02T00:00:00Z\"", unfiltered[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), unfiltered[0].buckets[1].count);
    try std.testing.expectEqualStrings("5", unfiltered[0].buckets[1].aggregations[0].value_json.?);

    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try doc_identity.markDeletedTxn(alloc, &txn, 2, "o4");
        try txn.commit();
    }
    const live_unfiltered = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
        .identity_read_generation = 2,
    });
    defer deinitResults(alloc, live_unfiltered);

    try std.testing.expectEqual(@as(usize, 1), live_unfiltered.len);
    try std.testing.expectEqual(@as(usize, 2), live_unfiltered[0].buckets.len);
    try std.testing.expectEqualStrings("\"2026-05-01T00:00:00Z\"", live_unfiltered[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), live_unfiltered[0].buckets[0].count);
    try std.testing.expectEqualStrings("30", live_unfiltered[0].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("\"2026-05-02T00:00:00Z\"", live_unfiltered[0].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), live_unfiltered[0].buckets[1].count);
    try std.testing.expectEqualStrings("5", live_unfiltered[0].buckets[1].aggregations[0].value_json.?);
}

test "algebraic aggregation planner reads ready adaptive tensor materializations" {
    const alloc = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const cfg =
        \\{
        \\  "version": 1,
        \\  "table": "orders",
        \\  "group_fields": [{"name":"customer","path":"customer","type":"string"}],
        \\  "measure_fields": [{"name":"amount","path":"amount","type":"number"}],
        \\  "time_fields": [{"name":"created","path":"created_at","type":"timestamp"}],
        \\  "adaptive": {"observe": true, "lazy_materialization": true, "min_observations": 1, "max_backfill_rows_per_tick": 10, "min_estimated_scan_rows_saved": 1},
        \\  "materializations": []
        \\}
    ;

    var manager = try index_manager_mod.IndexManager.init(alloc, ".");
    defer manager.deinit();
    const mutex = try alloc.create(std.atomic.Mutex);
    mutex.* = .unlocked;
    const config = try types.IndexConfig.clone(alloc, .{
        .name = "alg",
        .kind = .algebraic,
        .config_json = cfg,
    });
    const alg_index = try algebraic_mod.index.Index.create(alloc, "alg", cfg);
    try manager.algebraic_indexes.append(alloc, .{
        .apply_mutex = mutex,
        .config = config,
        .index = alg_index,
    });
    const index = manager.algebraic_indexes.items[0].index;

    const docs = [_]@import("derived/derived_types.zig").DerivedDocument{
        .{ .key = "o1", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"created_at\":\"2026-05-01T10:00:00Z\",\"amount\":10}" },
        .{ .key = "o2", .action = .upsert, .cleaned_value = "{\"customer\":\"alice\",\"created_at\":\"2026-05-01T11:00:00Z\",\"amount\":20}" },
        .{ .key = "o3", .action = .upsert, .cleaned_value = "{\"customer\":\"bob\",\"created_at\":\"2026-05-02T09:00:00Z\",\"amount\":7}" },
    };
    try index.applyBatch(&store, .{ .documents = docs[0..] });

    index.recordObservedQueryShapeWithStore(&store, .{
        .kind = .metric,
        .aggregation_name = "amount_total",
        .metric = .{ .name = "amount_total", .op = .sum, .field = "amount" },
    }, "metric_no_materialization");
    index.recordObservedQueryShapeWithStore(&store, .{
        .kind = .terms,
        .aggregation_name = "customers",
        .bucket_field = "customer",
    }, "terms_unsupported");
    const term_child_queries = [_]algebraic_mod.ir.Query{
        .{
            .kind = .terms,
            .aggregation_name = "customer_amount_sum",
            .bucket_field = "customer",
            .metric = .{ .name = "customer_amount_sum", .op = .sum, .field = "amount" },
        },
        .{
            .kind = .terms,
            .aggregation_name = "customer_amount_stats",
            .bucket_field = "customer",
            .metric = .{ .name = "customer_amount_stats", .op = .avg, .field = "amount" },
        },
        .{
            .kind = .terms,
            .aggregation_name = "customer_amount_stats",
            .bucket_field = "customer",
            .metric = .{ .name = "customer_amount_stats", .op = .min, .field = "amount" },
        },
        .{
            .kind = .terms,
            .aggregation_name = "customer_amount_stats",
            .bucket_field = "customer",
            .metric = .{ .name = "customer_amount_stats", .op = .max, .field = "amount" },
        },
        .{
            .kind = .terms,
            .aggregation_name = "customer_amount_stats",
            .bucket_field = "customer",
            .metric = .{ .name = "customer_amount_stats", .op = .sumsquares, .field = "amount" },
        },
    };
    for (term_child_queries) |query| index.recordObservedQueryShapeWithStore(&store, query, "terms_child_unsupported");
    index.recordObservedQueryShapeWithStore(&store, .{
        .kind = .date_histogram,
        .aggregation_name = "orders_by_day",
        .time_field = "created",
        .time_bucket = "day",
    }, "date_histogram_unsupported");
    index.recordObservedQueryShapeWithStore(&store, .{
        .kind = .date_histogram,
        .aggregation_name = "day_amount_sum",
        .time_field = "created",
        .time_bucket = "day",
        .metric = .{ .name = "day_amount_sum", .op = .sum, .field = "amount" },
    }, "date_histogram_child_unsupported");
    const day_stats_queries = [_]algebraic_mod.ir.Query{
        .{
            .kind = .date_histogram,
            .aggregation_name = "day_amount_stats",
            .time_field = "created",
            .time_bucket = "day",
            .metric = .{ .name = "day_amount_stats", .op = .avg, .field = "amount" },
        },
        .{
            .kind = .date_histogram,
            .aggregation_name = "day_amount_stats",
            .time_field = "created",
            .time_bucket = "day",
            .metric = .{ .name = "day_amount_stats", .op = .min, .field = "amount" },
        },
        .{
            .kind = .date_histogram,
            .aggregation_name = "day_amount_stats",
            .time_field = "created",
            .time_bucket = "day",
            .metric = .{ .name = "day_amount_stats", .op = .max, .field = "amount" },
        },
        .{
            .kind = .date_histogram,
            .aggregation_name = "day_amount_stats",
            .time_field = "created",
            .time_bucket = "day",
            .metric = .{ .name = "day_amount_stats", .op = .sumsquares, .field = "amount" },
        },
    };
    for (day_stats_queries) |query| index.recordObservedQueryShapeWithStore(&store, query, "date_histogram_child_unsupported");

    try std.testing.expectEqual(@as(u64, 13), try index.evaluateAdaptiveCandidates(&store, 0));
    while (try index.runAdaptiveWork(&store, 0) != 0) {}

    const metric_recommendation = try algebraic_mod.adaptive.recommendationAlloc(alloc, .{
        .kind = .metric,
        .aggregation_name = "amount_total",
        .metric = .{ .name = "amount_total", .op = .sum, .field = "amount" },
    });
    defer alloc.free(metric_recommendation);
    const empty_axes = try algebraic_mod.token.canonicalTupleAlloc(alloc, &.{});
    defer alloc.free(empty_axes);
    var expression_raw = (try index.adaptiveMaterializedExpressionRawValueForRecommendationAlloc(&store, metric_recommendation, empty_axes, null)).?;
    defer expression_raw.deinit(index.alloc);
    try std.testing.expectEqualStrings("37", expression_raw.raw.?);

    const hits = try alloc.alloc(types.SearchHit, 0);
    defer alloc.free(hits);
    const result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 0,
    };
    const requests = [_]SearchAggregationRequest{
        .{ .name = "amount_total", .type = "sum", .field = "amount" },
        .{
            .name = "customers",
            .type = "terms",
            .field = "customer",
            .aggregations = &.{
                .{ .name = "customer_amount_sum", .type = "sum", .field = "amount" },
                .{ .name = "customer_amount_stats", .type = "stats", .field = "amount" },
            },
        },
        .{
            .name = "orders_by_day",
            .type = "date_histogram",
            .field = "created_at",
            .calendar_interval = "day",
            .aggregations = &.{
                .{ .name = "day_amount_sum", .type = "sum", .field = "amount" },
                .{ .name = "day_amount_stats", .type = "stats", .field = "amount" },
            },
        },
    };
    const aggregations = try computeSearchAggregations(alloc, &requests, result, .{
        .index_manager = &manager,
        .doc_store = &store,
        .algebraic_scope = .root,
        .algebraic_available = true,
    });
    defer deinitResults(alloc, aggregations);

    try std.testing.expectEqual(@as(usize, 3), aggregations.len);
    try std.testing.expectEqualStrings("37", aggregations[0].value_json.?);
    try std.testing.expectEqual(@as(usize, 2), aggregations[1].buckets.len);
    try std.testing.expectEqualStrings("\"alice\"", aggregations[1].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[1].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[1].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregations[1].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"bob\"", aggregations[1].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[1].buckets[1].count);
    try std.testing.expectEqualStrings("7", aggregations[1].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", aggregations[1].buckets[1].aggregations[1].value_json.?);
    try std.testing.expectEqual(@as(usize, 2), aggregations[2].buckets.len);
    try std.testing.expectEqualStrings("\"2026-05-01T00:00:00Z\"", aggregations[2].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), aggregations[2].buckets[0].count);
    try std.testing.expectEqualStrings("30", aggregations[2].buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15,\"min\":10,\"max\":20,\"sum_squares\":500,\"variance\":25,\"std_dev\":5}", aggregations[2].buckets[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("\"2026-05-02T00:00:00Z\"", aggregations[2].buckets[1].key_json);
    try std.testing.expectEqual(@as(i64, 1), aggregations[2].buckets[1].count);
    try std.testing.expectEqualStrings("7", aggregations[2].buckets[1].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("{\"count\":1,\"sum\":7,\"avg\":7,\"min\":7,\"max\":7,\"sum_squares\":49,\"variance\":0,\"std_dev\":0}", aggregations[2].buckets[1].aggregations[1].value_json.?);

    const status_value = index.status();
    try std.testing.expect(status_value.planner_algebraic_selected >= 3);
    try std.testing.expectEqual(@as(u64, 0), status_value.planner_fallback_count);
}

test "date interval aliases align with algebraic buckets" {
    try std.testing.expectEqual(@as(search_agg_mod.DateInterval, .hour), try parseDateInterval(.{ .name = "by_time", .type = "date_histogram", .field = "created_at", .calendar_interval = "60m" }));
    try std.testing.expectEqualStrings("hour", algebraicBucketName(.{ .name = "by_time", .type = "date_histogram", .field = "created_at", .calendar_interval = "60m" }).?);
    try std.testing.expectEqual(@as(search_agg_mod.DateInterval, .day), try parseDateInterval(.{ .name = "by_time", .type = "date_histogram", .field = "created_at", .calendar_interval = "24h" }));
    try std.testing.expectEqualStrings("day", algebraicBucketName(.{ .name = "by_time", .type = "date_histogram", .field = "created_at", .calendar_interval = "24h" }).?);
    try std.testing.expectEqual(@as(search_agg_mod.DateInterval, .month), try parseDateInterval(.{ .name = "by_time", .type = "date_histogram", .field = "created_at", .calendar_interval = "1M" }));
    try std.testing.expectEqualStrings("month", algebraicBucketName(.{ .name = "by_time", .type = "date_histogram", .field = "created_at", .calendar_interval = "1M" }).?);
}

fn accumulateNumericJsonValue(
    value: std.json.Value,
    sum: *f64,
    sum_squares: *f64,
    count: *i64,
    min_value: *f64,
    max_value: *f64,
) void {
    switch (value) {
        .array => |arr| for (arr.items) |item| {
            accumulateNumericJsonValue(item, sum, sum_squares, count, min_value, max_value);
        },
        else => if (jsonValueToF64(value)) |numeric| {
            sum.* += numeric;
            sum_squares.* += numeric * numeric;
            count.* += 1;
            if (numeric < min_value.*) min_value.* = numeric;
            if (numeric > max_value.*) max_value.* = numeric;
        },
    }
}

fn collectCardinalityValues(alloc: Allocator, seen: *std.StringHashMap(void), value: std.json.Value) !void {
    switch (value) {
        .array => |arr| {
            for (arr.items) |item| try collectCardinalityValues(alloc, seen, item);
        },
        else => {
            const key = try stringifyJsonValueCompact(alloc, value);
            errdefer alloc.free(key);
            const entry = try seen.getOrPut(key);
            if (entry.found_existing) {
                alloc.free(key);
            } else {
                entry.key_ptr.* = key;
                entry.value_ptr.* = {};
            }
        },
    }
}

fn appendTermAggregationValues(
    alloc: Allocator,
    counts: *std.StringHashMap(i64),
    grouped: *std.StringHashMap(std.ArrayListUnmanaged(types.SearchHit)),
    hit: types.SearchHit,
    value: std.json.Value,
    exclude_null: bool,
) !void {
    if (exclude_null and value == .null) return;
    switch (value) {
        .array => |arr| {
            for (arr.items) |item| try appendTermAggregationValues(alloc, counts, grouped, hit, item, exclude_null);
        },
        else => {
            const key = try jsonValueToTermKey(alloc, value);
            defer alloc.free(key);

            const count_entry = try counts.getOrPut(key);
            if (count_entry.found_existing) {
                count_entry.value_ptr.* += 1;
            } else {
                errdefer _ = counts.remove(key);
                count_entry.key_ptr.* = try alloc.dupe(u8, key);
                count_entry.value_ptr.* = 1;
            }

            const group_entry = try grouped.getOrPut(count_entry.key_ptr.*);
            if (!group_entry.found_existing) group_entry.value_ptr.* = .empty;
            try group_entry.value_ptr.append(alloc, hit);
        },
    }
}

fn compositeTermComponentsAlloc(alloc: Allocator, value: std.json.Value, exclude_null: bool) !CompositeTermComponents {
    var items = std.ArrayList([]u8).empty;
    errdefer {
        for (items.items) |item| alloc.free(item);
        items.deinit(alloc);
    }
    const values: []const std.json.Value = if (value == .array) value.array.items else &.{value};
    for (values) |item| {
        if (exclude_null and item == .null) continue;
        const encoded = try stringifyJsonValueCompact(alloc, item);
        errdefer alloc.free(encoded);
        try items.append(alloc, encoded);
    }
    return .{ .items = try items.toOwnedSlice(alloc) };
}

fn appendCompositeTermAggregationValues(
    alloc: Allocator,
    counts: *std.StringHashMap(i64),
    grouped: *std.StringHashMap(std.ArrayListUnmanaged(types.SearchHit)),
    hit: types.SearchHit,
    components: []const CompositeTermComponents,
) !void {
    const selected = try alloc.alloc([]const u8, components.len);
    defer alloc.free(selected);
    try appendCompositeTermAggregationValuesAt(alloc, counts, grouped, hit, components, selected, 0);
}

fn appendCompositeTermAggregationValuesAt(
    alloc: Allocator,
    counts: *std.StringHashMap(i64),
    grouped: *std.StringHashMap(std.ArrayListUnmanaged(types.SearchHit)),
    hit: types.SearchHit,
    components: []const CompositeTermComponents,
    selected: [][]const u8,
    field_idx: usize,
) !void {
    if (field_idx == components.len) {
        const key = try compositeTermKeyJsonAlloc(alloc, selected);
        defer alloc.free(key);

        const count_entry = try counts.getOrPut(key);
        if (count_entry.found_existing) {
            count_entry.value_ptr.* += 1;
        } else {
            errdefer _ = counts.remove(key);
            count_entry.key_ptr.* = try alloc.dupe(u8, key);
            count_entry.value_ptr.* = 1;
        }

        const group_entry = try grouped.getOrPut(count_entry.key_ptr.*);
        if (!group_entry.found_existing) group_entry.value_ptr.* = .empty;
        try group_entry.value_ptr.append(alloc, hit);
        return;
    }

    for (components[field_idx].items) |component| {
        selected[field_idx] = component;
        try appendCompositeTermAggregationValuesAt(alloc, counts, grouped, hit, components, selected, field_idx + 1);
    }
}

fn compositeTermKeyJsonAlloc(alloc: Allocator, components: []const []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '[');
    for (components, 0..) |component, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, component);
    }
    try out.append(alloc, ']');
    return try out.toOwnedSlice(alloc);
}

fn jsonValueToTermKey(alloc: Allocator, value: std.json.Value) ![]u8 {
    return switch (value) {
        .string => try alloc.dupe(u8, value.string),
        .bool => if (value.bool) try alloc.dupe(u8, "true") else try alloc.dupe(u8, "false"),
        .integer => try std.fmt.allocPrint(alloc, "{d}", .{value.integer}),
        .float => try std.fmt.allocPrint(alloc, "{d}", .{value.float}),
        .number_string => try alloc.dupe(u8, value.number_string),
        .null => try alloc.dupe(u8, "null"),
        else => try stringifyJsonValueCompact(alloc, value),
    };
}

fn stringifyJsonValueCompact(alloc: Allocator, value: std.json.Value) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
}

fn distanceToMeters(value: f64, unit: []const u8) !f64 {
    if (unit.len == 0 or std.mem.eql(u8, unit, "m") or std.mem.eql(u8, unit, "meter") or std.mem.eql(u8, unit, "meters")) return value;
    if (std.mem.eql(u8, unit, "km") or std.mem.eql(u8, unit, "kilometer") or std.mem.eql(u8, unit, "kilometers")) return value * 1000.0;
    if (std.mem.eql(u8, unit, "mi") or std.mem.eql(u8, unit, "mile") or std.mem.eql(u8, unit, "miles")) return value * 1609.344;
    if (std.mem.eql(u8, unit, "ft") or std.mem.eql(u8, unit, "foot") or std.mem.eql(u8, unit, "feet")) return value * 0.3048;
    return error.UnsupportedAggregation;
}

fn extractGeoPointFieldFromStoredJson(alloc: Allocator, raw_json: []const u8, field_path: []const u8) !?geo_mod.GeoPoint {
    var field = try storedFieldValue(alloc, raw_json, field_path) orelse return null;
    defer field.deinit();
    const value = field.value;
    return switch (value) {
        .object => |obj| blk: {
            const lat_value = obj.get("lat") orelse break :blk null;
            const lon_value = obj.get("lon") orelse break :blk null;
            const lat = jsonValueToF64(lat_value) orelse break :blk null;
            const lon = jsonValueToF64(lon_value) orelse break :blk null;
            break :blk .{ .lat = lat, .lon = lon };
        },
        else => null,
    };
}

fn jsonValueToF64(value: std.json.Value) ?f64 {
    return switch (value) {
        .integer => @floatFromInt(value.integer),
        .float => value.float,
        .number_string => std.fmt.parseFloat(f64, value.number_string) catch null,
        else => null,
    };
}

fn fillHistogramBucketKeys(alloc: Allocator, first_key: i64, last_key: i64) ![]i64 {
    if (last_key < first_key) return &.{};
    const len: usize = @intCast(last_key - first_key + 1);
    const keys = try alloc.alloc(i64, len);
    for (keys, 0..) |*slot, idx| {
        slot.* = first_key + @as(i64, @intCast(idx));
    }
    return keys;
}

fn fillDateHistogramBucketKeys(
    alloc: Allocator,
    first_key: i128,
    last_key: i128,
    interval: search_agg_mod.DateInterval,
) ![]i128 {
    if (last_key < first_key) return alloc.alloc(i128, 0);
    const dt = @import("../../datetime.zig");
    if (!dt.isSupportedDateTimeNs(first_key) or !dt.isSupportedDateTimeNs(last_key)) return error.InvalidAggregation;
    var keys: std.ArrayList(i128) = .empty;
    errdefer keys.deinit(alloc);

    if (interval == .fixed) {
        const every = interval.fixed.every_ns;
        if (every == 0) return error.InvalidAggregation;
        const span = std.math.sub(i128, last_key, first_key) catch return error.QueryCandidateBudgetExceeded;
        const steps = @divFloor(span, every);
        if (steps >= 10000) return error.QueryCandidateBudgetExceeded;
        try keys.ensureTotalCapacity(alloc, @intCast(steps + 1));
    }

    var current = first_key;
    while (current <= last_key) {
        if (keys.items.len >= 10000) return error.QueryCandidateBudgetExceeded;
        try keys.append(alloc, current);
        if (current == last_key) break;
        if (interval == .fixed) {
            const next = std.math.add(i128, current, interval.fixed.every_ns) catch return error.InvalidAggregation;
            if (next > last_key) break;
            current = next;
            continue;
        }
        const next = try nextDateHistogramBucketKey(current, interval);
        if (next <= current) break;
        current = next;
    }
    return keys.toOwnedSlice(alloc);
}

fn nextDateHistogramBucketKey(current: i128, interval: search_agg_mod.DateInterval) !i128 {
    return switch (interval) {
        .minute => current + 60 * std.time.ns_per_s,
        .hour => current + std.time.ns_per_hour,
        .day => current + std.time.ns_per_day,
        .week => current + 7 * std.time.ns_per_day,
        .month => try addCalendarMonths(current, 1),
        .year => try addCalendarYears(current, 1),
        .quarter => try addCalendarMonths(current, 3),
        .fixed => |spec| std.math.add(i128, current, spec.every_ns) catch return error.InvalidAggregation,
    };
}

fn addCalendarMonths(current: i128, delta_months: i64) !i128 {
    const total_seconds = @divFloor(current, std.time.ns_per_s);
    const days: i64 = @intCast(@divFloor(total_seconds, 86_400));
    const civil = civilFromDays(days);
    const month_index = (civil.year * 12 + (civil.month - 1)) + delta_months;
    var year = @divFloor(month_index, 12);
    var month = @mod(month_index, 12) + 1;
    if (month <= 0) {
        month += 12;
        year -= 1;
    }
    return civilDateToBucketNs(year, month, 1);
}

fn addCalendarYears(current: i128, delta_years: i64) !i128 {
    const total_seconds = @divFloor(current, std.time.ns_per_s);
    const days: i64 = @intCast(@divFloor(total_seconds, 86_400));
    const civil = civilFromDays(days);
    return civilDateToBucketNs(civil.year + delta_years, 1, 1);
}

fn civilDateToBucketNs(year: i64, month: i64, day: i64) !i128 {
    const days = daysFromCivil(year, month, day);
    if (year < 0 or year > 9999) return error.InvalidAggregation;
    return @as(i128, days) * std.time.ns_per_day;
}

fn extractNumericFieldFromStoredJson(alloc: Allocator, raw_json: []const u8, field_path: []const u8) !?f64 {
    var field = try storedFieldValue(alloc, raw_json, field_path) orelse return null;
    defer field.deinit();
    const value = field.value;
    return jsonValueToF64(value);
}

fn extractTimestampFieldFromStoredJson(alloc: Allocator, raw_json: []const u8, field_path: []const u8) !?i128 {
    var field = try storedFieldValue(alloc, raw_json, field_path) orelse return null;
    defer field.deinit();
    return timestampFromValue(field.value);
}

fn timestampFromValue(value: std.json.Value) ?i128 {
    return switch (value) {
        .integer => value.integer,
        .float => null,
        .number_string => std.fmt.parseInt(i128, value.number_string, 10) catch null,
        .string => @import("../../datetime.zig").parseDateTimeToSignedNs(value.string),
        else => null,
    };
}

fn parseDateInterval(request: SearchAggregationRequest) !search_agg_mod.DateInterval {
    return search_agg_mod.parseDateInterval(request.calendar_interval, request.fixed_interval, request.bucket_origin);
}

fn parseRfc3339ToSignedNs(text: []const u8) !?i128 {
    return @import("../../datetime.zig").parseRfc3339ToSignedNs(text);
}

fn daysFromCivil(year: i64, month: i64, day: i64) i64 {
    var y = year;
    y -= if (month <= 2) @as(i64, 1) else @as(i64, 0);
    const era = @divFloor(y, 400);
    const yoe = y - era * 400;
    const mp = month + (if (month > 2) @as(i64, -3) else @as(i64, 9));
    const doy = @divFloor(153 * mp + 2, 5) + day - 1;
    const doe = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
    return era * 146_097 + doe - 719_468;
}

const formatRfc3339Bucket = @import("../../datetime.zig").formatRfc3339Bucket;

const CivilDate = struct { year: i64, month: i64, day: i64 };

fn civilFromDays(days: i64) CivilDate {
    const z = days + 719_468;
    const era = @divFloor(z, 146_097);
    const doe = z - era * 146_097;
    const yoe = @divFloor(doe - @divFloor(doe, 1_460) + @divFloor(doe, 36_524) - @divFloor(doe, 146_096), 365);
    var y = yoe + era * 400;
    const doy = doe - (365 * yoe + @divFloor(yoe, 4) - @divFloor(yoe, 100));
    const mp = @divFloor(5 * doy + 2, 153);
    const d = doy - @divFloor(153 * mp + 2, 5) + 1;
    const m = mp + (if (mp < 10) @as(i64, 3) else @as(i64, -9));
    y += if (m <= 2) @as(i64, 1) else @as(i64, 0);
    return .{ .year = y, .month = m, .day = d };
}

/// One field of a stored document, decoded on its own. An on-demand lookup
/// skips every other member without decoding it, so a document's long text
/// costs a byte scan rather than a full parse and DOM build per aggregation.
const StoredField = struct {
    parsed: std.json.Parsed(std.json.Value),
    value: std.json.Value,

    fn deinit(self: *StoredField) void {
        self.parsed.deinit();
    }
};

/// Null when the document lacks the field or cannot be read, as a full
/// parse followed by `extractValueAtPath` would decide.
fn storedFieldValue(alloc: Allocator, stored: []const u8, field_path: []const u8) Allocator.Error!?StoredField {
    const raw = antfly_json.rawAtPath(stored, field_path, '.') catch return wholeStoredFieldValue(alloc, stored, field_path);
    const slice = raw orelse {
        // A non-object document answers `body` with itself.
        if (std.mem.eql(u8, field_path, "body")) return wholeStoredFieldValue(alloc, stored, field_path);
        return null;
    };
    const parsed = std.json.parseFromSlice(std.json.Value, alloc, slice, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    return .{ .parsed = parsed, .value = parsed.value };
}

test "stored field values match a full parse without decoding other members" {
    const a = std.testing.allocator;
    const cases = [_]struct { doc: []const u8, path: []const u8, want: ?[]const u8 }{
        .{ .doc = "{\"body\":\"long \\\"text\\\" {\",\"attrs\":{\"n\":3}}", .path = "attrs.n", .want = "3" },
        .{ .doc = "{\"tags\":[\"a\",\"b\"]}", .path = "tags", .want = "[\"a\",\"b\"]" },
        .{ .doc = "{\"tags\":[\"a\"]}", .path = "tags.a", .want = null },
        // Escaped keys take the full parse.
        .{ .doc = "{\"t\\u0061g\":\"red\"}", .path = "tag", .want = "\"red\"" },
        // A non-object document answers `body` with itself.
        .{ .doc = "\"plain\"", .path = "body", .want = "\"plain\"" },
        .{ .doc = "{\"a\":[1,", .path = "a", .want = null },
    };
    for (cases) |case| {
        var field = try storedFieldValue(a, case.doc, case.path) orelse {
            try std.testing.expect(case.want == null);
            continue;
        };
        defer field.deinit();
        const got = try std.json.Stringify.valueAlloc(a, field.value, .{});
        defer a.free(got);
        try std.testing.expectEqualStrings(case.want.?, got);
    }
}

/// Escaped keys and malformed documents take the full parse.
fn wholeStoredFieldValue(alloc: Allocator, stored: []const u8, field_path: []const u8) Allocator.Error!?StoredField {
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, stored, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    const value = extractValueAtPath(parsed.value, field_path) orelse {
        parsed.deinit();
        return null;
    };
    return .{ .parsed = parsed, .value = value };
}

const extractValueAtPath = contract.extractValueAtPath;

test "time series fixed buckets preserve offsets origin empty metrics and bounds" {
    const alloc = std.testing.allocator;
    const hits = [_]types.SearchHit{
        .{ .id = @constCast("a"), .score = 1, .stored_data = @constCast("{\"ts\":\"2026-11-06T13:01:00+01:00\",\"value\":10}") },
        .{ .id = @constCast("b"), .score = 1, .stored_data = @constCast("{\"ts\":\"2026-11-06T12:04:59.999999999Z\",\"value\":20}") },
        .{ .id = @constCast("c"), .score = 1, .stored_data = @constCast("{\"ts\":\"2026-11-06T12:10:00Z\",\"value\":30}") },
    };
    const request = SearchAggregationRequest{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "5m", .date_bounds_start = "2026-11-06T12:00:00Z", .date_bounds_end = "2026-11-06T12:20:00Z", .aggregations = &.{.{ .name = "average", .type = "avg", .field = "value" }} };
    var result = try computeSingleAggregation(alloc, request, &hits, .{}, false);
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 4), result.buckets.len);
    try std.testing.expectEqual(@as(i64, 2), result.buckets[0].count);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":30,\"avg\":15}", result.buckets[0].aggregations[0].value_json.?);
    try std.testing.expectEqual(@as(i64, 0), result.buckets[1].count);
    try std.testing.expectEqualStrings("{\"count\":0,\"sum\":0,\"avg\":0}", result.buckets[1].aggregations[0].value_json.?);
    var empty = try computeSingleAggregation(alloc, request, &.{}, .{}, false);
    defer empty.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 4), empty.buckets.len);
    var origin_request = request;
    origin_request.bucket_origin = "1970-01-01T00:02:00Z";
    origin_request.date_bounds_start = "";
    origin_request.date_bounds_end = "";
    var shifted = try computeSingleAggregation(alloc, origin_request, &hits, .{}, false);
    defer shifted.deinit(alloc);
    try std.testing.expectEqualStrings("\"2026-11-06T11:57:00Z\"", shifted.buckets[0].key_json);
    var invalid = request;
    invalid.calendar_interval = "day";
    try std.testing.expectError(error.InvalidAggregation, computeSingleAggregation(alloc, invalid, &hits, .{}, false));
    invalid = request;
    invalid.fixed_interval = "1ns";
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeSingleAggregation(alloc, invalid, &.{}, .{}, false));
}

/// One fused plan for time × series × metric. Count and metric states use the
/// same physical group layout; final ranking happens after all shards merge.
const TemporalShape = struct {
    request: SearchAggregationRequest,
    histogram: SearchAggregationRequest,
    fn groupCount(self: @This()) usize {
        if (std.mem.eql(u8, self.request.type, "date_histogram")) return 0;
        return if (self.request.fields.len > 0) self.request.fields.len else 1;
    }
    fn groupField(self: @This(), position: usize) []const u8 {
        return if (self.request.fields.len > 0) self.request.fields[position] else self.request.field;
    }
};

fn temporalShape(request: SearchAggregationRequest) ?TemporalShape {
    const histogram = contract.temporalHistogram(request) orelse return null;
    if (histogram.algebraic_join != null or algebraicBucketName(histogram) == null) return null;
    for (histogram.aggregations) |child| if (!isAlgebraicFoldMetricType(child.type)) return null;
    return .{ .request = request, .histogram = histogram };
}

const TemporalPredicateToken = struct {
    position: usize,
    token: []u8,
};

/// A physical state can feed several aliases (including COUNT aliases). Compile
/// this insertion-ordered dispatch once, rather than searching every logical
/// metric for every scanned/exported/folded cell. Keys borrow the pinned plan.
const TemporalMetricBindings = struct {
    const Binding = struct {
        law_id: algebraic_mod.law.Id,
        slots: std.ArrayListUnmanaged(usize) = .empty,
    };
    entries: std.StringArrayHashMapUnmanaged(Binding) = .empty,

    fn init(a: Allocator, count: algebraic_mod.planner.MetricPlan, children: []const algebraic_mod.planner.MetricPlan) !@This() {
        var result: @This() = .{};
        errdefer result.deinit(a);
        try result.append(a, count, 0);
        for (children, 0..) |child, i| try result.append(a, child, i + 1);
        return result;
    }

    fn append(self: *@This(), a: Allocator, metric: algebraic_mod.planner.MetricPlan, slot: usize) !void {
        const entry = try self.entries.getOrPut(a, metric.materialization.name);
        const law_id = algebraic_mod.law.fromOp(metric.op);
        if (!entry.found_existing) entry.value_ptr.* = .{ .law_id = law_id };
        if (entry.value_ptr.law_id != law_id) return error.InvalidAggregation;
        try entry.value_ptr.slots.append(a, slot);
    }

    fn deinit(self: *@This(), a: Allocator) void {
        for (self.entries.values()) |*entry| entry.slots.deinit(a);
        self.entries.deinit(a);
    }

    fn ownedNamesAlloc(self: *const @This(), a: Allocator) ![][]const u8 {
        const names = try a.alloc([]const u8, self.entries.count());
        var initialized: usize = 0;
        errdefer {
            for (names[0..initialized]) |name| a.free(name);
            a.free(names);
        }
        for (self.entries.keys(), names) |name, *owned| {
            owned.* = try a.dupe(u8, name);
            initialized += 1;
        }
        return names;
    }
};

const TemporalPlan = struct {
    shape: TemporalShape,
    plan: algebraic_mod.planner.PlanResult,
    predicate_tokens: []const TemporalPredicateToken,
    metric_bindings: TemporalMetricBindings,
    range: ?algebraic_mod.ir.TimeRange,
    fn deinit(self: *@This(), a: Allocator) void {
        self.metric_bindings.deinit(a);
        self.plan.deinit(a);
        for (self.predicate_tokens) |predicate| a.free(predicate.token);
        a.free(self.predicate_tokens);
    }
};

fn temporalPlanAlloc(a: Allocator, index: *const algebraic_mod.index.Index, request: SearchAggregationRequest, constraints: []const FixedConstraint) !?TemporalPlan {
    // A valid equality predicate need not be expressible in the materialized
    // field's scalar domain. Let the pinned scan evaluate it in that case.
    return compileTemporalPlanAlloc(a, index, request, constraints) catch |err| switch (err) {
        error.IncompatibleTemporalPredicate => null,
        else => return err,
    };
}

// The exact operator reads document paths. An algebraic field alias is
// valid for the index planner, but it cannot substitute for a document
// field with a different path. Check both directions before passing the
// configured name to materialization selection or pending-row correction.
fn temporalSourceField(index: *const algebraic_mod.index.Index, path: []const u8, class: algebraic_mod.index.FieldClass) ?algebraic_mod.index.FieldConfig {
    const field = index.fieldConfig(path, class) orelse return null;
    if (!std.mem.eql(u8, field.path, path)) return null;
    if (!std.mem.eql(u8, field.name, path)) {
        const canonical = index.fieldConfig(field.name, class) orelse return null;
        if (!std.mem.eql(u8, canonical.name, field.name)) return null;
    }
    return field;
}

fn compileTemporalPlanAlloc(a: Allocator, index: *const algebraic_mod.index.Index, request: SearchAggregationRequest, constraints: []const FixedConstraint) !?TemporalPlan {
    const shape = temporalShape(request) orelse return null;
    const time = temporalSourceField(index, shape.histogram.field, .time) orelse return null;
    var fixed = std.ArrayList(FixedConstraint).empty;
    defer {
        for (fixed.items) |constraint| {
            a.free(constraint.field);
            a.free(constraint.value);
        }
        fixed.deinit(a);
    }
    var range: ?algebraic_mod.ir.TimeRange = null;
    const interval = try parseDateInterval(shape.histogram);
    for (constraints) |constraint| {
        if (constraint.time_range) |bounds| {
            if (!std.mem.eql(u8, constraint.field, shape.histogram.field) or range != null) return null;
            if (try search_agg_mod.truncateSignedToInterval(bounds.start_ns, interval) != bounds.start_ns or try search_agg_mod.truncateSignedToInterval(bounds.end_ns, interval) != bounds.end_ns) return null;
            range = bounds;
        } else {
            const path = @import("query/predicate.zig").nativeFilterFieldAlloc(a, constraint.field) catch |err| switch (err) {
                error.InvalidArgument => return null,
                error.OutOfMemory => return error.OutOfMemory,
            };
            defer if (constraint.field[0] == '/') a.free(path);
            const group = temporalSourceField(index, path, .group) orelse return null;
            var decoded: ?[][]u8 = null;
            defer if (decoded) |parts| {
                for (parts) |part| a.free(part);
                a.free(parts);
            };
            const value = if (std.mem.startsWith(u8, constraint.field, "/")) blk: {
                decoded = algebraic_mod.token.decodeTupleAlloc(a, constraint.value) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return null,
                };
                const parts = decoded.?;
                if (parts.len != 2) return null;
                const kind = algebraic_mod.value.kindFromFieldType(group.type);
                const compatible = if (kind == .number or kind == .integer) std.mem.eql(u8, parts[0], "number") else if (kind == .boolean) std.mem.eql(u8, parts[0], "bool") else std.mem.eql(u8, parts[0], "string");
                if (!compatible) return null;
                break :blk parts[1];
            } else constraint.value;
            const field_copy = try a.dupe(u8, group.name);
            errdefer a.free(field_copy);
            const value_copy = try a.dupe(u8, value);
            errdefer a.free(value_copy);
            try fixed.append(a, .{ .field = field_copy, .value = value_copy });
        }
    }
    // A terms count includes documents without a timestamp unless a proven
    // time predicate excludes them. Do not substitute temporal counts otherwise.
    if (shape.groupCount() > 0 and range == null) return null;
    for (0..shape.groupCount()) |i| {
        const field = temporalSourceField(index, shape.groupField(i), .group) orelse return null;
        for (0..i) |j| {
            const prior = index.fieldConfig(shape.groupField(j), .group).?;
            if (std.mem.eql(u8, field.name, prior.name)) return null;
        }
    }
    const metrics = try algebraicChildMetricsAlloc(a, shape.histogram.aggregations);
    defer a.free(metrics);
    for (metrics) |metric| {
        if (metric.op != .count and temporalSourceField(index, metric.field, .measure) == null) return null;
    }
    var plan = try algebraic_mod.planner.planBucketQueryAlloc(a, index, .{
        .kind = .date_histogram,
        .aggregation_name = shape.histogram.name,
        .time_field = time.name,
        .time_bucket = algebraicBucketName(shape.histogram),
        .bucket_fields = if (shape.groupCount() > 0) request.fields else &.{},
        .bucket_field = if (shape.groupCount() > 0 and request.fields.len == 0) request.field else null,
        .require_group_coverage = true,
        .constraints = fixed.items,
        .child_metrics = metrics,
    });
    errdefer plan.deinit(a);
    const count = plan.count_metric orelse {
        plan.deinit(a);
        return null;
    };
    for (0..shape.groupCount()) |i| {
        const field = index.fieldConfig(shape.groupField(i), .group).?;
        if (fieldPosition(count.materialization.group_by, field.name) == null) {
            plan.deinit(a);
            return null;
        }
    }
    // Compile dimension predicates once, rather than canonicalizing tokens and
    // allocating for every maintained row during export and final folding.
    const predicates = try a.alloc(TemporalPredicateToken, fixed.items.len);
    var initialized: usize = 0;
    errdefer {
        for (predicates[0..initialized]) |predicate| a.free(predicate.token);
        a.free(predicates);
    }
    for (fixed.items, 0..) |constraint, i| {
        predicates[i] = .{
            .position = fieldPosition(count.materialization.group_by, constraint.field).?,
            .token = index.constraintTokenAlloc(a, constraint.field, constraint.value) catch |err| switch (err) {
                error.InvalidCharacter, error.Overflow, error.InvalidScalarToken => return error.IncompatibleTemporalPredicate,
                else => return err,
            },
        };
        initialized += 1;
    }
    const metric_bindings = try TemporalMetricBindings.init(a, count, plan.child_metrics);
    return .{ .shape = shape, .plan = plan, .predicate_tokens = predicates, .metric_bindings = metric_bindings, .range = range };
}

pub fn temporalMaterializationsAlloc(a: Allocator, index: *const algebraic_mod.index.Index, request: SearchAggregationRequest, constraints: []const FixedConstraint) !?[][]const u8 {
    var plan = (try temporalPlanAlloc(a, index, request, constraints)) orelse return null;
    defer plan.deinit(a);
    return try temporalNamesOwnedAlloc(a, plan);
}

fn temporalNamesOwnedAlloc(a: Allocator, plan: TemporalPlan) ![][]const u8 {
    return plan.metric_bindings.ownedNamesAlloc(a);
}

const TemporalGroup = struct {
    key_json: []u8,
    sort_key: []u8,
    count: i64 = 0,
    points: std.ArrayList(DateBucketAccum) = .empty,
    by_time: std.StringHashMapUnmanaged(usize) = .empty,
    fn deinit(self: *@This(), a: Allocator) void {
        a.free(self.key_json);
        a.free(self.sort_key);
        for (self.points.items) |*point| point.deinit(a);
        self.points.deinit(a);
        self.by_time.deinit(a);
    }
};

fn temporalTermKeyAlloc(a: Allocator, index: *const algebraic_mod.index.Index, encoded: []const u8) ![]const u8 {
    const scalar = try algebraic_mod.value.parseScalarAlloc(a, encoded);
    if (scalar.kind == .string or scalar.kind == .datetime) return scalar.canonical;
    defer algebraic_mod.value.deinitScalar(a, scalar);
    // Numeric and boolean tokens already render as unquoted term text.
    return try index.scalarTokenJsonAlloc(a, encoded);
}

const TemporalAxis = struct {
    bucket_start: []const u8,
    group: [][]u8,
};

/// The owner and final fold use the same proven predicate. Scratch allocations
/// never escape the current maintained row; output still contains full states.
fn selectTemporalAxisAlloc(a: Allocator, plan: TemporalPlan, canonical_axis: []const u8) !?TemporalAxis {
    const axis = try algebraic_mod.token.decodeTupleAlloc(a, canonical_axis);
    if (axis.len != 2) return error.InvalidAggregation;
    const at = (try parseRfc3339ToSignedNs(axis[0])) orelse return error.InvalidAggregation;
    if (plan.range) |range| if (at < range.start_ns or at >= range.end_ns) return null;
    const group = try algebraic_mod.token.decodeTupleAlloc(a, axis[1]);
    if (group.len != plan.plan.count_metric.?.materialization.group_by.len) return null;
    for (plan.predicate_tokens) |predicate| if (!std.mem.eql(u8, group[predicate.position], predicate.token)) return null;
    return .{ .bucket_start = axis[0], .group = group };
}

fn foldTemporalPartialsAlloc(a: Allocator, index: *algebraic_mod.index.Index, plan: TemporalPlan, rows: anytype, ctx: Context) !SearchAggregationResult {
    var local_fold_budget = algebraic_mod.index.TemporalScanBudget{ .control = ctx.control };
    const fold_budget = ctx.temporal_scan_budget orelse &local_fold_budget;
    const shape = plan.shape;
    const count_plan = plan.plan.count_metric.?;
    const children = plan.plan.child_metrics;
    // Borrow axis bytes from the input; hash lookups replace repeated scans of
    // the full partial set for every bucket and metric.
    var columns = std.StringHashMapUnmanaged([]?[]const u8).empty;
    defer {
        var it = columns.valueIterator();
        while (it.next()) |values| a.free(values.*);
        columns.deinit(a);
    }
    for (rows) |row| {
        try ctx.control.check();
        const binding = plan.metric_bindings.entries.get(row.metric) orelse continue;
        const cell = try columns.getOrPut(a, row.canonical_axis);
        if (!cell.found_existing) {
            cell.value_ptr.* = &.{};
            if (children.len >= fold_budget.remaining_fold_cells) return error.QueryCandidateBudgetExceeded;
            fold_budget.remaining_fold_cells -= children.len + 1;
            cell.value_ptr.* = try a.alloc(?[]const u8, children.len + 1);
            @memset(cell.value_ptr.*, null);
        }
        for (binding.slots.items) |slot| cell.value_ptr.*[slot] = row.value;
    }
    var groups = std.ArrayList(TemporalGroup).empty;
    defer {
        for (groups.items) |*group| group.deinit(a);
        groups.deinit(a);
    }
    var by_group = std.StringHashMapUnmanaged(usize).empty;
    defer {
        var it = by_group.keyIterator();
        while (it.next()) |key| a.free(key.*);
        by_group.deinit(a);
    }
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var it = columns.iterator();
    while (it.next()) |entry| {
        try ctx.control.check();
        _ = scratch.reset(.retain_capacity);
        const tmp = scratch.allocator();
        const values = entry.value_ptr.*;
        const raw_count = values[0] orelse continue;
        const count = try algebraic_mod.algebra.parseI64(raw_count);
        if (count <= 0) continue;
        const axis = (try selectTemporalAxisAlloc(tmp, plan, entry.key_ptr.*)) orelse continue;
        const decoded = axis.group;
        const projected = try tmp.alloc([]const u8, shape.groupCount());
        for (projected, 0..) |*value, i| value.* = decoded[fieldPosition(count_plan.materialization.group_by, index.fieldConfig(shape.groupField(i), .group).?.name).?];
        // Single-field terms group by public text, even when two physical
        // types spell the same term. Composite keys retain their JSON types.
        const scalar = projected.len == 1;
        const group_key = if (scalar) try temporalTermKeyAlloc(tmp, index, projected[0]) else try algebraic_mod.token.canonicalTupleAlloc(tmp, projected);
        const group_index = by_group.get(group_key) orelse blk: {
            const key_json = if (scalar) try std.json.Stringify.valueAlloc(a, group_key, .{}) else try compositeTermsKeyJsonAlloc(a, index, group_key);
            errdefer a.free(key_json);
            const sort_key = try a.dupe(u8, if (scalar) group_key else key_json);
            errdefer a.free(sort_key);
            const owned_key = try a.dupe(u8, group_key);
            errdefer a.free(owned_key);
            const position = groups.items.len;
            try groups.ensureUnusedCapacity(a, 1);
            try by_group.ensureUnusedCapacity(a, 1);
            groups.appendAssumeCapacity(.{ .key_json = key_json, .sort_key = sort_key });
            by_group.putAssumeCapacity(owned_key, position);
            break :blk position;
        };
        const group = &groups.items[group_index];
        group.count += count;
        const point_index = group.by_time.get(axis.bucket_start) orelse blk: {
            const key = try a.dupe(u8, axis.bucket_start);
            errdefer a.free(key);
            const folds = try a.alloc(AlgebraicMetricFold, children.len);
            errdefer a.free(folds);
            for (folds, children) |*fold, child| fold.* = .{ .op = child.op };
            const position = group.points.items.len;
            try group.points.ensureUnusedCapacity(a, 1);
            try group.by_time.ensureUnusedCapacity(a, 1);
            group.points.appendAssumeCapacity(.{ .bucket_start = key, .count = 0, .child_folds = folds });
            group.by_time.putAssumeCapacity(key, position);
            break :blk position;
        };
        const point = &group.points.items[point_index];
        point.count += count;
        for (point.child_folds, 0..) |*fold, i| if (values[i + 1]) |raw| try fold.addRaw(a, raw);
    }
    var kept_groups: usize = 0;
    for (groups.items) |group| if (group.count >= shape.request.min_doc_count) {
        kept_groups += 1;
    };
    if (shape.groupCount() > 0 and exceedsAlgebraicResultBucketLimit(index, kept_groups)) return error.AlgebraicResultBucketLimit;
    stable_sort.sort(TemporalGroup, groups.items, {}, struct {
        fn less(_: void, left: TemporalGroup, right: TemporalGroup) bool {
            if (left.count != right.count) return left.count > right.count;
            return std.mem.order(u8, left.sort_key, right.sort_key) == .lt;
        }
    }.less);
    const limit: usize = if (shape.groupCount() == 0) groups.items.len else @min(groups.items.len, if (shape.request.size > 0) @as(usize, @intCast(shape.request.size)) else groups.items.len);
    var output = std.ArrayList(SearchAggregationBucket).empty;
    errdefer {
        for (output.items) |*bucket| bucket.deinit(a);
        output.deinit(a);
    }
    var budget = contract.HistogramOutputBudget{};
    var controlled = ctx;
    if (controlled.histogram_output_budget == null) controlled.histogram_output_budget = &budget;
    for (groups.items[0..limit]) |*group| {
        if (group.count < shape.request.min_doc_count) continue;
        stable_sort.sort(DateBucketAccum, group.points.items, {}, struct {
            fn less(_: void, left: DateBucketAccum, right: DateBucketAccum) bool {
                return (@import("../../datetime.zig").parseRfc3339ToSignedNs(left.bucket_start).?) < (@import("../../datetime.zig").parseRfc3339ToSignedNs(right.bucket_start).?);
            }
        }.less);
        var reserved = false;
        var histogram_ctx = controlled;
        if (shape.groupCount() > 0 or histogram_ctx.histogram_budget_reserved == null) histogram_ctx.histogram_budget_reserved = &reserved;
        const present = try a.alloc(i128, group.points.items.len);
        defer a.free(present);
        var present_count: usize = 0;
        for (group.points.items) |point| {
            if (point.count < shape.histogram.min_doc_count) continue;
            present[present_count] = @import("../../datetime.zig").parseRfc3339ToSignedNs(point.bucket_start).?;
            present_count += 1;
        }
        const extent = try dateHistogramExtentKeysAlloc(a, shape.histogram, present[0..present_count], histogram_ctx);
        a.free(extent);
        var points = std.ArrayList(SearchAggregationBucket).empty;
        errdefer {
            for (points.items) |*point| point.deinit(a);
            points.deinit(a);
        }
        for (group.points.items) |point| {
            if (point.count < shape.histogram.min_doc_count) continue;
            const point_key = try std.json.Stringify.valueAlloc(a, point.bucket_start, .{});
            errdefer a.free(point_key);
            const nested = try algebraicNestedMetricFoldResults(a, shape.histogram.aggregations, point.child_folds);
            errdefer deinitResults(a, nested);
            try points.append(a, .{ .key_json = point_key, .count = point.count, .aggregations = nested });
        }
        var histogram: SearchAggregationResult = .{ .name = shape.histogram.name, .field = shape.histogram.field, .type = shape.histogram.type, .buckets = try points.toOwnedSlice(a) };
        errdefer histogram.deinit(a);
        try completeDateHistogram(a, shape.histogram, &histogram, histogram_ctx);
        if (exceedsAlgebraicResultBucketLimit(index, histogram.buckets.len)) return error.AlgebraicResultBucketLimit;
        if (shape.groupCount() == 0) {
            output.deinit(a);
            return histogram;
        }
        const child = try a.alloc(SearchAggregationResult, 1);
        errdefer a.free(child);
        child[0] = histogram;
        const output_key = try a.dupe(u8, group.key_json);
        errdefer a.free(output_key);
        try output.append(a, .{ .key_json = output_key, .count = group.count, .aggregations = child });
    }
    // An ungrouped empty range still needs its requested presentation extent.
    if (shape.groupCount() == 0) {
        var empty: SearchAggregationResult = .{ .name = shape.histogram.name, .field = shape.histogram.field, .type = shape.histogram.type };
        errdefer empty.deinit(a);
        try completeDateHistogram(a, shape.histogram, &empty, controlled);
        if (exceedsAlgebraicResultBucketLimit(index, empty.buckets.len)) return error.AlgebraicResultBucketLimit;
        output.deinit(a);
        return empty;
    }
    return .{ .name = shape.request.name, .field = shape.request.field, .type = shape.request.type, .buckets = try output.toOwnedSlice(a) };
}

pub fn temporalAggregationFromDistributedPartialsAlloc(a: Allocator, index: *algebraic_mod.index.Index, request: SearchAggregationRequest, constraints: []const FixedConstraint, merged: algebraic_mod.distributed.MergeSet, ctx: Context) !?SearchAggregationResult {
    var plan = (try temporalPlanAlloc(a, index, request, constraints)) orelse return null;
    defer plan.deinit(a);
    return foldTemporalPartialsAlloc(a, index, plan, merged.rows, ctx) catch |err| switch (err) {
        error.QueryCandidateBudgetExceeded => return null,
        else => return err,
    };
}

fn computeTemporalMaterializedAggregation(a: Allocator, index: *algebraic_mod.index.Index, store: *docstore_mod.DocStore, request: SearchAggregationRequest, constraints: []const FixedConstraint, ctx: Context) !?SearchAggregationResult {
    if (ctx.identity_read_generation != null and !ctx.temporal_materializations_exact) return null;
    var plan = (try temporalPlanAlloc(a, index, request, constraints)) orelse return null;
    defer plan.deinit(a);
    const names = try temporalNamesOwnedAlloc(a, plan);
    defer freeAlgebraicDistributedMaterializations(a, names);
    // The bounded scanner enforces configured and request-wide limits in one pass.
    var local_scan_budget = algebraic_mod.index.TemporalScanBudget{ .control = ctx.control };
    const scan_budget = ctx.temporal_scan_budget orelse &local_scan_budget;
    const materialized = ((if (ctx.statement_txn) |txn|
        index.scanMaterializedExpressionRowsBudgetedTxn(txn, names, scan_budget)
    else
        index.scanMaterializedExpressionRowsBounded(store, names, scan_budget)) catch |err| switch (err) {
        error.QueryCandidateBudgetExceeded => return null,
        else => return err,
    }) orelse return null;
    defer {
        for (materialized) |*row| row.deinit(index.alloc);
        if (materialized.len > 0) index.alloc.free(materialized);
    }
    if (materialized.len > 1_000_000 / @max(names.len, 1)) return error.QueryCandidateBudgetExceeded;
    const View = struct { canonical_axis: []const u8, metric: []const u8, value: []const u8 };
    var rows = std.ArrayList(View).empty;
    defer rows.deinit(a);
    for (materialized) |row| {
        try ctx.control.check();
        for (row.values, names) |value, name| if (value) |raw| {
            try rows.append(a, .{ .canonical_axis = row.group_key, .metric = name, .value = raw });
        };
    }
    var result = foldTemporalPartialsAlloc(a, index, plan, rows.items, ctx) catch |err| switch (err) {
        error.QueryCandidateBudgetExceeded, error.AlgebraicResultBucketLimit => return null,
        else => return err,
    };
    errdefer result.deinit(a);
    index.recordPlannerSelected(materialized.len, result.buckets.len);
    return result;
}

/// Attempt the entire temporal request before hydrating source rows. A decline
/// leaves the normal exact fallback untouched; never return a partial answer.
pub fn tryTemporalMaterializedAggregations(a: Allocator, requests: []const SearchAggregationRequest, ctx: Context) !?[]SearchAggregationResult {
    if (!ctx.temporal_materializations_exact or !ctx.algebraic_available or ctx.algebraic_scope != .root) return null;
    const manager = ctx.index_manager orelse return null;
    const store = ctx.doc_store orelse return null;
    const entry = resolveAlgebraicIndex(manager, ctx.algebraic_index_name) orelse return null;
    if (entry.index.hasErrors() or !entry.index.plannerLifecycleReady()) return null;
    try contract.validateTemporalRequests(requests);
    var output = std.ArrayList(SearchAggregationResult).empty;
    defer output.deinit(a);
    var moved = false;
    defer if (!moved) {
        for (output.items) |*item| item.deinit(a);
    };
    var budget = contract.HistogramOutputBudget{};
    var controlled = ctx;
    var local_txn: ?docstore_mod.DocStore.Txn = null;
    defer if (local_txn) |*txn| txn.abort();
    if (controlled.statement_txn == null) {
        local_txn = try store.beginReadTxn();
        controlled.statement_txn = &local_txn.?;
    }
    controlled.histogram_output_budget = &budget;
    var scan_budget = algebraic_mod.index.TemporalScanBudget{ .control = ctx.control };
    if (controlled.temporal_scan_budget == null) controlled.temporal_scan_budget = &scan_budget;
    for (requests) |request| {
        var result = (try computeTemporalMaterializedAggregation(a, entry.index, store, request, ctx.algebraic_constraints, controlled)) orelse return null;
        errdefer result.deinit(a);
        try output.append(a, result);
    }
    const result = try output.toOwnedSlice(a);
    moved = true;
    return result;
}

test "time series signed origins and request wide gap budget" {
    const a = std.testing.allocator;
    const hits = [_]types.SearchHit{.{ .id = @constCast("early"), .stored_data = @constCast("{\"ts\":\"1970-01-01T00:00:01Z\",\"v\":2}"), .score = 1 }};
    const request: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "5m", .bucket_origin = "1970-01-01T00:02:00Z", .date_bounds_start = "1970-01-01T00:00:00Z", .date_bounds_end = "1970-01-01T00:05:00Z", .aggregations = &.{.{ .name = "average", .type = "avg", .field = "v" }} };
    const result = try computeSearchAggregations(a, &.{request}, .{ .alloc = a, .hits = @constCast(&hits), .total_hits = 1 }, .{});
    defer deinitResults(a, result);
    try std.testing.expectEqual(@as(usize, 2), result[0].buckets.len);
    try std.testing.expectEqualStrings("\"1969-12-31T23:57:00Z\"", result[0].buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 1), result[0].buckets[0].count);
    try std.testing.expectError(error.Timeout, computeSearchAggregations(a, &.{request}, .{ .alloc = a, .hits = &.{}, .total_hits = 0 }, .{ .control = .{ .deadline_ns = 0 } }));
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, computeSearchAggregations(a, &.{request}, .{ .alloc = a, .hits = &.{}, .total_hits = 0 }, .{ .control = .{ .cancellation = types.CancellationToken.fromAtomic(&cancelled) } }));
    var invalid = request;
    invalid.aggregations = &.{request};
    try std.testing.expectError(error.InvalidAggregation, computeSearchAggregations(a, &.{invalid}, .{ .alloc = a, .hits = &.{}, .total_hits = 0 }, .{}));
    var budget = contract.HistogramOutputBudget{ .remaining_cells = 6 };
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeSearchAggregations(a, &.{ request, request }, .{ .alloc = a, .hits = &.{}, .total_hits = 0 }, .{ .histogram_output_budget = &budget }));
}

test "statement repair proves input coverage before choosing a named or ambiguous time layout" {
    const a = std.testing.allocator;
    const config =
        \\{"version":1,"table":"docs","group_fields":[{"name":"region","path":"region","type":"string"}],"time_fields":[{"name":"ts","path":"ts","type":"timestamp"}],"materializations":[{"name":"by_region","op":"count","time":"ts","group_by":["region"],"bucket":"hour"},{"name":"rows","op":"count","time":"ts","bucket":"hour"}]}
    ;
    var index = try algebraic_mod.index.Index.open(a, "hours", config);
    defer index.close();
    // A histogram's user-visible label cannot make it safe to omit records
    // which have a timestamp but no region.
    for ([_][]const u8{ "by_region", "alias", "rows" }) |name| {
        const request: SearchAggregationRequest = .{ .name = name, .type = "date_histogram", .field = "ts", .calendar_interval = "hour", .min_doc_count = 1 };
        const all = (try temporalMaterializationsAlloc(a, &index, request, &.{})) orelse return error.MissingTemporalPlan;
        defer freeAlgebraicDistributedMaterializations(a, all);
        try std.testing.expectEqual(1, all.len);
        try std.testing.expectEqualStrings("rows", all[0]);
        const west = (try temporalMaterializationsAlloc(a, &index, request, &.{.{ .field = "region", .value = "west" }})) orelse return error.MissingTemporalPlan;
        defer freeAlgebraicDistributedMaterializations(a, west);
        try std.testing.expectEqual(1, west.len);
        try std.testing.expectEqualStrings("by_region", west[0]);
    }
}

test "time series grouped materializations merge globally and reduce extra dimensions" {
    const a = std.testing.allocator;
    var left_backend = @import("../mem_backend.zig").Backend.init(a, .{});
    defer left_backend.close();
    var right_backend = @import("../mem_backend.zig").Backend.init(a, .{});
    defer right_backend.close();
    var left_store = try docstore_mod.DocStore.openRuntime(a, try left_backend.runtimeStore(a, .{}));
    defer left_store.close();
    var right_store = try docstore_mod.DocStore.openRuntime(a, try right_backend.runtimeStore(a, .{}));
    defer right_store.close();
    const config =
        \\{"version":1,"table":"readings","group_fields":[{"name":"device","path":"device","type":"string"},{"name":"region","path":"region","type":"string"}],"time_fields":[{"name":"ts","path":"ts","type":"timestamp"}],"measure_fields":[{"name":"v","path":"v","type":"number"}],"materializations":[{"name":"rows","op":"count","group_by":["device","region"],"time":"ts","bucket":"5m"},{"name":"average","op":"avg","measure":"v","group_by":["device","region"],"time":"ts","bucket":"5m"},{"name":"total","op":"sum","measure":"v","group_by":["device","region"],"time":"ts","bucket":"5m"}]}
    ;
    var left = try algebraic_mod.index.Index.open(a, "series", config);
    defer left.close();
    var right = try algebraic_mod.index.Index.open(a, "series", config);
    defer right.close();
    try left.applyBatch(&left_store, .{ .documents = &.{
        .{ .key = "a", .action = .upsert, .cleaned_value = "{\"device\":\"s1\",\"region\":\"west\",\"ts\":\"2026-11-06T12:01:00Z\",\"v\":10}" },
        .{ .key = "b", .action = .upsert, .cleaned_value = "{\"device\":\"s2\",\"region\":\"west\",\"ts\":\"2026-11-06T12:06:00Z\",\"v\":20}" },
        .{ .key = "b2", .action = .upsert, .cleaned_value = "{\"device\":\"s2\",\"region\":\"west\",\"ts\":\"2026-11-06T12:06:00Z\",\"v\":25}" },
        .{ .key = "history", .action = .upsert, .cleaned_value = "{\"device\":\"s1\",\"region\":\"west\",\"ts\":\"2026-11-06T11:55:00Z\",\"v\":999}" },
        .{ .key = "exclusive_end", .action = .upsert, .cleaned_value = "{\"device\":\"s1\",\"region\":\"west\",\"ts\":\"2026-11-06T12:15:00Z\",\"v\":999}" },
        .{ .key = "other_region", .action = .upsert, .cleaned_value = "{\"device\":\"s1\",\"region\":\"east\",\"ts\":\"2026-11-06T12:01:00Z\",\"v\":999}" },
    } });
    try right.applyBatch(&right_store, .{ .documents = &.{
        .{ .key = "c", .action = .upsert, .cleaned_value = "{\"device\":\"s1\",\"region\":\"west\",\"ts\":\"2026-11-06T12:01:00Z\",\"v\":30}" },
        .{ .key = "d", .action = .upsert, .cleaned_value = "{\"device\":\"s3\",\"region\":\"west\",\"ts\":\"2026-11-06T12:06:00Z\",\"v\":40}" },
        .{ .key = "e", .action = .upsert, .cleaned_value = "{\"device\":\"s3\",\"region\":\"west\",\"ts\":\"2026-11-06T12:11:00Z\",\"v\":100}" },
    } });
    const histogram: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "5m", .date_bounds_start = "2026-11-06T12:00:00Z", .date_bounds_end = "2026-11-06T12:15:00Z", .aggregations = &.{
        .{ .name = "average", .type = "avg", .field = "v" }, .{ .name = "total", .type = "sum", .field = "v" }, .{ .name = "duplicate_sum_alias", .type = "sum", .field = "v" },
    } };
    const request: SearchAggregationRequest = .{ .name = "series", .type = "terms", .field = "device", .fields = &.{"device"}, .exclude_null = true, .size = 1, .aggregations = &.{histogram} };
    const constraints = [_]FixedConstraint{ .{ .field = "ts", .value = "", .time_range = .{ .start_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(histogram.date_bounds_start).?, .end_ns = @import("../../datetime.zig").parseRfc3339ToSignedNs(histogram.date_bounds_end).? } }, .{ .field = "region", .value = "west" } };
    try std.testing.expectEqual(@as(?[][]const u8, null), try temporalMaterializationsAlloc(a, &left, request, constraints[0..1]));
    var duplicate_axes = request;
    duplicate_axes.fields = &.{ "device", "device" };
    try std.testing.expect((try temporalMaterializationsAlloc(a, &left, duplicate_axes, &constraints)) == null);
    const names = (try temporalMaterializationsAlloc(a, &left, request, &constraints)) orelse return error.MissingTemporalPlan;
    defer freeAlgebraicDistributedMaterializations(a, names);
    var timed_out = algebraic_mod.index.TemporalScanBudget{ .control = .{ .deadline_ns = 0 } };
    try std.testing.expectError(error.Timeout, left.scanMaterializedExpressionRowsBounded(&left_store, names, &timed_out));
    try std.testing.expectEqual(@as(usize, 1_000_000), timed_out.remaining_cells);
    left.parsed.value.max_planner_scan_rows = 5;
    var exact_budget = algebraic_mod.index.TemporalScanBudget{};
    const exact = (try left.scanMaterializedExpressionRowsBounded(&left_store, names, &exact_budget)).?;
    defer {
        for (exact) |*row| row.deinit(a);
        a.free(exact);
    }
    try std.testing.expectEqual(@as(usize, 5), exact.len);
    left.parsed.value.max_planner_scan_rows = 4;
    var capped_budget = algebraic_mod.index.TemporalScanBudget{};
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, left.scanMaterializedExpressionRowsBounded(&left_store, names, &capped_budget));
    try std.testing.expectEqual(@as(usize, 1_000_000 - 12), capped_budget.remaining_cells);
    left.parsed.value.max_planner_scan_rows = null;
    var no_cells = algebraic_mod.index.TemporalScanBudget{ .remaining_cells = 0 };
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, left.scanMaterializedExpressionRowsBounded(&left_store, names, &no_cells));
    try std.testing.expect((try computeTemporalMaterializedAggregation(a, &left, &left_store, request, &constraints, .{ .temporal_scan_budget = &no_cells })) == null);
    var no_bytes = algebraic_mod.index.TemporalScanBudget{ .remaining_bytes = 0 };
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, left.scanMaterializedExpressionRowsBounded(&left_store, names, &no_bytes));
    var few_columns = algebraic_mod.index.TemporalScanBudget{ .remaining_fold_cells = 1 };
    try std.testing.expect((try computeTemporalMaterializedAggregation(a, &left, &left_store, request, &constraints, .{ .temporal_scan_budget = &few_columns })) == null);
    var export_budget = algebraic_mod.index.TemporalScanBudget{};
    const lp = (try temporalPartialsAlloc(a, &left, &left_store, request, &constraints, .{ .temporal_scan_budget = &export_budget })) orelse return error.MissingTemporalResult;
    defer algebraic_mod.distributed.freePartials(a, @constCast(lp));
    const rp = (try temporalPartialsAlloc(a, &right, &right_store, request, &constraints, .{})) orelse return error.MissingTemporalResult;
    defer algebraic_mod.distributed.freePartials(a, @constCast(rp));
    // Five source axes are scanned, but only two matching axes cross the wire.
    // Pruning preserves all three physical metrics and the complete global rank.
    try std.testing.expectEqual(@as(usize, 1_000_000 - 15), export_budget.remaining_cells);
    try std.testing.expectEqual(@as(usize, 6), lp.len);
    try std.testing.expectEqual(@as(usize, 9), rp.len);
    var partials = std.ArrayList(algebraic_mod.distributed.Partial).empty;
    defer partials.deinit(a);
    try partials.appendSlice(a, lp);
    try partials.appendSlice(a, rp);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(a, partials.items);
    defer merged.deinit(a);
    var result = (try temporalAggregationFromDistributedPartialsAlloc(a, &left, request, &constraints, merged, .{})) orelse return error.MissingTemporalResult;
    defer result.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), result.buckets.len);
    try std.testing.expectEqualStrings("\"s1\"", result.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), result.buckets[0].count);
    const points = result.buckets[0].aggregations[0].buckets;
    try std.testing.expectEqual(@as(usize, 3), points.len);
    try std.testing.expectEqualStrings("{\"count\":2,\"sum\":40,\"avg\":20}", points[0].aggregations[0].value_json.?);
    try std.testing.expectEqualStrings("40", points[0].aggregations[1].value_json.?);
    try std.testing.expectEqualStrings("40", points[0].aggregations[2].value_json.?);
    var local = (try computeTemporalMaterializedAggregation(a, &left, &left_store, request, &constraints, .{})) orelse return error.MissingLocalTemporalResult;
    defer local.deinit(a);
    // s1 wins globally but is below each shard's local top-1. Applying a
    // per-shard series limit before merge would lose the correct winner.
    try std.testing.expectEqualStrings("\"s2\"", local.buckets[0].key_json);
    try std.testing.expectEqual(@as(i64, 2), local.buckets[0].count);
    var legacy_budget = contract.HistogramOutputBudget{ .remaining_cells = 0 };
    var legacy_histogram = request.aggregations[0];
    legacy_histogram.min_doc_count = 1;
    legacy_histogram.date_bounds_start = "";
    legacy_histogram.date_bounds_end = "";
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeAlgebraicDateHistogramFromVisibleDocFactsAlloc(a, &left, &left_store, legacy_histogram, "ts", try parseDateInterval(legacy_histogram), &.{}, legacy_histogram.aggregations, &.{}, null, .{ .histogram_output_budget = &legacy_budget }));
    const LegacyAllocation = struct {
        fn run(render_alloc: Allocator, index: *algebraic_mod.index.Index, store: *docstore_mod.DocStore, legacy_request: SearchAggregationRequest) !void {
            const children = try splitAggregationRequests(render_alloc, legacy_request.aggregations);
            defer children.deinit(render_alloc);
            var answer = (try computeAlgebraicDateHistogramFromVisibleDocFactsAlloc(render_alloc, index, store, legacy_request, "ts", try parseDateInterval(legacy_request), &.{}, children.primary, children.pipeline, null, .{})) orelse return error.TestUnexpectedResult;
            defer answer.deinit(render_alloc);
            if (children.pipeline.len > 0) try std.testing.expectEqual(@as(usize, 2), answer.buckets.len);
        }
    };
    // Debug allocator remap success can depend on address reuse. Disable resize
    // in the backing allocator so every fault-injection run has the same alloc
    // count, while retaining leak accounting and the full OOM sweep.
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), LegacyAllocation.run, .{ &left, &left_store, legacy_histogram });
    var legacy_filled = legacy_histogram;
    legacy_filled.min_doc_count = 0;
    legacy_filled.date_bounds_start = "2026-11-06T11:50:00Z";
    legacy_filled.date_bounds_end = "2026-11-06T12:20:00Z";
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), LegacyAllocation.run, .{ &left, &left_store, legacy_filled });
    const legacy_pipeline_children = [_]SearchAggregationRequest{
        legacy_histogram.aggregations[0],
        .{ .name = "selected", .type = "bucket_sort", .field = "", .bucket_path = "_count", .sort_order = "desc", .size = 2 },
        .{ .name = "change", .type = "derivative", .field = "", .bucket_path = "_count" },
    };
    var legacy_pipeline = legacy_histogram;
    legacy_pipeline.min_doc_count = 0;
    legacy_pipeline.aggregations = &legacy_pipeline_children;
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), LegacyAllocation.run, .{ &left, &left_store, legacy_pipeline });
    {
        // A commit between the local fold and owner export must not move
        // either operation beyond the caller's existing statement.
        var txn = try left_store.beginReadTxn();
        defer txn.abort();
        try left.applyBatch(&left_store, .{ .documents = &.{
            .{ .key = "new_axis", .action = .upsert, .cleaned_value = "{\"device\":\"s4\",\"region\":\"west\",\"ts\":\"2026-11-06T12:01:00Z\",\"v\":70}" },
        } });
        const pinned = (try temporalPartialsAlloc(a, &left, &left_store, request, &constraints, .{ .statement_txn = &txn })) orelse return error.MissingTemporalResult;
        defer algebraic_mod.distributed.freePartials(a, @constCast(pinned));
        const current = (try temporalPartialsAlloc(a, &left, &left_store, request, &constraints, .{})) orelse return error.MissingTemporalResult;
        defer algebraic_mod.distributed.freePartials(a, @constCast(current));
        try std.testing.expectEqual(lp.len, pinned.len);
        try std.testing.expectEqual(lp.len + 3, current.len);
    }
    const limited_config = try std.fmt.allocPrint(a, "{{\"max_result_buckets\":1,{s}", .{config[1..]});
    defer a.free(limited_config);
    var limited = try algebraic_mod.index.Index.open(a, "limited", limited_config);
    defer limited.close();
    try limited.applyBatch(&left_store, .{ .documents = &.{
        .{ .key = "limited-a", .action = .upsert, .cleaned_value = "{\"device\":\"s1\",\"region\":\"west\",\"ts\":\"2026-11-06T12:01:00Z\",\"v\":10}" },
        .{ .key = "limited-b", .action = .upsert, .cleaned_value = "{\"device\":\"s2\",\"region\":\"west\",\"ts\":\"2026-11-06T12:06:00Z\",\"v\":20}" },
    } });
    try std.testing.expect((try computeTemporalMaterializedAggregation(a, &limited, &left_store, request, &constraints, .{})) == null);
}

/// Export complete maintained states under the caller's read lease. The caller
/// supplies an arena, so borrowed names and result cells share its lifetime.
pub fn temporalPartialsAlloc(a: Allocator, index: *algebraic_mod.index.Index, store: *docstore_mod.DocStore, request: SearchAggregationRequest, constraints: []const FixedConstraint, ctx: Context) !?[]const algebraic_mod.distributed.Partial {
    var plan = (try temporalPlanAlloc(a, index, request, constraints)) orelse return null;
    defer plan.deinit(a);
    const names = try temporalNamesOwnedAlloc(a, plan);
    defer freeAlgebraicDistributedMaterializations(a, names);
    // The bounded scanner enforces configured and request-wide limits in one pass.
    var local_scan_budget = algebraic_mod.index.TemporalScanBudget{ .control = ctx.control };
    const scan_budget = ctx.temporal_scan_budget orelse &local_scan_budget;
    const rows = ((if (ctx.statement_txn) |txn|
        index.scanMaterializedExpressionRowsBudgetedTxn(txn, names, scan_budget)
    else
        index.scanMaterializedExpressionRowsBounded(store, names, scan_budget)) catch |err| switch (err) {
        error.QueryCandidateBudgetExceeded => return null,
        else => return err,
    }) orelse return null;
    defer {
        for (rows) |*row| row.deinit(index.alloc);
        if (rows.len > 0) index.alloc.free(rows);
    }
    if (rows.len > 1_000_000 / @max(names.len, 1)) return error.QueryCandidateBudgetExceeded;
    var partials = std.ArrayList(algebraic_mod.distributed.Partial).empty;
    errdefer {
        for (partials.items) |partial| {
            a.free(partial.canonical_axis);
            a.free(partial.metric);
            a.free(partial.value);
        }
        partials.deinit(a);
    }
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    for (rows) |row| {
        try ctx.control.check();
        _ = scratch.reset(.retain_capacity);
        // Scanned work remains charged even for rejected rows. Transfer and
        // coordinator retention include only states selected by the predicate.
        if (try selectTemporalAxisAlloc(scratch.allocator(), plan, row.group_key) == null) continue;
        for (row.values, names, plan.metric_bindings.entries.values()) |value, name, binding| if (value) |raw| {
            const axis = try a.dupe(u8, row.group_key);
            errdefer a.free(axis);
            const metric = try a.dupe(u8, name);
            errdefer a.free(metric);
            const state = try a.dupe(u8, raw);
            errdefer a.free(state);
            try partials.append(a, .{ .canonical_axis = axis, .metric = metric, .law_id = binding.law_id, .value = state });
        };
    }
    const base = try partials.toOwnedSlice(a);
    const changes = ctx.temporal_changes orelse return base;
    defer algebraic_mod.distributed.freePartials(a, base);
    if (names.len != 1) return null;
    const Selection = struct {
        plan: TemporalPlan,
        pub fn accept(self: @This(), tmp: Allocator, axis: []const u8) !bool {
            return try selectTemporalAxisAlloc(tmp, self.plan, axis) != null;
        }
    };
    return try index.temporalCountDeltaAlloc(a, ctx.statement_txn orelse return null, names[0], base, changes, scan_budget, Selection{ .plan = plan });
}

test {
    _ = @import("temporal_delta.zig");
}

test "time series histogram allocation and in-flight cancellation are failure atomic" {
    const Fixture = struct {
        const hits = [_]types.SearchHit{
            .{ .id = @constCast("a"), .stored_data = @constCast("{\"ts\":\"2026-11-06T12:00:00Z\",\"v\":1}") },
            .{ .id = @constCast("b"), .stored_data = @constCast("{\"ts\":\"2026-11-06T12:10:00Z\",\"v\":3}") },
        };
        const request: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "5m", .aggregations = &.{.{ .name = "average", .type = "avg", .field = "v" }} };
        fn run(alloc: Allocator) !void {
            const results = try computeSearchAggregations(alloc, &.{request}, .{ .alloc = alloc, .hits = @constCast(&hits), .total_hits = 2 }, .{});
            defer deinitResults(alloc, results);
            try std.testing.expectEqual(@as(usize, 3), results[0].buckets.len);
            try std.testing.expectEqual(@as(i64, 0), results[0].buckets[1].count);
            try std.testing.expectEqual(@as(usize, 1), results[0].buckets[1].aggregations.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
    const Counter = struct {
        left: usize,
        fn cancelled(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.left == 0) return true;
            self.left -= 1;
            return false;
        }
    };
    for (0..30) |stop| {
        var counter = Counter{ .left = stop };
        const a = std.testing.allocator;
        const result = computeSearchAggregations(a, &.{Fixture.request}, .{ .alloc = a, .hits = @constCast(&Fixture.hits), .total_hits = 2 }, .{ .control = .{ .cancellation = .{ .ptr = &counter, .is_cancelled_fn = Counter.cancelled } } }) catch |err| {
            try std.testing.expectEqual(error.Canceled, err);
            continue;
        };
        deinitResults(a, result);
    }
    var budget = contract.HistogramOutputBudget{ .remaining_cells = 5 };
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeSearchAggregations(std.testing.allocator, &.{Fixture.request}, .{ .alloc = std.testing.allocator, .hits = @constCast(&Fixture.hits), .total_hits = 2 }, .{ .histogram_output_budget = &budget }));
    try std.testing.expectEqual(@as(usize, 5), budget.remaining_cells);
    var pipeline = Fixture.request;
    pipeline.aggregations = &.{ Fixture.request.aggregations[0], .{ .name = "selected", .type = "bucket_sort", .field = "", .bucket_path = "_count", .sort_order = "desc", .size = 2 } };
    const selected = try computeSearchAggregations(std.testing.allocator, &.{pipeline}, .{ .alloc = std.testing.allocator, .hits = @constCast(&Fixture.hits), .total_hits = 2 }, .{});
    defer deinitResults(std.testing.allocator, selected);
    try std.testing.expectEqual(@as(usize, 2), selected[0].buckets.len);
    for (selected[0].buckets) |bucket| try std.testing.expectEqual(@as(i64, 1), bucket.count);
}

test "time series explicit null exclusion preserves ordinary terms defaults" {
    const a = std.testing.allocator;
    const hits = [_]types.SearchHit{
        .{ .id = @constCast("null"), .stored_data = @constCast("{\"device\":null,\"region\":\"west\"}"), .score = 1 },
        .{ .id = @constCast("array"), .stored_data = @constCast("{\"device\":[\"a\",null],\"region\":[null,\"west\"]}"), .score = 1 },
        .{ .id = @constCast("literal"), .stored_data = @constCast("{\"device\":\"null\",\"region\":\"west\"}"), .score = 1 },
        .{ .id = @constCast("missing"), .stored_data = @constCast("{\"region\":\"west\"}"), .score = 1 },
    };
    const input: types.SearchResult = .{ .alloc = a, .hits = @constCast(&hits), .total_hits = hits.len };
    var request: SearchAggregationRequest = .{ .name = "groups", .type = "terms", .field = "device" };
    const defaults = try computeSearchAggregations(a, &.{request}, input, .{});
    defer deinitResults(a, defaults);
    try std.testing.expectEqual(@as(i64, 3), defaults[0].buckets[0].count);
    request.exclude_null = true;
    const scalar = try computeSearchAggregations(a, &.{request}, input, .{});
    defer deinitResults(a, scalar);
    try std.testing.expectEqual(@as(usize, 2), scalar[0].buckets.len);
    for (scalar[0].buckets) |bucket| try std.testing.expectEqual(@as(i64, 1), bucket.count);
    request.fields = &.{ "device", "region" };
    const composite = try computeSearchAggregations(a, &.{request}, input, .{});
    defer deinitResults(a, composite);
    try std.testing.expectEqual(@as(usize, 2), composite[0].buckets.len);
    for (composite[0].buckets) |bucket| try std.testing.expectEqual(@as(i64, 1), bucket.count);
}

test "time series populated histogram output budget is shared across roots and groups" {
    const a = std.testing.allocator;
    var request: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "1m", .min_doc_count = 1, .aggregations = &.{.{ .name = "total", .type = "sum", .field = "v" }} };
    const hits = [_]types.SearchHit{
        .{ .id = @constCast("a"), .stored_data = @constCast("{\"ts\":\"2026-11-06T12:00:00Z\",\"v\":1,\"device\":\"a\"}"), .score = 1 },
        .{ .id = @constCast("b"), .stored_data = @constCast("{\"ts\":\"2026-11-06T12:01:00Z\",\"v\":2,\"device\":\"b\"}"), .score = 1 },
    };
    for ([_]i64{ 0, 1 }) |minimum| {
        request.min_doc_count = minimum;
        var budget = contract.HistogramOutputBudget{ .remaining_cells = 3 };
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeSearchAggregations(a, &.{request}, .{ .alloc = a, .hits = @constCast(&hits), .total_hits = 2 }, .{ .histogram_output_budget = &budget }));
        budget.remaining_cells = 6;
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeSearchAggregations(a, &.{ request, request }, .{ .alloc = a, .hits = @constCast(&hits), .total_hits = 2 }, .{ .histogram_output_budget = &budget }));
        budget.remaining_cells = 3;
        const grouped: SearchAggregationRequest = .{ .name = "series", .type = "terms", .field = "device", .aggregations = &.{request} };
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, computeSearchAggregations(a, &.{grouped}, .{ .alloc = a, .hits = @constCast(&hits), .total_hits = 2 }, .{ .histogram_output_budget = &budget }));
    }
}

test "time series numeric histogram extremes reject safely before extent allocation" {
    const a = std.testing.allocator;
    const hits = [_]types.SearchHit{
        .{ .id = @constCast("lo"), .stored_data = @constCast("{\"ts\":-170141183460469231731687303715884105728}") },
        .{ .id = @constCast("hi"), .stored_data = @constCast("{\"ts\":170141183460469231731687303715884105727}") },
    };
    for ([_]i64{ 0, 1 }) |minimum| {
        const request: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "1ns", .min_doc_count = minimum };
        try std.testing.expectError(error.InvalidAggregation, computeSearchAggregations(a, &.{request}, .{ .alloc = a, .hits = @constCast(&hits), .total_hits = 2 }, .{}));
    }
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    const interval: search_agg_mod.DateInterval = .{ .fixed = .{ .every_ns = 1 } };
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, fillDateHistogramBucketKeys(failing.allocator(), -5000, 5000, interval));
    try std.testing.expectError(error.InvalidAggregation, fillDateHistogramBucketKeys(failing.allocator(), std.math.minInt(i128), std.math.maxInt(i128), interval));
    const keys = try fillDateHistogramBucketKeys(a, -5000, 4999, interval);
    defer a.free(keys);
    try std.testing.expectEqual(@as(usize, 10000), keys.len);
    try std.testing.expectEqual(@as(i128, -5000), keys[0]);
    try std.testing.expectEqual(@as(i128, 4999), keys[keys.len - 1]);
}

test "time series numeric histogram calendar domain includes UTC endpoints" {
    const a = std.testing.allocator;
    const hits = [_]types.SearchHit{
        .{ .id = @constCast("lo"), .stored_data = @constCast("{\"ts\":-62167219200000000000}") },
        .{ .id = @constCast("hi"), .stored_data = @constCast("{\"ts\":253402300799999999999}") },
    };
    const request: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "1ns", .min_doc_count = 1 };
    const result = try computeSearchAggregations(a, &.{request}, .{ .alloc = a, .hits = @constCast(&hits), .total_hits = 2 }, .{});
    defer deinitResults(a, result);
    try std.testing.expectEqual(@as(usize, 2), result[0].buckets.len);
    try std.testing.expectEqualStrings("\"0000-01-01T00:00:00Z\"", result[0].buckets[0].key_json);
    try std.testing.expectEqualStrings("\"9999-12-31T23:59:59.999999999Z\"", result[0].buckets[1].key_json);
}

test "time series metric dispatch preserves aliases and allocation ownership" {
    const count: algebraic_mod.planner.MetricPlan = .{ .op = .count, .materialization = .{ .name = "rows", .op = "count" } };
    const sum: algebraic_mod.planner.MetricPlan = .{ .op = .sum, .materialization = .{ .name = "total", .op = "sum", .measure = "v" } };
    const Fixture = struct {
        fn run(a: Allocator, rows: algebraic_mod.planner.MetricPlan, total: algebraic_mod.planner.MetricPlan) !void {
            var bindings = try TemporalMetricBindings.init(a, rows, &.{ rows, total, total });
            defer bindings.deinit(a);
            try std.testing.expectEqual(@as(usize, 2), bindings.entries.count());
            try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, bindings.entries.get("rows").?.slots.items);
            try std.testing.expectEqualSlices(usize, &.{ 2, 3 }, bindings.entries.get("total").?.slots.items);
            try std.testing.expectEqual(algebraic_mod.law.Id.count, bindings.entries.get("rows").?.law_id);
            try std.testing.expectEqual(algebraic_mod.law.Id.sum, bindings.entries.get("total").?.law_id);
            const names = try bindings.ownedNamesAlloc(a);
            defer freeAlgebraicDistributedMaterializations(a, names);
            try std.testing.expectEqualStrings("rows", names[0]);
            try std.testing.expectEqualStrings("total", names[1]);
        }
    };
    var no_resize = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Fixture.run, .{ count, sum });
    var conflict = sum;
    conflict.materialization.name = "rows";
    try std.testing.expectError(error.InvalidAggregation, TemporalMetricBindings.init(std.testing.allocator, count, &.{conflict}));
}

test "time series partial export cleans cancellation and every allocation failure" {
    const a = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(a, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var index = try algebraic_mod.index.Index.open(a, "series",
        \\{"version":1,"table":"readings","time_fields":[{"name":"ts","path":"ts","type":"timestamp"}],"measure_fields":[{"name":"v","path":"v","type":"number"}],"materializations":[{"name":"rows","op":"count","time":"ts","bucket":"5m"},{"name":"total","op":"sum","measure":"v","time":"ts","bucket":"5m"}]}
    );
    defer index.close();
    try index.applyBatch(&store, .{ .documents = &.{
        .{ .key = "a", .action = .upsert, .cleaned_value = "{\"ts\":\"2026-11-06T12:01:00Z\",\"v\":10}" },
        .{ .key = "b", .action = .upsert, .cleaned_value = "{\"ts\":\"2026-11-06T12:06:00Z\",\"v\":20}" },
    } });
    const request: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "5m", .aggregations = &.{ .{ .name = "sum", .type = "sum", .field = "v" }, .{ .name = "alias", .type = "sum", .field = "v" } } };
    const Fixture = struct {
        fn run(alloc: Allocator, idx: *algebraic_mod.index.Index, db: *docstore_mod.DocStore, req: SearchAggregationRequest) !void {
            const partials = (try temporalPartialsAlloc(alloc, idx, db, req, &.{}, .{})) orelse return error.MissingTemporalResult;
            defer algebraic_mod.distributed.freePartials(alloc, @constCast(partials));
            try std.testing.expectEqual(@as(usize, 4), partials.len);
            for (partials) |partial| try std.testing.expectEqual(if (std.mem.eql(u8, partial.metric, "rows")) algebraic_mod.law.Id.count else .sum, partial.law_id);
        }
    };
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Fixture.run, .{ &index, &store, request });
    const Counter = struct {
        remaining: usize,
        fn cancelled(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.remaining == 0) return true;
            self.remaining -= 1;
            return false;
        }
    };
    var cancelled_count: usize = 0;
    var completed_count: usize = 0;
    for (0..32) |stop| {
        var counter = Counter{ .remaining = stop };
        const partials = (temporalPartialsAlloc(a, &index, &store, request, &.{}, .{ .control = .{ .cancellation = .{ .ptr = &counter, .is_cancelled_fn = Counter.cancelled } } }) catch |err| {
            try std.testing.expectEqual(error.Canceled, err);
            cancelled_count += 1;
            continue;
        }) orelse return error.MissingTemporalResult;
        algebraic_mod.distributed.freePartials(a, @constCast(partials));
        completed_count += 1;
    }
    try std.testing.expect(cancelled_count != 0 and completed_count != 0);
}

test "time series wide metric fold preserves bounded cells across measurement widths" {
    for ([_]usize{ 100, 1000, 10000 }) |width| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var index = try algebraic_mod.index.Index.open(a, "series",
            \\{"version":1,"table":"readings","time_fields":[{"name":"ts","path":"ts","type":"timestamp"}],"materializations":[{"name":"rows","op":"count","time":"ts","bucket":"5m"}]}
        );
        defer index.close();
        const children = try a.alloc(SearchAggregationRequest, width);
        const metrics = try a.alloc(algebraic_mod.planner.MetricPlan, width);
        for (children, metrics, 0..) |*child, *metric, i| {
            const name = try std.fmt.allocPrint(a, "metric_{d:0>5}", .{i});
            child.* = .{ .name = name, .type = "sum", .field = name };
            metric.* = .{ .op = .sum, .materialization = .{ .name = name, .op = "sum", .measure = name, .time = "ts", .bucket = "5m" } };
        }
        const request: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "5m", .min_doc_count = 1, .aggregations = children };
        const count: algebraic_mod.planner.MetricPlan = .{ .op = .count, .materialization = .{ .name = "rows", .op = "count", .time = "ts", .bucket = "5m" } };
        var plan: TemporalPlan = .{
            .shape = .{ .request = request, .histogram = request },
            .plan = .{ .kind = .exact_materialized, .count_metric = count, .child_metrics = metrics },
            .predicate_tokens = &.{},
            .metric_bindings = try TemporalMetricBindings.init(a, count, metrics),
            .range = null,
        };
        defer plan.deinit(a);

        const axis_count = 50000 / (width + 1);
        const rows = try a.alloc(algebraic_mod.distributed.Partial, axis_count * (width + 1));
        const empty = try algebraic_mod.token.canonicalTupleAlloc(a, &.{});
        const base = @import("../../datetime.zig").parseRfc3339ToSignedNs("2026-11-06T12:00:00Z").?;
        for (0..axis_count) |i| {
            const at = try @import("../../datetime.zig").formatDateTimeSignedNsAlloc(a, base + @as(i128, @intCast(i)) * 5 * std.time.ns_per_min);
            const axis = try algebraic_mod.token.canonicalTupleAlloc(a, &.{ at, empty });
            rows[i * (width + 1)] = .{ .canonical_axis = axis, .metric = "rows", .law_id = .count, .value = "1" };
            for (metrics, 0..) |metric, j| rows[i * (width + 1) + j + 1] = .{ .canonical_axis = axis, .metric = metric.materialization.name, .law_id = .sum, .value = "1" };
        }
        const clock = @import("antfly_platform").time;
        const started = clock.monotonicNs();
        var result = try foldTemporalPartialsAlloc(a, &index, plan, rows, .{});
        defer result.deinit(a);
        std.debug.print("TEMPORAL_FOLD width={d} axes={d} cells={d} elapsed_ms={d}\n", .{ width, axis_count, rows.len, (clock.monotonicNs() - started) / std.time.ns_per_ms });
        try std.testing.expectEqual(axis_count, result.buckets.len);
        for (result.buckets) |bucket| {
            try std.testing.expectEqual(@as(usize, width), bucket.aggregations.len);
            try std.testing.expectEqualStrings(children[width - 1].name, bucket.aggregations[width - 1].name);
            try std.testing.expectEqualStrings(bucket.aggregations[0].value_json.?, bucket.aggregations[width - 1].value_json.?);
        }
    }
}

test "time series pinned pending changes correct hourly partials without observing subsequent replay" {
    const a = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(a, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var index = try algebraic_mod.index.Index.open(a, "series",
        \\{"version":1,"table":"readings","time_fields":[{"name":"ts","path":"ts","type":"timestamp"}],"materializations":[{"name":"rows","op":"count","time":"ts","bucket":"hour"}]}
    );
    defer index.close();
    const early = "{\"ts\":\"2026-11-06T12:01:00Z\"}";
    const late = "{\"ts\":\"2026-11-06T13:02:00Z\"}";
    try index.applyBatch(&store, .{ .documents = &.{
        .{ .key = "a", .action = .upsert, .cleaned_value = early },
        .{ .key = "b", .action = .upsert, .cleaned_value = early },
    } });
    var txn = try store.beginReadTxn();
    defer txn.abort();
    try index.applyBatch(&store, .{ .documents = &.{
        .{ .key = "later", .action = .upsert, .cleaned_value = early },
    } });
    const req: SearchAggregationRequest = .{ .name = "points", .type = "date_histogram", .field = "ts", .fixed_interval = "1h" };
    const partials = (try temporalPartialsAlloc(a, &index, &store, req, &.{}, .{
        .statement_txn = &txn,
        .temporal_changes = &.{
            .{ .key = "a", .document = late },
            .{ .key = "b", .document = null },
            .{ .key = "c", .document = late, .allow_missing_base = true },
        },
    })) orelse return error.MissingTemporalResult;
    defer algebraic_mod.distributed.freePartials(a, @constCast(partials));
    try std.testing.expectEqual(1, partials.len);
    try std.testing.expectEqualStrings("2", partials[0].value);
    try std.testing.expect((try temporalPartialsAlloc(a, &index, &store, req, &.{}, .{
        .statement_txn = &txn,
        .temporal_changes = &.{.{ .key = "unknown", .document = null }},
    })) == null);
}

test "time series pinned pending grouped hourly counts match exact rows across region changes and replay" {
    const a = std.testing.allocator;
    var keys = std.heap.ArenaAllocator.init(a);
    defer keys.deinit();
    const tmp = keys.allocator();
    const primary = @import("../internal_keys.zig").documentKeyAlloc;
    var backend = @import("../mem_backend.zig").Backend.init(a, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var index = try algebraic_mod.index.Index.open(a, "series",
        \\{"version":1,"table":"readings",
        \\ "group_fields":[{"name":"region","path":"region","type":"string"},{"name":"device","path":"device","type":"string"}],
        \\ "time_fields":[{"name":"ts","path":"ts","type":"timestamp"}],
        \\ "materializations":[{"name":"rows","op":"count","group_by":["region","device"],"time":"ts","bucket":"hour"}]}
    );
    defer index.close();
    const a12 = "{\"region\":\"west\",\"device\":\"a\",\"ts\":\"2026-11-06T12:01:00Z\"}";
    const a13 = "{\"region\":\"west\",\"device\":\"a\",\"ts\":\"2026-11-06T13:02:00Z\"}";
    const b12 = "{\"region\":\"west\",\"device\":\"b\",\"ts\":\"2026-11-06T12:03:00Z\"}";
    const b13 = "{\"region\":\"west\",\"device\":\"b\",\"ts\":\"2026-11-06T13:04:00Z\"}";
    const east = "{\"region\":\"east\",\"device\":\"a\",\"ts\":\"2026-11-06T12:05:00Z\"}";
    const base = [_]derived_types.DerivedDocument{
        .{ .key = "keep", .cleaned_value = a12 },
        .{ .key = "move", .cleaned_value = a12 },
        .{ .key = "drop", .cleaned_value = a13 },
        .{ .key = "enter", .cleaned_value = east },
        .{ .key = "leave", .cleaned_value = a13 },
        .{ .key = "end", .cleaned_value = east },
    };
    for (base) |doc| try store.put(try primary(tmp, doc.key), doc.cleaned_value.?);
    try index.applyBatch(&store, .{ .documents = &base });
    const pending = [_]derived_types.DerivedDocument{
        .{ .key = "move", .cleaned_value = b13 },
        .{ .key = "enter", .cleaned_value = b13 },
        .{ .key = "leave", .cleaned_value = east },
        .{ .key = "end", .cleaned_value = "{\"region\":\"west\",\"device\":\"b\",\"ts\":\"2026-11-06T14:00:00Z\"}" },
        .{ .key = "insert", .cleaned_value = b12 },
    };
    for (pending) |doc| try store.put(try primary(tmp, doc.key), doc.cleaned_value.?);
    try store.delete(try primary(tmp, "drop"));
    var txn = try store.beginReadTxn();
    defer txn.abort();

    // Replay replaces the old facts. A later write also moves the only
    // remaining row for device a, so a fresh read would lose that group.
    try index.applyBatch(&store, .{ .documents = &pending, .deleted_keys = &.{"drop"} });
    try store.put(try primary(tmp, "keep"), b13);
    try index.applyBatch(&store, .{ .documents = &.{.{ .key = "keep", .cleaned_value = b13 }} });
    const request: SearchAggregationRequest = .{ .name = "devices", .type = "terms", .field = "device", .exclude_null = true, .aggregations = &.{
        .{ .name = "hours", .type = "date_histogram", .field = "ts", .fixed_interval = "1h", .min_doc_count = 1 },
    } };
    const dt = @import("../../datetime.zig");
    const constraints = [_]FixedConstraint{
        .{ .field = "region", .value = "west" },
        .{ .field = "ts", .value = "", .time_range = .{
            .start_ns = dt.parseRfc3339ToSignedNs("2026-11-06T12:00:00Z").?,
            .end_ns = dt.parseRfc3339ToSignedNs("2026-11-06T14:00:00Z").?,
        } },
    };
    var current = (try computeTemporalMaterializedAggregation(a, &index, &store, request, &constraints, .{})) orelse return error.MissingTemporalResult;
    defer current.deinit(a);
    try std.testing.expectEqual(1, current.buckets.len);
    try std.testing.expectEqualStrings("\"b\"", current.buckets[0].key_json);
    try std.testing.expectEqual(4, current.buckets[0].count);

    try std.testing.expectError(error.NotFound, txn.get(try primary(tmp, "drop")));
    var changes: [pending.len + 1]algebraic_mod.index.TemporalChange = undefined;
    changes[0] = .{ .key = "drop", .document = null };
    for (pending, changes[1..]) |doc, *change| change.* = .{
        .key = doc.key,
        .document = try txn.get(try primary(tmp, doc.key)),
        .allow_missing_base = std.mem.eql(u8, doc.key, "insert"),
    };
    const ctx = Context{ .statement_txn = &txn, .temporal_changes = &changes };
    const partials = (try temporalPartialsAlloc(a, &index, &store, request, &constraints, ctx)) orelse return error.MissingTemporalResult;
    defer algebraic_mod.distributed.freePartials(a, @constCast(partials));
    try std.testing.expectEqual(3, partials.len);
    var merged = try algebraic_mod.distributed.mergePartialsAlloc(a, partials);
    defer merged.deinit(a);
    var result = (try temporalAggregationFromDistributedPartialsAlloc(a, &index, request, &constraints, merged, ctx)) orelse return error.MissingTemporalResult;
    defer result.deinit(a);

    // Reduce the four matching primary rows independently of the index.
    const ids = [_][]const u8{ "keep", "move", "enter", "insert" };
    var hits: [ids.len]types.SearchHit = undefined;
    for (ids, &hits) |id, *hit| hit.* = .{ .id = @constCast(id), .stored_data = @constCast(try txn.get(try primary(tmp, id))) };
    var exact = try computeTermsAggregation(a, request, &hits, .{});
    defer exact.deinit(a);
    for ([_]SearchAggregationResult{ exact, result }) |got| {
        try std.testing.expectEqual(2, got.buckets.len);
        try std.testing.expectEqualStrings("\"b\"", got.buckets[0].key_json);
        try std.testing.expectEqual(3, got.buckets[0].count);
        const b_hours = got.buckets[0].aggregations[0].buckets;
        try std.testing.expectEqual(2, b_hours.len);
        try std.testing.expectEqualStrings("\"2026-11-06T12:00:00Z\"", b_hours[0].key_json);
        try std.testing.expectEqual(1, b_hours[0].count);
        try std.testing.expectEqualStrings("\"2026-11-06T13:00:00Z\"", b_hours[1].key_json);
        try std.testing.expectEqual(2, b_hours[1].count);
        try std.testing.expectEqualStrings("\"a\"", got.buckets[1].key_json);
        try std.testing.expectEqual(1, got.buckets[1].count);
        const a_hours = got.buckets[1].aggregations[0].buckets;
        try std.testing.expectEqual(1, a_hours.len);
        try std.testing.expectEqualStrings("\"2026-11-06T12:00:00Z\"", a_hours[0].key_json);
        try std.testing.expectEqual(1, a_hours[0].count);
    }

    // A fact published after the pin cannot prove absence at the base.
    for (&changes) |*change| change.allow_missing_base = false;
    try std.testing.expect((try temporalPartialsAlloc(a, &index, &store, request, &constraints, ctx)) == null);
}

test "time series pinned pending replacements rank scalar terms by text and preserve typed composite keys" {
    const a = std.testing.allocator;
    var backend = @import("../mem_backend.zig").Backend.init(a, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var index = try algebraic_mod.index.Index.open(a, "series",
        \\{"version":1,"table":"readings",
        \\ "group_fields":[{"name":"active","path":"active","type":"boolean"},{"name":"tier","path":"tier","type":"integer"},{"name":"device","path":"device","type":"string"}],
        \\ "time_fields":[{"name":"ts","path":"ts","type":"timestamp"}],
        \\ "materializations":[{"name":"rows","op":"count","group_by":["active","device","tier"],"time":"ts","bucket":"hour"}]}
    );
    defer index.close();
    const at = "{\"ts\":\"2026-11-06T12:01:00Z\",";
    const prefix = at ++ "\"active\":true,\"tier\":-3,\"device\":";
    const text = prefix ++ "\"-2\"}";
    const numeric = prefix ++ "-2}";
    const newline = prefix ++ "\"\\n\"}";
    const bang = prefix ++ "\"!\"}";
    try index.applyBatch(&store, .{ .documents = &.{
        .{ .key = "text", .cleaned_value = text },
        .{ .key = "move", .cleaned_value = prefix ++ "\"old\"}" },
        .{ .key = "newline", .cleaned_value = newline },
        .{ .key = "bang", .cleaned_value = bang },
        .{ .key = "other", .cleaned_value = at ++ "\"active\":true,\"tier\":3,\"device\":\"!\"}" },
        .{ .key = "off", .cleaned_value = at ++ "\"active\":false,\"tier\":-3,\"device\":\"!\"}" },
    } });
    var txn = try store.beginReadTxn();
    defer txn.abort();
    try index.applyBatch(&store, .{ .documents = &.{.{ .key = "move", .cleaned_value = numeric }} });
    const tier = try algebraic_mod.token.canonicalTupleAlloc(a, &.{ "number", "-3" });
    defer a.free(tier);
    const active = try algebraic_mod.token.canonicalTupleAlloc(a, &.{ "bool", "true" });
    defer a.free(active);
    const dt = @import("../../datetime.zig");
    const constraints = [_]FixedConstraint{
        .{ .field = "/tier", .value = tier },
        .{ .field = "/active", .value = active },
        .{ .field = "ts", .value = "", .time_range = .{
            .start_ns = dt.parseRfc3339ToSignedNs("2026-11-06T12:00:00Z").?,
            .end_ns = dt.parseRfc3339ToSignedNs("2026-11-06T13:00:00Z").?,
        } },
    };
    const hits = [_]types.SearchHit{
        .{ .id = @constCast("text"), .stored_data = @constCast(text) },
        .{ .id = @constCast("move"), .stored_data = @constCast(numeric) },
        .{ .id = @constCast("newline"), .stored_data = @constCast(newline) },
        .{ .id = @constCast("bang"), .stored_data = @constCast(bang) },
    };
    for ([_]bool{ false, true }) |composite| {
        const request = SearchAggregationRequest{
            .name = "devices",
            .type = "terms",
            .field = "device",
            .fields = if (composite) &.{ "device", "active" } else &.{},
            .size = if (composite) 4 else 2,
            .exclude_null = true,
            .aggregations = &.{.{ .name = "hours", .type = "date_histogram", .field = "ts", .fixed_interval = "1h", .min_doc_count = 1 }},
        };
        // Compile the boolean first so refusing an out-of-domain integer
        // also exercises cleanup of a partially prepared predicate list.
        for ([_][]const u8{ "-2.5", "9223372036854775808" }) |number| {
            const encoded = try algebraic_mod.token.canonicalTupleAlloc(a, &.{ "number", number });
            defer a.free(encoded);
            const unsupported = [_]FixedConstraint{ constraints[1], .{ .field = "/tier", .value = encoded }, constraints[2] };
            try std.testing.expect(try temporalMaterializationsAlloc(a, &index, request, &unsupported) == null);
        }
        var exact = try computeTermsAggregation(a, request, &hits, .{});
        defer exact.deinit(a);
        if (composite) {
            try std.testing.expectEqual(4, exact.buckets.len);
        } else {
            // The numeric replacement joins "-2" before ranking. A raw
            // newline sorts before ! even though its JSON escape sorts later.
            try std.testing.expectEqual(2, exact.buckets.len);
            try std.testing.expectEqualStrings("\"-2\"", exact.buckets[0].key_json);
            try std.testing.expectEqual(2, exact.buckets[0].count);
            try std.testing.expectEqualStrings("\"\\n\"", exact.buckets[1].key_json);
        }
        const partials = (try temporalPartialsAlloc(a, &index, &store, request, &constraints, .{
            .statement_txn = &txn,
            .temporal_changes = &.{.{ .key = "move", .document = numeric }},
        })) orelse return error.MissingTemporalResult;
        defer algebraic_mod.distributed.freePartials(a, @constCast(partials));
        try std.testing.expectEqual(4, partials.len);
        var merged = try algebraic_mod.distributed.mergePartialsAlloc(a, partials);
        defer merged.deinit(a);
        var corrected = (try temporalAggregationFromDistributedPartialsAlloc(a, &index, request, &constraints, merged, .{})) orelse return error.MissingTemporalResult;
        defer corrected.deinit(a);
        var replayed = (try computeTemporalMaterializedAggregation(a, &index, &store, request, &constraints, .{})) orelse return error.MissingTemporalResult;
        defer replayed.deinit(a);
        for ([_]SearchAggregationResult{ corrected, replayed }) |result| {
            try std.testing.expectEqual(exact.buckets.len, result.buckets.len);
            for (exact.buckets, result.buckets) |want, got| {
                try std.testing.expectEqualStrings(want.key_json, got.key_json);
                try std.testing.expectEqual(want.count, got.count);
                const hours = got.aggregations[0].buckets;
                try std.testing.expectEqual(1, hours.len);
                try std.testing.expectEqual(want.count, hours[0].count);
            }
        }
    }
}

test "time series projected numeric metrics preserve exact row order on partial projection fallback" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const filters = try @import("query/graph_exec.zig").PreparedPatternFilter.RowFilters.init(arena.allocator(), null, null);
    const requests = [_]SearchAggregationRequest{
        .{ .name = "total", .type = "sum", .field = "v" },
        .{ .name = "peak", .type = "max", .field = "other" },
        .{ .name = "mean", .type = "avg", .field = "v" },
    };
    var batch = (try NumericMetric.Batch.init(a, arena.allocator(), &requests, &filters)).?;
    defer batch.deinit();
    try std.testing.expectEqual(2, batch.columns.len);
    var expected: [requests.len]NumericMetric = @splat(.{});
    var actual = expected;
    const cases = [_][]const u8{
        "{\"v\":1e20}",
        "{\"v\":-1e20,\"other\":[1,[2,3]]}",
        "{\"v\":1,\"other\":4}",
        "{\"v\":2,\"v\":5}",
        "{\"v\":1,",
        "{\"\\u0076\":7,\"other\":null}",
    };
    for (0..140) |i| {
        const row = if (i < 128) "{\"v\":3.5,\"other\":2}" else cases[(i - 128) % cases.len];
        const temp = scratch.allocator();
        for (&expected, requests) |*metric, request| try metric.add(temp, request.field, row);
        const previous = batch.used;
        if (try batch.project(&filters, temp, "id", row)) |matched| {
            try std.testing.expect(matched);
        } else {
            try std.testing.expectEqual(previous, batch.used);
            NumericMetric.drain(&batch, &actual);
            for (&actual, requests) |*metric, request| try metric.add(temp, request.field, row);
        }
        _ = scratch.reset(.free_all);
        if (batch.used == NumericMetric.Batch.capacity) NumericMetric.drain(&batch, &actual);
    }
    NumericMetric.drain(&batch, &actual);
    try std.testing.expectEqualDeep(expected, actual);
}

test "time series projected numeric array declines before materializing a large DOM" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const filters = try @import("query/graph_exec.zig").PreparedPatternFilter.RowFilters.init(arena.allocator(), null, null);
    const requests = [_]SearchAggregationRequest{
        .{ .name = "scalar", .type = "sum", .field = "s" },
        .{ .name = "array", .type = "sum", .field = "v" },
    };
    var batch = (try NumericMetric.Batch.init(a, arena.allocator(), &requests, &filters)).?;
    defer batch.deinit();
    var storage: [16384]u8 = undefined;
    var doc: std.ArrayList(u8) = .empty;
    defer doc.deinit(a);
    try doc.appendSlice(a, "{\"s\":1,\"v\":[");
    for (0..4095) |_| try doc.appendSlice(a, "1,");
    try doc.appendSlice(a, "1]}");
    var metrics: [2]NumericMetric = @splat(.{});
    for (0..32) |_| {
        var row = std.heap.FixedBufferAllocator.init(&storage);
        try std.testing.expect(try batch.project(&filters, row.allocator(), "key", doc.items) == null);
        try std.testing.expectEqual(0, batch.used);
        for (&metrics, requests) |*metric, request| try metric.add(a, request.field, doc.items);
    }
    try std.testing.expectEqual(@as(f64, 32), metrics[0].sum);
    try std.testing.expectEqual(@as(f64, 32 * 4096), metrics[1].sum);
}
