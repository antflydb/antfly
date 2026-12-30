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

//! Storage-independent aggregation values shared by query control and the
//! compiled storage kernel. Physical aggregation execution lives in
//! `aggregations.zig`; keeping that implementation out of this module is the
//! source-level half of the archive boundary.

const std = @import("std");
const Allocator = std.mem.Allocator;
const algebraic_ir = @import("algebraic/ir.zig");
const background_text_stats = @import("background_text_stats.zig");
const distributed_stats_mod = @import("../../search/distributed_stats.zig");
const introducer_mod = @import("../../introducer.zig");

pub const max_aggregation_source_hits: usize = 100_000;
pub const max_significant_terms_candidates: usize = 4096;

pub fn extractValueAtPath(root: std.json.Value, field_path: []const u8) ?std.json.Value {
    if (root != .object and std.mem.eql(u8, field_path, "body")) return root;
    var current = root;
    var parts = std.mem.splitScalar(u8, field_path, '.');
    while (parts.next()) |part| {
        switch (current) {
            .object => |obj| current = obj.get(part) orelse return null,
            else => return null,
        }
    }
    return current;
}

const min_significant_terms_candidates: usize = 256;
const significant_terms_candidate_multiplier: usize = 8;

pub const NumericRangeRequest = struct {
    name: []const u8 = "",
    start: ?f64 = null,
    end: ?f64 = null,
};

pub const DateRangeRequest = struct {
    name: []const u8 = "",
    start: ?[]const u8 = null,
    end: ?[]const u8 = null,
};

pub const DistanceRangeRequest = struct {
    name: []const u8 = "",
    from: ?f64 = null,
    to: ?f64 = null,
};

pub const CardinalityMode = enum { auto, exact, approximate };

pub const SearchAggregationRequest = struct {
    /// Assigned by the reducer after parsing. Never derived from a display name.
    statement_background_slot: ?usize = null,
    name: []const u8,
    type: []const u8,
    field: []const u8,
    // Exact-vs-approximate selection for cardinality aggregations; ignored for
    // other types. `auto` keeps the existing behavior (sketch when it applies,
    // else exact).
    cardinality_mode: CardinalityMode = .auto,
    fields: []const []const u8 = &.{},
    exclude_null: bool = false,
    size: i64 = 0,
    interval: f64 = 0,
    calendar_interval: []const u8 = "",
    fixed_interval: []const u8 = "",
    bucket_origin: []const u8 = "",
    date_bounds_start: []const u8 = "",
    date_bounds_end: []const u8 = "",
    min_doc_count: i64 = 0,
    significance_algorithm: []const u8 = "",
    background_query: ?BackgroundQuery = null,
    bucket_path: []const u8 = "",
    sort_order: []const u8 = "",
    from: i64 = 0,
    window: i64 = 0,
    gap_policy: []const u8 = "",
    term_prefix: []const u8 = "",
    term_pattern: []const u8 = "",
    ranges: []const NumericRangeRequest = &.{},
    date_ranges: []const DateRangeRequest = &.{},
    distance_ranges: []const DistanceRangeRequest = &.{},
    center_lat: f64 = 0,
    center_lon: f64 = 0,
    distance_unit: []const u8 = "",
    geohash_precision: u8 = 0,
    algebraic_join: ?algebraic_ir.JoinRef = null,
    aggregations: []const SearchAggregationRequest = &.{},
};

pub const BackgroundQuery = union(enum) {
    match_all: void,
    match: struct {
        field: []const u8,
        text: []const u8,
    },
    term: struct {
        field: []const u8,
        term: []const u8,
    },
};

/// Terms are analyzed with the pinned schema. Results are positional.
pub const BackgroundCandidates = struct {
    field: []const u8,
    query: BackgroundQuery,
    terms: []const []const u8,
    pub fn validate(self: @This()) !void {
        if (self.field.len == 0) return error.InvalidAggregation;
        if (self.terms.len > max_significant_terms_candidates) return error.QueryCandidateBudgetExceeded;
        for (self.terms, 0..) |term, i| {
            if (term.len == 0 or (i > 0 and std.mem.order(u8, self.terms[i - 1], term) != .lt)) return error.InvalidAggregation;
        }
    }
};
pub const BackgroundCounts = struct { documents: u32, frequencies: []const u32 };

pub const SearchAggregationBucket = struct {
    key_json: []const u8,
    count: i64,
    score: ?f64 = null,
    bg_count: ?i64 = null,
    aggregations: []SearchAggregationResult = &.{},

    pub fn deinit(self: *SearchAggregationBucket, alloc: Allocator) void {
        alloc.free(self.key_json);
        for (self.aggregations) |*agg| agg.deinit(alloc);
        if (self.aggregations.len > 0) alloc.free(self.aggregations);
        self.* = undefined;
    }
};

pub const SearchAggregationResult = struct {
    name: []const u8,
    field: []const u8,
    type: []const u8,
    owns_labels: bool = false,
    value_json: ?[]const u8 = null,
    metadata_json: ?[]const u8 = null,
    buckets: []SearchAggregationBucket = &.{},

    pub fn deinit(self: *SearchAggregationResult, alloc: Allocator) void {
        if (self.owns_labels) {
            if (self.name.len > 0) alloc.free(self.name);
            if (self.field.len > 0) alloc.free(self.field);
            if (self.type.len > 0) alloc.free(self.type);
        }
        if (self.value_json) |value_json| alloc.free(value_json);
        if (self.metadata_json) |metadata_json| alloc.free(metadata_json);
        for (self.buckets) |*bucket| bucket.deinit(alloc);
        if (self.buckets.len > 0) alloc.free(self.buckets);
        self.* = undefined;
    }
};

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
        for (bucket.aggregations) |*child| try cloneSearchAggregationResultLabelsDeep(alloc, child);
    }
}

/// Control-side aggregation context. Physical consumers extend this contract
/// with live index-manager and document-store handles in `aggregations.zig`.
/// A row-only reduction can be completed entirely from the statement
/// domain. Joins and background statistics need additional pinned readers.
pub fn supportsStatementRows(requests: []const SearchAggregationRequest) bool {
    return supportsStatementDomain(requests, false);
}

pub fn supportsStatementDomain(requests: []const SearchAggregationRequest, text: bool) bool {
    for (requests) |item| {
        const significant = std.mem.eql(u8, item.type, "significant_terms");
        if (item.algebraic_join != null or (significant and !text) or (item.background_query != null and !significant) or
            !supportsStatementDomain(item.aggregations, text)) return false;
    }
    return true;
}

pub const Context = struct {
    control: @import("../../search/execution_control.zig").ExecutionControl = .{},
    text_analysis: ?*const introducer_mod.TextAnalysisConfig = null,
    distributed_text_stats: []const distributed_stats_mod.TextFieldStats = &.{},
    statement_background: bool = false,
    distributed_background_text_stats: []const DistributedBackgroundTextStats = &.{},
};

pub const FixedConstraint = algebraic_ir.Constraint;

/// The outer kernel ABI carries operation inputs and versioning. Only this
/// comparatively small context is JSON encoded; merged hit bodies cross as
/// one borrowed descriptor array and are never copied into an input document.
pub const ComputeContextWire = struct {
    text_analysis: ?introducer_mod.TextAnalysisConfig = null,
    distributed_text_stats: []const distributed_stats_mod.TextFieldStats = &.{},
    statement_background: bool = false,
    distributed_background_text_stats: []const DistributedBackgroundTextStats = &.{},
};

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

pub fn algebraicBucketName(request: SearchAggregationRequest) ?[]const u8 {
    if (request.bucket_origin.len > 0 or (request.calendar_interval.len > 0 and request.fixed_interval.len > 0)) return null;
    const cylinder = @import("algebraic/cylinder.zig");
    if (request.fixed_interval.len > 0) return cylinder.canonicalBucketName(request.fixed_interval);
    const interval = request.calendar_interval;
    if (std.mem.eql(u8, interval, "1m")) return "minute";
    if (std.mem.eql(u8, interval, "1h") or std.mem.eql(u8, interval, "60m")) return "hour";
    if (std.mem.eql(u8, interval, "1d") or std.mem.eql(u8, interval, "24h")) return "day";
    if (std.mem.eql(u8, interval, "1w")) return "week";
    if (std.mem.eql(u8, interval, "1M")) return "month";
    if (std.mem.eql(u8, interval, "1q")) return "quarter";
    if (std.mem.eql(u8, interval, "1y")) return "year";
    return cylinder.canonicalBucketName(interval);
}

pub fn significantTermsCandidateLimit(size: usize) !usize {
    if (size > max_significant_terms_candidates) return error.QueryCandidateBudgetExceeded;
    const scaled = std.math.mul(usize, size, significant_terms_candidate_multiplier) catch
        max_significant_terms_candidates;
    return @min(max_significant_terms_candidates, @max(min_significant_terms_candidates, scaled));
}

test "aggregation contract owns recursive result labels" {
    const alloc = std.testing.allocator;
    var children = try alloc.alloc(SearchAggregationResult, 1);
    children[0] = .{ .name = "child", .field = "amount", .type = "sum" };
    var buckets = try alloc.alloc(SearchAggregationBucket, 1);
    buckets[0] = .{ .key_json = try alloc.dupe(u8, "\"a\""), .count = 1, .aggregations = children };
    var result = SearchAggregationResult{ .name = "root", .field = "kind", .type = "terms", .buckets = buckets };
    try cloneSearchAggregationResultLabelsDeep(alloc, &result);
    try std.testing.expect(result.owns_labels);
    try std.testing.expect(result.buckets[0].aggregations[0].owns_labels);
    result.deinit(alloc);
}

test "aggregation contract preserves candidate budget identity" {
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, significantTermsCandidateLimit(max_significant_terms_candidates + 1));
}

/// Shared output work limit, independent of how many source documents exist.
pub const HistogramOutputBudget = struct {
    remaining_cells: usize = 100_000,
    pub fn charge(self: *@This(), buckets: usize, metrics: usize) !void {
        const width = std.math.add(usize, metrics, 1) catch return error.QueryCandidateBudgetExceeded;
        const cells = std.math.mul(usize, buckets, width) catch return error.QueryCandidateBudgetExceeded;
        if (cells > self.remaining_cells) return error.QueryCandidateBudgetExceeded;
        self.remaining_cells -= cells;
    }
};

/// Extract the one histogram that can be proved by a temporal plan.
/// The exact implementation uses field for scalars and fields for tuples.
pub fn temporalHistogram(request: SearchAggregationRequest) ?SearchAggregationRequest {
    if (std.mem.eql(u8, request.type, "date_histogram")) return request;
    if (!std.mem.eql(u8, request.type, "terms") or !request.exclude_null or request.aggregations.len != 1 or
        request.background_query != null or request.term_prefix.len != 0 or request.term_pattern.len != 0 or
        request.algebraic_join != null or (request.fields.len == 0 and request.field.len == 0) or
        (request.fields.len == 1 and !std.mem.eql(u8, request.fields[0], request.field))) return null;
    const child = request.aggregations[0];
    return if (std.mem.eql(u8, child.type, "date_histogram")) child else null;
}

/// Only an unclipped root histogram partitions all rows of a bounded time
/// predicate. Terms can omit missing groups, be paginated or use a top K.
pub fn needsTemporalMatchCount(requests: []const SearchAggregationRequest) bool {
    for (requests) |request| if (std.mem.eql(u8, request.type, "date_histogram")) return false;
    return requests.len != 0;
}

pub fn validateTemporalRequests(requests: []const SearchAggregationRequest) anyerror!void {
    for (requests) |request| {
        if (std.mem.eql(u8, request.type, "date_histogram")) {
            _ = try @import("../../search/aggregation.zig").parseDateInterval(request.calendar_interval, request.fixed_interval, request.bucket_origin);
            if (request.date_bounds_start.len != 0 or request.date_bounds_end.len != 0) {
                const dt = @import("../../datetime.zig");
                const first = dt.parseRfc3339ToSignedNs(request.date_bounds_start) orelse return error.InvalidAggregation;
                const last = dt.parseRfc3339ToSignedNs(request.date_bounds_end) orelse return error.InvalidAggregation;
                if (first >= last or request.min_doc_count != 0) return error.InvalidAggregation;
                // Only scalar primary metrics have a defined empty-bucket state.
                // In particular, bucket children would multiply synthetic rows.
                for (request.aggregations) |child| {
                    const scalar = std.mem.eql(u8, child.type, "count") or std.mem.eql(u8, child.type, "sum") or
                        std.mem.eql(u8, child.type, "avg") or std.mem.eql(u8, child.type, "min") or
                        std.mem.eql(u8, child.type, "max") or std.mem.eql(u8, child.type, "stats") or
                        std.mem.eql(u8, child.type, "sumsquares");
                    if (!scalar or child.aggregations.len != 0) return error.InvalidAggregation;
                }
            }
        }
        try validateTemporalRequests(request.aggregations);
    }
}

/// Temporal acceleration is attempted as one proven operation. Its stored-row
/// fallback must not enter an older planner without the same visibility proof.
pub fn containsDateHistogram(requests: []const SearchAggregationRequest) bool {
    for (requests) |request| {
        if (std.mem.eql(u8, request.type, "date_histogram") or containsDateHistogram(request.aggregations)) return true;
    }
    return false;
}

/// Legacy algebraic paths do not prove the explicit null exclusion policy.
pub fn containsNullExclusion(requests: []const SearchAggregationRequest) bool {
    for (requests) |request| if (request.exclude_null or containsNullExclusion(request.aggregations)) return true;
    return false;
}
