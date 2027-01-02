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
const types = @import("types.zig");
const search_results = @import("search_results.zig");

pub const CancellationToken = struct {
    ptr: *const anyopaque,
    is_cancelled_fn: *const fn (*const anyopaque) bool,

    pub fn fromAtomic(signal: *const std.atomic.Value(bool)) CancellationToken {
        return .{
            .ptr = signal,
            .is_cancelled_fn = struct {
                fn call(raw: *const anyopaque) bool {
                    const value: *const std.atomic.Value(bool) = @ptrCast(@alignCast(raw));
                    return value.load(.acquire);
                }
            }.call,
        };
    }

    pub fn fromCallback(
        ptr: ?*const anyopaque,
        is_cancelled_fn: ?*const fn (*const anyopaque) bool,
    ) ?CancellationToken {
        return .{
            .ptr = ptr orelse return null,
            .is_cancelled_fn = is_cancelled_fn orelse return null,
        };
    }

    pub fn isCancelled(self: CancellationToken) bool {
        return self.is_cancelled_fn(self.ptr);
    }
};

/// One scored posting in the flat centroid frontier. This lives in the shared
/// search types module so SearchScratch can own both the frontier and its merge
/// workspace without introducing an import cycle with spfresh_index.
pub const FlatCentroidProbe = struct {
    posting_id: u64,
    distance: f32,
    error_bound: f32,
    member_lower_bound: f32 = -std.math.inf(f32),
    bound_resolved: bool = false,
    suffix_member_lower_bound: f32 = -std.math.inf(f32),
    suffix_bounds_resolved: bool = false,
    /// Resolved using authenticated metadata before scan admission. The
    /// transaction's immutable generation lease owns these opaque pointers.
    native_scan_resolved: bool = false,
    /// The current query already checked this mapping for refill advice.
    /// This hint is never a substitute for verification or a retained lease.
    refill_checked: bool = false,
    shared_hint: if (@import("builtin").is_test) bool else void = if (@import("builtin").is_test) false else {},
    adjacent_span: @import("mapped_checksum_read.zig").AdjacentSpan = .{},
    native_scan_handle: ?NativeLeafScanHandle = null,
};

pub const NativeLeafScanHandle = struct {
    generation: *const anyopaque,
    directory: *anyopaque,
    entry_index: usize,
};

pub const SearchResult = search_results.SearchResult;
pub const SearchResults = search_results.SearchResults;

/// Borrowed request-local predicate over native metadata keys. Evaluated before
/// candidate heap admission, so selective filters do not discard an unfiltered top-k.
pub const KeyPredicate = struct {
    ptr: *anyopaque,
    allows: *const fn (*anyopaque, []const u8) anyerror!bool,
    /// Bounded synchronous candidate tiles. All key bytes remain borrowed until
    /// return; implementations must initialize every output or return an error.
    allows_many: ?*const fn (*anyopaque, []const []const u8, []bool) anyerror!void = null,
    pub fn allowsMany(self: @This(), keys: []const []const u8, output: []bool) !void {
        if (keys.len != output.len) return error.InvalidSearchFilter;
        if (self.allows_many) |many| return many(self.ptr, keys, output);
        for (keys, output) |key, *result| result.* = try self.allows(self.ptr, key);
    }
};
/// Reads owned source bytes from the generation pinned by the query.
pub const SourceRead = struct {
    ptr: *anyopaque,
    get_owned: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror![]u8,
    /// Each output belongs to alloc; implementation releases batch read pins.
    get_many_sorted_owned: ?*const fn (*anyopaque, std.mem.Allocator, []const []const u8, []?[]u8) anyerror!void = null,

    pub fn getManySortedOwned(self: SourceRead, alloc: std.mem.Allocator, keys: []const []const u8, values: []?[]u8) !void {
        if (keys.len != values.len) return error.InvalidArgument;
        @memset(values, null);
        errdefer for (values) |*value| {
            if (value.*) |bytes| alloc.free(bytes);
            value.* = null;
        };
        if (self.get_many_sorted_owned) |read| return read(self.ptr, alloc, keys, values);
        for (keys, values) |key, *value| value.* = self.get_owned(self.ptr, alloc, key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
    }
};

/// Releases query publication fences only after the scorer owns its inputs.
pub const ExternalWork = struct {
    read: ?SourceRead = null,
    reembed_elapsed_ns: ?*u64 = null,
    ptr: *anyopaque,
    before_inference: *const fn (*anyopaque) anyerror!void,
    after_inference: *const fn (*anyopaque) void,
    validate: *const fn (*anyopaque) anyerror!void,
    enter: *const fn (*anyopaque) anyerror!void,
    leave: *const fn (*anyopaque) void,
};

pub const SearchRequest = struct {
    external_work: ?ExternalWork = null,
    key_predicate: ?KeyPredicate = null,
    query: []const f32,
    k: usize,
    rerank_k: ?usize = null,
    /// Complete estimated scores in the ranked prefix returned to the caller.
    /// Candidate admission and the explicit never-rerank policy are unchanged.
    exact_result_scores: bool = false,
    /// Internal ANN experiment. Changes the order in which statistical
    /// bounds are tested, so it must never affect exhaustive requests.
    adaptive_rerank: bool = false,
    /// Normalized public search effort. The storage layer may still provide a
    /// tuned search_width, but HBC owns topology-sensitive semantics such as
    /// effort 1.0 exhausting the published search snapshot.
    search_effort: ?f32 = null,
    search_width: ?u32 = null,
    epsilon: ?f32 = null,
    // Multiplier on k for how many approximate candidates are retained for
    // exact reranking. Defaults to the epsilon-derived legacy factor.
    rerank_factor: ?usize = null,
    load_metadata: bool = true,
    filter_prefix: []const u8 = "",
    distance_over: ?f32 = null,
    distance_under: ?f32 = null,
    filter_ids: []const u64 = &.{},
    exclude_ids: []const u64 = &.{},
    /// Borrowed request-lifecycle signal. Search loops poll this at bounded
    /// intervals so a disconnected caller does not retain query capacity.
    cancellation: ?CancellationToken = null,
    /// Absolute monotonic deadline for storage and provider work.
    deadline_ns: ?u64 = null,
};

pub fn normalizedSearchEffort(req: SearchRequest) ?f32 {
    const effort = req.search_effort orelse return null;
    if (std.math.isNan(effort)) return null;
    return std.math.clamp(effort, 0, 1);
}

/// Controls whether search may tolerate a partially readable index snapshot.
/// Approximate requests preserve availability by skipping missing artifacts;
/// full-effort requests must either cover the published snapshot or fail.
pub const CoveragePolicy = enum {
    best_effort,
    complete_snapshot,
};

pub fn coveragePolicy(req: SearchRequest) CoveragePolicy {
    return if ((normalizedSearchEffort(req) orelse return .best_effort) >= 1)
        .complete_snapshot
    else
        .best_effort;
}

pub fn requiresExhaustiveCoverage(req: SearchRequest) bool {
    return coveragePolicy(req) == .complete_snapshot;
}

pub fn checkCancelled(req: SearchRequest) !void {
    if (req.cancellation) |cancellation| {
        if (cancellation.isCancelled()) return error.Cancelled;
    }
}

pub const NativeLeafMiss = enum { overlay, wal, delta, no_directory, no_row, ineligible, invalid };
pub const NativeLeafMissCounts = std.EnumArray(NativeLeafMiss, u64);

pub const SearchProfile = struct {
    /// Deterministic float16 screening performed by complete-snapshot search.
    exact_projection_vectors_scored: u64 = 0,
    exact_vectors_pruned_by_bound: u64 = 0,
    total_ns: u64 = 0,
    setup_ns: u64 = 0,
    runtime_txn_ns: u64 = 0,
    admission_wait_ns: u64 = 0,
    scan_admission_wait_ns: u64 = 0,
    scan_bandwidth_queue_ns: u64 = 0,
    rerank_admission_wait_ns: u64 = 0,
    admission_estimated_scan_bytes: u64 = 0,
    admission_selected_scan_bytes: u64 = 0,
    admission_peak_reserved_bytes: u64 = 0,
    admission_reservations: u64 = 0,
    timed_scan_yields: u64 = 0,
    admission_fallback_leaves: u64 = 0,
    leaf_scan_bytes: u64 = 0,
    native_leaf_lookup_ns: u64 = 0,
    projection_completion_ns: u64 = 0,
    scratch_acquire_ns: u64 = 0,
    root_load_ns: u64 = 0,
    node_cache_lookup_ns: u64 = 0,
    node_cache_miss_ns: u64 = 0,
    node_cache_misses: u64 = 0,
    quantized_cache_lookup_ns: u64 = 0,
    quantized_cache_miss_ns: u64 = 0,
    quantized_cache_misses: u64 = 0,
    child_expand_ns: u64 = 0,
    leaf_score_ns: u64 = 0,
    rerank_ns: u64 = 0,
    rerank_prepare_ns: u64 = 0,
    rerank_select_positions_ns: u64 = 0,
    rerank_vector_load_ns: u64 = 0,
    rerank_prefetch_ns: u64 = 0,
    rerank_metadata_lookup_ns: u64 = 0,
    /// Vector-to-document metadata rows requested after decoded-cache probing.
    /// Warm decoded vectors must not contribute to this count.
    rerank_metadata_vectors_loaded: u64 = 0,
    rerank_artifact_key_ns: u64 = 0,
    rerank_artifact_read_ns: u64 = 0,
    // Logical requests after cache probes. Native misses can also appear
    // in the primary count. These are not physical device operations.
    rerank_native_attempts: u64 = 0,
    rerank_native_ns: u64 = 0,
    rerank_primary_keys: u64 = 0,
    rerank_primary_ns: u64 = 0,
    rerank_primary_sequence_mismatch: u64 = 0,
    rerank_primary_no_sequence: u64 = 0,
    rerank_artifact_decode_ns: u64 = 0,
    rerank_artifact_distance_ns: u64 = 0,
    rerank_lsm_cache_hits: u64 = 0,
    rerank_lsm_cache_misses: u64 = 0,
    /// Candidate or exact-completion scores served directly from the
    /// table-level immutable vector block generation.
    rerank_vector_block_hits: u64 = 0,
    /// Physical compact-plane reads. The bounded pass retains the validated
    /// generation-leased view so exact completion does not read it twice.
    rerank_vector_projection_reads: u64 = 0,
    rerank_vector_projection_borrows: u64 = 0,
    rerank_vector_projection_bytes: u64 = 0,
    /// Physical lossless-residual reads, which must track authoritative
    /// completions rather than the wider bounded candidate shell.
    rerank_vector_residual_reads: u64 = 0,
    rerank_vector_residual_bytes: u64 = 0,
    /// Actual kernel read calls/bytes after optional range coalescing. Mmap
    /// views report zero because their page faults are not explicit reads.
    rerank_vector_physical_reads: u64 = 0,
    rerank_vector_physical_bytes: u64 = 0,
    /// Exact completions that reused a generation-pinned location discovered
    /// by the bounded pass instead of repeating key/index lookup.
    rerank_vector_location_reuses: u64 = 0,
    rerank_member_binding_hits: u64 = 0,
    rerank_member_binding_batches: u64 = 0,
    rerank_member_binding_mixed_batches: u64 = 0,
    rerank_member_binding_bytes: u64 = 0,
    rerank_read_batches: u64 = 0,
    rerank_read_requests: u64 = 0,
    rerank_read_helpers: u64 = 0,
    rerank_read_denied: u64 = 0,
    rerank_read_dispatch_ns: u64 = 0,
    rerank_read_caller_ns: u64 = 0,
    rerank_read_join_ns: u64 = 0,
    rerank_read_worker_wall_ns: u64 = 0,
    rerank_read_adaptive_inline_batches: u64 = 0,
    rerank_read_adaptive_wide_batches: u64 = 0,
    rerank_read_adaptive_probe_ns: u64 = 0,
    rerank_read_worker_start_delay_ns: u64 = 0,
    rerank_read_mapped_requests: u64 = 0,
    rerank_read_mapped_bytes: u64 = 0,
    rerank_member_binding_misses: u64 = 0,
    /// Candidates for which the matching immutable generation was installed
    /// but did not contain a usable exact vector.
    rerank_vector_block_misses: u64 = 0,
    /// Candidates routed to primary storage because no immutable generation
    /// matched the search transaction's source boundary.
    rerank_vector_block_fallbacks: u64 = 0,
    /// Candidates scored without reading an external artifact. This includes
    /// governed decoded residency and a request-local hit when a caller has a
    /// legitimate reuse opportunity.
    rerank_artifact_cache_hits: u64 = 0,
    /// External artifact values requested, including missing/corrupt values.
    /// Unlike LSM block-cache counters, this is a per-vector work signal.
    rerank_artifact_vectors_loaded: u64 = 0,
    vector_cache_hits: u64 = 0,
    vector_cache_misses: u64 = 0,
    metadata_cache_hits: u64 = 0,
    metadata_cache_misses: u64 = 0,
    metadata_cache_miss_ns: u64 = 0,
    rerank_vector_view_ns: u64 = 0,
    rerank_distance_ns: u64 = 0,
    rerank_apply_ns: u64 = 0,
    rerank_resort_ns: u64 = 0,
    rerank_batches: u64 = 0,
    rerank_max_batch_size: u64 = 0,
    rerank_candidates_skipped_by_bound: u64 = 0,
    rerank_finalize_ns: u64 = 0,
    rerank_metadata_ns: u64 = 0,
    filter_candidates: u64 = 0,
    filter_rejected: u64 = 0,
    filter_metadata_batches: u64 = 0,
    filter_metadata_batch_ns: u64 = 0,
    traversal_waves: u64 = 0,
    traversal_initial_wave_leaves: u64 = 0,
    traversal_max_wave_leaves: u64 = 0,
    traversal_bound_resolutions: u64 = 0,
    traversal_bound_fallbacks: u64 = 0,
    traversal_bound_stops: u64 = 0,
    traversal_bound_unresolved_frontier: u64 = 0,
    traversal_bound_incomplete_topk: u64 = 0,
    traversal_bound_overlap: u64 = 0,
    traversal_unresolved_posting_bounds: u64 = 0,
    traversal_incomplete_routing_directory: u64 = 0,
    traversal_yield_stops: u64 = 0,
    traversal_frontier_remaining: u64 = 0,
    traversal_eligible_vectors: u64 = 0,
    traversal_stop_lower_bound: f32 = 0,
    traversal_stop_result_upper_bound: f32 = 0,
    nodes_visited: u64 = 0,
    leaves_explored: u64 = 0,
    approx_nodes_expanded: u64 = 0,
    approx_leaves_scored: u64 = 0,
    approx_vectors_scored: u64 = 0,
    /// Candidates whose 1-bit estimate was replaced by an extended
    /// (multi-bit) RaBitQ estimate.
    ex_refined_vectors: u64 = 0,
    /// Largest posting presented to the candidate loop. This is intentionally
    /// measured before request filtering: routing and quantized payload reads
    /// still consume bandwidth for rejected members.
    max_leaf_vectors_considered: u64 = 0,
    /// Largest candidate scoring plane consumed by one leaf after its actual
    /// encoding path (RaBitQ, float16, or float32 fallback) is known.
    max_leaf_scan_bytes: u64 = 0,
    exact_vectors_scored: u64 = 0,
    // Leaves that fell back to exact member scoring because their quantized
    // payload was stale (payload_dirty) or absent from storage.
    leaf_payload_stale: u64 = 0,
    leaf_payload_missing: u64 = 0,
    native_leaf_scan_hits: u64 = 0,
    native_directory_reuses: u64 = 0,
    native_row_scans: u64 = 0,
    native_row_resident_hits: u64 = 0,
    native_adjacent_leaf_hints: u64 = 0,
    native_adjacent_leaf_hint_bytes: u64 = 0,
    native_leaf_scan_fallbacks: u64 = 0,
    native_leaf_misses: NativeLeafMissCounts = .initFill(0),
    fallback_leaf_score_ns: u64 = 0,
    subgroup_leaves_scored: u64 = 0,
    subgroup_vectors_skipped: u64 = 0,
    subgroup_compact_groups_scored: u64 = 0,
    subgroup_routing_ns: u64 = 0,
    reranked_vectors: u64 = 0,
    approx_candidate_count: u64 = 0,
    rerank_candidate_count: u64 = 0,
    ambiguous_top_k_pairs: u64 = 0,
    ambiguous_boundary_pairs: u64 = 0,
    ambiguous_distance_over_hits: u64 = 0,
    ambiguous_distance_under_hits: u64 = 0,
    full_rerank_due_to_threshold: bool = false,
    top_k_count: u64 = 0,
    min_distance_gap_top_k: f32 = 0,
    min_interval_gap_top_k: f32 = 0,
    closest_pair_top_k: ?DebugPair = null,
    boundary_pair: ?DebugPair = null,
    boundary_tail_error_avg: f32 = 0,
    boundary_tail_error_max: f32 = 0,
    boundary_tail_distance_gap_avg: f32 = 0,
    boundary_tail_distance_gap_min: f32 = 0,
    boundary_tail_distance_gap_max: f32 = 0,
    boundary_tail_interval_gap_avg: f32 = 0,
    boundary_tail_interval_gap_min: f32 = 0,
    boundary_tail_interval_gap_max: f32 = 0,
    approx_top_count: u64 = 0,
    approx_top: [5]DebugHit = .{ .{}, .{}, .{}, .{}, .{} },
};

pub const ProfiledSearchResults = struct {
    results: SearchResults,
    profile: SearchProfile,
};

pub const DebugLeafScore = struct {
    vector_id: u64,
    approx_distance: f32,
    error_bound: f32,
    exact_distance: f32,
};

pub const DebugHit = struct {
    id: u64 = 0,
    distance: f32 = 0,
    error_bound: f32 = 0,
    lower_bound: f32 = 0,
    upper_bound: f32 = 0,
};

pub const DebugPair = struct {
    left: DebugHit = .{},
    right: DebugHit = .{},
    distance_gap: f32 = 0,
    interval_gap: f32 = 0,
    overlaps: bool = false,
};

pub const DebugNodeDistance = struct {
    node_id: u64,
    distance: f32,
};

pub const IndexStats = struct {
    dims: u32,
    active_count: u64,
    node_count: u64,
    root_node: u64,
    branching_factor: u32,
    leaf_size: u32,
};

pub const HBCDebugNode = struct {
    id: u64,
    is_leaf: bool,
    parent: u64,
    level: u16,
    children: []u64,
    members: []u64,

    pub fn deinit(self: *HBCDebugNode, alloc: Allocator) void {
        alloc.free(self.children);
        alloc.free(self.members);
    }
};

/// Leaf work outside the metadata batch includes ID inspection and scoring.
/// The route planner projects this rate over inspected candidates.
pub fn leafWorkNsPerInspectedRow(profile: *const SearchProfile) u64 {
    const inspected = @max(profile.filter_candidates, profile.approx_vectors_scored);
    const elapsed = profile.leaf_score_ns -| profile.filter_metadata_batch_ns;
    return if (inspected == 0 or elapsed == 0) 0 else @max(elapsed / inspected, 1);
}

test "sparse HBC scores do not inflate leaf work per inspected row" {
    const sample = SearchProfile{ .leaf_score_ns = 1500, .filter_metadata_batch_ns = 500, .filter_candidates = 100, .approx_vectors_scored = 2 };
    try std.testing.expectEqual(@as(u64, 10), leafWorkNsPerInspectedRow(&sample));
    try std.testing.expectEqual(@as(u64, 10), leafWorkNsPerInspectedRow(&.{ .leaf_score_ns = 1000, .approx_vectors_scored = 100 }));
}

pub const RequestFilterState = struct {
    include: std.AutoHashMapUnmanaged(u64, void) = .empty,
    exclude: std.AutoHashMapUnmanaged(u64, void) = .empty,

    pub fn init(alloc: Allocator, req: SearchRequest) !RequestFilterState {
        var state = RequestFilterState{};
        errdefer state.deinit(alloc);

        if (req.filter_ids.len > 0) {
            try state.include.ensureTotalCapacity(alloc, @intCast(req.filter_ids.len));
            for (req.filter_ids) |id| try state.include.put(alloc, id, {});
        }
        if (req.exclude_ids.len > 0) {
            try state.exclude.ensureTotalCapacity(alloc, @intCast(req.exclude_ids.len));
            for (req.exclude_ids) |id| try state.exclude.put(alloc, id, {});
        }
        return state;
    }

    pub fn deinit(self: *RequestFilterState, alloc: Allocator) void {
        self.include.deinit(alloc);
        self.exclude.deinit(alloc);
        self.* = .{};
    }

    pub fn rejects(self: *const RequestFilterState, vector_id: u64) bool {
        if (self.exclude.count() > 0 and self.exclude.contains(vector_id)) return true;
        if (self.include.count() > 0 and !self.include.contains(vector_id)) return true;
        return false;
    }

    pub fn isTrivial(self: *const RequestFilterState) bool {
        return self.include.count() == 0 and self.exclude.count() == 0;
    }
};

pub fn candidateLessThan(_: void, a: types.PriorityItem, b: types.PriorityItem) std.math.Order {
    const a_score = candidatePriorityScore(a);
    const b_score = candidatePriorityScore(b);
    if (std.math.isNan(a_score)) {
        if (std.math.isNan(b_score)) return std.math.order(a.id, b.id);
        return .gt;
    }
    if (std.math.isNan(b_score)) return .lt;
    const order = std.math.order(a_score, b_score);
    if (order != .eq) return order;
    return std.math.order(a.id, b.id);
}

fn candidatePriorityScore(item: types.PriorityItem) f32 {
    // Covering-radius bounds are proof metadata, not an ANN-quality ranking.
    // Ordering by them preferentially visits broad postings whose lower bound
    // is near zero even when their centroid is far from the query.
    return item.distance - item.error_bound;
}

test "candidateLessThan gives NaN scores deterministic lowest priority" {
    const finite = types.PriorityItem{ .id = 10, .distance = 1, .error_bound = 0 };
    const nan_distance = types.PriorityItem{ .id = 20, .distance = std.math.nan(f32), .error_bound = 0 };
    const nan_bound = types.PriorityItem{ .id = 30, .distance = 1, .error_bound = std.math.nan(f32) };

    try std.testing.expectEqual(std.math.Order.lt, candidateLessThan({}, finite, nan_distance));
    try std.testing.expectEqual(std.math.Order.gt, candidateLessThan({}, nan_distance, finite));
    try std.testing.expectEqual(std.math.Order.lt, candidateLessThan({}, nan_distance, nan_bound));
}

test "candidateLessThan does not promote unresolved children over nearer siblings" {
    const nearer_resolved = types.PriorityItem{
        .id = 10,
        .distance = 1,
        .error_bound = 0.1,
        .lower_bound = 0.9,
        .bound_resolved = true,
    };
    const farther_unresolved = types.PriorityItem{
        .id = 20,
        .distance = 10,
        .error_bound = 0.1,
        .bound_resolved = false,
    };

    try std.testing.expectEqual(std.math.Order.lt, candidateLessThan({}, nearer_resolved, farther_unresolved));
    try std.testing.expectEqual(std.math.Order.gt, candidateLessThan({}, farther_unresolved, nearer_resolved));
}

test "candidateLessThan does not substitute covering lower bounds for ANN priority" {
    const nearer = types.PriorityItem{
        .id = 10,
        .distance = 1,
        .error_bound = 0.1,
        .lower_bound = 0.9,
    };
    const farther_broad = types.PriorityItem{
        .id = 20,
        .distance = 10,
        .error_bound = 0.1,
        .lower_bound = 0,
    };

    try std.testing.expectEqual(std.math.Order.lt, candidateLessThan({}, nearer, farther_broad));
    try std.testing.expectEqual(std.math.Order.gt, candidateLessThan({}, farther_broad, nearer));
}
