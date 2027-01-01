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

//! Query values shared by distributed control and the physical query engine.
//! Keep this module free of DB, index-manager, backend, and cache imports.

const std = @import("std");
const types = @import("../types.zig");
const aggregations = @import("../aggregations.zig");
const doc_set = @import("../doc_set.zig");

pub const ExplicitTextStatRequest = struct {
    index_name: ?[]const u8 = null,
    field: []const u8,
    terms: []const []const u8 = &.{},
    resolved_doc_filter: ?*const doc_set.ResolvedDocFilter = null,
};

pub const ExplicitBackgroundTextStatRequest = struct {
    aggregation_name: []const u8,
    index_name: ?[]const u8 = null,
    field: []const u8,
    terms: []const []const u8 = &.{},
    background_query: aggregations.BackgroundQuery,
    resolved_doc_filter: ?*const doc_set.ResolvedDocFilter = null,
};

pub const DenseSearchProfile = struct {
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

    total_ns: u64 = 0,
    index_lookup_ns: u64 = 0,
    constraint_ns: u64 = 0,
    // Nested phases of constraint_ns. The total also includes remaining set algebra.
    constraint_docs_ns: u64 = 0,
    constraint_ordinals_ns: u64 = 0,
    ordinal_lookups: u64 = 0,
    ordinal_cache_hits: u64 = 0,
    ordinal_window_lookups: u64 = 0,
    ordinal_partial_hits: u64 = 0,
    ordinal_range_lookups: u64 = 0,
    constraint_keys_ns: u64 = 0,
    constraint_intersect_ns: u64 = 0,
    hbc_search_ns: u64 = 0,
    hbc_index_search_ns: u64 = 0,
    hbc_setup_ns: u64 = 0,
    hbc_root_load_ns: u64 = 0,
    hbc_rerank_ns: u64 = 0,
    hbc_runtime_txn_ns: u64 = 0,
    hbc_admission_wait_ns: u64 = 0,
    hbc_scan_admission_wait_ns: u64 = 0,
    hbc_scan_bandwidth_queue_ns: u64 = 0,
    hbc_rerank_admission_wait_ns: u64 = 0,
    hbc_admission_estimated_scan_bytes: u64 = 0,
    hbc_admission_selected_scan_bytes: u64 = 0,
    hbc_admission_peak_reserved_bytes: u64 = 0,
    hbc_admission_reservations: u64 = 0,
    hbc_timed_scan_yields: u64 = 0,
    hbc_admission_fallback_leaves: u64 = 0,
    hbc_leaf_scan_bytes: u64 = 0,
    hbc_native_leaf_lookup_ns: u64 = 0,
    hbc_projection_completion_ns: u64 = 0,
    hbc_scratch_acquire_ns: u64 = 0,
    hbc_node_cache_lookup_ns: u64 = 0,
    hbc_quantized_cache_lookup_ns: u64 = 0,
    hbc_child_expand_ns: u64 = 0,
    hbc_leaf_score_ns: u64 = 0,
    hbc_filter_candidates: u64 = 0,
    hbc_filter_rejected: u64 = 0,
    hbc_filter_metadata_batches: u64 = 0,
    hbc_filter_metadata_batch_ns: u64 = 0,
    hbc_traversal_waves: u64 = 0,
    hbc_traversal_initial_wave_leaves: u64 = 0,
    hbc_traversal_max_wave_leaves: u64 = 0,
    hbc_traversal_bound_resolutions: u64 = 0,
    hbc_traversal_bound_fallbacks: u64 = 0,
    hbc_traversal_bound_stops: u64 = 0,
    hbc_traversal_bound_unresolved_frontier: u64 = 0,
    hbc_traversal_bound_incomplete_topk: u64 = 0,
    hbc_traversal_bound_overlap: u64 = 0,
    hbc_traversal_unresolved_posting_bounds: u64 = 0,
    hbc_traversal_incomplete_routing_directory: u64 = 0,
    hbc_traversal_frontier_remaining: u64 = 0,
    hbc_traversal_eligible_vectors: u64 = 0,
    hbc_traversal_stop_lower_bound: f32 = 0,
    hbc_traversal_stop_result_upper_bound: f32 = 0,
    resolved_search_width: u32 = 0,
    resolved_epsilon: f32 = 0,
    native_filter_candidate_count: u64 = 0,
    search_route: []const u8 = "",
    route_reason: []const u8 = "",
    route_estimated_exact_storage_bytes: u64 = 0,
    route_estimated_hbc_storage_bytes: u64 = 0,
    route_estimated_exact_work_ns: u64 = 0,
    route_estimated_hbc_work_ns: u64 = 0,
    exact_candidate_count: u64 = 0,
    exact_batch_count: u64 = 0,
    exact_max_batch_size: u64 = 0,
    exact_workspace_bytes: u64 = 0,
    exact_request_vector_cache_entries: u64 = 0,
    exact_raw_batch_reads: u64 = 0,
    exact_raw_scalar_reads: u64 = 0,
    exact_missing_vectors: u64 = 0,
    exact_candidate_prepare_ns: u64 = 0,
    exact_metadata_lookup_ns: u64 = 0,
    exact_artifact_key_ns: u64 = 0,
    exact_artifact_read_ns: u64 = 0,
    exact_artifact_decode_ns: u64 = 0,
    exact_distance_ns: u64 = 0,
    exact_lsm_cache_hits: u64 = 0,
    exact_lsm_cache_misses: u64 = 0,
    exact_artifact_cache_hits: u64 = 0,
    exact_artifact_vectors_loaded: u64 = 0,
    hbc_nodes_visited: u64 = 0,
    hbc_leaves_explored: u64 = 0,
    hbc_approx_vectors_scored: u64 = 0,
    hbc_exact_vectors_scored: u64 = 0,
    hbc_exact_projection_vectors_scored: u64 = 0,
    hbc_exact_vectors_pruned_by_bound: u64 = 0,
    hbc_leaf_payload_stale: u64 = 0,
    hbc_leaf_payload_missing: u64 = 0,
    hbc_native_leaf_scan_hits: u64 = 0,
    hbc_native_directory_reuses: u64 = 0,
    hbc_native_adjacent_leaf_hints: u64 = 0,
    hbc_native_adjacent_leaf_hint_bytes: u64 = 0,
    hbc_native_leaf_scan_fallbacks: u64 = 0,
    hbc_fallback_leaf_score_ns: u64 = 0,
    hbc_subgroup_leaves_scored: u64 = 0,
    hbc_subgroup_vectors_skipped: u64 = 0,
    hbc_subgroup_compact_groups_scored: u64 = 0,
    hbc_subgroup_routing_ns: u64 = 0,
    hbc_reranked_vectors: u64 = 0,
    hbc_approx_candidate_count: u64 = 0,
    hbc_rerank_candidate_count: u64 = 0,
    hbc_rerank_batches: u64 = 0,
    hbc_rerank_max_batch_size: u64 = 0,
    hbc_rerank_candidates_skipped_by_bound: u64 = 0,
    hbc_ambiguous_top_k_pairs: u64 = 0,
    hbc_ambiguous_boundary_pairs: u64 = 0,
    hbc_ambiguous_distance_over_hits: u64 = 0,
    hbc_ambiguous_distance_under_hits: u64 = 0,
    hbc_full_rerank_due_to_threshold: bool = false,
    hbc_top_k_count: u64 = 0,
    hbc_min_distance_gap_top_k: f32 = 0,
    hbc_min_interval_gap_top_k: f32 = 0,
    hbc_closest_pair_top_k: ?DebugPair = null,
    hbc_boundary_pair: ?DebugPair = null,
    hbc_boundary_tail_error_avg: f32 = 0,
    hbc_boundary_tail_error_max: f32 = 0,
    hbc_boundary_tail_distance_gap_avg: f32 = 0,
    hbc_boundary_tail_distance_gap_min: f32 = 0,
    hbc_boundary_tail_distance_gap_max: f32 = 0,
    hbc_boundary_tail_interval_gap_avg: f32 = 0,
    hbc_boundary_tail_interval_gap_min: f32 = 0,
    hbc_boundary_tail_interval_gap_max: f32 = 0,
    hbc_approx_top_count: u64 = 0,
    hbc_approx_top: [5]DebugHit = .{ .{}, .{}, .{}, .{}, .{} },
    hbc_rerank_external_score_ns: u64 = 0,
    hbc_rerank_vector_load_ns: u64 = 0,
    hbc_rerank_metadata_lookup_ns: u64 = 0,
    hbc_rerank_metadata_vectors_loaded: u64 = 0,
    hbc_rerank_artifact_key_ns: u64 = 0,
    hbc_rerank_artifact_read_ns: u64 = 0,
    hbc_rerank_artifact_decode_ns: u64 = 0,
    hbc_rerank_artifact_distance_ns: u64 = 0,
    hbc_rerank_lsm_cache_hits: u64 = 0,
    hbc_rerank_lsm_cache_misses: u64 = 0,
    hbc_rerank_vector_block_hits: u64 = 0,
    hbc_rerank_vector_projection_reads: u64 = 0,
    hbc_rerank_vector_projection_borrows: u64 = 0,
    hbc_rerank_vector_projection_bytes: u64 = 0,
    hbc_rerank_vector_residual_reads: u64 = 0,
    hbc_rerank_vector_residual_bytes: u64 = 0,
    hbc_rerank_vector_physical_reads: u64 = 0,
    hbc_rerank_vector_physical_bytes: u64 = 0,
    hbc_rerank_vector_location_reuses: u64 = 0,
    hbc_rerank_member_binding_hits: u64 = 0,
    hbc_rerank_member_binding_batches: u64 = 0,
    hbc_rerank_member_binding_mixed_batches: u64 = 0,
    hbc_rerank_member_binding_bytes: u64 = 0,
    hbc_rerank_read_batches: u64 = 0,
    hbc_rerank_read_requests: u64 = 0,
    hbc_rerank_read_helpers: u64 = 0,
    hbc_rerank_read_denied: u64 = 0,
    hbc_rerank_read_dispatch_ns: u64 = 0,
    hbc_rerank_read_caller_ns: u64 = 0,
    hbc_rerank_read_join_ns: u64 = 0,
    hbc_rerank_read_worker_wall_ns: u64 = 0,
    hbc_rerank_read_adaptive_inline_batches: u64 = 0,
    hbc_rerank_read_adaptive_wide_batches: u64 = 0,
    hbc_rerank_read_adaptive_probe_ns: u64 = 0,
    hbc_rerank_read_worker_start_delay_ns: u64 = 0,
    hbc_rerank_read_mapped_requests: u64 = 0,
    hbc_rerank_read_mapped_bytes: u64 = 0,
    hbc_rerank_member_binding_misses: u64 = 0,
    hbc_rerank_vector_block_misses: u64 = 0,
    hbc_rerank_vector_block_fallbacks: u64 = 0,
    hbc_rerank_artifact_cache_hits: u64 = 0,
    hbc_rerank_artifact_vectors_loaded: u64 = 0,
    hbc_rerank_distance_ns: u64 = 0,
    doc_key_resolve_ns: u64 = 0,
    doc_ordinal_lookup_ns: u64 = 0,
    doc_ordinal_vector_ids: u64 = 0,
    doc_ordinal_vector_lookup_ns: u64 = 0,
    doc_ordinal_fallback_ids: u64 = 0,
    doc_ordinal_fallback_lookup_ns: u64 = 0,
    db_request_ns: u64 = 0,
    db_access_wait_ns: u64 = 0,
    request_prepare_ns: u64 = 0,
    result_finalize_ns: u64 = 0,
    projected_document_batches: u64 = 0,
    load_projected_document_ns: u64 = 0,
    postprocess_ns: u64 = 0,
    raw_hit_count: u32 = 0,
    returned_hit_count: u32 = 0,
    inline_metadata_hits: u32 = 0,
    fetched_metadata_hits: u32 = 0,
    lookup_doc_key_hits: u32 = 0,
};

/// Shared conversion for the locked dispatcher and the statement reader.
/// Direct queries and named full-text lists share the same leaf payloads.
/// Convert once for both statement admission and execution. Match-all
/// stays unbound because it also selects a primary scan or a vector list.
pub fn simpleTextQuery(query: types.Query) ?types.TextQuery {
    return switch (query) {
        .match_all, .dense_knn, .sparse_knn, .graph => null,
        .match_none => .{ .match_none = {} },
        inline else => |leaf, tag| blk: {
            const name = @tagName(tag);
            const Payload = @FieldType(types.TextQuery, name);
            comptime std.debug.assert(@typeInfo(Payload).@"struct".field_names.len == @typeInfo(@TypeOf(leaf)).@"struct".field_names.len);
            var value: Payload = undefined;
            inline for (@typeInfo(Payload).@"struct".field_names) |field| {
                @field(value, field) = @field(leaf, field);
            }
            break :blk @unionInit(types.TextQuery, name, value);
        },
    };
}

/// Recognize the same primary ranked shapes in execution and API admission.
pub fn hasStatementText(req: types.SearchRequest) bool {
    return req.full_text != null or req.full_text_queries.len != 0 or simpleTextQuery(req.query) != null;
}

pub fn isTextQuery(query: types.Query) bool {
    return switch (query) {
        .match_none, .match_all, .phrase, .multi_phrase, .term, .fuzzy, .numeric_range, .date_range, .doc_id, .bool_field, .geo_distance, .geo_bbox, .term_range, .ip_range, .geo_shape, .match, .match_phrase, .prefix, .wildcard, .regexp => true,
        else => false,
    };
}

pub fn isDefaultMatchAll(query: types.Query) bool {
    return switch (query) {
        .match_all => true,
        else => false,
    };
}

/// Whether execution fuses multiple retrieval lanes after normalization.
pub fn searchRequestRequiresComposedSearch(req: types.SearchRequest) bool {
    if (req.full_text_queries.len > 0 or req.dense_queries.len > 0 or req.sparse_queries.len > 0 or req.graph_retrievers.len > 0) return true;

    var base_result_sets: u32 = 0;
    if (req.full_text != null) base_result_sets += 1;
    if (req.dense != null) base_result_sets += 1;
    if (req.sparse != null) base_result_sets += 1;
    switch (req.query) {
        .dense_knn => base_result_sets += 1,
        .sparse_knn => base_result_sets += 1,
        else => {},
    }
    return base_result_sets > 1;
}

/// Group a single dense member list at its pinned storage owner. A fused
/// ranking needs a separate, global unit reduction and cannot use this path.
pub fn pinnedVectorUnits(req: types.SearchRequest) bool {
    return req.hierarchy_group_level == .unit and
        (if (req.hierarchy_grouped_matches) req.return_mode == .unit_with_chunks else req.return_mode == .unit) and
        req.limit > 0 and !req.count_only and req.dense_queries.len == 1 and
        req.aggregations_json.len == 0 and req.order_by.len == 0 and req.highlight == null and
        !hasStatementText(req) and isDefaultMatchAll(req.query) and req.field_projection_json.len == 0 and
        req.list_filters.len == 0 and req.doc_filter_bindings.len == 0 and
        !req.hierarchy_include_unit and !req.hierarchy_include_source and
        types.canonicalHierarchyExecutionWithinBudget(req) and directSingleVectorRequest(req) != null;
}

/// Canonical single-vector execution shape, shared by admission and execution.
/// A match-all text sentinel contributes no retrieval lane in this shape.
pub fn directSingleVectorRequest(req: types.SearchRequest) ?types.SearchRequest {
    if (req.merge_config != null or req.reranker != null or req.pruner != null) return null;
    if (req.full_text_queries.len != 0) return null;
    if (req.full_text) |text| switch (text) {
        .match_all => {},
        else => return null,
    };
    if (req.graph_queries.len != 0 or req.graph_metric_queries.len != 0 or req.graph_retrievers.len != 0) return null;
    if (req.dense != null or req.sparse != null) return null;
    // The direct KNN spelling selects the same bounded vector window.
    // Normalize before planning the reduction so it never widens to a scan.
    if (req.query == .dense_knn and req.dense_queries.len == 0 and req.sparse_queries.len == 0) {
        var next = req;
        next.dense = req.query.dense_knn;
        next.query = .{ .match_all = {} };
        next.full_text = null;
        return next;
    }
    if (!isDefaultMatchAll(req.query)) return null;
    if (req.dense_queries.len == 1 and req.sparse_queries.len == 0) {
        var next = req;
        next.index_name = req.dense_queries[0].index_name;
        next.full_text = null;
        next.dense = req.dense_queries[0].query;
        next.dense_queries = &.{};
        return next;
    }
    if (req.sparse_queries.len == 1 and req.dense_queries.len == 0) {
        var next = req;
        next.index_name = req.sparse_queries[0].index_name;
        next.full_text = null;
        next.sparse = req.sparse_queries[0].query;
        next.sparse_queries = &.{};
        return next;
    }
    return null;
}

pub const SparseComponent = struct { name: ?[]const u8, query: types.SparseKnnQuery };

/// Normalize both direct and wire spellings before deciding which readers
/// to acquire. An implicit match-all is a vector sentinel, not a text list.
pub fn sparseComponent(req: types.SearchRequest) ?SparseComponent {
    if (req.dense != null or req.dense_queries.len != 0 or req.full_text_queries.len != 0 or
        (req.full_text != null and req.full_text.? != .match_all)) return null;
    if (req.query == .sparse_knn and req.sparse == null and req.sparse_queries.len == 0)
        return .{ .name = req.index_name, .query = req.query.sparse_knn };
    if (!isDefaultMatchAll(req.query)) return null;
    if (req.sparse) |query|
        return if (req.sparse_queries.len == 0) .{ .name = req.index_name, .query = query } else null;
    if (req.sparse_queries.len != 1) return null;
    const single = directSingleVectorRequest(req) orelse return null;
    return .{ .name = single.index_name, .query = single.sparse orelse return null };
}

/// A retained hybrid reader can own one explicitly selected sparse list
/// alongside named dense lists or a text source. Preserve the standalone
/// spellings for pure sparse retrieval. Never infer a second list from the
/// default match-all or let an ambiguous direct vector pick a shard index.
pub fn statementSparseComponent(req: types.SearchRequest) ?SparseComponent {
    if (sparseComponent(req)) |single| return single;
    const explicit_text = req.full_text != null or req.full_text_queries.len != 0;
    if (req.sparse_queries.len != 1 or req.sparse != null or req.dense != null or
        req.full_text_queries.len > 1 or (req.full_text != null and req.full_text_queries.len != 0) or
        (!isDefaultMatchAll(req.query) and (explicit_text or simpleTextQuery(req.query) == null)) or
        (req.dense_queries.len == 0 and !hasStatementText(req))) return null;
    const sparse = req.sparse_queries[0];
    if (sparse.name.len == 0 or sparse.index_name.len == 0) return null;
    return .{ .name = sparse.index_name, .query = sparse.query };
}

/// Routing cannot choose an implicit sparse index independently on each
/// shard. Stored row filters run against the pinned primary, without a
/// text owner. Preserve explicit text and graph bindings.
pub fn singleSparseStatement(req: types.SearchRequest) bool {
    const single = sparseComponent(req) orelse return false;
    const selected = single.name orelse return false;
    return selected.len != 0 and req.primary_text_index_name == null and
        req.filter_text == null and req.exclusion_text == null and
        req.list_filters.len == 0 and req.doc_filter_bindings.len == 0 and
        req.graph_queries.len == 0 and req.graph_metric_queries.len == 0 and
        req.graph_retrievers.len == 0 and req.graph_metric_rerank == null and
        req.graph_query_transport == null;
}

/// A primary ranked text lane consumes postings independently of any
/// filter text lookup. Use the normalized request for this decision.
/// Match-all can be the sentinel for a direct or composed vector query.
pub fn readsRankedRootText(req: types.SearchRequest) bool {
    if (req.full_text_queries.len != 0) return false;
    if (req.full_text != null) return true;
    if (!isTextQuery(req.query)) return false;
    if (searchRequestRequiresComposedSearch(req)) return !isDefaultMatchAll(req.query);
    return req.dense == null and req.sparse == null;
}

pub fn requestBindsRootTextIndex(req: types.SearchRequest) bool {
    return req.full_text != null or
        req.filter_query_json.len > 0 or
        req.exclusion_query_json.len > 0 or
        (!isDefaultMatchAll(req.query) and isTextQuery(req.query));
}

pub fn requestBindsFilterTextIndex(req: types.SearchRequest) bool {
    return req.filter_text != null or req.exclusion_text != null;
}

/// Paging window each retrieval component executes before fusion or
/// coordinator post-processing. Post-processing transforms (fusion, pruning,
/// reranking) need every candidate that can reach the final page, so they
/// widen the component window from offset zero instead of paging it.
pub const ComponentPaging = struct {
    offset: u32,
    limit: u32,
};

pub fn requestHasPostprocessPageTransforms(req: types.SearchRequest) bool {
    return req.merge_config != null or
        req.pruner != null or
        req.reranker != null;
}

pub fn pagingPlanInput(req: types.SearchRequest) @import("paging_plan.zig").Input {
    return .{
        .offset = req.offset,
        .limit = req.limit,
        .merge_window = if (req.merge_config) |config| config.window_size else null,
        .reranking = if (req.reranker) |config| .{ .candidate_count = config.candidate_count } else null,
        .has_pruner = req.pruner != null,
    };
}

/// The candidates each shard returns for a distributed search: the window
/// of the first coordinator stage (hit evaluation, the graph metric blend, a
/// model reranker, in the request's order), otherwise the caller's page.
pub fn distributedShardLimit(req: types.SearchRequest) u32 {
    // The first rerank stage's window; later stages narrow its output.
    if (req.rerank_order.retrievalWindow(req)) |window| return window;
    if (req.search_after.len > 0 or req.search_before.len > 0) return req.limit;
    const shard_limit = req.limit +| req.offset;
    return if (shard_limit == 0) req.limit else shard_limit;
}

pub fn componentPaging(req: types.SearchRequest) ComponentPaging {
    const result = @import("paging_plan.zig").componentPaging(pagingPlanInput(req));
    return .{ .offset = result.offset, .limit = result.limit };
}

pub fn pagingCandidateWindow(paging: ComponentPaging) u32 {
    return paging.offset +| paging.limit;
}

pub fn scoreOrderCandidateWindowK(requested_k: u32, paging: ComponentPaging) u32 {
    return @max(requested_k, pagingCandidateWindow(paging));
}

/// Score-ordered prefix that each vector component of a composed request
/// contributes to fusion. A vector component's matching set is defined by this
/// window, so callers that need that set (for example, aggregation collection)
/// must derive it from the caller's original request, never from an internally
/// widened copy.
pub fn composedVectorComponentWindow(req: types.SearchRequest) u32 {
    return pagingCandidateWindow(componentPaging(req));
}
