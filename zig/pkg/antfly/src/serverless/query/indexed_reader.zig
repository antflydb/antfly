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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const Allocator = std.mem.Allocator;
const document_segment_mod = @import("../document_segment/mod.zig");
const segment_mod = @import("../segment/mod.zig");
const text_segment_mod = @import("../text_segment/mod.zig");
const sparse_segment_mod = @import("../sparse_segment/mod.zig");
const vector_segment_mod = @import("../vector_segment/mod.zig");
const query_request = @import("request.zig");
const query_plan = @import("plan.zig");
const runtime_mod = @import("runtime.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const materializer_mod = @import("materializer.zig");
const vector_proto = @import("antfly_vector").proto;
const vector_quantizer = @import("antfly_vector").quantizer;
const vector_types = @import("antfly_vector").vector;

pub const ScoredDoc = struct {
    doc_id: []const u8,
    score: u32,
    distance: ?f32 = null,
};

const ranking = @import("top_docs.zig");

pub const ScoredCluster = struct {
    cluster_index: usize,
    score: f32,
};

const ApproxCandidate = struct {
    cluster_index: usize,
    local_index: usize,
    distance: f32,
    error_bound: f32,
};

pub const SearchExecutionStats = struct {
    actual_probe_count: usize = 0,
    actual_shortlist_count: usize = 0,
    quantized_candidate_count: usize = 0,
    exact_rerank_count: usize = 0,
    cluster_prune_count: usize = 0,
};

pub fn searchAlloc(alloc: Allocator, session: *runtime_mod.QuerySession, req: query_request.QueryRequest) ![]query_request.SearchHit {
    var stats: SearchExecutionStats = .{};
    return try searchAllocWithStats(alloc, session, req, &stats);
}

pub fn searchPlanAlloc(alloc: Allocator, session: *runtime_mod.QuerySession, plan: query_plan.SearchPlan) ![]query_request.SearchHit {
    var stats: SearchExecutionStats = .{};
    return try searchPlanAllocWithStats(alloc, session, plan, &stats);
}

pub fn searchAllocWithStats(
    alloc: Allocator,
    session: *runtime_mod.QuerySession,
    req: query_request.QueryRequest,
    stats: *SearchExecutionStats,
) ![]query_request.SearchHit {
    return try searchResolvedAllocWithStats(alloc, session, .{
        .mode = req.mode,
        .use_text = switch (req.mode) {
            .text => true,
            .hybrid => std.mem.trim(u8, req.text, &std.ascii.whitespace).len != 0,
            else => false,
        },
        .use_vector = switch (req.mode) {
            .vector => true,
            .hybrid => req.vector != null and req.vector.?.len != 0,
            else => false,
        },
        .use_sparse = switch (req.mode) {
            .sparse => true,
            .hybrid => req.sparse != null and req.sparse.?.len != 0,
            else => false,
        },
    }, req, stats);
}

pub fn searchPlanAllocWithStats(
    alloc: Allocator,
    session: *runtime_mod.QuerySession,
    plan: query_plan.SearchPlan,
    stats: *SearchExecutionStats,
) ![]query_request.SearchHit {
    return try searchResolvedAllocWithStats(alloc, session, .{
        .mode = plan.request.mode,
        .use_text = plan.usesTextLane(),
        .use_vector = plan.usesVectorLane(),
        .use_sparse = plan.usesSparseLane(),
        .admission = plan.admission,
    }, plan.request, stats);
}

const ResolvedSearchLanes = struct {
    mode: query_request.QueryMode,
    use_text: bool,
    use_vector: bool,
    use_sparse: bool,
    admission: ?*query_plan.SearchPlan.Admission = null,
};

fn searchResolvedAllocWithStats(
    alloc: Allocator,
    session: *runtime_mod.QuerySession,
    lanes: ResolvedSearchLanes,
    req: query_request.QueryRequest,
    stats: *SearchExecutionStats,
) ![]query_request.SearchHit {
    try session.checkCancellation();
    const rows = if (lanes.admission) |scope| blk: {
        try scope.check();
        break :blk scope.rows;
    } else null;
    // Page the authorized relation, never the global top-k. Use the existing
    // bounded full-result budget and one overflow sentinel. A short approximate
    // vector list cannot prove which authorized rows belong to this page.
    const max_candidates = @import("antfly_local_sources").storage_db_aggregations_contract.max_aggregation_source_hits;
    var candidates = req;
    if (rows != null) {
        if (lanes.mode == .hybrid) return error.RowPolicyUnsupported;
        candidates.offset = 0;
        candidates.limit = max_candidates + 1;
        if (lanes.use_vector) candidates.search_effort = 1;
    }
    var read_remaining: u64 = 512 * 1024 * 1024;
    const facts_reader = try @import("document_facts_reader.zig").Reader.create(alloc, session, &read_remaining);
    defer if (facts_reader) |reader| reader.destroy();
    const docs = if (facts_reader == null) try loadPublishedDocumentsAlloc(alloc, session) else try alloc.alloc(materializer_mod.Document, 0);
    defer materializer_mod.freeDocuments(alloc, docs);

    const scored_docs = switch (lanes.mode) {
        .text => try searchTextAlloc(alloc, session, candidates),
        .vector => try searchVectorAlloc(alloc, session, candidates, stats),
        .hybrid => try searchHybridAllocResolved(alloc, session, candidates, lanes, stats),
        .sparse => try searchSparseAlloc(alloc, session, candidates),
    };
    defer freeScoredDocs(alloc, scored_docs);
    try session.checkCancellation();
    if (rows != null and scored_docs.len > max_candidates) return error.QueryCandidateBudgetExceeded;

    const final_scored_docs = if (req.filter_text != null or req.exclusion_text != null)
        try applyTextFilterSetsAlloc(alloc, session, scored_docs, req)
    else
        scored_docs;
    defer if (final_scored_docs.ptr != scored_docs.ptr) freeScoredDocs(alloc, final_scored_docs);

    const hits = try alloc.alloc(query_request.SearchHit, if (rows != null) @min(req.limit, final_scored_docs.len) else final_scored_docs.len);
    var initialized_hits: usize = 0;
    errdefer {
        for (hits[0..initialized_hits]) |hit| {
            alloc.free(hit.doc_id);
            alloc.free(hit.body);
        }
        alloc.free(hits);
    }
    var skip = if (rows != null) req.offset else 0;
    for (final_scored_docs, 0..) |scored, idx| {
        if (initialized_hits == hits.len) break;
        if (idx % 64 == 0) {
            try session.checkCancellation();
            if (lanes.admission) |scope| try scope.check();
        }
        if (req.filter_prefix) |prefix| if (!std.mem.startsWith(u8, scored.doc_id, prefix)) continue;
        const candidate: query_request.SearchHit = if (facts_reader) |reader| blk: {
            const fact = try reader.lookup(scored.doc_id) orelse return error.DocumentBodyNotFound;
            const id = try alloc.dupe(u8, scored.doc_id);
            errdefer alloc.free(id);
            break :blk .{ .doc_id = id, .body = try reader.readBodyAlloc(fact), .score = scored.score, .distance = scored.distance };
        } else blk: {
            const body = findBody(docs, scored.doc_id) orelse return error.DocumentBodyNotFound;
            break :blk try cloneSearchHitAlloc(alloc, scored, body);
        };
        var retained = false;
        defer if (!retained) {
            alloc.free(candidate.doc_id);
            alloc.free(candidate.body);
        };
        if (rows) |predicate| {
            if (!try predicate.matchesStored(alloc, candidate.doc_id, candidate.body)) continue;
            if (skip > 0) {
                skip -= 1;
                continue;
            }
        }
        hits[initialized_hits] = candidate;
        initialized_hits += 1;
        retained = true;
    }
    if (lanes.admission) |scope| try scope.check();
    return if (initialized_hits == hits.len) hits else try alloc.realloc(hits, initialized_hits);
}

fn cloneSearchHitAlloc(alloc: Allocator, scored: ScoredDoc, body: []const u8) !query_request.SearchHit {
    const owned_doc_id = try alloc.dupe(u8, scored.doc_id);
    errdefer alloc.free(owned_doc_id);
    const owned_body = try alloc.dupe(u8, body);
    errdefer alloc.free(owned_body);
    return .{
        .doc_id = owned_doc_id,
        .body = owned_body,
        .score = scored.score,
        .distance = scored.distance,
    };
}

fn loadPublishedDocumentsAlloc(alloc: Allocator, session: *runtime_mod.QuerySession) ![]materializer_mod.Document {
    const doc_index = session.findArtifactIndex(.document_segment) orelse return error.DocumentSegmentNotFound;
    const doc_payload = try session.fetchArtifactAlloc(doc_index);
    defer alloc.free(doc_payload);
    const doc_entries = try document_segment_mod.decodeAlloc(alloc, doc_payload);
    defer document_segment_mod.freeEntries(alloc, doc_entries);

    const base_docs = try allocMaterializedDocumentsFromEntries(alloc, doc_entries);
    errdefer materializer_mod.freeDocuments(alloc, base_docs);

    const mutation_index = session.findArtifactIndex(.mutation_segment) orelse return base_docs;
    const mutation_payload = try session.fetchArtifactAlloc(mutation_index);
    defer alloc.free(mutation_payload);
    const mutation_entries = try segment_mod.decodeAlloc(alloc, mutation_payload);
    defer segment_mod.freeEntries(alloc, mutation_entries);
    const overlay = try allocMaterializerMutationsFromEntries(alloc, mutation_entries);
    defer freeMaterializerMutations(alloc, overlay);
    const docs = try materializer_mod.materializeWithBodiesAlloc(alloc, base_docs, overlay, .{ .artifacts = session.artifacts, .namespace = session.namespace(), .cancellation = session.readCancellation() });
    materializer_mod.freeDocuments(alloc, base_docs);
    return docs;
}

fn allocMaterializedDocumentsFromEntries(alloc: Allocator, entries: []const document_segment_mod.Entry) ![]materializer_mod.Document {
    const docs = try alloc.alloc(materializer_mod.Document, entries.len);
    errdefer alloc.free(docs);
    var initialized: usize = 0;
    errdefer {
        for (docs[0..initialized]) |*doc| doc.deinit(alloc);
    }
    for (entries, 0..) |entry, idx| {
        const owned_doc_id = try alloc.dupe(u8, entry.doc_id);
        errdefer alloc.free(owned_doc_id);
        const owned_body = try alloc.dupe(u8, entry.body);
        errdefer alloc.free(owned_body);
        docs[idx] = .{
            .doc_id = owned_doc_id,
            .body = owned_body,
            .last_lsn = entry.last_lsn,
            .last_timestamp_ns = entry.last_timestamp_ns,
        };
        initialized += 1;
    }
    return docs;
}

fn allocMaterializerMutationsFromEntries(alloc: Allocator, entries: []const segment_mod.Entry) ![]materializer_mod.Mutation {
    const mutations = try alloc.alloc(materializer_mod.Mutation, entries.len);
    errdefer alloc.free(mutations);
    var initialized: usize = 0;
    errdefer freeMaterializerMutations(alloc, mutations[0..initialized]);
    for (entries, 0..) |entry, idx| {
        const owned_doc_id = try alloc.dupe(u8, entry.doc_id);
        errdefer alloc.free(owned_doc_id);
        const owned_body = if (entry.body) |body| try alloc.dupe(u8, body) else null;
        errdefer if (owned_body) |body| alloc.free(body);
        mutations[idx] = .{
            .lsn = entry.lsn,
            .timestamp_ns = entry.timestamp_ns,
            .kind = entry.kind,
            .doc_id = owned_doc_id,
            .body = owned_body,
        };
        initialized += 1;
    }
    return mutations;
}

fn freeMaterializerMutations(alloc: Allocator, mutations: []materializer_mod.Mutation) void {
    for (mutations) |mutation| {
        alloc.free(mutation.doc_id);
        if (mutation.body) |body| alloc.free(body);
    }
    alloc.free(mutations);
}

pub fn warmSearchPath(session: *runtime_mod.QuerySession, req: query_request.QueryRequest) !void {
    return try warmResolvedSearchPath(session, .{
        .mode = req.mode,
        .use_text = switch (req.mode) {
            .text => true,
            .hybrid => std.mem.trim(u8, req.text, &std.ascii.whitespace).len != 0,
            else => false,
        },
        .use_vector = switch (req.mode) {
            .vector => true,
            .hybrid => req.vector != null and req.vector.?.len != 0,
            else => false,
        },
        .use_sparse = switch (req.mode) {
            .sparse => true,
            .hybrid => req.sparse != null and req.sparse.?.len != 0,
            else => false,
        },
    }, req);
}

pub fn warmSearchPlanPath(session: *runtime_mod.QuerySession, plan: query_plan.SearchPlan) !void {
    return try warmResolvedSearchPath(session, .{
        .mode = plan.request.mode,
        .use_text = plan.usesTextLane(),
        .use_vector = plan.usesVectorLane(),
        .use_sparse = plan.usesSparseLane(),
    }, plan.request);
}

fn warmResolvedSearchPath(session: *runtime_mod.QuerySession, lanes: ResolvedSearchLanes, req: query_request.QueryRequest) !void {
    try session.warmArtifactKind(.document_segment);
    switch (lanes.mode) {
        .text => {
            const text_index = try resolveTextArtifactIndex(session, req);
            try session.warmArtifact(text_index);
        },
        .vector => {
            const vector_index = try resolveVectorArtifactIndex(session, req);
            const query_vector = req.vector orelse return error.VectorQueryRequired;
            try warmVectorArtifact(session, vector_index, req, query_vector);
        },
        .hybrid => {
            if (lanes.use_text) {
                const text_index = try resolveTextArtifactIndex(session, req);
                try session.warmArtifact(text_index);
            }
            if (lanes.use_vector) {
                const query_vector = req.vector orelse return error.VectorQueryRequired;
                const vector_index = try resolveVectorArtifactIndex(session, req);
                try warmVectorArtifact(session, vector_index, req, query_vector);
            }
            if (lanes.use_sparse) {
                const sparse_index = try resolveSparseArtifactIndex(session, req);
                try warmSparseArtifact(session, sparse_index, req);
            }
        },
        .sparse => {
            const sparse_index = try resolveSparseArtifactIndex(session, req);
            try warmSparseArtifact(session, sparse_index, req);
        },
    }
}

pub fn searchTextAlloc(alloc: Allocator, session: *runtime_mod.QuerySession, req: query_request.QueryRequest) ![]ScoredDoc {
    const text_index = try resolveTextArtifactIndex(session, req);
    if (session.manifest.artifacts[text_index].metadata_version == @import("../text_segment/paged.zig").metadata_version) return @import("../text_segment/paged.zig").searchAlloc(alloc, session, session.manifest.artifacts[text_index], req);
    const text_payload = try session.fetchArtifactAlloc(text_index);
    defer alloc.free(text_payload);
    var text_segment = try text_segment_mod.decodeAlloc(alloc, text_payload);
    defer text_segment_mod.freeSegment(alloc, &text_segment);
    return try searchTextSegmentAlloc(alloc, text_segment, req, session);
}

fn searchVectorAlloc(alloc: Allocator, session: *runtime_mod.QuerySession, req: query_request.QueryRequest, stats: *SearchExecutionStats) ![]ScoredDoc {
    const query_vector = req.vector orelse return error.VectorQueryRequired;
    const vector_index = try resolveVectorArtifactIndex(session, req);
    return try searchVectorArtifactAlloc(alloc, session, vector_index, req, query_vector, stats);
}

fn searchSparseAlloc(alloc: Allocator, session: *runtime_mod.QuerySession, req: query_request.QueryRequest) ![]ScoredDoc {
    const sparse_index = try resolveSparseArtifactIndex(session, req);
    return try searchSparseArtifactAlloc(alloc, session, sparse_index, req);
}

fn searchHybridAllocResolved(
    alloc: Allocator,
    session: *runtime_mod.QuerySession,
    req: query_request.QueryRequest,
    lanes: ResolvedSearchLanes,
    stats: *SearchExecutionStats,
) ![]ScoredDoc {
    var merged = std.StringArrayHashMapUnmanaged(f32).empty;
    defer freeScoreMap(alloc, &merged);

    // Fusion needs each lane's prefix, including hits before the page.
    // Only the merged order can consume the offset. RRF ranks start at one.
    var lane = req;
    lane.offset = 0;
    lane.limit = if (req.limit == 0) 0 else req.offset +| req.limit;
    if (lanes.use_text) {
        const text_hits = try searchTextAlloc(alloc, session, lane);
        try fuseOwnedHits(alloc, &merged, text_hits, req.text_weight, req.fusion_strategy);
    }
    if (lanes.use_vector) {
        const vector_hits = try searchVectorAlloc(alloc, session, lane, stats);
        try fuseOwnedHits(alloc, &merged, vector_hits, req.vector_weight, req.fusion_strategy);
    }
    if (lanes.use_sparse) {
        const sparse_hits = try searchSparseAlloc(alloc, session, lane);
        try fuseOwnedHits(alloc, &merged, sparse_hits, req.sparse_weight, req.fusion_strategy);
    }

    return try ownedScoredDocsFromFloatMap(alloc, merged, req.offset, req.limit);
}

fn searchTextSegmentAlloc(alloc: Allocator, text_segment: text_segment_mod.Segment, req: query_request.QueryRequest, session: ?*runtime_mod.QuerySession) ![]ScoredDoc {
    const cancellation = if (session) |value| value.cancellation else CancellationToken.none;
    return try searchTextSegmentSpecAlloc(alloc, text_segment, req.text, req.operator, req.offset, req.limit, req.min_score, cancellation);
}

pub fn searchTextSegmentDocIdsAlloc(
    alloc: Allocator,
    text_segment: text_segment_mod.Segment,
    text: []const u8,
    operator: query_request.QueryOperator,
    offset: usize,
    limit: usize,
    min_score: u32,
) ![]ScoredDoc {
    return try searchTextSegmentDocIdsWithCancellationAlloc(
        alloc,
        text_segment,
        text,
        operator,
        offset,
        limit,
        min_score,
        .none,
    );
}

pub fn searchTextSegmentDocIdsWithCancellationAlloc(
    alloc: Allocator,
    text_segment: text_segment_mod.Segment,
    text: []const u8,
    operator: query_request.QueryOperator,
    offset: usize,
    limit: usize,
    min_score: u32,
    cancellation: CancellationToken,
) ![]ScoredDoc {
    return try searchTextSegmentSpecAlloc(alloc, text_segment, text, operator, offset, limit, min_score, cancellation);
}

fn searchTextSegmentSpecAlloc(
    alloc: Allocator,
    text_segment: text_segment_mod.Segment,
    text: []const u8,
    operator: query_request.QueryOperator,
    offset: usize,
    limit: usize,
    min_score: u32,
    cancellation: CancellationToken,
) ![]ScoredDoc {
    try cancellation.check();
    const normalized_query = try normalizeAlloc(alloc, text);
    defer alloc.free(normalized_query);
    if (normalized_query.len == 0) return try alloc.alloc(ScoredDoc, 0);

    const query_terms = try tokenizeAlloc(alloc, normalized_query);
    defer freeTokenSlice(alloc, query_terms);
    if (query_terms.len == 0) return try alloc.alloc(ScoredDoc, 0);

    const scores = try alloc.alloc(u32, text_segment.docs.len);
    defer alloc.free(scores);
    @memset(scores, 0);

    const matched_terms = try alloc.alloc(u16, text_segment.docs.len);
    defer alloc.free(matched_terms);
    @memset(matched_terms, 0);

    switch (operator) {
        .any_terms => try accumulateAnyTerms(text_segment, query_terms, scores, cancellation),
        .all_terms => try accumulateAllTerms(text_segment, query_terms, scores, matched_terms, cancellation),
        .phrase => try accumulatePhrase(text_segment, normalized_query, query_terms[0], scores, cancellation),
        .prefix_any_term => try accumulatePrefixAnyTerms(text_segment, query_terms, scores, cancellation),
    }

    var scored = std.ArrayListUnmanaged(ScoredDoc).empty;
    defer scored.deinit(alloc);
    errdefer freeOwnedScoredDocItems(alloc, scored.items);
    for (scores, 0..) |score, doc_index| {
        if (doc_index % 64 == 0) try cancellation.check();
        if (score == 0) continue;
        if (operator == .all_terms and matched_terms[doc_index] != @as(u16, @intCast(query_terms.len))) continue;
        try appendOwnedScoredDocAlloc(alloc, &scored, text_segment.docs[doc_index].doc_id, score, null);
    }

    try cancellation.check();
    stable_sort.sort(ScoredDoc, scored.items, {}, lessScoredDoc);
    try cancellation.check();
    return try clipScoredDocsAlloc(alloc, scored.items, offset, limit, min_score);
}

fn applyTextFilterSetsAlloc(
    alloc: Allocator,
    session: *runtime_mod.QuerySession,
    hits: []const ScoredDoc,
    req: query_request.QueryRequest,
) ![]ScoredDoc {
    const text_index = try resolveTextArtifactIndex(session, req);
    if (session.manifest.artifacts[text_index].metadata_version == @import("../text_segment/paged.zig").metadata_version) return applyPagedTextFilterSetsAlloc(alloc, session, text_index, hits, req);
    const text_payload = try session.fetchArtifactAlloc(text_index);
    defer alloc.free(text_payload);
    var text_segment = try text_segment_mod.decodeAlloc(alloc, text_payload);
    defer text_segment_mod.freeSegment(alloc, &text_segment);

    const filter_hits = if (req.filter_text) |text|
        try searchTextSegmentSpecAlloc(alloc, text_segment, text, req.filter_operator, 0, text_segment.docs.len, 0, session.cancellation)
    else
        try alloc.alloc(ScoredDoc, 0);
    defer freeScoredDocs(alloc, filter_hits);

    const exclusion_hits = if (req.exclusion_text) |text|
        try searchTextSegmentSpecAlloc(alloc, text_segment, text, req.exclusion_operator, 0, text_segment.docs.len, 0, session.cancellation)
    else
        try alloc.alloc(ScoredDoc, 0);
    defer freeScoredDocs(alloc, exclusion_hits);

    var allowed = std.StringHashMapUnmanaged(void).empty;
    defer allowed.deinit(alloc);
    if (req.filter_text != null) {
        for (filter_hits) |hit| try allowed.put(alloc, hit.doc_id, {});
    }

    var excluded = std.StringHashMapUnmanaged(void).empty;
    defer excluded.deinit(alloc);
    if (req.exclusion_text != null) {
        for (exclusion_hits) |hit| try excluded.put(alloc, hit.doc_id, {});
    }

    var filtered = std.ArrayListUnmanaged(ScoredDoc).empty;
    errdefer {
        for (filtered.items) |hit| alloc.free(hit.doc_id);
        filtered.deinit(alloc);
    }
    for (hits) |hit| {
        if (req.filter_prefix) |filter_prefix| {
            if (!std.mem.startsWith(u8, hit.doc_id, filter_prefix)) continue;
        }
        if (req.filter_text != null and !allowed.contains(hit.doc_id)) continue;
        if (req.exclusion_text != null and excluded.contains(hit.doc_id)) continue;
        try appendOwnedScoredDocAlloc(alloc, &filtered, hit.doc_id, hit.score, hit.distance);
    }
    return try filtered.toOwnedSlice(alloc);
}

fn applyPagedTextFilterSetsAlloc(alloc: Allocator, session: *runtime_mod.QuerySession, index: usize, hits: []const ScoredDoc, req: query_request.QueryRequest) ![]ScoredDoc {
    var allowed = std.StringHashMapUnmanaged(void).empty;
    defer allowed.deinit(alloc);
    var excluded = std.StringHashMapUnmanaged(void).empty;
    defer excluded.deinit(alloc);
    var filter_req = req;
    filter_req.offset = 0;
    filter_req.min_score = 0;
    filter_req.limit = std.math.cast(usize, session.manifest.stats.document_count) orelse return error.QueryCandidateBudgetExceeded;
    const required = if (req.filter_text) |text| blk: {
        filter_req.text = @constCast(text);
        filter_req.operator = req.filter_operator;
        break :blk try @import("../text_segment/paged.zig").searchAlloc(alloc, session, session.manifest.artifacts[index], filter_req);
    } else try alloc.alloc(ScoredDoc, 0);
    defer freeScoredDocs(alloc, required);
    for (required) |hit| try allowed.put(alloc, hit.doc_id, {});
    const rejected = if (req.exclusion_text) |text| blk: {
        filter_req.text = @constCast(text);
        filter_req.operator = req.exclusion_operator;
        break :blk try @import("../text_segment/paged.zig").searchAlloc(alloc, session, session.manifest.artifacts[index], filter_req);
    } else try alloc.alloc(ScoredDoc, 0);
    defer freeScoredDocs(alloc, rejected);
    for (rejected) |hit| try excluded.put(alloc, hit.doc_id, {});
    var result = std.ArrayListUnmanaged(ScoredDoc).empty;
    errdefer {
        for (result.items) |hit| alloc.free(hit.doc_id);
        result.deinit(alloc);
    }
    for (hits) |hit| {
        if ((req.filter_text != null and !allowed.contains(hit.doc_id)) or excluded.contains(hit.doc_id)) continue;
        const id = try alloc.dupe(u8, hit.doc_id);
        errdefer alloc.free(id);
        try result.append(alloc, .{ .doc_id = id, .score = hit.score, .distance = hit.distance });
    }
    return result.toOwnedSlice(alloc);
}

pub fn resolveTextArtifactIndex(
    session: *runtime_mod.QuerySession,
    req: query_request.QueryRequest,
) !usize {
    if (req.indexes) |indexes| {
        for (indexes) |index_name| {
            if (session.findNamedArtifactIndex(.text_segment, index_name)) |artifact_index| return artifact_index;
        }
    }
    if (session.manifest.stats.published_search_sources.findText()) |text_source| {
        if (session.findNamedArtifactIndex(.text_segment, text_source.index_name)) |artifact_index| return artifact_index;
    }
    return session.findArtifactIndex(.text_segment) orelse error.TextSegmentNotFound;
}

pub fn resolveVectorArtifactIndex(
    session: *runtime_mod.QuerySession,
    req: query_request.QueryRequest,
) !usize {
    if (req.indexes) |indexes| {
        for (indexes) |index_name| {
            if (session.findNamedArtifactIndex(.vector_segment, index_name)) |artifact_index| return artifact_index;
        }
    }
    if (session.manifest.stats.published_search_sources.findVector()) |vector_source| {
        if (session.findNamedArtifactIndex(.vector_segment, vector_source.index_name)) |artifact_index| return artifact_index;
    }
    return session.findArtifactIndex(.vector_segment) orelse error.VectorSegmentNotFound;
}

fn resolveSparseArtifactIndex(
    session: *runtime_mod.QuerySession,
    req: query_request.QueryRequest,
) !usize {
    if (req.indexes) |indexes| {
        for (indexes) |index_name| {
            if (session.findNamedArtifactIndex(.sparse_segment, index_name)) |artifact_index| return artifact_index;
        }
    }
    if (session.manifest.stats.published_search_sources.findSparse()) |sparse_source| {
        if (session.findNamedArtifactIndex(.sparse_segment, sparse_source.index_name)) |artifact_index| return artifact_index;
    }
    return session.findArtifactIndex(.sparse_segment) orelse error.SparseSegmentNotFound;
}

fn searchSparseSegmentAlloc(alloc: Allocator, sparse_segment: sparse_segment_mod.Segment, req: query_request.QueryRequest) ![]ScoredDoc {
    return try searchSparseSegmentSpecAlloc(
        alloc,
        sparse_segment,
        req.sparse orelse return error.SparseQueryRequired,
        req.offset,
        req.limit,
        req.min_score,
        .none,
    );
}

pub fn searchSparseSegmentDocIdsAlloc(
    alloc: Allocator,
    sparse_segment: sparse_segment_mod.Segment,
    sparse_query: []const query_request.SparseTermWeight,
    offset: usize,
    limit: usize,
    min_score: u32,
) ![]ScoredDoc {
    return try searchSparseSegmentDocIdsWithCancellationAlloc(
        alloc,
        sparse_segment,
        sparse_query,
        offset,
        limit,
        min_score,
        .none,
    );
}

pub fn searchSparseSegmentDocIdsWithCancellationAlloc(
    alloc: Allocator,
    sparse_segment: sparse_segment_mod.Segment,
    sparse_query: []const query_request.SparseTermWeight,
    offset: usize,
    limit: usize,
    min_score: u32,
    cancellation: CancellationToken,
) ![]ScoredDoc {
    return try searchSparseSegmentSpecAlloc(alloc, sparse_segment, sparse_query, offset, limit, min_score, cancellation);
}

fn searchSparseSegmentSpecAlloc(
    alloc: Allocator,
    sparse_segment: sparse_segment_mod.Segment,
    sparse_query: []const query_request.SparseTermWeight,
    offset: usize,
    limit: usize,
    min_score: u32,
    cancellation: CancellationToken,
) ![]ScoredDoc {
    try cancellation.check();
    if (sparse_query.len == 0) return try alloc.alloc(ScoredDoc, 0);

    const scores = try alloc.alloc(f32, sparse_segment.docs.len);
    defer alloc.free(scores);
    @memset(scores, 0);

    for (sparse_query, 0..) |feature, feature_index| {
        if (feature_index % 16 == 0) try cancellation.check();
        const normalized_term = try normalizeAlloc(alloc, feature.term);
        defer alloc.free(normalized_term);
        if (normalized_term.len == 0) continue;
        const maybe_term = findSparseTermEntry(sparse_segment, normalized_term);
        const term = maybe_term orelse continue;
        for (term.postings, 0..) |posting, posting_index| {
            if (posting_index % 64 == 0) try cancellation.check();
            scores[posting.doc_index] += posting.weight * feature.weight;
        }
    }

    var scored = std.ArrayListUnmanaged(ScoredDoc).empty;
    defer scored.deinit(alloc);
    errdefer freeOwnedScoredDocItems(alloc, scored.items);
    for (scores, 0..) |score, doc_index| {
        if (doc_index % 64 == 0) try cancellation.check();
        if (score <= 0) continue;
        try appendOwnedScoredDocAlloc(
            alloc,
            &scored,
            sparse_segment.docs[doc_index].doc_id,
            @intFromFloat(score * 1000.0),
            null,
        );
    }
    try cancellation.check();
    stable_sort.sort(ScoredDoc, scored.items, {}, lessScoredDoc);
    try cancellation.check();
    return try clipScoredDocsAlloc(alloc, scored.items, offset, limit, min_score);
}

fn searchSparseArtifactAlloc(
    alloc: Allocator,
    session: *runtime_mod.QuerySession,
    sparse_index: usize,
    req: query_request.QueryRequest,
) ![]ScoredDoc {
    if (session.manifest.artifacts[sparse_index].metadata_version == 2) return @import("../sparse_segment/paged.zig").searchAlloc(alloc, session, session.manifest.artifacts[sparse_index], req);

    const sparse_query = req.sparse orelse return error.SparseQueryRequired;
    if (sparse_query.len == 0) return try alloc.alloc(ScoredDoc, 0);

    const header_block_id = try sparseBlockIdAlloc(alloc, .header, 0);
    defer alloc.free(header_block_id);
    const header_bytes = try session.fetchArtifactBlockRangeAlloc(sparse_index, header_block_id, 0, 16);
    defer alloc.free(header_bytes);
    const header = try sparse_segment_mod.decodeHeader(header_bytes);

    const docs_offset: u64 = 16;
    const docs_block_id = try sparseBlockIdAlloc(alloc, .docs, 0);
    defer alloc.free(docs_block_id);
    const docs_bytes = try session.fetchArtifactBlockRangeAlloc(sparse_index, docs_block_id, docs_offset, header.docs_len);
    defer alloc.free(docs_bytes);
    const docs = try sparse_segment_mod.decodeDocsAlloc(alloc, header.doc_count, docs_bytes);
    defer {
        for (docs) |*doc| doc.deinit(alloc);
        alloc.free(docs);
    }

    const table_offset = docs_offset + header.docs_len;
    const table_len = sparse_segment_mod.termRecordLen() * @as(usize, @intCast(header.term_count));
    const table_block_id = try sparseBlockIdAlloc(alloc, .table, 0);
    defer alloc.free(table_block_id);
    const table_bytes = try session.fetchArtifactBlockRangeAlloc(sparse_index, table_block_id, table_offset, table_len);
    defer alloc.free(table_bytes);
    const term_records = try sparse_segment_mod.decodeTermTableAlloc(alloc, header.term_count, table_bytes);
    defer alloc.free(term_records);

    const terms_blob_offset = table_offset + table_len;
    const terms_block_id = try sparseBlockIdAlloc(alloc, .terms, 0);
    defer alloc.free(terms_block_id);
    const terms_bytes = try session.fetchArtifactBlockRangeAlloc(sparse_index, terms_block_id, terms_blob_offset, header.terms_blob_len);
    defer alloc.free(terms_bytes);

    const scores = try alloc.alloc(f32, docs.len);
    defer alloc.free(scores);
    @memset(scores, 0);

    for (sparse_query, 0..) |feature, feature_index| {
        if (feature_index % 16 == 0) try session.checkCancellation();
        const normalized_term = try normalizeAlloc(alloc, feature.term);
        defer alloc.free(normalized_term);
        if (normalized_term.len == 0) continue;
        const maybe_match = try findSparseTermRecord(term_records, terms_bytes, normalized_term);
        const match = maybe_match orelse continue;
        const postings_block_id = try sparseBlockIdAlloc(alloc, .postings, match.term_index);
        defer alloc.free(postings_block_id);
        const postings_bytes = try session.fetchArtifactBlockRangeAlloc(
            sparse_index,
            postings_block_id,
            match.record.postings_offset,
            match.record.postings_len,
        );
        defer alloc.free(postings_bytes);
        const postings = try sparse_segment_mod.decodePostingBlockAlloc(alloc, match.record.doc_freq, postings_bytes);
        defer alloc.free(postings);
        for (postings, 0..) |posting, posting_index| {
            if (posting_index % 64 == 0) try session.checkCancellation();
            scores[posting.doc_index] += posting.weight * feature.weight;
        }
    }

    var scored = std.ArrayListUnmanaged(ScoredDoc).empty;
    defer scored.deinit(alloc);
    errdefer freeOwnedScoredDocItems(alloc, scored.items);
    for (scores, 0..) |score, doc_index| {
        if (doc_index % 64 == 0) try session.checkCancellation();
        if (score <= 0) continue;
        try appendOwnedScoredDocAlloc(
            alloc,
            &scored,
            docs[doc_index].doc_id,
            @intFromFloat(score * 1000.0),
            null,
        );
    }
    stable_sort.sort(ScoredDoc, scored.items, {}, lessScoredDoc);
    return try clipScoredDocsAlloc(alloc, scored.items, req.offset, req.limit, req.min_score);
}

fn searchVectorSegmentAlloc(
    alloc: Allocator,
    vector_segment: vector_segment_mod.Segment,
    req: query_request.QueryRequest,
    query_vector: []const f32,
    cancellation: CancellationToken,
    stats: *SearchExecutionStats,
) ![]ScoredDoc {
    try cancellation.check();
    if (query_vector.len != vector_segment.dims) return error.VectorDimsMismatch;
    if (vector_segment.clusters.len == 0) return try alloc.alloc(ScoredDoc, 0);
    const effective_query = try normalizedCosineQueryAlloc(alloc, vector_segment.metric, query_vector);
    defer if (vector_segment.metric == .cosine) alloc.free(@constCast(effective_query));
    const query_measure = vectorQueryMeasure(effective_query, vector_segment.metric);

    const has_quantized = for (vector_segment.clusters) |cluster| {
        if (cluster.quantized_set.len != 0) break true;
    } else false;
    var quantizer: ?vector_quantizer.RaBitQuantizer = if (has_quantized) try vector_quantizer.RaBitQuantizer.init(alloc, @intCast(vector_segment.dims), 42, vector_segment.metric) else null;
    defer if (quantizer) |*q| q.deinit();

    var clusters = try alloc.alloc(ScoredCluster, vector_segment.clusters.len);
    defer alloc.free(clusters);
    for (vector_segment.clusters, 0..) |cluster, idx| {
        if (idx % 64 == 0) try cancellation.check();
        clusters[idx] = .{
            .cluster_index = idx,
            .score = routingScoreForQuery(effective_query, query_measure, cluster.centroid, vector_segment.metric),
        };
    }
    try cancellation.check();
    stable_sort.sort(ScoredCluster, clusters, {}, lessScoredCluster);
    try cancellation.check();
    const probes = effectiveProbeCount(req, vector_segment.base_probe_count, clusters);
    stats.actual_probe_count = probes;

    var candidates = std.ArrayListUnmanaged(ApproxCandidate).empty;
    defer candidates.deinit(alloc);
    const needed = boundedRequestedCount(vector_segment.entries.len, req.offset, req.limit);
    for (clusters[0..probes], 0..) |cluster_hit, probe_rank| {
        try cancellation.check();
        const cluster = vector_segment.clusters[cluster_hit.cluster_index];
        const start: usize = cluster.start_index;
        const end: usize = start + cluster.entry_count;
        if (start >= end) continue;

        if (cluster.quantized_set.len > 0) {
            var quantized = try vector_proto.RaBitQuantizedVectorSet.decode(alloc, cluster.quantized_set);
            defer quantized.deinit(alloc);
            const count = end - start;
            const distances = try alloc.alloc(f32, count);
            defer alloc.free(distances);
            const error_bounds = try alloc.alloc(f32, count);
            defer alloc.free(error_bounds);
            try cancellation.check();
            try quantizer.?.estimateDistancesCancellable(
                &quantized,
                effective_query,
                distances,
                error_bounds,
                vectorQuantizerCancellation(cancellation),
            );
            try cancellation.check();
            var local_candidates = std.ArrayListUnmanaged(ApproxCandidate).empty;
            defer local_candidates.deinit(alloc);
            for (distances, error_bounds, 0..) |distance, error_bound, idx| {
                if (idx % 64 == 0) try cancellation.check();
                try local_candidates.append(alloc, .{
                    .cluster_index = cluster_hit.cluster_index,
                    .local_index = idx,
                    .distance = distance,
                    .error_bound = error_bound,
                });
            }
            try cancellation.check();
            stable_sort.sort(ApproxCandidate, local_candidates.items, {}, lessApproxCandidate);
            try cancellation.check();
            const local_cap = if (normalizedSearchEffort(req.search_effort) == 1) local_candidates.items.len else clusterCandidateCap(local_candidates.items, cluster, needed, probes, probe_rank);
            stats.quantized_candidate_count += local_candidates.items.len;
            if (local_cap < local_candidates.items.len) stats.cluster_prune_count += 1;
            for (local_candidates.items[0..@min(local_candidates.items.len, local_cap)]) |candidate| {
                try candidates.append(alloc, candidate);
            }
            continue;
        }

        for (start..end, 0..) |entry_index, local_index| {
            if (local_index % 64 == 0) try cancellation.check();
            const entry = vector_segment.entries[entry_index];
            try candidates.append(alloc, .{
                .cluster_index = cluster_hit.cluster_index,
                .local_index = entry_index - start,
                .distance = vector_types.distanceToQuery(effective_query, query_measure, entry.vector, vector_segment.metric),
                .error_bound = 0,
            });
        }
    }

    if (candidates.items.len == 0) return try alloc.alloc(ScoredDoc, 0);

    try cancellation.check();
    stable_sort.sort(ApproxCandidate, candidates.items, {}, lessApproxCandidate);
    try cancellation.check();
    const shortlist_count = if (normalizedSearchEffort(req.search_effort) == 1) candidates.items.len else vectorShortlistCount(candidates.items.len, probes, req.limit, req.offset, vector_segment.shortlist_multiplier);
    stats.actual_shortlist_count = shortlist_count;

    // The decoded blocks stay pinned until the selected IDs are copied.
    var scored: ranking.TopDocs = .{ .capacity = needed };
    defer scored.deinit(alloc);
    var exact_blocks = try alloc.alloc(?[]vector_segment_mod.Entry, vector_segment.clusters.len);
    defer {
        for (exact_blocks) |maybe_block| {
            if (maybe_block) |block| {
                for (block) |*entry| entry.deinit(alloc);
                alloc.free(block);
            }
        }
        alloc.free(exact_blocks);
    }
    @memset(exact_blocks, null);

    for (candidates.items[0..shortlist_count], 0..) |candidate, candidate_index| {
        if (candidate_index % 64 == 0) try cancellation.check();
        if (normalizedSearchEffort(req.search_effort) != 1 and optimisticScoreCannotBeatFloor(candidate, vector_segment.metric, scored.items.items, needed)) break;
        if (exact_blocks[candidate.cluster_index] == null) {
            const cluster = vector_segment.clusters[candidate.cluster_index];
            exact_blocks[candidate.cluster_index] = try vector_segment_mod.decodeExactEntriesAlloc(
                alloc,
                vector_segment.dims,
                @intCast(cluster.entry_count),
                cluster.exact_entries,
            );
        }
        const block = exact_blocks[candidate.cluster_index].?;
        const entry = block[candidate.local_index];
        const similarity = similarityForQuery(effective_query, query_measure, entry.vector, vector_segment.metric);
        if (!(similarity > 0)) continue;
        const distance = vector_types.distanceToQuery(effective_query, query_measure, entry.vector, vector_segment.metric);
        stats.exact_rerank_count += 1;
        try scored.add(alloc, .{ .doc_id = entry.doc_id, .score = scoreFromSimilarity(similarity), .distance = distance });
    }
    return copyRankedPage(alloc, scored.sorted(), req.offset, req.limit, req.min_score);
}

pub fn searchVectorSegmentDocIdsAlloc(
    alloc: Allocator,
    vector_segment: vector_segment_mod.Segment,
    query_vector: []const f32,
    offset: usize,
    limit: usize,
    min_score: u32,
    num_probes: u32,
    search_effort: ?f32,
    stats: *SearchExecutionStats,
) ![]ScoredDoc {
    return try searchVectorSegmentDocIdsWithCancellationAlloc(
        alloc,
        vector_segment,
        query_vector,
        offset,
        limit,
        min_score,
        num_probes,
        search_effort,
        stats,
        .none,
    );
}

pub fn searchVectorSegmentDocIdsWithCancellationAlloc(
    alloc: Allocator,
    vector_segment: vector_segment_mod.Segment,
    query_vector: []const f32,
    offset: usize,
    limit: usize,
    min_score: u32,
    num_probes: u32,
    search_effort: ?f32,
    stats: *SearchExecutionStats,
    cancellation: CancellationToken,
) ![]ScoredDoc {
    const req = query_request.QueryRequest{
        .text = @constCast(""),
        .vector = @constCast(query_vector),
        .offset = offset,
        .limit = limit,
        .min_score = min_score,
        .num_probes = num_probes,
        .search_effort = search_effort,
    };
    return try searchVectorSegmentAlloc(alloc, vector_segment, req, query_vector, cancellation, stats);
}

fn searchVectorArtifactAlloc(
    alloc: Allocator,
    session: *runtime_mod.QuerySession,
    vector_index: usize,
    req: query_request.QueryRequest,
    query_vector: []const f32,
    stats: *SearchExecutionStats,
) ![]ScoredDoc {
    if (session.manifest.artifacts[vector_index].metadata_version == 2) return @import("../vector_segment/paged.zig").searchAlloc(alloc, session, session.manifest.artifacts[vector_index], req, stats);

    const header_block_id = try vectorBlockIdAlloc(alloc, .header, 0);
    defer alloc.free(header_block_id);
    const header_bytes = try session.fetchArtifactBlockRangeAlloc(vector_index, header_block_id, 0, vector_segment_mod.header_len);
    defer alloc.free(header_bytes);
    const header = try vector_segment_mod.decodeHeader(header_bytes);
    if (query_vector.len != header.dims) return error.VectorDimsMismatch;
    if (header.cluster_count == 0) return try alloc.alloc(ScoredDoc, 0);
    const effective_query = try normalizedCosineQueryAlloc(alloc, header.metric, query_vector);
    defer if (header.metric == .cosine) alloc.free(@constCast(effective_query));
    const query_measure = vectorQueryMeasure(effective_query, header.metric);

    const table_len = vector_segment_mod.clusterRecordLen(header.dims) * @as(usize, @intCast(header.cluster_count));
    const table_block_id = try vectorBlockIdAlloc(alloc, .table, 0);
    defer alloc.free(table_block_id);
    const table_bytes = try session.fetchArtifactBlockRangeAlloc(vector_index, table_block_id, vector_segment_mod.header_len, table_len);
    defer alloc.free(table_bytes);
    const clusters = try vector_segment_mod.decodeClusterTableAlloc(alloc, header.dims, header.cluster_count, table_bytes);
    defer {
        for (clusters) |*cluster| cluster.deinit(alloc);
        alloc.free(clusters);
    }

    var quantizer = try vector_quantizer.RaBitQuantizer.init(alloc, @intCast(header.dims), 42, header.metric);
    defer quantizer.deinit();

    var ranked_clusters = try alloc.alloc(ScoredCluster, clusters.len);
    defer alloc.free(ranked_clusters);
    for (clusters, 0..) |cluster, idx| {
        if (idx % 64 == 0) try session.checkCancellation();
        ranked_clusters[idx] = .{
            .cluster_index = idx,
            .score = routingScoreForQuery(effective_query, query_measure, cluster.centroid, header.metric),
        };
    }
    stable_sort.sort(ScoredCluster, ranked_clusters, {}, lessScoredCluster);
    const probes = effectiveProbeCount(req, header.base_probe_count, ranked_clusters);
    stats.actual_probe_count = probes;

    var candidates = std.ArrayListUnmanaged(ApproxCandidate).empty;
    defer candidates.deinit(alloc);
    const needed = boundedRequestedCount(@intCast(header.entry_count), req.offset, req.limit);
    for (ranked_clusters[0..probes], 0..) |cluster_hit, probe_rank| {
        try session.checkCancellation();
        const cluster = clusters[cluster_hit.cluster_index];
        if (cluster.entry_count == 0) continue;

        if (cluster.quantized_len > 0) {
            const quantized_block_id = try vectorBlockIdAlloc(alloc, .quantized, cluster_hit.cluster_index);
            defer alloc.free(quantized_block_id);
            const quantized_bytes = try session.fetchArtifactBlockRangeAlloc(
                vector_index,
                quantized_block_id,
                cluster.quantized_offset,
                cluster.quantized_len,
            );
            defer alloc.free(quantized_bytes);
            var quantized = try vector_proto.RaBitQuantizedVectorSet.decode(alloc, quantized_bytes);
            defer quantized.deinit(alloc);
            const count: usize = @intCast(cluster.entry_count);
            const distances = try alloc.alloc(f32, count);
            defer alloc.free(distances);
            const error_bounds = try alloc.alloc(f32, count);
            defer alloc.free(error_bounds);
            try quantizer.estimateDistancesCancellable(
                &quantized,
                effective_query,
                distances,
                error_bounds,
                quantizerCancellation(session),
            );
            var local_candidates = std.ArrayListUnmanaged(ApproxCandidate).empty;
            defer local_candidates.deinit(alloc);
            for (distances, error_bounds, 0..) |distance, error_bound, idx| {
                if (idx % 64 == 0) try session.checkCancellation();
                try local_candidates.append(alloc, .{
                    .cluster_index = cluster_hit.cluster_index,
                    .local_index = idx,
                    .distance = distance,
                    .error_bound = error_bound,
                });
            }
            stable_sort.sort(ApproxCandidate, local_candidates.items, {}, lessApproxCandidate);
            const local_cap = if (normalizedSearchEffort(req.search_effort) == 1) local_candidates.items.len else clusterCandidateCap(local_candidates.items, cluster, needed, probes, probe_rank);
            stats.quantized_candidate_count += local_candidates.items.len;
            if (local_cap < local_candidates.items.len) stats.cluster_prune_count += 1;
            for (local_candidates.items[0..@min(local_candidates.items.len, local_cap)]) |candidate| {
                try candidates.append(alloc, candidate);
            }
            continue;
        }

        const exact_block_id = try vectorBlockIdAlloc(alloc, .exact, cluster_hit.cluster_index);
        defer alloc.free(exact_block_id);
        const exact_bytes = try session.fetchArtifactBlockRangeAlloc(
            vector_index,
            exact_block_id,
            cluster.exact_entries_offset,
            cluster.exact_entries_len,
        );
        defer alloc.free(exact_bytes);
        const exact_entries = try vector_segment_mod.decodeExactEntriesAlloc(
            alloc,
            header.dims,
            @intCast(cluster.entry_count),
            exact_bytes,
        );
        defer {
            for (exact_entries) |*entry| entry.deinit(alloc);
            alloc.free(exact_entries);
        }
        for (exact_entries, 0..) |entry, idx| {
            if (idx % 64 == 0) try session.checkCancellation();
            try candidates.append(alloc, .{
                .cluster_index = cluster_hit.cluster_index,
                .local_index = idx,
                .distance = vector_types.distanceToQuery(effective_query, query_measure, entry.vector, header.metric),
                .error_bound = 0,
            });
        }
    }

    if (candidates.items.len == 0) return try alloc.alloc(ScoredDoc, 0);

    stable_sort.sort(ApproxCandidate, candidates.items, {}, lessApproxCandidate);
    const shortlist_count = if (normalizedSearchEffort(req.search_effort) == 1) candidates.items.len else vectorShortlistCount(candidates.items.len, probes, req.limit, req.offset, header.shortlist_multiplier);
    stats.actual_shortlist_count = shortlist_count;

    // The same document can appear in multiple artifact blocks. Count
    // distinct winners before the floor becomes eligible for pruning.
    var scored: ranking.OwnedTopDocs = .{ .capacity = needed, .max_id_bytes = std.math.maxInt(usize) };
    defer scored.deinit(alloc);
    var exact_blocks = try alloc.alloc(?[]vector_segment_mod.Entry, clusters.len);
    defer {
        for (exact_blocks) |maybe_block| {
            if (maybe_block) |block| {
                for (block) |*entry| entry.deinit(alloc);
                alloc.free(block);
            }
        }
        alloc.free(exact_blocks);
    }
    @memset(exact_blocks, null);

    for (candidates.items[0..shortlist_count], 0..) |candidate, candidate_index| {
        if (candidate_index % 64 == 0) try session.checkCancellation();
        if (normalizedSearchEffort(req.search_effort) != 1 and optimisticScoreCannotBeatFloor(candidate, header.metric, scored.rows.items, needed)) break;
        if (exact_blocks[candidate.cluster_index] == null) {
            const cluster = clusters[candidate.cluster_index];
            const exact_block_id = try vectorBlockIdAlloc(alloc, .exact, candidate.cluster_index);
            defer alloc.free(exact_block_id);
            const exact_bytes = try session.fetchArtifactBlockRangeAlloc(vector_index, exact_block_id, cluster.exact_entries_offset, cluster.exact_entries_len);
            defer alloc.free(exact_bytes);
            exact_blocks[candidate.cluster_index] = try vector_segment_mod.decodeExactEntriesAlloc(
                alloc,
                header.dims,
                @intCast(cluster.entry_count),
                exact_bytes,
            );
        }
        const block = exact_blocks[candidate.cluster_index].?;
        const entry = block[candidate.local_index];
        const similarity = similarityForQuery(effective_query, query_measure, entry.vector, header.metric);
        if (!(similarity > 0)) continue;
        const distance = vector_types.distanceToQuery(effective_query, query_measure, entry.vector, header.metric);
        stats.exact_rerank_count += 1;
        try scored.add(alloc, .{ .doc_id = entry.doc_id, .score = scoreFromSimilarity(similarity), .distance = distance });
    }
    stable_sort.sort(ScoredDoc, scored.rows.items, {}, lessScoredDoc);
    const clipped = try clipScoredDocsAlloc(alloc, scored.rows.items, req.offset, req.limit, req.min_score);
    // clipScoredDocsAlloc freed skipped IDs and transferred the winners.
    scored.rows.clearRetainingCapacity();
    return clipped;
}

fn warmVectorArtifact(
    session: *runtime_mod.QuerySession,
    vector_index: usize,
    req: query_request.QueryRequest,
    query_vector: []const f32,
) !void {
    if (session.manifest.artifacts[vector_index].metadata_version == 2) return;

    const alloc = session.alloc;
    const header_block_id = try vectorBlockIdAlloc(alloc, .header, 0);
    defer alloc.free(header_block_id);
    const header_bytes = try session.fetchArtifactBlockRangeAlloc(vector_index, header_block_id, 0, vector_segment_mod.header_len);
    defer alloc.free(header_bytes);
    const header = try vector_segment_mod.decodeHeader(header_bytes);
    if (query_vector.len != header.dims) return error.VectorDimsMismatch;
    if (header.cluster_count == 0) return;
    const effective_query = try normalizedCosineQueryAlloc(alloc, header.metric, query_vector);
    defer if (header.metric == .cosine) alloc.free(@constCast(effective_query));
    const query_measure = vectorQueryMeasure(effective_query, header.metric);

    const table_len = vector_segment_mod.clusterRecordLen(header.dims) * @as(usize, @intCast(header.cluster_count));
    const table_block_id = try vectorBlockIdAlloc(alloc, .table, 0);
    defer alloc.free(table_block_id);
    const table_bytes = try session.fetchArtifactBlockRangeAlloc(vector_index, table_block_id, vector_segment_mod.header_len, table_len);
    defer alloc.free(table_bytes);
    const clusters = try vector_segment_mod.decodeClusterTableAlloc(alloc, header.dims, header.cluster_count, table_bytes);
    defer {
        for (clusters) |*cluster| cluster.deinit(alloc);
        alloc.free(clusters);
    }

    var ranked_clusters = try alloc.alloc(ScoredCluster, clusters.len);
    defer alloc.free(ranked_clusters);
    for (clusters, 0..) |cluster, idx| {
        ranked_clusters[idx] = .{
            .cluster_index = idx,
            .score = routingScoreForQuery(effective_query, query_measure, cluster.centroid, header.metric),
        };
    }
    stable_sort.sort(ScoredCluster, ranked_clusters, {}, lessScoredCluster);
    const probes = effectiveProbeCount(req, header.base_probe_count, ranked_clusters);

    for (ranked_clusters[0..probes]) |cluster_hit| {
        const cluster = clusters[cluster_hit.cluster_index];
        if (cluster.quantized_len > 0) {
            const quantized_block_id = try vectorBlockIdAlloc(alloc, .quantized, cluster_hit.cluster_index);
            defer alloc.free(quantized_block_id);
            const quantized = try session.fetchArtifactBlockRangeAlloc(
                vector_index,
                quantized_block_id,
                cluster.quantized_offset,
                cluster.quantized_len,
            );
            alloc.free(quantized);
        }
        if (cluster.exact_entries_len > 0) {
            const exact_block_id = try vectorBlockIdAlloc(alloc, .exact, cluster_hit.cluster_index);
            defer alloc.free(exact_block_id);
            const exact = try session.fetchArtifactBlockRangeAlloc(
                vector_index,
                exact_block_id,
                cluster.exact_entries_offset,
                cluster.exact_entries_len,
            );
            alloc.free(exact);
        }
    }
}

fn warmSparseArtifact(session: *runtime_mod.QuerySession, sparse_index: usize, req: query_request.QueryRequest) !void {
    if (session.manifest.artifacts[sparse_index].metadata_version == 2) return;

    const alloc = session.alloc;
    const sparse_query = req.sparse orelse return error.SparseQueryRequired;
    if (sparse_query.len == 0) return;

    const header_block_id = try sparseBlockIdAlloc(alloc, .header, 0);
    defer alloc.free(header_block_id);
    const header_bytes = try session.fetchArtifactBlockRangeAlloc(sparse_index, header_block_id, 0, 16);
    defer alloc.free(header_bytes);
    const header = try sparse_segment_mod.decodeHeader(header_bytes);

    const docs_offset: u64 = 16;
    const docs_block_id = try sparseBlockIdAlloc(alloc, .docs, 0);
    defer alloc.free(docs_block_id);
    const docs = try session.fetchArtifactBlockRangeAlloc(sparse_index, docs_block_id, docs_offset, header.docs_len);
    alloc.free(docs);

    const table_offset = docs_offset + header.docs_len;
    const table_len = sparse_segment_mod.termRecordLen() * @as(usize, @intCast(header.term_count));
    const table_block_id = try sparseBlockIdAlloc(alloc, .table, 0);
    defer alloc.free(table_block_id);
    const table_bytes = try session.fetchArtifactBlockRangeAlloc(sparse_index, table_block_id, table_offset, table_len);
    defer alloc.free(table_bytes);
    const term_records = try sparse_segment_mod.decodeTermTableAlloc(alloc, header.term_count, table_bytes);
    defer alloc.free(term_records);

    const terms_blob_offset = table_offset + table_len;
    const terms_block_id = try sparseBlockIdAlloc(alloc, .terms, 0);
    defer alloc.free(terms_block_id);
    const terms_bytes = try session.fetchArtifactBlockRangeAlloc(sparse_index, terms_block_id, terms_blob_offset, header.terms_blob_len);
    defer alloc.free(terms_bytes);

    for (sparse_query) |feature| {
        const normalized_term = try normalizeAlloc(alloc, feature.term);
        defer alloc.free(normalized_term);
        if (normalized_term.len == 0) continue;
        const maybe_match = try findSparseTermRecord(term_records, terms_bytes, normalized_term);
        const match = maybe_match orelse continue;
        const postings_block_id = try sparseBlockIdAlloc(alloc, .postings, match.term_index);
        defer alloc.free(postings_block_id);
        const postings = try session.fetchArtifactBlockRangeAlloc(
            sparse_index,
            postings_block_id,
            match.record.postings_offset,
            match.record.postings_len,
        );
        alloc.free(postings);
    }
}

const VectorBlockKind = enum {
    header,
    table,
    quantized,
    exact,
};

fn vectorBlockIdAlloc(alloc: Allocator, kind: VectorBlockKind, cluster_index: usize) ![]u8 {
    return switch (kind) {
        .header => try alloc.dupe(u8, "vector-header"),
        .table => try alloc.dupe(u8, "vector-table"),
        .quantized => try std.fmt.allocPrint(alloc, "vector-cluster-{d}-quantized", .{cluster_index}),
        .exact => try std.fmt.allocPrint(alloc, "vector-cluster-{d}-exact", .{cluster_index}),
    };
}

const SparseBlockKind = enum {
    header,
    docs,
    table,
    terms,
    postings,
};

fn sparseBlockIdAlloc(alloc: Allocator, kind: SparseBlockKind, term_index: usize) ![]u8 {
    return switch (kind) {
        .header => try alloc.dupe(u8, "sparse-header"),
        .docs => try alloc.dupe(u8, "sparse-docs"),
        .table => try alloc.dupe(u8, "sparse-table"),
        .terms => try alloc.dupe(u8, "sparse-terms"),
        .postings => try std.fmt.allocPrint(alloc, "sparse-term-{d}-postings", .{term_index}),
    };
}

const SparseTermMatch = struct {
    term_index: usize,
    record: sparse_segment_mod.TermRecord,
};

fn findSparseTermRecord(
    term_records: []const sparse_segment_mod.TermRecord,
    terms_blob: []const u8,
    term: []const u8,
) !?SparseTermMatch {
    for (term_records, 0..) |record, idx| {
        const candidate = try sparse_segment_mod.termBytes(terms_blob, record);
        const order = std.mem.order(u8, candidate, term);
        if (order == .eq) return .{ .term_index = idx, .record = record };
        if (order == .gt) break;
    }
    return null;
}

fn metricScore(lhs: []const f32, rhs: []const f32, metric: vector_types.DistanceMetric) f32 {
    return switch (metric) {
        .l2_squared => -vector_types.distance(lhs, rhs, .l2_squared),
        .inner_product => vector_types.dot(lhs, rhs),
        .cosine => vector_types.cosineSimilarity(lhs, rhs),
    };
}

pub fn normalizedCosineQueryAlloc(
    alloc: Allocator,
    metric: vector_types.DistanceMetric,
    query: []const f32,
) ![]const f32 {
    if (metric != .cosine) return query;
    const normalized = try alloc.dupe(f32, query);
    _ = vector_types.normalize(normalized);
    return normalized;
}

pub fn vectorQueryMeasure(query: []const f32, metric: vector_types.DistanceMetric) f32 {
    return switch (metric) {
        .l2_squared => vector_types.dot(query, query),
        .inner_product => 0,
        .cosine => vector_types.norm(query),
    };
}

pub fn routingScoreForQuery(
    query: []const f32,
    query_measure: f32,
    candidate: []const f32,
    metric: vector_types.DistanceMetric,
) f32 {
    return switch (metric) {
        .l2_squared => -vector_types.distanceToQuery(query, query_measure, candidate, .l2_squared),
        .inner_product => vector_types.dot(query, candidate),
        .cosine => 1.0 - vector_types.distanceToQuery(query, query_measure, candidate, .cosine),
    };
}

fn similarityForMetric(lhs: []const f32, rhs: []const f32, metric: vector_types.DistanceMetric) f32 {
    return switch (metric) {
        .l2_squared => 1.0 / (1.0 + vector_types.distance(lhs, rhs, .l2_squared)),
        .inner_product => vector_types.dot(lhs, rhs),
        .cosine => vector_types.cosineSimilarity(lhs, rhs),
    };
}

pub fn similarityForQuery(
    query: []const f32,
    query_measure: f32,
    candidate: []const f32,
    metric: vector_types.DistanceMetric,
) f32 {
    return switch (metric) {
        .l2_squared => 1.0 / (1.0 + vector_types.distanceToQuery(query, query_measure, candidate, .l2_squared)),
        .inner_product => vector_types.dot(query, candidate),
        .cosine => 1.0 - vector_types.distanceToQuery(query, query_measure, candidate, .cosine),
    };
}

fn vectorShortlistCount(candidate_count: usize, probes: usize, limit: usize, offset: usize, shortlist_multiplier: u32) usize {
    if (candidate_count == 0) return 0;
    const needed = boundedRequestedCount(candidate_count, offset, limit);
    const multiplier: usize = @max(@as(usize, 2), shortlist_multiplier);
    const probe_budget = @max(saturatingMul(probes, multiplier), saturatingAdd(probes, needed));
    const shortlist = @max(saturatingAdd(needed, 4), @max(saturatingMul(needed, multiplier), probe_budget));
    return @min(candidate_count, shortlist);
}

fn boundedRequestedCount(candidate_count: usize, offset: usize, limit: usize) usize {
    return @min(candidate_count, saturatingAdd(offset, limit));
}

fn saturatingAdd(a: usize, b: usize) usize {
    return std.math.add(usize, a, b) catch std.math.maxInt(usize);
}

fn saturatingMul(a: usize, b: usize) usize {
    return std.math.mul(usize, a, b) catch std.math.maxInt(usize);
}

fn clusterCandidateCap(
    candidates: []const ApproxCandidate,
    cluster: vector_segment_mod.Cluster,
    needed: usize,
    probes: usize,
    probe_rank: usize,
) usize {
    if (candidates.len == 0) return 0;
    const base_needed = @max(@as(usize, 1), needed);
    const base = std.math.divCeil(usize, saturatingMul(base_needed, 2), @max(@as(usize, 1), probes)) catch base_needed;
    const rank_bonus: usize = if (probe_rank < 2) 4 else if (probe_rank < 4) 2 else 0;
    var cap = @min(candidates.len, @max(@as(usize, 4), saturatingAdd(base, rank_bonus)));
    if (cap >= candidates.len) return candidates.len;

    const best_distance = optimisticDistance(candidates[0]);
    const boundary_distance = optimisticDistance(candidates[cap - 1]);
    const tail_distance = optimisticDistance(candidates[candidates.len - 1]);
    const total_spread = @max(@as(f32, 0.0001), tail_distance - best_distance);
    const kept_spread = @max(@as(f32, 0), boundary_distance - best_distance);
    const spread_ratio = kept_spread / total_spread;
    const cluster_spread = @max(@as(f32, 0), cluster.routing_distance_max - cluster.routing_distance_min);
    const avg_distance_bias = @max(@as(f32, 0), cluster.routing_distance_avg - cluster.routing_distance_min);

    if (spread_ratio < 0.25 or cluster_spread < 0.08 or avg_distance_bias < 0.05) {
        cap = saturatingAdd(cap, @max(@as(usize, 2), cap / 2));
    } else if ((spread_ratio > 0.75 or avg_distance_bias > 0.25) and cap > 4) {
        cap -= @max(@as(usize, 1), cap / 4);
    }
    return @min(candidates.len, @max(@as(usize, 4), cap));
}

fn optimisticDistance(candidate: ApproxCandidate) f32 {
    return @max(@as(f32, 0), candidate.distance - candidate.error_bound);
}

pub fn effectiveProbeCount(req: query_request.QueryRequest, minimum_hint: u32, ranked_clusters: []const ScoredCluster) usize {
    const cluster_count = ranked_clusters.len;
    if (cluster_count == 0) return 0;
    const auto = autoProbeCount(cluster_count);
    const hinted = @max(@as(usize, minimum_hint), auto);
    const requested = resolveRequestedProbeCount(req, cluster_count);
    var probes = if (requested == 0) hinted else @max(@as(usize, requested), hinted);
    probes = @min(cluster_count, @max(@as(usize, 1), probes));
    const max_probe_budget = @min(cluster_count, @max(probes, saturatingMul(probes, 2)));
    while (probes < max_probe_budget) : (probes += 1) {
        const prev = ranked_clusters[probes - 1].score;
        const next = ranked_clusters[probes].score;
        if ((prev - next) > probeScoreGapTolerance(ranked_clusters[0].score, prev)) break;
    }
    return probes;
}

fn resolveRequestedProbeCount(req: query_request.QueryRequest, cluster_count: usize) u32 {
    const effort = normalizedSearchEffort(req.search_effort) orelse return req.num_probes;
    if (cluster_count == 0) return 0;
    if (effort == 0) return 1;
    if (effort >= 1) return std.math.cast(u32, cluster_count) orelse std.math.maxInt(u32);
    const balanced: f32 = 0.5;
    const min_probes: u32 = 1;
    const balanced_probes: u32 = @max(min_probes, req.num_probes);
    const max_probes: u32 = std.math.cast(u32, cluster_count) orelse std.math.maxInt(u32);
    if (effort <= balanced) {
        const ratio = effort / balanced;
        return min_probes + @as(u32, @intFromFloat(@as(f32, @floatFromInt(balanced_probes - min_probes)) * ratio));
    }
    const ratio = (effort - balanced) / (1 - balanced);
    const span = max_probes -| balanced_probes;
    return @min(max_probes, balanced_probes + @as(u32, @intFromFloat(@as(f32, @floatFromInt(span)) * ratio)));
}

fn normalizedSearchEffort(effort: ?f32) ?f32 {
    const value = effort orelse return null;
    if (std.math.isNan(value)) return null;
    if (value < 0) return 0;
    if (value > 1) return 1;
    return value;
}

fn autoProbeCount(cluster_count: usize) usize {
    if (cluster_count <= 2) return cluster_count;
    const logish: usize = @intFromFloat(@ceil(std.math.log2(@as(f64, @floatFromInt(cluster_count)))));
    return @min(cluster_count, @max(@as(usize, 2), logish + 1));
}

fn probeScoreGapTolerance(best: f32, current: f32) f32 {
    const scale = @max(@abs(best), @abs(current));
    return @max(@as(f32, 0.02), scale * 0.08);
}

fn optimisticScoreCannotBeatFloor(
    candidate: ApproxCandidate,
    metric: vector_types.DistanceMetric,
    scored: []const ScoredDoc,
    needed: usize,
) bool {
    if (needed == 0 or scored.len < needed) return false;
    const optimistic_distance = if (metric == .inner_product) candidate.distance - candidate.error_bound else @max(@as(f32, 0), candidate.distance - candidate.error_bound);
    return scoreFromSimilarity(vector_types.similarityFromDistance(optimistic_distance, metric)) < scored[0].score;
}

pub fn scoreFromSimilarity(similarity: f32) u32 {
    if (!(similarity > 0)) return 0;
    const scaled = similarity * 1000.0;
    // maxInt(u32) rounds up in f32; clamp before converting that endpoint.
    if (scaled >= @as(f32, @floatFromInt(std.math.maxInt(u32)))) return std.math.maxInt(u32);
    return @intFromFloat(scaled);
}

const reciprocal_rank_k: f32 = 60.0;

/// Consume a lane even on error. The map keeps the first occurrence of
/// each owned ID, so deep prefixes do not need a second copy of every ID.
fn fuseOwnedHits(
    alloc: Allocator,
    merged: *std.StringArrayHashMapUnmanaged(f32),
    hits: []ScoredDoc,
    weight: f32,
    strategy: query_request.QueryFusionStrategy,
) !void {
    if (!(weight > 0)) return freeScoredDocs(alloc, hits);
    defer alloc.free(hits);
    for (hits, 0..) |hit, rank| {
        errdefer freeOwnedScoredDocItems(alloc, hits[rank..]);
        const contribution = switch (strategy) {
            .weighted_rrf => weight / (reciprocal_rank_k + @as(f32, @floatFromInt(rank + 1))),
            .weighted_sum => weight * @as(f32, @floatFromInt(hit.score)),
        };
        const entry = try merged.getOrPut(alloc, hit.doc_id);
        if (entry.found_existing) {
            entry.value_ptr.* += contribution;
            alloc.free(hit.doc_id);
        } else entry.value_ptr.* = contribution;
    }
}

pub const FusionTest = if (@import("builtin").is_test) struct {
    pub const copy = copyRankedPage;
    pub const consume = fuseOwnedHits;
    pub const finish = ownedScoredDocsFromFloatMap;
    pub const release = freeScoredDocs;
    pub const deinit = freeScoreMap;
    pub const k = reciprocal_rank_k;
} else void;

fn freeScoreMap(alloc: Allocator, merged: *std.StringArrayHashMapUnmanaged(f32)) void {
    for (merged.keys()) |key| alloc.free(key);
    merged.deinit(alloc);
}

fn ownedScoredDocsFromFloatMap(
    alloc: Allocator,
    merged: std.StringArrayHashMapUnmanaged(f32),
    offset: usize,
    limit: usize,
) ![]ScoredDoc {
    if (limit == 0 or offset >= merged.count()) return alloc.alloc(ScoredDoc, 0);
    // A complete response needs every ID. Build and sort the final slice
    // directly so a full page does not require a second allocation or copy.
    if (offset == 0 and limit >= merged.count()) {
        const out = try alloc.alloc(ScoredDoc, merged.count());
        var initialized: usize = 0;
        errdefer {
            freeOwnedScoredDocItems(alloc, out[0..initialized]);
            alloc.free(out);
        }
        for (merged.keys(), merged.values(), out) |doc_id, score, *hit| {
            hit.* = .{ .doc_id = try alloc.dupe(u8, doc_id), .score = scoreFromSimilarity(score) };
            initialized += 1;
        }
        stable_sort.sort(ScoredDoc, out, {}, lessScoredDoc);
        return out;
    }
    const window = boundedRequestedCount(merged.count(), offset, limit);
    var selected: ranking.TopDocs = .{ .capacity = window };
    defer selected.deinit(alloc);
    try selected.items.ensureTotalCapacityPrecise(alloc, window);
    for (merged.keys(), merged.values()) |doc_id, score| {
        const hit: ScoredDoc = .{ .doc_id = doc_id, .score = scoreFromSimilarity(score) };
        if (window == merged.count()) selected.items.appendAssumeCapacity(hit) else try selected.add(alloc, hit);
    }
    return copyRankedPage(alloc, selected.sorted(), offset, limit, 0);
}

/// The map or pinned blocks own every input ID through this call.
fn copyRankedPage(alloc: Allocator, sorted: []const ScoredDoc, offset: usize, limit: usize, min_score: u32) ![]ScoredDoc {
    const start = @min(offset, sorted.len);
    var end = @min(sorted.len, start +| limit);
    while (end > start and sorted[end - 1].score < min_score) end -= 1;
    const out = try alloc.alloc(ScoredDoc, end - start);
    var initialized: usize = 0;
    errdefer {
        freeOwnedScoredDocItems(alloc, out[0..initialized]);
        alloc.free(out);
    }
    for (sorted[start..end], out) |hit, *dest| {
        dest.* = hit;
        dest.doc_id = try alloc.dupe(u8, hit.doc_id);
        initialized += 1;
    }
    return out;
}

fn clipScoredDocsAlloc(alloc: Allocator, scored: []ScoredDoc, offset: usize, limit: usize, min_score: u32) ![]ScoredDoc {
    var filtered_count: usize = 0;
    for (scored) |hit| {
        if (hit.score >= min_score) filtered_count += 1;
    }
    if (offset >= filtered_count) {
        for (scored) |hit| alloc.free(hit.doc_id);
        return try alloc.alloc(ScoredDoc, 0);
    }

    const visible = @min(filtered_count - offset, limit);
    const out = try alloc.alloc(ScoredDoc, visible);
    var filtered_index: usize = 0;
    var out_index: usize = 0;
    for (scored) |hit| {
        if (hit.score < min_score) {
            alloc.free(hit.doc_id);
            continue;
        }
        if (filtered_index < offset) {
            alloc.free(hit.doc_id);
            filtered_index += 1;
            continue;
        }
        if (out_index < visible) {
            out[out_index] = hit;
            out_index += 1;
            filtered_index += 1;
            continue;
        }
        alloc.free(hit.doc_id);
    }
    return out;
}

/// Append one owned hit without creating an allocation that can be orphaned if
/// growing the list fails. Callers retain ownership of every item in `scored`
/// until clipping transfers selected IDs to the returned slice.
fn appendOwnedScoredDocAlloc(
    alloc: Allocator,
    scored: *std.ArrayListUnmanaged(ScoredDoc),
    doc_id: []const u8,
    score: u32,
    distance: ?f32,
) !void {
    try scored.ensureUnusedCapacity(alloc, 1);
    const owned_doc_id = try alloc.dupe(u8, doc_id);
    scored.appendAssumeCapacity(.{
        .doc_id = owned_doc_id,
        .score = score,
        .distance = distance,
    });
}

fn freeOwnedScoredDocItems(alloc: Allocator, hits: []const ScoredDoc) void {
    for (hits) |hit| alloc.free(hit.doc_id);
}

pub fn freeScoredDocs(alloc: Allocator, hits: []ScoredDoc) void {
    freeOwnedScoredDocItems(alloc, hits);
    alloc.free(hits);
}

test "serverless similarity scoring handles non-finite values and the u32 rounding boundary" {
    try std.testing.expectEqual(0, scoreFromSimilarity(std.math.nan(f32)));
    try std.testing.expectEqual(0, scoreFromSimilarity(-std.math.inf(f32)));
    try std.testing.expectEqual(500, scoreFromSimilarity(0.5));
    try std.testing.expectEqual(std.math.maxInt(u32), scoreFromSimilarity(4294967.5));
    try std.testing.expectEqual(std.math.maxInt(u32), scoreFromSimilarity(std.math.inf(f32)));
}

test "serverless indexed reader merges duplicate vector doc hits by best score" {
    const alloc = std.testing.allocator;
    var selected: ranking.OwnedTopDocs = .{ .capacity = 2, .max_id_bytes = 32 };
    defer selected.deinit(alloc);
    try selected.add(alloc, .{ .doc_id = "doc-a", .score = 400, .distance = 0.6 });
    try selected.add(alloc, .{ .doc_id = "doc-a", .score = 900, .distance = 0.1 });
    try selected.add(alloc, .{ .doc_id = "doc-a", .score = 899, .distance = 0.101 });
    try selected.add(alloc, .{ .doc_id = "doc-b", .score = 700, .distance = 0.3 });
    stable_sort.sort(ScoredDoc, selected.rows.items, {}, lessScoredDoc);
    try std.testing.expectEqual(2, selected.rows.items.len);
    try std.testing.expectEqualStrings("doc-a", selected.rows.items[0].doc_id);
    try std.testing.expectEqualStrings("doc-b", selected.rows.items[1].doc_id);
    try std.testing.expectEqual(@as(?f32, 0.1), selected.rows.items[0].distance);
}

test "serverless hybrid pages select by score then ID before copying only the visible page" {
    const alloc = std.testing.allocator;
    var merged = std.StringArrayHashMapUnmanaged(f32).empty;
    defer merged.deinit(alloc);
    try merged.put(alloc, "z", 3);
    try merged.put(alloc, "b", 1);
    try merged.put(alloc, "a", 1);
    try merged.put(alloc, "c", 1);
    try merged.put(alloc, "big", std.math.floatMax(f32));
    for ([_]usize{ 0, 1, 2, 5, std.math.maxInt(usize) }) |offset| {
        for ([_]usize{ 0, 1, 3, 5, std.math.maxInt(usize) }) |limit| {
            const page = try ownedScoredDocsFromFloatMap(alloc, merged, offset, limit);
            defer freeScoredDocs(alloc, page);
            const ids = [_][]const u8{ "big", "z", "a", "b", "c" };
            const start = @min(ids.len, offset);
            const expected = ids[start..@min(ids.len, start +| limit)];
            try std.testing.expectEqual(expected.len, page.len);
            for (page, expected) |hit, id| try std.testing.expectEqualStrings(id, hit.doc_id);
        }
    }
}

test "serverless full and bounded pages release partially copied IDs on allocation failure" {
    const Check = struct {
        fn run(a: Allocator) !void {
            var scores = std.StringArrayHashMapUnmanaged(f32).empty;
            defer scores.deinit(a);
            for ([_][]const u8{ "c", "b", "a", "d" }) |id| try scores.put(a, id, 1);
            for ([_]usize{ 2, 4 }) |limit| {
                const page = try ownedScoredDocsFromFloatMap(a, scores, 0, limit);
                defer freeScoredDocs(a, page);
                try std.testing.expectEqual(limit, page.len);
                try std.testing.expectEqualStrings("a", page[0].doc_id);
            }
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

fn accumulateAnyTerms(
    text_segment: text_segment_mod.Segment,
    query_terms: []const []const u8,
    scores: []u32,
    cancellation: CancellationToken,
) !void {
    for (query_terms, 0..) |term, term_index| {
        if (term_index % 16 == 0) try cancellation.check();
        const term_entry = findTerm(text_segment.terms, term) orelse continue;
        for (term_entry.postings, 0..) |posting, posting_index| {
            if (posting_index % 64 == 0) try cancellation.check();
            scores[posting.doc_index] += posting.term_freq;
        }
    }
}

fn accumulateAllTerms(
    text_segment: text_segment_mod.Segment,
    query_terms: []const []const u8,
    scores: []u32,
    matched_terms: []u16,
    cancellation: CancellationToken,
) !void {
    for (query_terms, 0..) |term, term_index| {
        if (term_index % 16 == 0) try cancellation.check();
        const term_entry = findTerm(text_segment.terms, term) orelse return;
        for (term_entry.postings, 0..) |posting, posting_index| {
            if (posting_index % 64 == 0) try cancellation.check();
            scores[posting.doc_index] += posting.term_freq;
            matched_terms[posting.doc_index] += 1;
        }
    }
    for (scores, 0..) |score, doc_index| {
        if (doc_index % 64 == 0) try cancellation.check();
        if (score == 0) continue;
        if (matched_terms[doc_index] == @as(u16, @intCast(query_terms.len))) {
            scores[doc_index] = score + @as(u32, @intCast(query_terms.len * 10));
        } else {
            scores[doc_index] = 0;
        }
    }
}

fn accumulatePhrase(
    text_segment: text_segment_mod.Segment,
    normalized_query: []const u8,
    seed_term: []const u8,
    scores: []u32,
    cancellation: CancellationToken,
) !void {
    const seed = findTerm(text_segment.terms, seed_term) orelse return;
    for (seed.postings, 0..) |posting, posting_index| {
        if (posting_index % 64 == 0) try cancellation.check();
        const doc = text_segment.docs[posting.doc_index];
        if (std.mem.indexOf(u8, doc.normalized_text, normalized_query) == null) continue;
        scores[posting.doc_index] = 100 + posting.term_freq;
    }
}

fn accumulatePrefixAnyTerms(
    text_segment: text_segment_mod.Segment,
    query_terms: []const []const u8,
    scores: []u32,
    cancellation: CancellationToken,
) !void {
    for (text_segment.terms, 0..) |term_entry, term_index| {
        if (term_index % 64 == 0) try cancellation.check();
        var matched = false;
        for (query_terms) |prefix| {
            if (std.mem.startsWith(u8, term_entry.term, prefix)) {
                matched = true;
                break;
            }
        }
        if (!matched) continue;
        for (term_entry.postings, 0..) |posting, posting_index| {
            if (posting_index % 64 == 0) try cancellation.check();
            scores[posting.doc_index] += posting.term_freq;
        }
    }
}

fn vectorQuantizerCancellation(cancellation: CancellationToken) ?vector_quantizer.CancellationToken {
    const ptr = cancellation.ptr orelse return null;
    const is_cancelled_fn = cancellation.is_cancelled_fn orelse return null;
    return .{ .ptr = ptr, .is_cancelled_fn = is_cancelled_fn };
}

fn quantizerCancellation(session: *const runtime_mod.QuerySession) ?vector_quantizer.CancellationToken {
    return vectorQuantizerCancellation(session.cancellation);
}

fn findTerm(terms: []const text_segment_mod.TermEntry, needle: []const u8) ?text_segment_mod.TermEntry {
    var lo: usize = 0;
    var hi: usize = terms.len;
    while (lo < hi) {
        const mid = lo + ((hi - lo) / 2);
        switch (std.mem.order(u8, terms[mid].term, needle)) {
            .eq => return terms[mid],
            .lt => lo = mid + 1,
            .gt => hi = mid,
        }
    }
    return null;
}

fn findBody(entries: []const materializer_mod.Document, doc_id: []const u8) ?[]const u8 {
    for (entries) |entry| {
        if (std.mem.eql(u8, entry.doc_id, doc_id)) return entry.body;
    }
    return null;
}

pub fn lessScoredDoc(_: void, lhs: ScoredDoc, rhs: ScoredDoc) bool {
    if (lhs.score != rhs.score) return lhs.score > rhs.score;
    if ((lhs.distance != null) != (rhs.distance != null)) return lhs.distance != null;
    if (lhs.distance != null and rhs.distance != null and lhs.distance.? != rhs.distance.?) return lhs.distance.? < rhs.distance.?;
    return std.mem.order(u8, lhs.doc_id, rhs.doc_id) == .lt;
}

pub fn lessScoredCluster(_: void, lhs: ScoredCluster, rhs: ScoredCluster) bool {
    if (lhs.score != rhs.score) return lhs.score > rhs.score;
    return lhs.cluster_index < rhs.cluster_index;
}

fn lessApproxCandidate(_: void, lhs: ApproxCandidate, rhs: ApproxCandidate) bool {
    const lhs_best = lhs.distance - lhs.error_bound;
    const rhs_best = rhs.distance - rhs.error_bound;
    if (lhs_best != rhs_best) return lhs_best < rhs_best;
    if (lhs.distance != rhs.distance) return lhs.distance < rhs.distance;
    if (lhs.cluster_index != rhs.cluster_index) return lhs.cluster_index < rhs.cluster_index;
    return lhs.local_index < rhs.local_index;
}

fn findSparseTermEntry(segment: sparse_segment_mod.Segment, term: []const u8) ?sparse_segment_mod.TermEntry {
    for (segment.terms) |entry| {
        const order = std.mem.order(u8, entry.term, term);
        if (order == .eq) return entry;
        if (order == .gt) break;
    }
    return null;
}

pub fn normalizeAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var pending_space = false;
    for (value) |byte| {
        const lowered = std.ascii.toLower(byte);
        if (std.ascii.isWhitespace(lowered) or std.ascii.isControl(lowered)) {
            pending_space = out.items.len > 0;
            continue;
        }
        if (pending_space) {
            try out.append(alloc, ' ');
            pending_space = false;
        }
        try out.append(alloc, lowered);
    }
    return try out.toOwnedSlice(alloc);
}

fn tokenizeAlloc(alloc: Allocator, normalized: []const u8) ![]const []const u8 {
    var list = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (list.items) |token| alloc.free(token);
        list.deinit(alloc);
    }
    var iter = std.mem.tokenizeAny(u8, normalized, " ");
    while (iter.next()) |token| {
        if (token.len == 0) continue;
        try list.ensureUnusedCapacity(alloc, 1);
        const owned_token = try alloc.dupe(u8, token);
        list.appendAssumeCapacity(owned_token);
    }
    return try list.toOwnedSlice(alloc);
}

fn freeTokenSlice(alloc: Allocator, tokens: []const []const u8) void {
    for (tokens) |token| alloc.free(token);
    alloc.free(tokens);
}

test "normalizeAlloc lowercases and compresses whitespace" {
    const alloc = std.testing.allocator;
    const normalized = try normalizeAlloc(alloc, " Alpha\tBravo \n  Charlie ");
    defer alloc.free(normalized);
    try std.testing.expectEqualStrings("alpha bravo charlie", normalized);
}

test "serverless text postings scan stops at an inner-loop cancellation checkpoint" {
    const State = struct {
        checks: usize = 0,

        fn cancelled(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            return self.checks >= 3;
        }
    };

    var state = State{};
    const cancellation = CancellationToken{ .ptr = &state, .is_cancelled_fn = State.cancelled };
    var postings: [65]text_segment_mod.Posting = undefined;
    for (&postings) |*posting| posting.* = .{ .doc_index = 0, .term_freq = 1 };
    var docs: [0]text_segment_mod.DocumentEntry = .{};
    var terms = [_]text_segment_mod.TermEntry{.{
        .term = @constCast("term"),
        .postings = &postings,
    }};
    const segment = text_segment_mod.Segment{ .docs = &docs, .terms = &terms };
    var scores = [_]u32{0};

    try std.testing.expectError(
        error.Canceled,
        accumulateAnyTerms(segment, &.{"term"}, &scores, cancellation),
    );
    try std.testing.expectEqual(@as(usize, 3), state.checks);
    try std.testing.expectEqual(@as(u32, 64), scores[0]);
}

test "serverless text cancellation releases partially constructed owned hits" {
    const State = struct {
        checks: usize = 0,

        fn cancelled(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            // Checks 1-4 cover setup and posting accumulation, check 5 starts
            // materialization, and check 6 interrupts after 64 owned IDs.
            return self.checks >= 6;
        }
    };

    var docs: [65]text_segment_mod.DocumentEntry = undefined;
    var postings: [65]text_segment_mod.Posting = undefined;
    for (&docs, &postings, 0..) |*doc, *posting, idx| {
        doc.* = .{
            .doc_id = @constCast("same-doc-id"),
            .normalized_text = @constCast("term"),
            .token_count = 1,
        };
        posting.* = .{ .doc_index = @intCast(idx), .term_freq = 1 };
    }
    var terms = [_]text_segment_mod.TermEntry{.{
        .term = @constCast("term"),
        .postings = &postings,
    }};
    const segment = text_segment_mod.Segment{ .docs = &docs, .terms = &terms };
    var state = State{};
    const cancellation = CancellationToken{ .ptr = &state, .is_cancelled_fn = State.cancelled };

    try std.testing.expectError(
        error.Canceled,
        searchTextSegmentDocIdsWithCancellationAlloc(
            std.testing.allocator,
            segment,
            "term",
            .any_terms,
            0,
            docs.len,
            0,
            cancellation,
        ),
    );
    try std.testing.expectEqual(@as(usize, 6), state.checks);
}

test "serverless vector quantizer cancellation adapter preserves callback semantics" {
    var cancelled = std.atomic.Value(bool).init(true);
    const adapted = vectorQuantizerCancellation(CancellationToken.fromAtomic(&cancelled)).?;
    try std.testing.expectError(error.Canceled, adapted.check());
}

test "serverless indexed reader owned results clean up every allocation failure" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            var hit = try cloneSearchHitAlloc(alloc, .{ .doc_id = "doc-a", .score = 10 }, "body");
            defer hit.deinit(alloc);

            var document_entries = [_]document_segment_mod.Entry{.{
                .doc_id = @constCast("doc-a"),
                .body = @constCast("body"),
                .last_lsn = 1,
                .last_timestamp_ns = 2,
            }};
            const documents = try allocMaterializedDocumentsFromEntries(alloc, &document_entries);
            defer materializer_mod.freeDocuments(alloc, documents);

            var mutation_entries = [_]segment_mod.Entry{.{
                .lsn = 2,
                .timestamp_ns = 3,
                .kind = .upsert,
                .doc_id = @constCast("doc-a"),
                .body = @constCast("updated"),
            }};
            const mutations = try allocMaterializerMutationsFromEntries(alloc, &mutation_entries);
            defer freeMaterializerMutations(alloc, mutations);

            const tokens = try tokenizeAlloc(alloc, "alpha bravo");
            defer freeTokenSlice(alloc, tokens);

            var scored = std.ArrayListUnmanaged(ScoredDoc).empty;
            defer {
                freeOwnedScoredDocItems(alloc, scored.items);
                scored.deinit(alloc);
            }
            try appendOwnedScoredDocAlloc(alloc, &scored, "doc-a", 10, null);
            try appendOwnedScoredDocAlloc(alloc, &scored, "doc-b", 9, null);

            var merged = std.StringArrayHashMapUnmanaged(f32).empty;
            defer freeScoreMap(alloc, &merged);
            const lane = try copyRankedPage(alloc, &.{
                .{ .doc_id = "doc-a", .score = 10 },
                .{ .doc_id = "doc-a", .score = 9 },
                .{ .doc_id = "doc-b", .score = 8 },
                .{ .doc_id = "doc-c", .score = 7 },
                .{ .doc_id = "doc-d", .score = 6 },
                .{ .doc_id = "doc-e", .score = 5 },
                .{ .doc_id = "doc-f", .score = 4 },
                .{ .doc_id = "doc-g", .score = 3 },
                .{ .doc_id = "doc-h", .score = 2 },
                .{ .doc_id = "doc-i", .score = 1 },
            }, 0, 10, 0);
            try fuseOwnedHits(alloc, &merged, lane, 1.0, .weighted_rrf);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "indexed reader uses text postings for all-term and prefix search" {
    const alloc = std.testing.allocator;
    var text_segment = text_segment_mod.Segment{
        .docs = try alloc.alloc(text_segment_mod.DocumentEntry, 3),
        .terms = try alloc.alloc(text_segment_mod.TermEntry, 4),
    };
    defer text_segment_mod.freeSegment(alloc, &text_segment);

    text_segment.docs[0] = .{ .doc_id = try alloc.dupe(u8, "doc-a"), .normalized_text = try alloc.dupe(u8, "alpha bravo bravo"), .token_count = 3 };
    text_segment.docs[1] = .{ .doc_id = try alloc.dupe(u8, "doc-b"), .normalized_text = try alloc.dupe(u8, "alpha charlie"), .token_count = 2 };
    text_segment.docs[2] = .{ .doc_id = try alloc.dupe(u8, "doc-c"), .normalized_text = try alloc.dupe(u8, "alpine beta"), .token_count = 2 };
    text_segment.terms[0] = .{ .term = try alloc.dupe(u8, "alpha"), .postings = try alloc.dupe(text_segment_mod.Posting, &.{ .{ .doc_index = 0, .term_freq = 1 }, .{ .doc_index = 1, .term_freq = 1 } }) };
    text_segment.terms[1] = .{ .term = try alloc.dupe(u8, "alpine"), .postings = try alloc.dupe(text_segment_mod.Posting, &.{.{ .doc_index = 2, .term_freq = 1 }}) };
    text_segment.terms[2] = .{ .term = try alloc.dupe(u8, "bravo"), .postings = try alloc.dupe(text_segment_mod.Posting, &.{.{ .doc_index = 0, .term_freq = 2 }}) };
    text_segment.terms[3] = .{ .term = try alloc.dupe(u8, "charlie"), .postings = try alloc.dupe(text_segment_mod.Posting, &.{.{ .doc_index = 1, .term_freq = 1 }}) };

    var req = query_request.QueryRequest{
        .text = try alloc.dupe(u8, "alpha bravo"),
        .operator = .all_terms,
    };
    defer req.deinit(alloc);
    const all_hits = try searchTextSegmentAlloc(alloc, text_segment, req, null);
    defer freeScoredDocs(alloc, all_hits);
    try std.testing.expectEqual(@as(usize, 1), all_hits.len);
    try std.testing.expectEqualStrings("doc-a", all_hits[0].doc_id);
}

test "indexed reader honors min_score when clipping results" {
    const alloc = std.testing.allocator;
    const scored = try alloc.dupe(ScoredDoc, &.{
        .{ .doc_id = try alloc.dupe(u8, "doc-a"), .score = 120 },
        .{ .doc_id = try alloc.dupe(u8, "doc-b"), .score = 80 },
        .{ .doc_id = try alloc.dupe(u8, "doc-c"), .score = 40 },
    });
    defer alloc.free(scored);
    const out = try clipScoredDocsAlloc(alloc, scored, 0, 10, 81);
    defer freeScoredDocs(alloc, out);
    try std.testing.expectEqual(@as(usize, 1), out.len);
    try std.testing.expectEqualStrings("doc-a", out[0].doc_id);
}

test "serverless indexed reader scores vector segment by cosine similarity" {
    const alloc = std.testing.allocator;
    var quantizer = try vector_quantizer.RaBitQuantizer.init(alloc, 2, 42, vector_types.DistanceMetric.cosine);
    defer quantizer.deinit();

    const cluster0_vectors = [_]f32{ 1.0, 0.0 };
    var cluster0_quantized = try quantizer.quantize(&.{ 1.0, 0.0 }, &cluster0_vectors, 1);
    defer cluster0_quantized.deinit(alloc);
    const cluster0_blob = try cluster0_quantized.encode(alloc);
    defer alloc.free(cluster0_blob);
    var cluster0_entry = vector_segment_mod.Entry{
        .doc_id = try alloc.dupe(u8, "doc-a"),
        .vector = try alloc.dupe(f32, &.{ 1.0, 0.0 }),
    };
    defer cluster0_entry.deinit(alloc);
    const cluster0_exact = try vector_segment_mod.encodeExactEntriesAlloc(alloc, &.{cluster0_entry});
    defer alloc.free(cluster0_exact);

    const cluster1_vectors = [_]f32{ 0.5, 0.5 };
    var cluster1_quantized = try quantizer.quantize(&.{ 0.5, 0.5 }, &cluster1_vectors, 1);
    defer cluster1_quantized.deinit(alloc);
    const cluster1_blob = try cluster1_quantized.encode(alloc);
    defer alloc.free(cluster1_blob);
    var cluster1_entry = vector_segment_mod.Entry{
        .doc_id = try alloc.dupe(u8, "doc-b"),
        .vector = try alloc.dupe(f32, &.{ 0.5, 0.5 }),
    };
    defer cluster1_entry.deinit(alloc);
    const cluster1_exact = try vector_segment_mod.encodeExactEntriesAlloc(alloc, &.{cluster1_entry});
    defer alloc.free(cluster1_exact);

    var vector_segment = vector_segment_mod.Segment{
        .dims = 2,
        .metric = .cosine,
        .clusters = try alloc.alloc(vector_segment_mod.Cluster, 2),
        .entries = try alloc.alloc(vector_segment_mod.Entry, 2),
    };
    defer vector_segment_mod.freeSegment(alloc, &vector_segment);
    vector_segment.clusters[0] = .{
        .centroid = try alloc.dupe(f32, &.{ 1.0, 0.0 }),
        .start_index = 0,
        .entry_count = 1,
        .quantized_set = try alloc.dupe(u8, cluster0_blob),
        .exact_entries = try alloc.dupe(u8, cluster0_exact),
    };
    vector_segment.clusters[1] = .{
        .centroid = try alloc.dupe(f32, &.{ 0.5, 0.5 }),
        .start_index = 1,
        .entry_count = 1,
        .quantized_set = try alloc.dupe(u8, cluster1_blob),
        .exact_entries = try alloc.dupe(u8, cluster1_exact),
    };
    vector_segment.entries[0] = .{ .doc_id = try alloc.dupe(u8, "doc-a"), .vector = try alloc.dupe(f32, &.{ 1.0, 0.0 }) };
    vector_segment.entries[1] = .{ .doc_id = try alloc.dupe(u8, "doc-b"), .vector = try alloc.dupe(f32, &.{ 0.5, 0.5 }) };

    var req = query_request.QueryRequest{
        .text = try alloc.dupe(u8, ""),
        .vector = try alloc.dupe(f32, &.{ 1.0, 0.0 }),
        .mode = .vector,
        .num_probes = 1,
    };
    defer req.deinit(alloc);
    var stats: SearchExecutionStats = .{};
    const hits = try searchVectorSegmentAlloc(alloc, vector_segment, req, req.vector.?, .none, &stats);
    defer freeScoredDocs(alloc, hits);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqualStrings("doc-a", hits[0].doc_id);
}

test "serverless indexed reader scores vector segment by inner product" {
    const alloc = std.testing.allocator;
    var quantizer = try vector_quantizer.RaBitQuantizer.init(alloc, 2, 42, vector_types.DistanceMetric.inner_product);
    defer quantizer.deinit();

    const cluster0_vectors = [_]f32{ 2.0, 0.0 };
    var cluster0_quantized = try quantizer.quantize(&.{ 2.0, 0.0 }, &cluster0_vectors, 1);
    defer cluster0_quantized.deinit(alloc);
    const cluster0_blob = try cluster0_quantized.encode(alloc);
    defer alloc.free(cluster0_blob);
    var cluster0_entry = vector_segment_mod.Entry{
        .doc_id = try alloc.dupe(u8, "doc-dot"),
        .vector = try alloc.dupe(f32, &.{ 2.0, 0.0 }),
    };
    defer cluster0_entry.deinit(alloc);
    const cluster0_exact = try vector_segment_mod.encodeExactEntriesAlloc(alloc, &.{cluster0_entry});
    defer alloc.free(cluster0_exact);

    const cluster1_vectors = [_]f32{ 0.75, 0.75 };
    var cluster1_quantized = try quantizer.quantize(&.{ 0.75, 0.75 }, &cluster1_vectors, 1);
    defer cluster1_quantized.deinit(alloc);
    const cluster1_blob = try cluster1_quantized.encode(alloc);
    defer alloc.free(cluster1_blob);
    var cluster1_entry = vector_segment_mod.Entry{
        .doc_id = try alloc.dupe(u8, "doc-cos"),
        .vector = try alloc.dupe(f32, &.{ 0.75, 0.75 }),
    };
    defer cluster1_entry.deinit(alloc);
    const cluster1_exact = try vector_segment_mod.encodeExactEntriesAlloc(alloc, &.{cluster1_entry});
    defer alloc.free(cluster1_exact);

    var vector_segment = vector_segment_mod.Segment{
        .dims = 2,
        .metric = .inner_product,
        .clusters = try alloc.alloc(vector_segment_mod.Cluster, 2),
        .entries = try alloc.alloc(vector_segment_mod.Entry, 2),
    };
    defer vector_segment_mod.freeSegment(alloc, &vector_segment);
    vector_segment.clusters[0] = .{
        .centroid = try alloc.dupe(f32, &.{ 2.0, 0.0 }),
        .start_index = 0,
        .entry_count = 1,
        .quantized_set = try alloc.dupe(u8, cluster0_blob),
        .exact_entries = try alloc.dupe(u8, cluster0_exact),
    };
    vector_segment.clusters[1] = .{
        .centroid = try alloc.dupe(f32, &.{ 0.75, 0.75 }),
        .start_index = 1,
        .entry_count = 1,
        .quantized_set = try alloc.dupe(u8, cluster1_blob),
        .exact_entries = try alloc.dupe(u8, cluster1_exact),
    };
    vector_segment.entries[0] = .{ .doc_id = try alloc.dupe(u8, "doc-dot"), .vector = try alloc.dupe(f32, &.{ 2.0, 0.0 }) };
    vector_segment.entries[1] = .{ .doc_id = try alloc.dupe(u8, "doc-cos"), .vector = try alloc.dupe(f32, &.{ 0.75, 0.75 }) };

    var req = query_request.QueryRequest{
        .text = try alloc.dupe(u8, ""),
        .vector = try alloc.dupe(f32, &.{ 1.0, 1.0 }),
        .mode = .vector,
        .num_probes = 2,
    };
    defer req.deinit(alloc);
    var stats: SearchExecutionStats = .{};
    const hits = try searchVectorSegmentAlloc(alloc, vector_segment, req, req.vector.?, .none, &stats);
    defer freeScoredDocs(alloc, hits);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqualStrings("doc-dot", hits[0].doc_id);
    try std.testing.expectApproxEqAbs(@as(f32, -2.0), hits[0].distance.?, 0.0001);
}

test "serverless indexed reader scores vector segment by l2 distance" {
    const alloc = std.testing.allocator;
    var quantizer = try vector_quantizer.RaBitQuantizer.init(alloc, 2, 42, vector_types.DistanceMetric.l2_squared);
    defer quantizer.deinit();

    const cluster0_vectors = [_]f32{ 1.0, 1.0 };
    var cluster0_quantized = try quantizer.quantize(&.{ 1.0, 1.0 }, &cluster0_vectors, 1);
    defer cluster0_quantized.deinit(alloc);
    const cluster0_blob = try cluster0_quantized.encode(alloc);
    defer alloc.free(cluster0_blob);
    var cluster0_entry = vector_segment_mod.Entry{
        .doc_id = try alloc.dupe(u8, "doc-near"),
        .vector = try alloc.dupe(f32, &.{ 1.0, 1.0 }),
    };
    defer cluster0_entry.deinit(alloc);
    const cluster0_exact = try vector_segment_mod.encodeExactEntriesAlloc(alloc, &.{cluster0_entry});
    defer alloc.free(cluster0_exact);

    const cluster1_vectors = [_]f32{ 5.0, 5.0 };
    var cluster1_quantized = try quantizer.quantize(&.{ 5.0, 5.0 }, &cluster1_vectors, 1);
    defer cluster1_quantized.deinit(alloc);
    const cluster1_blob = try cluster1_quantized.encode(alloc);
    defer alloc.free(cluster1_blob);
    var cluster1_entry = vector_segment_mod.Entry{
        .doc_id = try alloc.dupe(u8, "doc-far"),
        .vector = try alloc.dupe(f32, &.{ 5.0, 5.0 }),
    };
    defer cluster1_entry.deinit(alloc);
    const cluster1_exact = try vector_segment_mod.encodeExactEntriesAlloc(alloc, &.{cluster1_entry});
    defer alloc.free(cluster1_exact);

    var vector_segment = vector_segment_mod.Segment{
        .dims = 2,
        .metric = .l2_squared,
        .clusters = try alloc.alloc(vector_segment_mod.Cluster, 2),
        .entries = try alloc.alloc(vector_segment_mod.Entry, 2),
    };
    defer vector_segment_mod.freeSegment(alloc, &vector_segment);
    vector_segment.clusters[0] = .{
        .centroid = try alloc.dupe(f32, &.{ 1.0, 1.0 }),
        .start_index = 0,
        .entry_count = 1,
        .quantized_set = try alloc.dupe(u8, cluster0_blob),
        .exact_entries = try alloc.dupe(u8, cluster0_exact),
    };
    vector_segment.clusters[1] = .{
        .centroid = try alloc.dupe(f32, &.{ 5.0, 5.0 }),
        .start_index = 1,
        .entry_count = 1,
        .quantized_set = try alloc.dupe(u8, cluster1_blob),
        .exact_entries = try alloc.dupe(u8, cluster1_exact),
    };
    vector_segment.entries[0] = .{ .doc_id = try alloc.dupe(u8, "doc-near"), .vector = try alloc.dupe(f32, &.{ 1.0, 1.0 }) };
    vector_segment.entries[1] = .{ .doc_id = try alloc.dupe(u8, "doc-far"), .vector = try alloc.dupe(f32, &.{ 5.0, 5.0 }) };

    var req = query_request.QueryRequest{
        .text = try alloc.dupe(u8, ""),
        .vector = try alloc.dupe(f32, &.{ 0.9, 1.1 }),
        .mode = .vector,
        .num_probes = 2,
    };
    defer req.deinit(alloc);
    var stats: SearchExecutionStats = .{};
    const hits = try searchVectorSegmentAlloc(alloc, vector_segment, req, req.vector.?, .none, &stats);
    defer freeScoredDocs(alloc, hits);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqualStrings("doc-near", hits[0].doc_id);
    try std.testing.expectApproxEqAbs(@as(f32, 0.02), hits[0].distance.?, 0.0001);
}

test "indexed reader scores sparse segment by weighted postings" {
    const alloc = std.testing.allocator;
    var sparse_segment = sparse_segment_mod.Segment{
        .docs = try alloc.alloc(sparse_segment_mod.DocumentEntry, 2),
        .terms = try alloc.alloc(sparse_segment_mod.TermEntry, 2),
    };
    defer sparse_segment_mod.freeSegment(alloc, &sparse_segment);

    sparse_segment.docs[0] = .{ .doc_id = try alloc.dupe(u8, "doc-a"), .feature_count = 2 };
    sparse_segment.docs[1] = .{ .doc_id = try alloc.dupe(u8, "doc-b"), .feature_count = 1 };
    sparse_segment.terms[0] = .{
        .term = try alloc.dupe(u8, "alpha"),
        .postings = try alloc.dupe(sparse_segment_mod.Posting, &.{
            .{ .doc_index = 0, .weight = 1.0 },
            .{ .doc_index = 1, .weight = 0.25 },
        }),
    };
    sparse_segment.terms[1] = .{
        .term = try alloc.dupe(u8, "bravo"),
        .postings = try alloc.dupe(sparse_segment_mod.Posting, &.{
            .{ .doc_index = 0, .weight = 0.5 },
        }),
    };

    const sparse_query = try alloc.dupe(query_request.SparseTermWeight, &.{
        .{ .term = try alloc.dupe(u8, "alpha"), .weight = 1.0 },
        .{ .term = try alloc.dupe(u8, "bravo"), .weight = 0.5 },
    });
    var req = query_request.QueryRequest{
        .text = try alloc.dupe(u8, ""),
        .sparse = sparse_query,
        .mode = .sparse,
    };
    defer req.deinit(alloc);

    const hits = try searchSparseSegmentAlloc(alloc, sparse_segment, req);
    defer freeScoredDocs(alloc, hits);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqualStrings("doc-a", hits[0].doc_id);
}

test "operation parity over an immutable serverless text segment" {
    const corpus = @import("../../operation_query_fixture.zig");
    const a = std.testing.allocator;
    var docs: [corpus.ids.len]materializer_mod.Document = undefined;
    for (&docs, corpus.ids, 1..) |*doc, id, i| doc.* = .{ .doc_id = @constCast(id), .body = @constCast(corpus.body), .last_lsn = i, .last_timestamp_ns = @intCast(i) };
    const builder = @import("../build/builder.zig");
    var text = try builder.allocTextSegmentAlloc(a, &docs, .{ .name = @constCast("fts"), .config_json = @constCast("{}") }, null);
    defer text.deinit(a);
    docs[docs.len - 1].body = @constCast("{\"body\":\"changed\"}");
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, searchTextSegmentDocIdsWithCancellationAlloc(a, text, "archive", .any_terms, 0, corpus.limit, 0, .fromAtomic(&cancelled)));
    const all = try searchTextSegmentDocIdsAlloc(a, text, "archive", .any_terms, 0, docs.len, 0);
    defer freeScoredDocs(a, all);
    try std.testing.expectEqual(corpus.ids.len, all.len);
    for (corpus.offsets) |offset| {
        const page = try searchTextSegmentDocIdsAlloc(a, text, "archive", .any_terms, offset, corpus.limit, 0);
        defer freeScoredDocs(a, page);
        try corpus.expectPage(offset, page);
    }
}

test "hybrid applies the offset once and preserves absolute ranks across paged indexes" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/hybrid", .{tmp.sub_path});
    defer a.free(path);
    var fs = try @import("../artifacts/fs_store.zig").FsStore.init(a, path);
    var store = fs.artifactStore();
    defer store.deinit();
    const PageStore = @import("../graph_segment/page_store.zig").PageStore;
    var reads: u64 = 16 * 1024 * 1024;
    var writes: u64 = 16 * 1024 * 1024;
    var pages = PageStore{ .domain = PageStore.namespaceDomain("docs"), .attempt = @splat(1), .artifacts = &store, .remaining_read_bytes = &reads, .remaining_write_bytes = &writes };
    const builder = @import("../build/builder.zig");
    const docs = [_]materializer_mod.Document{
        .{ .doc_id = @constCast("a"), .body = @constCast("{\"text\":\"alpha alpha\",\"sparse_embedding\":{\"alpha\":2}}"), .last_lsn = 1, .last_timestamp_ns = 1 },
        .{ .doc_id = @constCast("b"), .body = @constCast("{\"text\":\"alpha\",\"sparse_embedding\":{\"alpha\":1}}"), .last_lsn = 2, .last_timestamp_ns = 2 },
    };
    var text = try builder.allocTextSegmentAlloc(a, &docs, .{ .name = @constCast("fts"), .config_json = @constCast("{}") }, null);
    defer text.deinit(a);
    var sparse = (try builder.allocSparseSegmentAlloc(a, &docs, .{ .index_name = "sparse", .document_source = .sparse_embedding }, null)).?;
    defer sparse.deinit(a);
    const text_ref = try @import("../text_segment/paged.zig").publishAlloc(a, &pages, null, text, &.{});
    defer builder.freeArtifactRef(a, text_ref);
    const sparse_ref = try @import("../sparse_segment/paged.zig").publishAlloc(a, &pages, null, sparse, &.{}, "sparse", @splat(1));
    defer builder.freeArtifactRef(a, sparse_ref);
    var refs = [_]@import("../manifest/mod.zig").ArtifactRef{ text_ref, sparse_ref };
    var session = runtime_mod.QuerySession{ .alloc = a, .artifacts = &store, .owns_manifest = false, .manifest = .{ .namespace = "docs", .version = 1, .built_at_ns = 1, .wal_start_lsn = 1, .wal_end_lsn = 2, .stats = .{ .document_count = 2 }, .artifacts = &refs } };
    const terms = [_]query_request.SparseTermWeight{.{ .term = @constCast("alpha"), .weight = 1 }};
    const lanes: ResolvedSearchLanes = .{ .mode = .hybrid, .use_text = true, .use_sparse = true, .use_vector = false };
    var stats: SearchExecutionStats = .{};
    for ([_]query_request.QueryFusionStrategy{ .weighted_rrf, .weighted_sum }) |strategy| {
        // Keep ranks one and two distinct after converting RRF to integer scores.
        var req = query_request.QueryRequest{
            .mode = .hybrid,
            .text = @constCast("alpha"),
            .sparse = @constCast(&terms),
            .fusion_strategy = strategy,
            .text_weight = 10,
            .sparse_weight = 10,
            .limit = 2,
        };
        const full = try searchHybridAllocResolved(a, &session, req, lanes, &stats);
        defer freeScoredDocs(a, full);
        try std.testing.expectEqual(2, full.len);
        try std.testing.expect(full[0].score > full[1].score);
        req.limit = 1;
        req.offset = 1;
        const second = try searchHybridAllocResolved(a, &session, req, lanes, &stats);
        defer freeScoredDocs(a, second);
        try std.testing.expectEqual(1, second.len);
        try std.testing.expectEqualStrings(full[1].doc_id, second[0].doc_id);
        try std.testing.expectEqual(full[1].score, second[0].score);
        req.offset = std.math.maxInt(usize);
        const past_end = try searchHybridAllocResolved(a, &session, req, lanes, &stats);
        defer freeScoredDocs(a, past_end);
        try std.testing.expectEqual(0, past_end.len);
    }
}

test "indexed reader hybrid mode merges text and vector hits" {
    const alloc = std.testing.allocator;
    var merged = std.StringArrayHashMapUnmanaged(f32).empty;
    defer freeScoreMap(alloc, &merged);
    const text_hits = try copyRankedPage(alloc, &.{
        .{ .doc_id = "doc-a", .score = 300 },
        .{ .doc_id = "doc-b", .score = 200 },
    }, 0, 2, 0);
    const id = text_hits[0].doc_id.ptr;
    try fuseOwnedHits(alloc, &merged, text_hits, 1.0, .weighted_rrf);
    const vector_hits = try copyRankedPage(alloc, &.{
        .{ .doc_id = "doc-b", .score = 900 },
        .{ .doc_id = "doc-a", .score = 100 },
    }, 0, 2, 0);
    try fuseOwnedHits(alloc, &merged, vector_hits, 8.0, .weighted_rrf);
    try std.testing.expect(merged.keys()[0].ptr == id);

    const hits = try ownedScoredDocsFromFloatMap(alloc, merged, 0, 10);
    defer freeScoredDocs(alloc, hits);
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqualStrings("doc-b", hits[0].doc_id);
}

test "vector shortlist grows with probes and stays bounded by candidates" {
    try std.testing.expectEqual(@as(usize, 10), vectorShortlistCount(10, 1, 10, 0, 2));
    try std.testing.expectEqual(@as(usize, 32), vectorShortlistCount(100, 4, 8, 0, 4));
    try std.testing.expectEqual(@as(usize, 16), vectorShortlistCount(20, 8, 5, 0, 2));
}

test "cluster candidate cap favors earlier probes but stays bounded" {
    const candidates = [_]ApproxCandidate{
        .{ .cluster_index = 0, .local_index = 0, .distance = 0.10, .error_bound = 0.01 },
        .{ .cluster_index = 0, .local_index = 1, .distance = 0.11, .error_bound = 0.01 },
        .{ .cluster_index = 0, .local_index = 2, .distance = 0.12, .error_bound = 0.01 },
        .{ .cluster_index = 0, .local_index = 3, .distance = 0.13, .error_bound = 0.01 },
        .{ .cluster_index = 0, .local_index = 4, .distance = 0.14, .error_bound = 0.01 },
        .{ .cluster_index = 0, .local_index = 5, .distance = 0.30, .error_bound = 0.01 },
        .{ .cluster_index = 0, .local_index = 6, .distance = 0.45, .error_bound = 0.01 },
        .{ .cluster_index = 0, .local_index = 7, .distance = 0.60, .error_bound = 0.01 },
    };
    const tight_cluster = vector_segment_mod.Cluster{
        .centroid = &.{},
        .start_index = 0,
        .entry_count = candidates.len,
        .routing_distance_min = 0.01,
        .routing_distance_max = 0.05,
        .quantized_set = &.{},
        .exact_entries = &.{},
    };
    const wide_cluster = vector_segment_mod.Cluster{
        .centroid = &.{},
        .start_index = 0,
        .entry_count = candidates.len,
        .routing_distance_min = 0.01,
        .routing_distance_max = 0.50,
        .quantized_set = &.{},
        .exact_entries = &.{},
    };

    try std.testing.expectEqual(@as(usize, 8), clusterCandidateCap(&candidates, tight_cluster, 4, 4, 0));
    try std.testing.expectEqual(@as(usize, 6), clusterCandidateCap(&candidates, wide_cluster, 4, 4, 5));
    try std.testing.expectEqual(@as(usize, 3), clusterCandidateCap(candidates[0..3], wide_cluster, 10, 2, 0));
}

test "adaptive probe count expands when cluster scores are tightly grouped" {
    const ranked = [_]ScoredCluster{
        .{ .cluster_index = 0, .score = 1.0 },
        .{ .cluster_index = 1, .score = 0.97 },
        .{ .cluster_index = 2, .score = 0.95 },
        .{ .cluster_index = 3, .score = 0.2 },
    };
    try std.testing.expectEqual(@as(usize, 3), effectiveProbeCount(.{ .text = @constCast(""), .num_probes = 1 }, 2, &ranked));
}

test "search effort controls serverless vector probe count" {
    try std.testing.expectEqual(@as(u32, 1), resolveRequestedProbeCount(.{ .text = @constCast(""), .search_effort = 0.0 }, 8));
    try std.testing.expectEqual(@as(u32, 2), resolveRequestedProbeCount(.{ .text = @constCast(""), .num_probes = 2, .search_effort = 0.5 }, 8));
    try std.testing.expectEqual(@as(u32, 8), resolveRequestedProbeCount(.{ .text = @constCast(""), .num_probes = 2, .search_effort = 1.0 }, 8));
}

test "optimistic bound pruning rejects hopeless candidates once floor exists" {
    const scored = [_]ScoredDoc{
        .{ .doc_id = "doc-b", .score = 700 },
        .{ .doc_id = "doc-a", .score = 800 },
    };
    try std.testing.expect(optimisticScoreCannotBeatFloor(.{
        .cluster_index = 0,
        .local_index = 0,
        .distance = 0.6,
        .error_bound = 0.05,
    }, .cosine, &scored, 2));
    try std.testing.expect(!optimisticScoreCannotBeatFloor(.{
        .cluster_index = 0,
        .local_index = 0,
        .distance = 0.1,
        .error_bound = 0.05,
    }, .cosine, &scored, 2));
}

test "hybrid weighted sum favors higher raw modality score" {
    const alloc = std.testing.allocator;
    var merged = std.StringArrayHashMapUnmanaged(f32).empty;
    defer freeScoreMap(alloc, &merged);
    const text_hits = try copyRankedPage(alloc, &.{
        .{ .doc_id = "doc-a", .score = 5000 },
        .{ .doc_id = "doc-b", .score = 100 },
    }, 0, 2, 0);
    try fuseOwnedHits(alloc, &merged, text_hits, 1.0, .weighted_sum);
    const vector_hits = try copyRankedPage(alloc, &.{
        .{ .doc_id = "doc-b", .score = 3000 },
    }, 0, 1, 0);
    try fuseOwnedHits(alloc, &merged, vector_hits, 0.25, .weighted_sum);
    const hits = try ownedScoredDocsFromFloatMap(alloc, merged, 0, 10);
    defer freeScoredDocs(alloc, hits);
    try std.testing.expectEqualStrings("doc-a", hits[0].doc_id);
}

test "serverless full effort reranks every quantized candidate and matches brute force" {
    const a = std.testing.allocator;
    const dims = 16;
    const entries = try a.alloc(vector_segment_mod.Entry, 512);
    var seed: u32 = 71;
    for (entries, 0..) |*entry, i| {
        entry.* = .{ .doc_id = try std.fmt.allocPrint(a, "doc-{d:0>4}", .{i}), .vector = try a.alloc(f32, dims) };
        for (entry.vector) |*value| {
            seed = seed *% 1664525 +% 1013904223;
            value.* = @as(f32, @floatFromInt(seed >> 8)) / 8388608.0 - 1;
        }
    }
    var segment = try @import("../build/vector_index.zig").buildClusteredSegmentWithPolicyAlloc(a, .cosine, dims, entries, .{ .target_cluster_count = 1 });
    defer segment.deinit(a);
    var query: [dims]f32 = undefined;
    for (&query) |*value| {
        seed = seed *% 1664525 +% 1013904223;
        value.* = @as(f32, @floatFromInt(seed >> 8)) / 8388608.0 - 1;
    }
    const normalized = try normalizedCosineQueryAlloc(a, .cosine, &query);
    defer a.free(@constCast(normalized));
    const measure = vectorQueryMeasure(normalized, .cosine);
    var oracle = std.ArrayList(ScoredDoc).empty;
    defer oracle.deinit(a);
    for (segment.entries) |entry| {
        // Exact blocks persist f16 components. Round the original inputs
        // independently of the decoder before comparing close neighbors.
        var stored: [dims]f32 = undefined;
        for (entry.vector, &stored) |src, *dst| dst.* = @floatCast(@as(f16, @floatCast(src)));
        const similarity = similarityForQuery(normalized, measure, &stored, .cosine);
        if (similarity <= 0) continue;
        try oracle.append(a, .{ .doc_id = entry.doc_id, .score = scoreFromSimilarity(similarity), .distance = vector_types.distanceToQuery(normalized, measure, &stored, .cosine) });
    }
    std.mem.sort(ScoredDoc, oracle.items, {}, lessScoredDoc);
    for ([_]usize{ 0, 10, 97, 512 }, [_]usize{ 10, 100, 512, 1 }) |offset, limit| {
        var stats: SearchExecutionStats = .{};
        const hits = try searchVectorSegmentDocIdsAlloc(a, segment, &query, offset, limit, 0, 1, 1, &stats);
        defer freeScoredDocs(a, hits);
        try std.testing.expectEqual(@as(usize, 512), stats.quantized_candidate_count);
        try std.testing.expectEqual(oracle.items.len, stats.exact_rerank_count);
        const start = @min(offset, oracle.items.len);
        const page = oracle.items[start..@min(start + limit, oracle.items.len)];
        try std.testing.expectEqual(page.len, hits.len);
        for (hits, page) |actual, expected| {
            try std.testing.expectEqualStrings(expected.doc_id, actual.doc_id);
            try std.testing.expectEqual(expected.score, actual.score);
        }
    }
}
