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

//! LEANN: a low-storage graph vector index (arXiv:2506.08276).
//!
//! The index keeps only a pruned proximity graph and product-quantized (PQ)
//! codes. Full-precision embeddings are discarded after the build. At query
//! time the graph is walked with cheap PQ distances, and only the most
//! promising candidates have their exact embeddings recomputed through an
//! `EmbeddingSource` (normally the embedder that produced them).
//!
//! Pieces from the paper implemented here:
//! - An HNSW-style layered graph. Upper layers are kept as built and are
//!   descended with PQ distances (or exact ones with `exact_descent`).
//! - High-degree preserving pruning (Algorithm 3) of layer 0: the top `hub_fraction` of
//!   nodes by in-degree keep up to `max_degree` neighbors; every other node
//!   selects `low_degree` neighbors. Reverse links may grow any list to
//!   `max_degree`, so low-degree nodes stay connected to hubs.
//! - Two-level search with hybrid distance (Algorithm 2): neighbors go into an
//!   approximate queue ordered by PQ distance, and only the top
//!   `rerank_ratio` fraction is promoted to exact recomputation.
//! - Dynamic batching: promoted candidates accumulate across expansion steps
//!   until `batch_size` is reached, so the embedder sees larger batches.
//! - Inserts (Appendix B) with simplified neighbor selection, and O(1) soft
//!   deletes that keep deleted nodes traversable but filter them from results.
//!
//! Not thread-safe for writes. Searches only read the index, so concurrent
//! searches are safe when no insert or delete runs at the same time.

const std = @import("std");
const Allocator = std.mem.Allocator;
const antfly_vector = @import("antfly_vector");
const rq = antfly_vector.quantizer;
const vproto = antfly_vector.proto;
const vmath = antfly_vector.vector;
const vrabitq = antfly_vector.rabitq;
const rqx = antfly_vector.rabitq_ex;

/// Distance metric. Values match `antfly_vector.vector.DistanceMetric`.
pub const Metric = enum(u8) {
    /// Squared Euclidean distance.
    l2_squared = 0,
    /// Negative dot product.
    inner_product = 1,
    /// 1 - cosine similarity. Vectors are normalized on the way in.
    cosine = 2,
};

/// How vectors are compressed for approximate distances.
pub const Quantizer = enum(u8) {
    /// Product quantization, as in the paper. No error bounds.
    pq = 0,
    /// 1-bit RaBitQ with per-candidate error bounds (repo RaBitQ kernel).
    rabitq = 1,
};

pub const Config = struct {
    dims: u32,
    metric: Metric = .l2_squared,
    quantizer: Quantizer = .pq,
    /// M: degree cap for hub nodes and for any list grown by reverse links.
    max_degree: u32 = 30,
    /// m: forward degree for non-hub nodes. Zero means max(2, M / 5).
    low_degree: u32 = 0,
    /// β: fraction of nodes (by in-degree) that keep `max_degree` neighbors.
    hub_fraction: f32 = 0.02,
    /// Beam width used while building and pruning the graph.
    ef_construction: u32 = 128,
    /// Number of PQ subspaces (bytes per code). Zero picks the divisor of
    /// `dims` whose subspace width is closest to 8 floats.
    pq_subspaces: u32 = 0,
    pq_train_iterations: u32 = 10,
    pq_train_sample: u32 = 16384,
    /// When false, the unpruned base graph is kept. Useful for comparisons.
    prune: bool = true,
    seed: u64 = 42,
    /// Experimental: keep full-precision vectors for nodes on layer 1 and
    /// above (about 1 in `max_degree` nodes). Upper-layer descent and linking
    /// then use exact distances, and those nodes never need recomputing.
    /// Not serialized or replicated yet: `serialize` and `Delta.encode`
    /// refuse indexes and deltas that use it.
    store_upper: bool = false,
    /// RaBitQ bits per dimension, 1 to 8. One uses the repo's 1-bit kernel;
    /// more use extended RaBitQ (`antfly_vector.rabitq_ex`), whose tighter
    /// estimates and bounds trade index bytes for fewer recomputations.
    /// 0 picks the default: `default_rabitq_bits` for RaBitQ, 1 for PQ.
    rabitq_bits: u8 = 0,

    /// 4 bits cut recomputations about 15x against 1 bit on NYTimes-256 and
    /// raise recall, for about twice the index bytes (see LEANN.md).
    pub const default_rabitq_bits: u8 = 4;

    pub fn resolved(self: Config) !Config {
        if (self.dims == 0) return error.InvalidConfig;
        if (self.max_degree < 2) return error.InvalidConfig;
        if (self.ef_construction == 0) return error.InvalidConfig;
        if (self.quantizer == .rabitq and self.dims < 2) return error.InvalidConfig;
        if (!(self.hub_fraction >= 0 and self.hub_fraction <= 1)) return error.InvalidConfig;
        if (self.rabitq_bits > rqx.max_bits) return error.InvalidConfig;
        if (self.quantizer != .rabitq and self.rabitq_bits > 1) return error.InvalidConfig;
        var out = self;
        if (out.rabitq_bits == 0) out.rabitq_bits = if (out.quantizer == .rabitq) default_rabitq_bits else 1;
        if (out.low_degree == 0) out.low_degree = @max(2, out.max_degree / 5);
        if (out.low_degree > out.max_degree) return error.InvalidConfig;
        if (out.pq_subspaces == 0) {
            // Pick the divisor of dims whose subspace width is closest to 8.
            var best: u32 = 1;
            var best_gap: u32 = std.math.maxInt(u32);
            var s: u32 = 1;
            while (s <= out.dims) : (s += 1) {
                if (out.dims % s != 0) continue;
                const width = out.dims / s;
                const gap = if (width > 8) width - 8 else 8 - width;
                if (gap < best_gap) {
                    best_gap = gap;
                    best = s;
                }
            }
            out.pq_subspaces = best;
        }
        if (out.pq_subspaces > out.dims or out.dims % out.pq_subspaces != 0) return error.InvalidConfig;
        if (out.pq_train_iterations == 0) out.pq_train_iterations = 1;
        if (out.pq_train_sample == 0) return error.InvalidConfig;
        return out;
    }
};

/// Recomputes exact embeddings for node ids at query and insert time. `out`
/// holds `ids.len * dims` floats, row-major in the order of `ids`. In
/// production this calls the embedder on the stored source text; a cache of
/// hot embeddings can sit in front of it.
pub const EmbeddingSource = struct {
    /// Stable public identity used to order equal exact distances.
    result_order: ?*const fn (*anyopaque, u32) u64 = null,
    ctx: *anyopaque,
    recompute_fn: *const fn (ctx: *anyopaque, ids: []const u32, out: []f32) anyerror!void,

    /// Proves that a retained exact vector still matches its current source.
    validate_retained_fn: ?*const fn (ctx: *anyopaque, id: u32) anyerror!bool = null,
    /// Reports whether an exact load will return the revision encoded in the graph.
    bounds_current: ?*const fn (*anyopaque, u32) bool = null,

    fn boundsCurrent(self: EmbeddingSource, id: u32) bool {
        return if (self.bounds_current) |check| check(self.ctx, id) else true;
    }

    /// A retained original cannot stand in for a lossy source copy. When
    /// source verification is requested, absence of proof requires a load.
    fn canUseRetained(self: EmbeddingSource, id: u32, opts: SearchOptions) !bool {
        if (opts.score_quantized_source) return false;
        if (opts.verify_source) return if (self.validate_retained_fn) |validate| try validate(self.ctx, id) else false;
        return true;
    }

    pub fn recompute(self: EmbeddingSource, ids: []const u32, out: []f32) !void {
        return self.recompute_fn(self.ctx, ids, out);
    }
};

/// Search-only verification discards non-finite distances for missing rows.
/// Graph construction and unfiltered walks can use a finite navigation proxy.
pub fn fillMissingEmbedding(row: []f32, navigation_query: ?[]const f32) void {
    if (navigation_query) |query| {
        for (row, query) |*out, value| out.* = -1000 * value;
    } else {
        @memset(row, std.math.nan(f32));
    }
}

/// EmbeddingSource over vectors already in memory, such as an embedding
/// cache or a test fixture. Counts how many embeddings were requested.
pub const SliceEmbeddingSource = struct {
    vectors: []const f32,
    dims: usize,
    recomputed: u64 = 0,
    calls: u64 = 0,

    pub fn source(self: *SliceEmbeddingSource) EmbeddingSource {
        return .{ .ctx = self, .recompute_fn = recompute };
    }

    fn recompute(ctx: *anyopaque, ids: []const u32, out: []f32) anyerror!void {
        const self: *SliceEmbeddingSource = @ptrCast(@alignCast(ctx));
        self.calls += 1;
        self.recomputed += ids.len;
        for (ids, 0..) |id, i| {
            const start = @as(usize, id) * self.dims;
            if (start + self.dims > self.vectors.len) return error.UnknownNode;
            @memcpy(out[i * self.dims ..][0..self.dims], self.vectors[start..][0..self.dims]);
        }
    }
};

/// How candidates are chosen for exact recomputation.
pub const Rerank = enum {
    /// `bounds` with RaBitQ, `ratio` with PQ.
    auto,
    /// Promote the top `rerank_ratio` of the approximate queue after each
    /// expansion (the paper's two-level search).
    ratio,
    /// Walk with estimates only, then recompute candidates whose RaBitQ
    /// lower bound can still beat the k-th exact result. RaBitQ only.
    bounds,
};

/// Restricts results to nodes it allows. The walk still passes through
/// rejected nodes, so a selective filter keeps exploring until `ef` allowed
/// candidates are found instead of returning a short page.
pub const Filter = struct {
    ctx: *const anyopaque,
    allows_fn: *const fn (ctx: *const anyopaque, id: u32) anyerror!bool,

    pub fn allows(self: Filter, id: u32) !bool {
        return self.allows_fn(self.ctx, id);
    }
};

/// Consulted before each recompute (embedding) batch of a search. An error
/// aborts the search (cancellation); `false` ends recomputation (a spent
/// time budget): `bounds` mode then ranks the candidates it has not
/// recomputed by their estimates, `ratio` mode returns what it has.
pub const RecomputeGate = struct {
    ctx: *const anyopaque,
    check_fn: *const fn (ctx: *const anyopaque) anyerror!bool,
    cancel_fn: ?*const fn (ctx: *const anyopaque) anyerror!void = null,

    pub fn checkCancellation(gate: ?RecomputeGate) !void {
        if (gate) |g| if (g.cancel_fn) |f| try f(g.ctx);
    }

    pub fn open(gate: ?RecomputeGate) !bool {
        const g = gate orelse return true;
        return g.check_fn(g.ctx);
    }
};

pub const ResultFilter = struct {
    ctx: *const anyopaque,
    allows: *const fn (*const anyopaque, u32) anyerror!bool,
    /// Upper estimate of eligible graph nodes for an ID allowlist. Bounds
    /// the verification target while the walk learns the local match rate.
    eligible_count: ?u32 = null,
    direct_verify_bounds: bool = false,
    result_order: ?*const fn (*const anyopaque, u32) u64 = null,
    distance_over: ?f32 = null,
    distance_under: ?f32 = null,
    cancelled: ?*const fn (*const anyopaque) bool = null,

    pub fn distanceAllowed(self: ResultFilter, distance_value: f32) bool {
        if (self.distance_over) |threshold| if (!(distance_value > threshold)) return false;
        if (self.distance_under) |threshold| if (!(distance_value < threshold)) return false;
        return true;
    }

    fn checkCancelled(self: ResultFilter) !void {
        if (self.cancelled) |check| if (check(self.ctx)) return error.Cancelled;
    }
};

pub const SearchOptions = struct {
    k: u32 = 10,
    /// Only nodes this allows are returned or recomputed during filtered search.
    filter: ?Filter = null,
    /// Known graph node IDs to score directly; callers must provide unique IDs.
    candidate_ids: ?[]const u32 = null,
    /// Maximum graph candidates and fallback positions inspected for an
    /// opaque filter. Zero leaves the search exhaustive.
    filter_visit_limit: u32 = 0,
    /// Score every eligible candidate instead of pruning by estimates.
    exhaustive: bool = false,
    distance_over: ?f32 = null,
    distance_under: ?f32 = null,
    /// Load upper-layer candidates to verify their backing vector is available.
    verify_source: bool = false,
    /// Source vectors can be lossy copies. Original-vector bounds cannot
    /// prune them, and retained originals cannot replace source copies.
    score_quantized_source: bool = false,
    gate: ?RecomputeGate = null,
    /// Beam width, raised to `k` when smaller. Zero picks a default per
    /// rerank mode: 64 for `ratio`, where every beam slot costs
    /// recomputation, and 512 for `bounds`, where the walk only costs
    /// estimates.
    ef: u32 = 0,
    /// α: fraction of the approximate queue promoted to exact recomputation
    /// after each expansion. At least one candidate is promoted per step.
    rerank_ratio: f32 = 0.1,
    /// Recompute once this many candidates are pending. Zero recomputes after
    /// every expansion step.
    batch_size: u32 = 0,
    /// False disables the approximate queue and recomputes every neighbor,
    /// which is the plain best-first search (Algorithm 1) the paper compares to.
    two_level: bool = true,
    /// Descend the upper layers with recomputed exact distances instead of
    /// PQ distances. Costs roughly levels x M recomputations per query but
    /// avoids starting layer 0 in the wrong region when PQ is coarse. Filtered
    /// searches use approximate descent to avoid loading rejected vectors.
    /// A closed recomputation gate also falls back to approximate descent;
    /// cancellation aborts before dispatching the next exact batch.
    exact_descent: bool = false,
    rerank: Rerank = .auto,
    /// Multiplies RaBitQ error bounds in `bounds` mode. Larger is safer and
    /// recomputes more. The kernel's bound is about one standard error.
    bound_scale: f32 = 1.0,
};

pub const SearchStats = struct {
    /// Exact embeddings recomputed through the EmbeddingSource.
    recomputed: u32 = 0,
    /// Recompute calls (batches) made.
    batches: u32 = 0,
    /// Approximate (PQ or RaBitQ) distances evaluated.
    approx_evaluated: u32 = 0,
    /// Nodes whose neighbor lists were expanded.
    expanded: u32 = 0,
    /// The gate closed before recomputation finished; some results are
    /// ranked by estimate.
    budget_exhausted: bool = false,
    /// The opaque-filter work limit ended the walk or fallback scan.
    filter_truncated: bool = false,
    /// Largest retained traversal frontier in a filtered search.
    peak_frontier: u32 = 0,
    matches: MatchCoverage = .{},
};

pub const MatchCoverage = struct {
    verified: usize = 0,
    complete: bool = false,

    pub fn candidateCoverage(self: MatchCoverage, returned: usize) @import("search_results.zig").CandidateCoverage {
        if (self.verified > returned) return .more;
        return if (self.complete) .exhausted else .unknown;
    }
};

pub const Result = struct { id: u32, distance: f32 };

pub const SearchResponse = struct {
    results: []Result,
    stats: SearchStats,

    pub fn deinit(self: *SearchResponse, alloc: Allocator) void {
        alloc.free(self.results);
        self.* = undefined;
    }
};

pub const GraphStats = struct {
    nodes: u32,
    /// Bottom-layer edges, which dominate storage.
    edges: u64,
    avg_degree: f64,
    max_degree: u32,
    hubs: u32,
    deleted: u32,
    /// Highest layer (0 when only the bottom layer exists).
    max_level: u8,
    /// Nodes present above the bottom layer, and their edges.
    upper_nodes: u32,
    upper_edges: u64,
};

const flag_hub: u8 = 1;
const flag_deleted: u8 = 2;
/// With M = 30, a level above 6 already has odds of about 1 in 10^9.
const max_level_cap: u8 = 15;

const NeighborList = std.ArrayListUnmanaged(u32);

/// Per-layer adjacency. Layer 0 holds every node; `upper[v]` holds one list
/// for each layer 1..level(v).
const Layers = struct {
    base: []NeighborList,
    upper: []const []NeighborList,

    fn list(self: Layers, v: u32, layer: u8) *NeighborList {
        return if (layer == 0) &self.base[v] else &self.upper[v][layer - 1];
    }

    fn neighbors(self: Layers, v: u32, layer: u8) []const u32 {
        return self.list(v, layer).items;
    }
};

/// HNSW level for a node: floor(-ln(U) / ln(M)), with U derived from a hash
/// of (seed, id) so builds and inserts are reproducible across replicas.
fn levelFor(seed: u64, id: u32, max_degree: u32) u8 {
    var z = seed +% (@as(u64, id) +% 1) *% 0x9E3779B97F4A7C15;
    z = (z ^ (z >> 30)) *% 0xBF58476D1CE4E5B9;
    z = (z ^ (z >> 27)) *% 0x94D049BB133111EB;
    z ^= z >> 31;
    // U in (0, 1].
    const u = (@as(f64, @floatFromInt(z >> 11)) + 1) / 9007199254740992.0;
    const ml = 1.0 / @log(@as(f64, @floatFromInt(max_degree)));
    const level = @floor(-@log(u) * ml);
    return @intFromFloat(@min(level, @as(f64, max_level_cap)));
}

pub const PreparedCandidate = struct {
    /// Exact-buffer rows have no routing estimate and must all be scored.
    exact: bool = false,
    id: u32,
    lower: f32,
    est: f32,
    retained: bool = false,
};

pub const PreparedSearch = struct {
    candidates: []PreparedCandidate,
    metric: Metric,
    dims: u32,
    has_bounds: bool,
    stats: SearchStats = .{},

    pub fn deinit(self: *PreparedSearch, alloc: Allocator) void {
        alloc.free(self.candidates);
        self.candidates = &.{};
    }

    /// Consumes candidate storage. Only request-owned bytes and the source
    /// callbacks are used after graph preparation.
    pub fn score(self: *PreparedSearch, alloc: Allocator, source: EmbeddingSource, query: []const f32, input_opts: SearchOptions) !SearchResponse {
        // Match Index.search's argument contract before allocation or callbacks.
        // Invalid dimensions leave the plan available for a corrected call.
        if (query.len != self.dims) return error.DimensionMismatch;
        if (input_opts.k == 0 or self.candidates.len == 0) {
            var stats = self.stats;
            stats.matches.complete = input_opts.k != 0;
            self.deinit(alloc);
            return .{ .results = try alloc.alloc(Result, 0), .stats = stats };
        }
        var opts = input_opts;
        if (opts.ef == 0) opts.ef = if (self.has_bounds) 512 else 64;
        const q = try alloc.dupe(f32, query);
        defer alloc.free(q);
        if (self.metric == .cosine) normalize(q);
        const ef: usize = if (opts.exhaustive) self.candidates.len else @max(opts.ef, opts.k);
        const k: usize = opts.k;
        var local_stats = self.stats;
        const stats = &local_stats;
        var pool = std.ArrayListUnmanaged(PreparedCandidate).fromOwnedSlice(self.candidates);
        self.candidates = &.{};
        defer pool.deinit(alloc);
        var exact_ids: std.ArrayListUnmanaged(u32) = .empty;
        defer exact_ids.deinit(alloc);
        var routed: usize = 0;
        for (pool.items) |candidate| {
            if (candidate.exact) {
                try exact_ids.append(alloc, candidate.id);
            } else {
                pool.items[routed] = candidate;
                routed += 1;
            }
        }
        pool.items.len = routed;
        // PQ has no admissible bounds. RaBitQ bounds describe the original
        // vectors, so they also cannot prune reranking of quantized copies.
        // Score the estimated shortlist first, then refill if vectors are missing.
        const use_bounds = self.has_bounds and !opts.score_quantized_source;
        for (pool.items, 0..) |*candidate, offset| {
            if (offset % 256 == 0) try RecomputeGate.checkCancellation(opts.gate);
            if ((use_bounds and !source.boundsCurrent(candidate.id)) or
                (candidate.retained and !try source.canUseRetained(candidate.id, opts)))
            {
                candidate.lower = -std.math.inf(f32);
                candidate.retained = false;
            }
        }
        const refill_shortlist = !use_bounds;
        const ByEstimate = struct {
            fn compare(_: void, a: PreparedCandidate, b: PreparedCandidate) std.math.Order {
                if (a.est < b.est) return .lt;
                if (a.est > b.est) return .gt;
                return std.math.order(a.id, b.id);
            }
        };
        const EstimateQueue = std.PriorityQueue(PreparedCandidate, void, ByEstimate.compare);
        var estimates: ?EstimateQueue = null;
        defer if (estimates) |*queue| queue.deinit(alloc);
        if (refill_shortlist and pool.items.len > ef) {
            // Heapify once, then order only the candidates actually scored.
            estimates = EstimateQueue.fromOwnedSlice(try pool.toOwnedSlice(alloc), {});
        }

        const ByLower = struct {
            fn lessThan(_: void, a: PreparedCandidate, b: PreparedCandidate) bool {
                return a.lower < b.lower;
            }
        };
        if (use_bounds) std.mem.sortUnstable(PreparedCandidate, pool.items, {}, ByLower.lessThan);
        const candidates_view = if (estimates) |queue| queue.items else pool.items;

        var top = FilteredHeap{};
        defer top.deinit(alloc);
        var ids = std.ArrayListUnmanaged(u32).empty;
        defer ids.deinit(alloc);
        var dists = std.ArrayListUnmanaged(f32).empty;
        defer dists.deinit(alloc);
        var buf = std.ArrayListUnmanaged(f32).empty;
        defer buf.deinit(alloc);
        const chunk: usize = if (opts.batch_size > 0) opts.batch_size else if (opts.exhaustive) 128 else @max(k, 1);
        var exact_offset: usize = 0;
        const exact_batch: usize = if (opts.batch_size > 0) opts.batch_size else 128;
        while (exact_offset < exact_ids.items.len) {
            try RecomputeGate.checkCancellation(opts.gate);
            if (!try RecomputeGate.open(opts.gate)) return error.ReembedBudgetExceeded;
            const end = @min(exact_offset + exact_batch, exact_ids.items.len);
            const batch = exact_ids.items[exact_offset..end];
            try dists.resize(alloc, batch.len);
            try recomputePreparedDistances(alloc, self.metric, self.dims, source, q, batch, &buf, dists.items, stats);
            try admitPreparedDistances(alloc, source, opts, batch, dists.items, &top, stats);
            exact_offset = end;
        }
        var i: usize = 0;
        var unrecomputed_from: ?usize = null;
        while (i < candidates_view.len) {
            if (refill_shortlist and i >= ef and top.len() >= k) break;
            const refilling = refill_shortlist and i >= ef;
            const batch_end = if (refill_shortlist and !refilling) @min(ef, candidates_view.len) else candidates_view.len;
            const batch_size = if (refilling) @min(chunk, k - top.len()) else chunk;
            const batch_start = i;
            const tau = if (top.len() >= k) top.top().dist else std.math.inf(f32);
            ids.clearRetainingCapacity();
            while (i < batch_end and ids.items.len < batch_size) : (i += 1) {
                const p = if (estimates) |*queue| next: {
                    const candidate = queue.pop().?;
                    // Keep the popped item for the estimate-only fallback.
                    candidates_view[candidates_view.len - 1 - i] = candidate;
                    break :next candidate;
                } else candidates_view[i];
                if (i % 256 == 0) try RecomputeGate.checkCancellation(opts.gate);
                if (use_bounds and !opts.exhaustive) if (opts.distance_under) |under| {
                    if (p.lower >= under) {
                        // Sorted admissible bounds exclude the remaining
                        // candidates from this radius, including count proofs.
                        i = candidates_view.len;
                        break;
                    }
                };
                if (use_bounds and p.lower > tau) break;
                if (p.retained) {
                    if (opts.distance_over) |over| if (!(p.est > over)) continue;
                    if (opts.distance_under) |under| if (!(p.est < under)) continue;
                    stats.matches.verified += 1;
                    const c = FilteredCandidate{ .dist = p.est, .id = p.id, .order = if (source.result_order) |order| order(source.ctx, p.id) else p.id };
                    if (top.len() < k) try top.push(alloc, c) else if (FilteredCandidate.lessThan({}, c, top.top())) top.replaceTop(c);
                    continue;
                }
                try ids.append(alloc, p.id);
            }
            if (ids.items.len == 0) {
                if (use_bounds and i < candidates_view.len and candidates_view[i].lower > tau) break;
                continue;
            }
            if (!try RecomputeGate.open(opts.gate)) {
                unrecomputed_from = batch_start;
                break;
            }
            try dists.resize(alloc, ids.items.len);
            try recomputePreparedDistances(alloc, self.metric, self.dims, source, q, ids.items, &buf, dists.items, stats);
            try admitPreparedDistances(alloc, source, opts, ids.items, dists.items, &top, stats);
        }
        if (unrecomputed_from) |from| {
            // Out of budget: rank the rest by estimate rather than return
            // fewer than k results.
            stats.budget_exhausted = true;
            // Unscored source-backed candidates may no longer exist.
            if (!opts.verify_source) {
                for (from..candidates_view.len) |position| {
                    const offset = if (estimates != null) candidates_view.len - 1 - position else position;
                    const p = candidates_view[offset];
                    if ((!opts.score_quantized_source and position < i and p.retained)) continue;
                    if (!std.math.isFinite(p.est)) continue;
                    if (opts.distance_over) |over| if (!(p.est > over)) continue;
                    if (opts.distance_under) |under| if (!(p.est < under)) continue;
                    const c = FilteredCandidate{ .dist = p.est, .id = p.id, .order = if (source.result_order) |order| order(source.ctx, p.id) else p.id };
                    if (top.len() < k) {
                        try top.push(alloc, c);
                    } else if (FilteredCandidate.lessThan({}, c, top.top())) {
                        top.replaceTop(c);
                    }
                }
            }
        }

        stats.matches.complete = i >= candidates_view.len and unrecomputed_from == null;
        std.mem.sortUnstable(FilteredCandidate, top.items.items, {}, FilteredCandidate.lessThan);
        const results = try alloc.alloc(Result, top.len());
        for (top.items.items, results) |candidate, *result| result.* = .{ .id = candidate.id, .distance = candidate.dist };
        return .{ .results = results, .stats = stats.* };
    }
};

fn admitPreparedDistances(alloc: Allocator, source: EmbeddingSource, opts: SearchOptions, ids: []const u32, distances: []const f32, top: *FilteredHeap, stats: *SearchStats) !void {
    for (ids, distances) |id, dist| {
        if (!std.math.isFinite(dist)) continue;
        if (opts.distance_over) |over| if (!(dist > over)) continue;
        if (opts.distance_under) |under| if (!(dist < under)) continue;
        stats.matches.verified += 1;
        const candidate = FilteredCandidate{ .dist = dist, .id = id, .order = if (source.result_order) |order| order(source.ctx, id) else id };
        if (top.len() < opts.k) {
            try top.push(alloc, candidate);
        } else if (FilteredCandidate.lessThan({}, candidate, top.top())) {
            top.replaceTop(candidate);
        }
    }
}

fn recomputePreparedDistances(alloc: Allocator, metric: Metric, dims: u32, source: EmbeddingSource, q: []const f32, ids: []const u32, buf: *std.ArrayListUnmanaged(f32), out: []f32, stats: *SearchStats) !void {
    if (ids.len == 0) return;
    try buf.resize(alloc, ids.len * @as(usize, dims));
    try source.recompute(ids, buf.items);
    stats.batches += 1;
    stats.recomputed += @intCast(ids.len);
    for (out, 0..) |*value, offset| {
        const row = buf.items[offset * dims ..][0..dims];
        if (metric == .cosine) normalize(row);
        value.* = if (std.math.isNan(row[0])) std.math.inf(f32) else distance(metric, q, row);
    }
}

/// Length-delimited input shared by a graph and its enclosing store. Bound
/// every allocation by the frame, even when only one page is buffered.
pub const Frame = struct {
    input: *std.Io.Reader,
    remaining: usize,

    pub fn reserve(self: *Frame, len: usize) !void {
        if (len > self.remaining) return error.InvalidFormat;
        self.remaining -= len;
    }

    pub fn takeInt(self: *Frame, comptime T: type, comptime endian: std.builtin.Endian) !T {
        try self.reserve(@sizeOf(T));
        return self.input.takeInt(T, endian) catch error.InvalidFormat;
    }

    pub fn takeByte(self: *Frame) !u8 {
        return self.takeInt(u8, .little);
    }

    pub fn expectMagic(self: *Frame, comptime magic: []const u8) !void {
        var bytes: [magic.len]u8 = undefined;
        try self.read(&bytes);
        if (!std.mem.eql(u8, &bytes, magic)) return error.InvalidFormat;
    }

    fn read(self: *Frame, bytes: []u8) !void {
        try self.reserve(bytes.len);
        self.input.readSliceAll(bytes) catch return error.InvalidFormat;
    }

    pub fn readOwned(self: *Frame, alloc: Allocator, len: usize) ![]u8 {
        if (len > self.remaining) return error.InvalidFormat;
        const bytes = try alloc.alloc(u8, len);
        errdefer alloc.free(bytes);
        try self.read(bytes);
        return bytes;
    }

    pub fn readSized(self: *Frame, alloc: Allocator) ![]u8 {
        return self.readOwned(alloc, try self.takeInt(u32, .little));
    }
};

/// Keep checksum read-ahead within this frame. The checksum itself belongs
/// to the parent stream, outside the bytes covered by the checksum.
pub const CheckedFrame = struct {
    limited: std.Io.Reader.Limited = undefined,
    hashed: std.Io.Reader.Hashed(@import("antfly_hash").Crc32) = undefined,
    scratch: [4096]u8 = undefined,
    body: Frame = undefined,

    pub fn init(self: *CheckedFrame, parent: *Frame, len: usize) !void {
        if (len < 4) return error.InvalidFormat;
        try parent.reserve(len);
        self.limited = parent.input.limited(.limited(len - 4), &.{});
        self.hashed = self.limited.interface.hashed(@import("antfly_hash").Crc32.init(), &self.scratch);
        self.body = .{ .input = &self.hashed.reader, .remaining = len - 4 };
    }

    pub fn deinit(self: *CheckedFrame) void {
        std.crypto.secureZero(u8, &self.scratch);
    }

    pub fn finish(self: *CheckedFrame) !void {
        if (self.body.remaining != 0) return error.InvalidFormat;
        var raw: [4]u8 = undefined;
        self.limited.unlimited.readSliceAll(&raw) catch return error.InvalidFormat;
        if (std.mem.readInt(u32, &raw, .little) != self.hashed.hasher.final()) return error.InvalidFormat;
    }
};

pub const Index = struct {
    alloc: Allocator,
    config: Config,
    node_count: u32 = 0,
    /// Entry point: a node on the highest layer.
    entry: u32 = 0,
    max_level: u8 = 0,
    deleted_count: u32 = 0,
    /// Number of deltas (inserts and deletes) applied since this graph was
    /// built. Deltas carry the version they were planned against.
    version: u64 = 0,
    /// Layer-0 neighbor lists (pruned).
    adjacency: std.ArrayListUnmanaged(NeighborList) = .empty,
    /// Upper-layer neighbor lists per node; `upper.items[v].len` is v's level.
    upper: std.ArrayListUnmanaged([]NeighborList) = .empty,
    flags: std.ArrayListUnmanaged(u8) = .empty,
    /// PQ codes, `pq_subspaces` bytes per node (PQ quantizer only).
    codes: std.ArrayListUnmanaged(u8) = .empty,
    pq: ?ProductQuantizer = null,
    rabitq: ?RaBitQCodes = null,
    /// Build statistic: unreachable layer-0 nodes the connectivity pass
    /// linked. Not serialized.
    repaired: u32 = 0,
    /// Layer-0 in-degree per node, kept in memory (rebuilt on load) so
    /// inserts never evict a node's last inbound edge.
    indegree: std.ArrayListUnmanaged(u32) = .empty,
    /// `Config.store_upper` only: vectors of nodes on layer 1 and above, in
    /// the space `decodeApprox` uses (rotated for RaBitQ).
    upper_vectors: std.AutoHashMapUnmanaged(u32, []f32) = .empty,

    /// Builds an index from `vectors` (row-major, `dims` floats each). The
    /// vectors are only used during the build; the index keeps none of them.
    pub fn build(alloc: Allocator, config: Config, vectors: []const f32) !Index {
        const cfg = try config.resolved();
        const dims: usize = cfg.dims;
        if (vectors.len == 0 or vectors.len % dims != 0) return error.InvalidInput;
        const n_usize = vectors.len / dims;
        if (n_usize > std.math.maxInt(u32) - 1) return error.InvalidInput;
        const n: u32 = @intCast(n_usize);

        const work = try alloc.dupe(f32, vectors);
        defer alloc.free(work);
        if (cfg.metric == .cosine) {
            for (0..n) |i| normalize(work[i * dims ..][0..dims]);
        }

        var index = Index{ .alloc = alloc, .config = cfg };
        errdefer index.deinit();
        switch (cfg.quantizer) {
            .pq => {
                index.pq = try ProductQuantizer.train(alloc, work, dims, cfg.pq_subspaces, cfg.pq_train_iterations, cfg.pq_train_sample, cfg.seed);
                const pq = &index.pq.?;
                try index.codes.resize(alloc, n_usize * cfg.pq_subspaces);
                for (0..n) |i| pq.encode(work[i * dims ..][0..dims], index.codes.items[i * cfg.pq_subspaces ..][0..cfg.pq_subspaces]);
            },
            .rabitq => {
                // Rotation preserves distances, so the graph below is built
                // on the rotated vectors directly.
                index.rabitq = try RaBitQCodes.init(alloc, cfg);
                try index.rabitq.?.rotateInPlace(alloc, work);
                try index.rabitq.?.encodeAll(alloc, work, n_usize);
            },
        }
        try index.buildGraph(work, n);
        return index;
    }

    /// Rebuilds the graph over the live nodes `live` without exact
    /// embeddings, keeping their codes unchanged: new node i is old node
    /// `live[i]`. The graph is built from `graph_vectors` (row i for
    /// `live[i]`, original space) when given, otherwise from each code's own
    /// reconstruction. RaBitQ only.
    pub fn rebuildFromCodes(self: *const Index, alloc: Allocator, live: []const u32, graph_vectors: ?[]const f32) !Index {
        const cfg = self.config;
        if (cfg.store_upper or self.rabitq == null) return error.Unsupported;
        const dims: usize = cfg.dims;
        if (live.len == 0 or live.len > std.math.maxInt(u32) - 1) return error.InvalidInput;
        const n: u32 = @intCast(live.len);
        const old = &self.rabitq.?;
        const work = try alloc.alloc(f32, live.len * dims);
        defer alloc.free(work);
        if (graph_vectors) |gv| {
            if (gv.len != work.len) return error.InvalidInput;
            @memcpy(work, gv);
            if (cfg.metric == .cosine) {
                for (0..live.len) |i| normalize(work[i * dims ..][0..dims]);
            }
            try old.rotateInPlace(alloc, work);
        } else {
            for (live, 0..) |id, i| {
                if (id >= self.node_count) return error.InvalidInput;
                old.decode(id, work[i * dims ..][0..dims]);
            }
        }

        var index = Index{ .alloc = alloc, .config = cfg };
        errdefer index.deinit();
        index.rabitq = try RaBitQCodes.init(alloc, cfg);
        const r = &index.rabitq.?;
        r.centroid = try alloc.dupe(f32, old.centroid);
        r.centroid_norm = old.centroid_norm;
        try r.reserve(alloc, live.len);
        for (live) |id| {
            if (id >= self.node_count) return error.InvalidInput;
            r.appendRowFromAssumeCapacity(old, id);
        }
        try index.buildGraph(work, n);
        return index;
    }

    /// HNSW construction, pruning and connectivity repair over `work` (in the
    /// space `decodeApprox` uses), after the codes are in place.
    fn buildGraph(index: *Index, work: []const f32, n: u32) !void {
        const alloc = index.alloc;
        const cfg = index.config;
        const dims: usize = cfg.dims;
        const n_usize: usize = n;
        try index.flags.appendNTimes(alloc, 0, n_usize);

        try index.upper.ensureTotalCapacity(alloc, n_usize);
        for (0..n) |i| {
            const lists = try alloc.alloc(NeighborList, levelFor(cfg.seed, @intCast(i), cfg.max_degree));
            @memset(lists, NeighborList.empty);
            index.upper.appendAssumeCapacity(lists);
            if (cfg.store_upper and lists.len > 0) {
                const kept = try alloc.dupe(f32, work[i * dims ..][0..dims]);
                errdefer alloc.free(kept);
                try index.upper_vectors.put(alloc, @intCast(i), kept);
            }
        }

        const ctx = BuildContext{ .vectors = work, .dims = dims, .metric = cfg.metric };
        var visited = try VisitSet.init(alloc, n);
        defer visited.deinit(alloc);
        var cands = std.ArrayListUnmanaged(Cand).empty;
        defer cands.deinit(alloc);
        var shrink_scratch = std.ArrayListUnmanaged(Cand).empty;
        defer shrink_scratch.deinit(alloc);
        var scratch = BeamScratch{};
        defer scratch.deinit(alloc);

        // Standard HNSW construction with exact distances.
        const base = try allocLists(alloc, n);
        defer freeLists(alloc, base);
        const layers = Layers{ .base = base, .upper = index.upper.items };
        var entry: u32 = 0;
        var top: u8 = @intCast(index.upper.items[0].len);
        for (1..n) |i| {
            const v: u32 = @intCast(i);
            const level: u8 = @intCast(index.upper.items[v].len);
            var ep = greedyDescentExact(&ctx, layers, ctx.vec(v), entry, top, level);
            var layer = @min(level, top);
            while (true) : (layer -= 1) {
                try beamSearchExact(alloc, &ctx, layers, layer, ctx.vec(v), ep, cfg.ef_construction, &visited, &scratch, &cands);
                const own = layers.list(v, layer);
                try selectHeuristic(alloc, &ctx, cands.items, v, cfg.max_degree, own);
                for (own.items) |u| {
                    const ul = layers.list(u, layer);
                    try ul.append(alloc, v);
                    if (ul.items.len > cfg.max_degree) try shrinkExact(alloc, &ctx, ul, u, cfg.max_degree, &shrink_scratch);
                }
                ep = cands.items[0].id;
                if (layer == 0) break;
            }
            if (level > top) {
                top = level;
                entry = v;
            }
        }
        index.entry = entry;
        index.max_level = top;

        try index.adjacency.ensureTotalCapacity(alloc, n_usize);
        if (!cfg.prune) {
            for (base) |*list| {
                index.adjacency.appendAssumeCapacity(list.*);
                list.* = .empty;
            }
        } else {
            const pruned = try pruneGraph(alloc, &ctx, cfg, layers, entry, top, index.flags.items, &visited, &scratch, &cands, &index.repaired);
            defer alloc.free(pruned);
            for (pruned) |list| index.adjacency.appendAssumeCapacity(list);
        }
        index.node_count = n;
        try index.rebuildIndegree();
    }

    fn rebuildIndegree(self: *Index) !void {
        try self.indegree.resize(self.alloc, self.adjacency.items.len);
        @memset(self.indegree.items, 0);
        for (self.adjacency.items) |list| for (list.items) |nb| {
            self.indegree.items[nb] += 1;
        };
    }

    pub fn deinit(self: *Index) void {
        for (self.adjacency.items) |*list| list.deinit(self.alloc);
        self.adjacency.deinit(self.alloc);
        for (self.upper.items) |lists| freeLists(self.alloc, lists);
        self.upper.deinit(self.alloc);
        self.flags.deinit(self.alloc);
        self.codes.deinit(self.alloc);
        self.indegree.deinit(self.alloc);
        var uv = self.upper_vectors.valueIterator();
        while (uv.next()) |v| self.alloc.free(v.*);
        self.upper_vectors.deinit(self.alloc);
        if (self.pq) |*pq| pq.deinit(self.alloc);
        if (self.rabitq) |*r| r.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn dimension(self: *const Index) usize {
        return self.config.dims;
    }

    pub fn isDeleted(self: *const Index, id: u32) bool {
        return self.flags.items[id] & flag_deleted != 0;
    }

    /// Soft-deletes a node in O(1). It stays in the graph for navigation and
    /// is filtered from results. Rebuild once `deletedFraction` gets large
    /// (the paper suggests about 5%).
    pub fn markDeleted(self: *Index, id: u32) !void {
        if (id >= self.node_count) return error.UnknownNode;
        // Planned inserts skip deleted nodes, so a delete changes what later
        // plans produce and advances the version even when repeated.
        self.version += 1;
        if (self.flags.items[id] & flag_deleted != 0) return;
        self.flags.items[id] |= flag_deleted;
        self.deleted_count += 1;
    }

    pub const ConsolidateStats = struct {
        /// Neighbor lists that lost deleted members and were refilled.
        patched_lists: u32 = 0,
        /// Deleted nodes taken out of the graph by this pass.
        removed: u32 = 0,
    };

    /// Experimental and local only (not yet a replicated delta). Takes deleted
    /// nodes out of the graph, FreshDiskANN-style: every list that points to
    /// a deleted node drops it and refills the freed slots with the closest
    /// live neighbors of its deleted members (up to two hops), by approximate
    /// distance, so it costs no recomputation. Deleted nodes keep their ids
    /// and stay counted in `deletedFraction`, but no search reaches them.
    pub fn consolidateDeletes(self: *Index) !ConsolidateStats {
        const alloc = self.alloc;
        var stats = ConsolidateStats{};
        if (self.deleted_count == 0) return stats;
        const d = self.dimension();
        const a = try alloc.alloc(f32, d);
        defer alloc.free(a);
        const b = try alloc.alloc(f32, d);
        defer alloc.free(b);

        const Patch = struct { v: u32, layer: u8, ids: []u32 };
        var patches = std.ArrayListUnmanaged(Patch).empty;
        defer {
            for (patches.items) |p| alloc.free(p.ids);
            patches.deinit(alloc);
        }
        var keep = std.ArrayListUnmanaged(u32).empty;
        defer keep.deinit(alloc);
        var cands = std.ArrayListUnmanaged(Cand).empty;
        defer cands.deinit(alloc);
        var seen = std.AutoHashMapUnmanaged(u32, void).empty;
        defer seen.deinit(alloc);

        const Ctx = struct {
            index: *const Index,
            seen: *std.AutoHashMapUnmanaged(u32, void),
            cands: *std.ArrayListUnmanaged(Cand),
            a: []const f32,
            b: []f32,
            fn add(ctx: @This(), al: Allocator, w: u32) !void {
                if (ctx.index.isDeleted(w)) return;
                const gop = try ctx.seen.getOrPut(al, w);
                if (gop.found_existing) return;
                ctx.index.decodeApprox(w, ctx.b);
                try ctx.cands.append(al, .{ .dist = distance(ctx.index.config.metric, ctx.a, ctx.b), .id = w });
            }
        };

        for (0..self.node_count) |vi| {
            const v: u32 = @intCast(vi);
            if (self.isDeleted(v)) continue;
            const levels: u8 = @intCast(self.upper.items[v].len);
            var layer: u8 = 0;
            while (layer <= levels) : (layer += 1) {
                const list = self.neighbors(v, layer);
                var has_deleted = false;
                for (list) |x| {
                    if (self.isDeleted(x)) has_deleted = true;
                }
                if (!has_deleted) continue;
                keep.clearRetainingCapacity();
                cands.clearRetainingCapacity();
                seen.clearRetainingCapacity();
                try seen.put(alloc, v, {});
                for (list) |x| if (!self.isDeleted(x)) {
                    try keep.append(alloc, x);
                    try seen.put(alloc, x, {});
                };
                self.decodeApprox(v, a);
                const ctx = Ctx{ .index = self, .seen = &seen, .cands = &cands, .a = a, .b = b };
                for (list) |x| {
                    if (!self.isDeleted(x)) continue;
                    for (self.neighbors(x, layer)) |w| {
                        if (self.isDeleted(w)) {
                            for (self.neighbors(w, layer)) |w2| try ctx.add(alloc, w2);
                        } else try ctx.add(alloc, w);
                    }
                }
                std.mem.sortUnstable(Cand, cands.items, {}, candLessThan);
                for (cands.items) |c| {
                    if (keep.items.len >= list.len) break;
                    try keep.append(alloc, c.id);
                }
                try patches.ensureUnusedCapacity(alloc, 1);
                patches.appendAssumeCapacity(.{ .v = v, .layer = layer, .ids = try alloc.dupe(u32, keep.items) });
            }
        }

        // Lists only shrink or keep their length, so nothing below allocates.
        for (patches.items) |p| {
            const list = if (p.layer == 0) &self.adjacency.items[p.v] else &self.upper.items[p.v][p.layer - 1];
            list.clearRetainingCapacity();
            list.appendSliceAssumeCapacity(p.ids);
        }
        stats.patched_lists = @intCast(patches.items.len);
        for (0..self.node_count) |vi| {
            const v: u32 = @intCast(vi);
            if (!self.isDeleted(v)) continue;
            var had_edges = self.adjacency.items[v].items.len > 0;
            self.adjacency.items[v].clearRetainingCapacity();
            for (self.upper.items[v]) |*list| {
                if (list.items.len > 0) had_edges = true;
                list.clearRetainingCapacity();
            }
            if (had_edges) stats.removed += 1;
        }
        if (self.isDeleted(self.entry)) {
            var best: ?u32 = null;
            var best_level: usize = 0;
            for (0..self.node_count) |vi| {
                const v: u32 = @intCast(vi);
                if (self.isDeleted(v)) continue;
                const lv = self.upper.items[v].len;
                if (best == null or lv > best_level) {
                    best = v;
                    best_level = lv;
                }
            }
            if (best) |e| {
                self.entry = e;
                self.max_level = @intCast(best_level);
            }
        }
        try self.rebuildIndegree();
        self.version += 1;
        return stats;
    }

    pub fn deletedFraction(self: *const Index) f64 {
        if (self.node_count == 0) return 0;
        return @as(f64, @floatFromInt(self.deleted_count)) / @as(f64, @floatFromInt(self.node_count));
    }

    pub fn graphStats(self: *const Index) GraphStats {
        var edges: u64 = 0;
        var max_deg: u32 = 0;
        var hubs: u32 = 0;
        for (self.adjacency.items, self.flags.items) |list, flag| {
            edges += list.items.len;
            max_deg = @max(max_deg, @as(u32, @intCast(list.items.len)));
            if (flag & flag_hub != 0) hubs += 1;
        }
        var upper_nodes: u32 = 0;
        var upper_edges: u64 = 0;
        for (self.upper.items) |lists| {
            if (lists.len > 0) upper_nodes += 1;
            for (lists) |list| upper_edges += list.items.len;
        }
        const avg = if (self.node_count == 0) 0 else @as(f64, @floatFromInt(edges)) / @as(f64, @floatFromInt(self.node_count));
        return .{
            .nodes = self.node_count,
            .edges = edges,
            .avg_degree = avg,
            .max_degree = max_deg,
            .hubs = hubs,
            .deleted = self.deleted_count,
            .max_level = self.max_level,
            .upper_nodes = upper_nodes,
            .upper_edges = upper_edges,
        };
    }

    /// Searches for the `k` nearest live nodes to `query`.
    pub fn search(self: *const Index, alloc: Allocator, source: EmbeddingSource, query: []const f32, opts: SearchOptions) !SearchResponse {
        if (query.len != self.dimension()) return error.DimensionMismatch;
        var stats = SearchStats{};
        if (self.node_count == 0 or opts.k == 0) return .{ .results = try alloc.alloc(Result, 0), .stats = stats };
        if (opts.exhaustive) return self.exhaustiveSearch(alloc, source, query, opts);
        const rerank: Rerank = switch (opts.rerank) {
            .auto => if (self.rabitq != null) .bounds else .ratio,
            else => opts.rerank,
        };
        if (rerank == .bounds and self.rabitq == null) return error.BoundsRequireRaBitQ;
        var eff = opts;
        if (eff.ef == 0) eff.ef = if (rerank == .bounds) 512 else 64;

        const q = try alloc.dupe(f32, query);
        defer alloc.free(q);
        if (self.config.metric == .cosine) normalize(q);
        var approx = try Approx.init(alloc, self, q);
        defer approx.deinit();

        // A filtered search must not load rejected upper-layer vectors.
        const start = if (eff.candidate_ids != null) self.entry else if (eff.exact_descent and eff.filter == null)
            (try self.greedyDescentRecompute(alloc, source, q, self.entry, self.max_level, &stats, eff.gate)) orelse
                try self.greedyDescentApprox(&approx, self.entry, self.max_level, 0, &stats, 0, eff.gate)
        else
            try self.greedyDescentApprox(&approx, self.entry, self.max_level, 0, &stats, if (eff.filter != null and eff.filter_visit_limit > 0) @max(eff.filter_visit_limit / 4, 1) else 0, eff.gate);

        var found = std.ArrayListUnmanaged(Cand).empty;
        defer found.deinit(alloc);
        if (eff.candidate_ids != null) {
            try self.boundedSearch(alloc, source, q, &approx, start, eff, &found, &stats);
        } else switch (rerank) {
            .bounds => try self.boundedSearch(alloc, source, q, &approx, start, eff, &found, &stats),
            else => if (eff.filter != null)
                try self.boundedSearch(alloc, source, q, &approx, start, eff, &found, &stats)
            else
                try self.twoLevelSearch(alloc, source, q, &approx, start, eff, &found, &stats),
        }

        var out = std.ArrayListUnmanaged(Result).empty;
        errdefer out.deinit(alloc);
        for (found.items) |c| {
            if (out.items.len >= opts.k) break;
            if (self.isDeleted(c.id)) continue;
            try out.append(alloc, .{ .id = c.id, .distance = c.dist });
        }
        return .{ .results = try out.toOwnedSlice(alloc), .stats = stats };
    }

    /// Captures routing candidates while the caller owns the graph generation.
    /// The returned plan can score with no reference to the mutable index.
    pub fn prepareSearch(self: *const Index, alloc: Allocator, query: []const f32, opts: SearchOptions) !PreparedSearch {
        if (query.len != self.config.dims) return error.DimensionMismatch;
        // Retained exact vectors are a library-only, unserializable mode.
        if (self.config.store_upper) return error.UnsupportedStoreUpper;
        var stats: SearchStats = .{};
        if (self.node_count == 0 or opts.k == 0)
            return .{ .candidates = try alloc.alloc(PreparedCandidate, 0), .metric = self.config.metric, .dims = self.config.dims, .has_bounds = self.rabitq != null };
        if (opts.exhaustive) {
            var candidates: std.ArrayListUnmanaged(PreparedCandidate) = .empty;
            errdefer candidates.deinit(alloc);
            const count = if (opts.candidate_ids) |ids| ids.len else self.node_count;
            for (0..count) |offset| {
                if (offset % 256 == 0) try RecomputeGate.checkCancellation(opts.gate);
                const id = if (opts.candidate_ids) |ids| ids[offset] else @as(u32, @intCast(offset));
                if (id >= self.node_count or self.isDeleted(id) or !try allowedNode(opts.filter, id)) continue;
                try candidates.append(alloc, .{ .id = id, .lower = -std.math.inf(f32), .est = 0 });
            }
            return .{ .candidates = try candidates.toOwnedSlice(alloc), .metric = self.config.metric, .dims = self.config.dims, .has_bounds = false };
        }
        const q = try alloc.dupe(f32, query);
        defer alloc.free(q);
        if (self.config.metric == .cosine) normalize(q);
        var approx = try Approx.init(alloc, self, q);
        defer approx.deinit();
        var effective = opts;
        if (effective.ef == 0) effective.ef = if (self.rabitq != null) 512 else 64;
        const start = if (effective.candidate_ids != null) self.entry else try self.greedyDescentApprox(&approx, self.entry, self.max_level, 0, &stats, if (effective.filter != null and effective.filter_visit_limit > 0) @max(effective.filter_visit_limit / 4, 1) else 0, effective.gate);
        return .{
            .candidates = try self.prepareBoundedCandidates(alloc, &approx, start, effective, &stats),
            .metric = self.config.metric,
            .dims = self.config.dims,
            .has_bounds = self.rabitq != null,
            .stats = stats,
        };
    }

    /// Full coverage uses a streaming exact scan, independent of graph
    /// connectivity, deleted routing nodes, quantizer estimates and beam size.
    fn exhaustiveSearch(self: *const Index, alloc: Allocator, source: EmbeddingSource, query: []const f32, opts: SearchOptions) !SearchResponse {
        const q = try alloc.dupe(f32, query);
        defer alloc.free(q);
        if (self.config.metric == .cosine) normalize(q);
        var stats = SearchStats{};
        var top = Heap(true){};
        defer top.deinit(alloc);
        var ids = std.ArrayListUnmanaged(u32).empty;
        defer ids.deinit(alloc);
        var vectors = std.ArrayListUnmanaged(f32).empty;
        defer vectors.deinit(alloc);
        var distances = std.ArrayListUnmanaged(f32).empty;
        defer distances.deinit(alloc);
        const batch: usize = if (opts.batch_size != 0) opts.batch_size else 128;
        const count = if (opts.candidate_ids) |candidates| candidates.len else self.node_count;
        var next: usize = 0;
        while (next < count) {
            ids.clearRetainingCapacity();
            while (next < count and ids.items.len < batch) : (next += 1) {
                if (next % 256 == 0) try RecomputeGate.checkCancellation(opts.gate);
                const id: u32 = if (opts.candidate_ids) |candidates| candidates[next] else @intCast(next);
                if (id >= self.node_count or self.isDeleted(id) or !try allowedNode(opts.filter, id)) continue;
                try ids.append(alloc, id);
            }
            if (ids.items.len == 0) continue;
            if (!try RecomputeGate.open(opts.gate)) {
                stats.budget_exhausted = true;
                break;
            }
            try distances.resize(alloc, ids.items.len);
            try self.recomputeDistances(alloc, source, q, ids.items, &vectors, distances.items, &stats);
            for (ids.items, distances.items) |id, dist| {
                if (!std.math.isFinite(dist)) continue;
                if (opts.distance_over) |over| if (!(dist > over)) continue;
                if (opts.distance_under) |under| if (!(dist < under)) continue;
                const candidate = Cand{ .id = id, .dist = dist };
                if (top.len() < opts.k) try top.push(alloc, candidate) else if (candLessThan({}, candidate, top.top())) top.replaceTop(candidate);
            }
        }
        std.mem.sortUnstable(Cand, top.items.items, {}, candLessThan);
        const results = try alloc.alloc(Result, top.len());
        for (top.items.items, results) |candidate, *result| result.* = .{ .id = candidate.id, .distance = candidate.dist };
        return .{ .results = results, .stats = stats };
    }

    /// Sparse tracking keeps bounded predicate walks independent of index size;
    /// exhaustive walks use a compact bitmap.
    const FilterVisited = struct {
        alloc: Allocator,
        bits: ?std.DynamicBitSetUnmanaged = null,
        sparse: std.AutoHashMapUnmanaged(u32, void) = .empty,

        fn init(alloc: Allocator, count: u32, bounded: bool) !FilterVisited {
            return .{ .alloc = alloc, .bits = if (bounded) null else try std.DynamicBitSetUnmanaged.initEmpty(alloc, count) };
        }

        fn deinit(self: *FilterVisited) void {
            if (self.bits) |*bits| bits.deinit(self.alloc);
            self.sparse.deinit(self.alloc);
        }

        fn isSet(self: *const FilterVisited, id: u32) bool {
            if (self.bits) |bits| return bits.isSet(id);
            return self.sparse.contains(id);
        }

        fn set(self: *FilterVisited, id: u32) !void {
            if (self.bits) |*bits| bits.set(id) else try self.sparse.put(self.alloc, id, {});
        }
    };

    /// Filtered-search fallback: adds every unvisited, live, allowed node to
    /// the recompute pool by its estimate.
    fn scoreUnvisitedAllowed(
        self: *const Index,
        alloc: Allocator,
        approx: *Approx,
        filter: Filter,
        visited: *FilterVisited,
        scale: f32,
        pool: anytype,
        stats: *SearchStats,
        gate: ?RecomputeGate,
        scan_limit: u32,
    ) !void {
        var chunk = std.ArrayListUnmanaged(u32).empty;
        defer chunk.deinit(alloc);
        var next: u32 = 0;
        const end = if (scan_limit == 0) self.node_count else @min(self.node_count, scan_limit);
        while (next < end) {
            chunk.clearRetainingCapacity();
            while (next < end and chunk.items.len < 1024) : (next += 1) {
                if (next % 256 == 0) try RecomputeGate.checkCancellation(gate);
                if (visited.isSet(next) or self.isDeleted(next)) continue;
                try visited.set(next);
                if (try filter.allows(next)) try chunk.append(alloc, next);
            }
            const ests = try approx.score(chunk.items);
            stats.approx_evaluated += @intCast(chunk.items.len);
            for (chunk.items, ests) |id, e| try pool.append(alloc, .{ .id = id, .lower = if (self.rabitq == null and !self.upper_vectors.contains(id)) -std.math.inf(f32) else e.dist - scale * e.bound, .est = e.dist });
        }
        if (end < self.node_count) stats.filter_truncated = true;
    }

    /// Two-level fallback: queues every unvisited, live, allowed node by its
    /// estimate, to be promoted for recomputation as the beam has room.
    fn queueUnvisitedAllowed(
        self: *const Index,
        alloc: Allocator,
        approx: *Approx,
        filter: Filter,
        visited: *std.DynamicBitSetUnmanaged,
        queue: anytype,
        stats: *SearchStats,
        gate: ?RecomputeGate,
    ) !void {
        var chunk = std.ArrayListUnmanaged(u32).empty;
        defer chunk.deinit(alloc);
        var next: u32 = 0;
        while (next < self.node_count) {
            chunk.clearRetainingCapacity();
            while (next < self.node_count and chunk.items.len < 1024) : (next += 1) {
                if (next % 256 == 0) try RecomputeGate.checkCancellation(gate);
                if (visited.isSet(next) or self.isDeleted(next)) continue;
                visited.set(next);
                if (try filter.allows(next)) try chunk.append(alloc, next);
            }
            const ests = try approx.score(chunk.items);
            stats.approx_evaluated += @intCast(chunk.items.len);
            for (chunk.items, ests) |id, e| try queue.push(alloc, .{ .dist = e.dist, .id = id });
        }
    }

    fn allowedNode(filter: ?Filter, id: u32) !bool {
        const f = filter orelse return true;
        return f.allows(id);
    }

    /// Keep ineligible graph nodes available for navigation. Exact vector
    /// fetches are confined to eligible nodes, including when widening.
    /// Direct IDs must be unique. The filtered walk uses approximate distances
    /// at every layer and verifies results using the configured bound scale.
    pub fn searchFiltered(
        self: *const Index,
        alloc: Allocator,
        source: EmbeddingSource,
        query: []const f32,
        opts: SearchOptions,
        filter: ResultFilter,
        direct_ids: ?[]const u32,
    ) !SearchResponse {
        if (query.len != self.dimension()) return error.DimensionMismatch;
        try filter.checkCancelled();
        try RecomputeGate.checkCancellation(opts.gate);
        var stats = SearchStats{};
        if (self.node_count == 0 or opts.k == 0 or filter.eligible_count == 0) {
            if (opts.k != 0) stats.matches.complete = true;
            return .{ .results = try alloc.alloc(Result, 0), .stats = stats };
        }
        const q = try alloc.dupe(f32, query);
        defer alloc.free(q);
        if (self.config.metric == .cosine) normalize(q);

        var top: FilteredHeap = .{};
        defer top.deinit(alloc);
        var work: FilteredVerification = .{};
        defer work.deinit(alloc);
        if (direct_ids) |ids| {
            stats.matches.complete = true;
            if (filter.direct_verify_bounds and self.rabitq != null) {
                var approx = try Approx.initWithRadius(alloc, self, q, filter.distance_under != null);
                defer approx.deinit();
                var eligible: [128]u32 = undefined;
                var offset: usize = 0;
                while (offset < ids.len) {
                    try filter.checkCancelled();
                    try RecomputeGate.checkCancellation(opts.gate);
                    const end = @min(offset + eligible.len, ids.len);
                    var count: usize = 0;
                    for (ids[offset..end]) |id| {
                        if (id >= self.node_count or self.isDeleted(id) or !try filter.allows(filter.ctx, id)) continue;
                        eligible[count] = id;
                        count += 1;
                    }
                    const estimates = try approx.score(eligible[0..count]);
                    stats.approx_evaluated += @intCast(count);
                    for (eligible[0..count], estimates) |id, estimate| {
                        try self.enqueueFiltered(alloc, source, &work, id, estimate, opts, filter, approx.query_radius);
                    }
                    offset = end;
                }
                try self.verifyFiltered(alloc, source, q, null, opts, filter, &work, &top, &stats);
            } else {
                for (ids) |id| {
                    try filter.checkCancelled();
                    try RecomputeGate.checkCancellation(opts.gate);
                    if (id >= self.node_count or self.isDeleted(id) or !try filter.allows(filter.ctx, id)) continue;
                    try work.pending.append(alloc, .{ .id = id, .dist = -std.math.inf(f32), .retained = self.upper_vectors.contains(id) and source.boundsCurrent(id) and try source.canUseRetained(id, opts) });
                }
                const upper_query = if (self.upper_vectors.count() != 0) try self.toDecodeSpace(alloc, q) else null;
                defer if (upper_query) |rotated| alloc.free(rotated);
                try self.verifyFiltered(alloc, source, q, upper_query, opts, filter, &work, &top, &stats);
            }
        } else {
            var approx = try Approx.initWithRadius(alloc, self, q, filter.distance_under != null);
            defer approx.deinit();
            const start = try self.greedyDescentApprox(&approx, self.entry, self.max_level, 0, &stats, 0, opts.gate);
            var frontier: Heap(false) = .{};
            defer frontier.deinit(alloc);
            var visited = try std.DynamicBitSetUnmanaged.initEmpty(alloc, self.node_count);
            defer visited.deinit(alloc);
            var fresh: std.ArrayListUnmanaged(u32) = .empty;
            defer fresh.deinit(alloc);
            const first = try approx.scoreOne(start);
            visited.set(start);
            stats.approx_evaluated += 1;
            try frontier.push(alloc, .{ .id = start, .dist = first.dist });
            try self.offerFiltered(alloc, source, filter, &work, start, first, opts, approx.query_radius);

            const default_ef: u32 = if (self.rabitq != null) 512 else 64;
            const initial_budget = @max(opts.k, if (opts.ef == 0) default_ef else opts.ef);
            var budget = @min(initial_budget, self.node_count);
            // Once filled, allow two initial-widths of additional exploration
            // across sparse gaps. Short pages keep widening until exhausted.
            var filled_budget: u32 = self.node_count;
            stats.matches.complete = true;
            // An allowlist is a global count. Start with the usual search
            // width and learn the yield near this query before widening.
            const target = if (filter.eligible_count) |count|
                @min(opts.k *| 12, @max(opts.k, count - count / 4))
            else
                opts.k *| 12;
            stats.peak_frontier = 1;
            var discovered_nodes: u32 = 1;
            var eligible_seen: usize = 0;
            var previous_cutoff: ?FilteredCandidate = null;
            while (true) {
                while (frontier.len() > 0 and stats.expanded < budget) {
                    try filter.checkCancelled();
                    try RecomputeGate.checkCancellation(opts.gate);
                    const next = frontier.pop();
                    stats.expanded += 1;
                    fresh.clearRetainingCapacity();
                    for (self.adjacency.items[next.id].items) |id| {
                        if (visited.isSet(id)) continue;
                        visited.set(id);
                        try fresh.append(alloc, id);
                    }
                    const estimates = try approx.score(fresh.items);
                    discovered_nodes += @intCast(fresh.items.len);
                    stats.approx_evaluated += @intCast(fresh.items.len);
                    for (fresh.items, estimates) |id, estimate| {
                        try frontier.push(alloc, .{ .id = id, .dist = estimate.dist });
                        try self.offerFiltered(alloc, source, filter, &work, id, estimate, opts, approx.query_radius);
                    }
                    stats.peak_frontier = @max(stats.peak_frontier, @as(u32, @intCast(frontier.len())));
                }
                const discovered = eligible_seen + work.pending.items.len;
                const enough_to_verify = (filter.eligible_count == null or filter.distance_under != null or filter.distance_over != null) and discovered >= opts.k;
                if (discovered >= target or enough_to_verify or frontier.len() == 0) {
                    eligible_seen += work.pending.items.len;
                    const prior_matches = stats.matches.verified;
                    try self.verifyFiltered(alloc, source, q, null, opts, filter, &work, &top, &stats);
                    if (frontier.len() == 0) break;
                    if (top.len() >= opts.k) {
                        if (previous_cutoff == null) {
                            filled_budget = @min(self.node_count, stats.expanded +| (initial_budget *| 2));
                        }
                        if (discovered >= target or stats.expanded >= filled_budget) break;
                        // Residual filters may have fewer matches than the
                        // target. Confirm the kth result on a wider wave.
                        const cutoff = top.top();
                        if (stats.matches.verified > prior_matches) {
                            if (previous_cutoff) |previous| {
                                if (previous.id == cutoff.id and previous.dist == cutoff.dist) break;
                            }
                        }
                        previous_cutoff = cutoff;
                    }
                }
                const projected = if (discovered == 0)
                    @as(u64, budget) * 2
                else
                    std.math.divCeil(u64, @as(u64, budget) * target, discovered) catch unreachable;
                const minimum = @as(u64, budget) + @max(budget / 4, 1);
                const next_budget = std.math.clamp(projected, minimum, @as(u64, budget) * 2);
                budget = @intCast(@min(next_budget, filled_budget));
            }
            stats.matches.complete = stats.matches.complete and discovered_nodes == self.node_count;
        }
        std.mem.sortUnstable(FilteredCandidate, top.items.items, {}, FilteredCandidate.lessThan);
        const results = try alloc.alloc(Result, top.len());
        for (results, top.items.items) |*out, item| out.* = .{ .id = item.id, .distance = item.dist };
        return .{ .results = results, .stats = stats };
    }

    const FilteredPending = struct {
        id: u32,
        dist: f32,
        retained: bool = false,
        fn less(_: void, a: @This(), b: @This()) bool {
            return a.dist < b.dist;
        }
    };

    const FilteredVerification = struct {
        pending: std.ArrayListUnmanaged(FilteredPending) = .empty,
        ids: std.ArrayListUnmanaged(u32) = .empty,
        vectors: std.ArrayListUnmanaged(f32) = .empty,
        distances: std.ArrayListUnmanaged(f32) = .empty,

        fn deinit(self: *FilteredVerification, alloc: Allocator) void {
            self.pending.deinit(alloc);
            self.ids.deinit(alloc);
            self.vectors.deinit(alloc);
            self.distances.deinit(alloc);
        }
    };

    fn offerFiltered(self: *const Index, alloc: Allocator, source: EmbeddingSource, filter: ResultFilter, work: *FilteredVerification, id: u32, estimate: Est, opts: SearchOptions, query_radius: ?ThresholdRadius) !void {
        if (self.isDeleted(id) or !try filter.allows(filter.ctx, id)) return;
        try self.enqueueFiltered(alloc, source, work, id, estimate, opts, filter, query_radius);
    }

    fn enqueueFiltered(self: *const Index, alloc: Allocator, source: EmbeddingSource, work: *FilteredVerification, id: u32, estimate: Est, opts: SearchOptions, filter: ResultFilter, query_radius: ?ThresholdRadius) !void {
        const stored_upper = self.upper_vectors.contains(id);
        const current = source.boundsCurrent(id);
        const retained = stored_upper and current and try source.canUseRetained(id, opts);
        // Original-vector bounds cannot prune a lossy or unverified retained
        // source. Validate before radius pruning, not only before admission.
        if (opts.score_quantized_source or !current or (stored_upper and !retained)) {
            try work.pending.append(alloc, .{ .id = id, .dist = -std.math.inf(f32) });
            return;
        }
        if (filter.distance_under) |threshold| {
            if (stored_upper) {
                if (estimate.dist >= threshold) return;
            } else if (query_radius) |radius| {
                const r = &self.rabitq.?;
                const row_norm = if (r.ex) |codec| codec.rowResidualNorm(r.exRow(id)) else r.centroid_distances.items[id];
                // Reverse triangle inequality in the rotated space. Leave
                // slack for f32 norm and rotation rounding.
                const slack = (radius.query_norm + row_norm + 2 * radius.centroid_norm) * 0.001;
                const gap = @max(0, @abs(radius.query_norm - row_norm) - slack);
                if (gap * gap >= threshold) return;
            }
        }
        const lower = if (stored_upper)
            estimate.dist
        else if (self.rabitq != null)
            estimate.dist - @max(opts.bound_scale, 0) * estimate.bound
        else
            -std.math.inf(f32);
        try work.pending.append(alloc, .{ .id = id, .dist = lower, .retained = retained });
    }

    fn verifyFiltered(self: *const Index, alloc: Allocator, source: EmbeddingSource, query: []const f32, upper_query: ?[]const f32, opts: SearchOptions, filter: ResultFilter, work: *FilteredVerification, top: *FilteredHeap, stats: *SearchStats) !void {
        std.mem.sortUnstable(FilteredPending, work.pending.items, {}, FilteredPending.less);
        defer work.pending.clearRetainingCapacity();
        const batch_size = if (opts.batch_size > 0) opts.batch_size else @max(opts.k, 1);
        var next: usize = 0;
        while (next < work.pending.items.len) {
            try filter.checkCancelled();
            try RecomputeGate.checkCancellation(opts.gate);
            work.ids.clearRetainingCapacity();
            while (next < work.pending.items.len and work.ids.items.len < batch_size) : (next += 1) {
                const item = work.pending.items[next];
                if (top.len() >= opts.k and item.dist > top.top().dist) {
                    stats.matches.complete = false;
                    break;
                }
                if (item.retained) {
                    const upper_vector = self.upper_vectors.get(item.id).?;
                    try addFilteredResult(alloc, filter, top, opts.k, stats, .{ .id = item.id, .dist = if (upper_query) |rotated| distance(self.config.metric, rotated, upper_vector) else item.dist });
                } else {
                    try work.ids.append(alloc, item.id);
                }
            }
            if (work.ids.items.len == 0) break;
            try work.distances.resize(alloc, work.ids.items.len);
            if (!try RecomputeGate.open(opts.gate)) return error.ReembedBudgetExceeded;
            try self.recomputeDistances(alloc, source, query, work.ids.items, &work.vectors, work.distances.items, stats);
            for (work.ids.items, work.distances.items) |id, dist| {
                try addFilteredResult(alloc, filter, top, opts.k, stats, .{ .id = id, .dist = dist });
            }
        }
    }

    fn addFilteredResult(alloc: Allocator, filter: ResultFilter, top: *FilteredHeap, k: usize, stats: *SearchStats, candidate: Cand) !void {
        if (!std.math.isFinite(candidate.dist) or !filter.distanceAllowed(candidate.dist)) return;
        stats.matches.verified += 1;
        const item: FilteredCandidate = .{
            .id = candidate.id,
            .dist = candidate.dist,
            .order = if (filter.result_order) |order| order(filter.ctx, candidate.id) else candidate.id,
        };
        if (top.len() < k) {
            try top.push(alloc, item);
        } else if (FilteredCandidate.lessThan({}, item, top.top())) {
            top.replaceTop(item);
        }
    }

    /// The `k` live nodes nearest by approximate distance, by scanning every
    /// node (ties by id, so the planner's choice is deterministic).
    fn nearestLiveApprox(self: *const Index, alloc: Allocator, approx: *Approx, k: usize, out: *std.ArrayListUnmanaged(u32)) !void {
        var cands = std.ArrayListUnmanaged(Cand).empty;
        defer cands.deinit(alloc);
        var chunk = std.ArrayListUnmanaged(u32).empty;
        defer chunk.deinit(alloc);
        var next: u32 = 0;
        while (next < self.node_count) {
            chunk.clearRetainingCapacity();
            while (next < self.node_count and chunk.items.len < 1024) : (next += 1) {
                if (!self.isDeleted(next)) try chunk.append(alloc, next);
            }
            const ests = try approx.score(chunk.items);
            for (chunk.items, ests) |id, e| try cands.append(alloc, .{ .dist = e.dist, .id = id });
        }
        std.mem.sort(Cand, cands.items, {}, candLessThan);
        for (cands.items[0..@min(k, cands.items.len)]) |c| try out.append(alloc, c.id);
    }

    /// Inserts one embedding and returns its node id. Ids are dense and
    /// assigned in insertion order, so the caller's EmbeddingSource must be
    /// able to recompute the new id afterwards. Equivalent to `planInsert`
    /// followed by `applyDelta`.
    pub fn insert(self: *Index, source: EmbeddingSource, vector: []const f32) !u32 {
        var delta = try self.planInsert(self.alloc, source, vector);
        defer delta.deinit(self.alloc);
        try self.applyDelta(delta);
        return delta.id;
    }

    /// Plans an insert without changing the index. Replicated deployments run
    /// this on one node (the leader), replicate the returned delta, and every
    /// replica, the planner included, applies it with `applyDelta` in the
    /// same order. Replicas then hold identical graphs even on hardware whose
    /// floating-point results differ, because only the planner computes
    /// distances.
    ///
    /// Upper layers are linked with approximate distances, so they cost no
    /// recomputation. Layer 0 uses the paper's simplified neighbor selection:
    /// the closest `low_degree` live candidates become forward edges. With PQ
    /// they come from a two-level search (which recomputes); with RaBitQ from
    /// an estimate-only search (which does not). Full reverse lists drop their
    /// farthest member by approximate distance, but never a node's last
    /// inbound layer-0 edge; if every list rejects the new node it is attached
    /// to its closest neighbor over the cap.
    pub fn planInsert(self: *const Index, alloc: Allocator, source: EmbeddingSource, vector: []const f32) !Delta {
        const d = self.dimension();
        if (vector.len != d) return error.DimensionMismatch;
        if (self.node_count == std.math.maxInt(u32) - 1) return error.IndexFull;
        const id = self.node_count;
        const level = levelFor(self.config.seed, id, self.config.max_degree);

        const v = try alloc.dupe(f32, vector);
        defer alloc.free(v);
        if (self.config.metric == .cosine) normalize(v);
        var approx = try Approx.init(alloc, self, v);
        defer approx.deinit();

        var delta = Delta{ .kind = .insert, .base_version = self.version, .id = id, .level = level };
        errdefer delta.deinit(alloc);
        delta.code = try self.encodeCode(alloc, v);
        delta.upper = try alloc.alloc([]u32, level);
        @memset(delta.upper, &.{});
        if (self.config.store_upper and level > 0) delta.upper_vector = try self.toDecodeSpace(alloc, v);

        var stats = SearchStats{};
        var ep = try self.greedyDescentApprox(&approx, self.entry, self.max_level, level, &stats, 0, null);
        var found = std.ArrayListUnmanaged(Cand).empty;
        defer found.deinit(alloc);
        var picked = std.ArrayListUnmanaged(u32).empty;
        defer picked.deinit(alloc);
        var layer = @min(level, self.max_level);
        while (layer > 0) : (layer -= 1) {
            try self.beamSearchApprox(alloc, &approx, layer, ep, self.config.ef_construction, &found);
            picked.clearRetainingCapacity();
            for (found.items) |c| {
                if (picked.items.len >= self.config.max_degree) break;
                try picked.append(alloc, c.id);
            }
            delta.upper[layer - 1] = try alloc.dupe(u32, picked.items);
            ep = found.items[0].id;
        }

        const ef = self.config.ef_construction;
        if (self.rabitq != null) {
            try self.beamSearchApprox(alloc, &approx, 0, ep, ef, &found);
        } else {
            try self.twoLevelSearch(alloc, source, v, &approx, ep, .{ .k = ef, .ef = ef }, &found, &stats);
        }
        picked.clearRetainingCapacity();
        for (found.items) |c| {
            if (picked.items.len >= self.config.low_degree) break;
            if (self.isDeleted(c.id)) continue;
            try picked.append(alloc, c.id);
        }
        if (picked.items.len == 0 and self.deleted_count < self.node_count) {
            // The beam held only deleted nodes (it landed in a deleted
            // region) while live nodes remain elsewhere. Without links the
            // node would be unreachable until a rebuild, so link it to the
            // nearest live nodes by approximate distance. Rare, so a scan.
            try self.nearestLiveApprox(alloc, &approx, self.config.low_degree, &picked);
        }
        delta.forward = try alloc.dupe(u32, picked.items);

        // Reverse links, simulated against an overlay of in-degree changes so
        // the plan matches what applying the edits in order produces.
        var overlay = std.AutoHashMapUnmanaged(u32, i64).empty;
        defer overlay.deinit(alloc);
        const Deg = struct {
            fn get(index: *const Index, ov: *const std.AutoHashMapUnmanaged(u32, i64), node: u32, new_id: u32) i64 {
                const base: i64 = if (node == new_id) 0 else index.indegree.items[node];
                return base + (ov.get(node) orelse 0);
            }
            fn add(a: Allocator, ov: *std.AutoHashMapUnmanaged(u32, i64), node: u32, by: i64) !void {
                const gop = try ov.getOrPut(a, node);
                if (!gop.found_existing) gop.value_ptr.* = 0;
                gop.value_ptr.* += by;
            }
        };
        for (delta.forward) |u| try Deg.add(alloc, &overlay, u, 1);

        var edits = std.ArrayListUnmanaged(Delta.Edit).empty;
        defer edits.deinit(alloc);
        const a = try alloc.alloc(f32, d);
        defer alloc.free(a);
        const b = try alloc.alloc(f32, d);
        defer alloc.free(b);
        const new_vec = try alloc.alloc(f32, d);
        defer alloc.free(new_vec);
        if (delta.upper_vector.len > 0) @memcpy(new_vec, delta.upper_vector) else self.decodeBytes(delta.code, new_vec);

        for (delta.forward) |u| {
            const list = self.adjacency.items[u].items;
            if (list.len < self.config.max_degree) {
                try edits.append(alloc, .{ .layer = 0, .owner = u, .slot = Delta.append_slot });
                try Deg.add(alloc, &overlay, id, 1);
                continue;
            }
            self.decodeApprox(u, a);
            var worst_i: usize = list.len;
            var worst = distance(self.config.metric, a, new_vec);
            for (list, 0..) |w, i| {
                if (Deg.get(self, &overlay, w, id) <= 1) continue;
                self.decodeApprox(w, b);
                const dist = distance(self.config.metric, a, b);
                if (dist > worst) {
                    worst = dist;
                    worst_i = i;
                }
            }
            if (worst_i == list.len) continue;
            try edits.append(alloc, .{ .layer = 0, .owner = u, .slot = @intCast(worst_i), .old = list[worst_i] });
            try Deg.add(alloc, &overlay, list[worst_i], -1);
            try Deg.add(alloc, &overlay, id, 1);
        }
        if (Deg.get(self, &overlay, id, id) == 0 and delta.forward.len > 0) {
            try edits.append(alloc, .{ .layer = 0, .owner = delta.forward[0], .slot = Delta.append_slot });
        }
        for (delta.upper, 1..) |list_ids, l| {
            for (list_ids) |u| {
                const list = self.upper.items[u][l - 1].items;
                if (list.len < self.config.max_degree) {
                    try edits.append(alloc, .{ .layer = @intCast(l), .owner = u, .slot = Delta.append_slot });
                    continue;
                }
                self.decodeApprox(u, a);
                var worst_i: usize = list.len;
                var worst = distance(self.config.metric, a, new_vec);
                for (list, 0..) |w, i| {
                    self.decodeApprox(w, b);
                    const dist = distance(self.config.metric, a, b);
                    if (dist > worst) {
                        worst = dist;
                        worst_i = i;
                    }
                }
                if (worst_i == list.len) continue;
                try edits.append(alloc, .{ .layer = @intCast(l), .owner = u, .slot = @intCast(worst_i), .old = list[worst_i] });
            }
        }
        delta.edits = try edits.toOwnedSlice(alloc);
        return delta;
    }

    /// Plans a soft delete of a live node.
    pub fn planDelete(self: *const Index, id: u32) !Delta {
        if (id >= self.node_count) return error.UnknownNode;
        return .{ .kind = .delete, .base_version = self.version, .id = id };
    }

    /// Applies a delta planned against this exact graph version. Rejects a
    /// delta planned against any other version with `error.DeltaVersionMismatch`
    /// (the caller then needs a fresh generation) and malformed deltas with
    /// `error.InvalidDelta`; in both cases the index is unchanged.
    pub fn applyDelta(self: *Index, delta: Delta) !void {
        _ = try self.applyDeltaUndoable(delta);
    }

    /// What `revertDelta` needs beyond the delta itself.
    pub const Undo = struct {
        prev_entry: u32,
        prev_max_level: u8,
        /// Delete deltas only: whether the node was live before.
        was_live: bool = false,
    };

    /// `applyDelta`, also returning what is needed to revert it. Planners use
    /// this to plan a batch (each insert sees the previous ones) and then
    /// revert, so their state only changes when the batch is committed.
    pub fn applyDeltaUndoable(self: *Index, delta: Delta) !Undo {
        if (delta.base_version != self.version) return error.DeltaVersionMismatch;
        const undo = Undo{ .prev_entry = self.entry, .prev_max_level = self.max_level };
        switch (delta.kind) {
            .delete => {
                if (delta.id >= self.node_count) return error.InvalidDelta;
                const was_live = !self.isDeleted(delta.id);
                try self.markDeleted(delta.id);
                var out = undo;
                out.was_live = was_live;
                return out;
            },
            .insert => {},
        }
        try self.validateInsertDelta(delta);
        const alloc = self.alloc;
        const id = delta.id;

        // Reserve everything up front: nothing below the commit may fail.
        try self.reserveCode(alloc);
        try self.flags.ensureUnusedCapacity(alloc, 1);
        try self.indegree.ensureUnusedCapacity(alloc, 1);
        try self.adjacency.ensureUnusedCapacity(alloc, 1);
        try self.upper.ensureUnusedCapacity(alloc, 1);
        var forward = try NeighborList.initCapacity(alloc, delta.forward.len);
        var forward_owned = true;
        defer if (forward_owned) forward.deinit(alloc);
        forward.appendSliceAssumeCapacity(delta.forward);
        const new_upper = try alloc.alloc(NeighborList, delta.level);
        @memset(new_upper, NeighborList.empty);
        var upper_owned = true;
        defer if (upper_owned) freeLists(alloc, new_upper);
        for (new_upper, delta.upper) |*list, ids| {
            try list.ensureTotalCapacity(alloc, ids.len);
            list.appendSliceAssumeCapacity(ids);
        }
        for (delta.edits) |e| {
            if (e.slot != Delta.append_slot) continue;
            const list = if (e.layer == 0) &self.adjacency.items[e.owner] else &self.upper.items[e.owner][e.layer - 1];
            try list.ensureUnusedCapacity(alloc, 1);
        }
        var kept_vector: ?[]f32 = null;
        defer if (kept_vector) |kv| alloc.free(kv);
        if (delta.upper_vector.len > 0) {
            kept_vector = try alloc.dupe(f32, delta.upper_vector);
            try self.upper_vectors.ensureUnusedCapacity(alloc, 1);
        }

        self.appendCodeAssumeCapacity(delta.code);
        self.flags.appendAssumeCapacity(0);
        self.indegree.appendAssumeCapacity(0);
        for (delta.forward) |u| self.indegree.items[u] += 1;
        self.adjacency.appendAssumeCapacity(forward);
        forward_owned = false;
        self.upper.appendAssumeCapacity(new_upper);
        upper_owned = false;
        if (kept_vector) |kv| {
            self.upper_vectors.putAssumeCapacity(id, kv);
            kept_vector = null;
        }
        // Every earlier node is deleted: nothing links to the new node, so it
        // must become the entry point or searches never reach it. The state
        // decides this, so every replica applying the delta agrees.
        const no_live = self.deleted_count == self.node_count;
        self.node_count += 1;

        for (delta.edits) |e| {
            const list = if (e.layer == 0) &self.adjacency.items[e.owner] else &self.upper.items[e.owner][e.layer - 1];
            if (e.slot == Delta.append_slot) {
                list.appendAssumeCapacity(id);
            } else {
                const old = list.items[e.slot];
                list.items[e.slot] = id;
                if (e.layer == 0) self.indegree.items[old] -= 1;
            }
            if (e.layer == 0) self.indegree.items[id] += 1;
        }
        if (no_live or delta.level > self.max_level) {
            self.max_level = delta.level;
            self.entry = id;
        }
        self.version += 1;
        return undo;
    }

    /// Reverts the most recently applied delta. Deltas must be reverted in
    /// reverse order of application.
    pub fn revertDelta(self: *Index, delta: Delta, undo: Undo) void {
        std.debug.assert(self.version == delta.base_version + 1);
        self.version -= 1;
        switch (delta.kind) {
            .delete => {
                if (undo.was_live) {
                    self.flags.items[delta.id] &= ~flag_deleted;
                    self.deleted_count -= 1;
                }
                return;
            },
            .insert => {},
        }
        const id = delta.id;
        std.debug.assert(id + 1 == self.node_count);
        var i = delta.edits.len;
        while (i > 0) {
            i -= 1;
            const e = delta.edits[i];
            const list = if (e.layer == 0) &self.adjacency.items[e.owner] else &self.upper.items[e.owner][e.layer - 1];
            if (e.slot == Delta.append_slot) {
                std.debug.assert(list.items[list.items.len - 1] == id);
                list.items.len -= 1;
            } else {
                list.items[e.slot] = e.old;
                if (e.layer == 0) self.indegree.items[e.old] += 1;
            }
            if (e.layer == 0) self.indegree.items[id] -= 1;
        }
        for (delta.forward) |u| self.indegree.items[u] -= 1;
        var forward = self.adjacency.pop().?;
        forward.deinit(self.alloc);
        freeLists(self.alloc, self.upper.pop().?);
        if (self.upper_vectors.fetchRemove(id)) |kv| self.alloc.free(kv.value);
        self.flags.items.len -= 1;
        self.indegree.items.len -= 1;
        self.popCode();
        self.node_count -= 1;
        self.entry = undo.prev_entry;
        self.max_level = undo.prev_max_level;
    }

    fn popCode(self: *Index) void {
        if (self.rabitq) |*r| return r.popRow();
        self.codes.items.len -= self.config.pq_subspaces;
    }

    fn validateInsertDelta(self: *const Index, delta: Delta) !void {
        const id = delta.id;
        if (id != self.node_count) return error.InvalidDelta;
        if (delta.level != levelFor(self.config.seed, id, self.config.max_degree)) return error.InvalidDelta;
        if (delta.code.len != self.codeByteLen()) return error.InvalidDelta;
        if (delta.upper.len != delta.level) return error.InvalidDelta;
        const want_vector: usize = if (self.config.store_upper and delta.level > 0) self.dimension() else 0;
        if (delta.upper_vector.len != want_vector) return error.InvalidDelta;
        if (delta.forward.len > self.config.max_degree) return error.InvalidDelta;
        for (delta.forward) |u| if (u >= self.node_count) return error.InvalidDelta;
        for (delta.upper, 1..) |ids, l| {
            if (ids.len > self.config.max_degree) return error.InvalidDelta;
            for (ids) |u| if (u >= self.node_count or self.upper.items[u].len < l) return error.InvalidDelta;
        }
        // Slots refer to list positions before this delta; appends only grow
        // lists, so a slot valid before stays valid while edits apply.
        for (delta.edits) |e| {
            if (e.owner >= self.node_count) return error.InvalidDelta;
            if (e.layer > 0 and self.upper.items[e.owner].len < e.layer) return error.InvalidDelta;
            const len = if (e.layer == 0) self.adjacency.items[e.owner].items.len else self.upper.items[e.owner][e.layer - 1].items.len;
            if (e.slot != Delta.append_slot and e.slot >= len) return error.InvalidDelta;
            if (e.slot != Delta.append_slot) {
                const current = if (e.layer == 0) self.adjacency.items[e.owner].items[e.slot] else self.upper.items[e.owner][e.layer - 1].items[e.slot];
                if (current != e.old) return error.InvalidDelta;
                if (e.layer == 0 and self.indegree.items[current] == 0) return error.InvalidDelta;
            }
        }
    }

    /// Bytes of one node's compressed code.
    fn codeByteLen(self: *const Index) usize {
        if (self.rabitq) |*r| return r.rowByteLen();
        return self.config.pq_subspaces;
    }

    /// Encodes a (normalized for cosine) vector into code bytes.
    fn encodeCode(self: *const Index, alloc: Allocator, v: []const f32) ![]u8 {
        if (self.rabitq) |*r| return try r.encodeRowBytes(alloc, v);
        const out = try alloc.alloc(u8, self.config.pq_subspaces);
        self.pq.?.encode(v, out);
        return out;
    }

    /// Approximate reconstruction from code bytes, in the same space as
    /// `decodeApprox`.
    fn decodeBytes(self: *const Index, bytes: []const u8, out: []f32) void {
        if (self.rabitq) |*r| return r.decodeRowBytes(bytes, out);
        self.pq.?.decode(bytes, out);
    }

    fn reserveCode(self: *Index, alloc: Allocator) !void {
        if (self.rabitq) |*r| return r.reserve(alloc, 1);
        try self.codes.ensureUnusedCapacity(alloc, self.config.pq_subspaces);
    }

    fn appendCodeAssumeCapacity(self: *Index, bytes: []const u8) void {
        if (self.rabitq) |*r| return r.appendRowBytesAssumeCapacity(bytes);
        self.codes.appendSliceAssumeCapacity(bytes);
    }

    /// Approximate reconstruction of a stored vector (in rotated space for
    /// RaBitQ). Only used to compare stored vectors with each other.
    fn decodeApprox(self: *const Index, id: u32, out: []f32) void {
        if (self.upper_vectors.get(id)) |v| return @memcpy(out, v);
        if (self.rabitq) |*r| return r.decode(id, out);
        self.pq.?.decode(self.code(id), out);
    }

    /// Copies a (normalized for cosine) vector into the space `decodeApprox`
    /// uses.
    fn toDecodeSpace(self: *const Index, alloc: Allocator, v: []const f32) ![]f32 {
        const out = try alloc.alloc(f32, v.len);
        if (self.rabitq) |*r| {
            _ = r.rotation.transform(v, out);
        } else @memcpy(out, v);
        return out;
    }

    fn code(self: *const Index, id: u32) []const u8 {
        const sub = self.config.pq_subspaces;
        return self.codes.items[@as(usize, id) * sub ..][0..sub];
    }

    /// Greedy descent with approximate distances from layer `from` down to
    /// layer `to + 1`. Costs no recomputation.
    fn greedyDescentApprox(self: *const Index, approx: *Approx, start: u32, from: u8, to: u8, stats: *SearchStats, limit: u32, gate: ?RecomputeGate) !u32 {
        if (from <= to) return start;
        var cur = start;
        var cur_d = (try approx.scoreOne(cur)).dist;
        var layer = from;
        while (layer > to) : (layer -= 1) {
            var improved = true;
            while (improved) {
                try RecomputeGate.checkCancellation(gate);
                if (limit != 0 and stats.approx_evaluated >= limit) return cur;
                improved = false;
                const all_nbs = self.upper.items[cur][layer - 1].items;
                const nbs = if (limit == 0) all_nbs else all_nbs[0..@min(all_nbs.len, limit - stats.approx_evaluated)];
                const ests = try approx.score(nbs);
                stats.approx_evaluated += @intCast(nbs.len);
                for (nbs, ests) |nb, e| {
                    if (e.dist < cur_d) {
                        cur_d = e.dist;
                        cur = nb;
                        improved = true;
                    }
                }
            }
        }
        return cur;
    }

    /// Greedy descent to layer 1 with exact distances. Each step recomputes
    /// the unseen neighbors of the current node in one batch.
    fn greedyDescentRecompute(self: *const Index, alloc: Allocator, source: EmbeddingSource, q: []const f32, start: u32, from: u8, stats: *SearchStats, gate: ?RecomputeGate) !?u32 {
        if (from == 0) return start;
        var seen = std.AutoHashMapUnmanaged(u32, f32).empty;
        defer seen.deinit(alloc);
        var ids = std.ArrayListUnmanaged(u32).empty;
        defer ids.deinit(alloc);
        var buf = std.ArrayListUnmanaged(f32).empty;
        defer buf.deinit(alloc);
        var dists = std.ArrayListUnmanaged(f32).empty;
        defer dists.deinit(alloc);

        try ids.append(alloc, start);
        try dists.resize(alloc, 1);
        try RecomputeGate.checkCancellation(gate);
        if (!try RecomputeGate.open(gate)) {
            stats.budget_exhausted = true;
            return null;
        }
        try self.recomputeDistances(alloc, source, q, ids.items, &buf, dists.items, stats);
        try seen.put(alloc, start, dists.items[0]);
        var cur = start;
        var cur_d = dists.items[0];
        var layer = from;
        while (layer > 0) : (layer -= 1) {
            var improved = true;
            while (improved) {
                improved = false;
                const nbs = self.upper.items[cur][layer - 1].items;
                ids.clearRetainingCapacity();
                for (nbs) |nb| if (!seen.contains(nb)) try ids.append(alloc, nb);
                try dists.resize(alloc, ids.items.len);
                try RecomputeGate.checkCancellation(gate);
                if (ids.items.len != 0 and !try RecomputeGate.open(gate)) {
                    stats.budget_exhausted = true;
                    return null;
                }
                try self.recomputeDistances(alloc, source, q, ids.items, &buf, dists.items, stats);
                for (ids.items, dists.items) |id, dist| try seen.put(alloc, id, dist);
                for (nbs) |nb| {
                    const dist = seen.get(nb).?;
                    if (dist < cur_d) {
                        cur_d = dist;
                        cur = nb;
                        improved = true;
                    }
                }
            }
        }
        return cur;
    }

    /// Recomputes `ids` in one EmbeddingSource call and writes their exact
    /// distances to `q` into `out`.
    fn recomputeDistances(self: *const Index, alloc: Allocator, source: EmbeddingSource, q: []const f32, ids: []const u32, buf: *std.ArrayListUnmanaged(f32), out: []f32, stats: *SearchStats) !void {
        if (ids.len == 0) return;
        const d = self.dimension();
        try buf.resize(alloc, ids.len * d);
        try source.recompute(ids, buf.items);
        stats.batches += 1;
        stats.recomputed += @intCast(ids.len);
        for (out, 0..) |*o, i| {
            const row = buf.items[i * d ..][0..d];
            if (self.config.metric == .cosine) normalize(row);
            o.* = if (std.math.isNan(row[0])) std.math.inf(f32) else distance(self.config.metric, q, row);
        }
    }

    fn neighbors(self: *const Index, v: u32, layer: u8) []const u32 {
        return if (layer == 0) self.adjacency.items[v].items else self.upper.items[v][layer - 1].items;
    }

    /// Beam search on one layer with approximate distances only.
    fn beamSearchApprox(self: *const Index, alloc: Allocator, approx: *Approx, layer: u8, start: u32, ef: u32, out: *std.ArrayListUnmanaged(Cand)) !void {
        var visited = std.AutoHashMapUnmanaged(u32, void).empty;
        defer visited.deinit(alloc);
        var candidates = Heap(false){};
        defer candidates.deinit(alloc);
        var results = Heap(true){};
        defer results.deinit(alloc);
        var fresh = std.ArrayListUnmanaged(u32).empty;
        defer fresh.deinit(alloc);
        const first = Cand{ .dist = (try approx.scoreOne(start)).dist, .id = start };
        try visited.put(alloc, start, {});
        try candidates.push(alloc, first);
        try results.push(alloc, first);
        while (candidates.len() > 0) {
            const c = candidates.pop();
            if (results.len() >= ef and c.dist > results.top().dist) break;
            fresh.clearRetainingCapacity();
            for (self.neighbors(c.id, layer)) |nb| {
                const gop = try visited.getOrPut(alloc, nb);
                if (!gop.found_existing) try fresh.append(alloc, nb);
            }
            const ests = try approx.score(fresh.items);
            for (fresh.items, ests) |nb, e| {
                const nc = Cand{ .dist = e.dist, .id = nb };
                if (results.len() < ef) {
                    try results.push(alloc, nc);
                } else if (nc.dist < results.top().dist) {
                    results.replaceTop(nc);
                } else continue;
                try candidates.push(alloc, nc);
            }
        }
        out.clearRetainingCapacity();
        try out.appendSlice(alloc, results.items.items);
        std.mem.sortUnstable(Cand, out.items, {}, candLessThan);
    }

    /// Bound-driven search (RaBitQ only). Phase 1 walks layer 0 with
    /// estimates alone. Phase 2 recomputes candidates in increasing order of
    /// their lower bound (estimate - bound_scale * error bound) and stops once
    /// the next lower bound cannot beat the k-th exact distance found so far.
    /// Fills `out` with up to `k` exact live results in ascending order.
    fn boundedSearch(
        self: *const Index,
        alloc: Allocator,
        source: EmbeddingSource,
        q: []const f32,
        approx: *Approx,
        start: u32,
        opts: SearchOptions,
        out: *std.ArrayListUnmanaged(Cand),
        stats: *SearchStats,
    ) !void {
        var prepared = PreparedSearch{
            .candidates = try self.prepareBoundedCandidates(alloc, approx, start, opts, stats),
            .metric = self.config.metric,
            .dims = self.config.dims,
            .has_bounds = self.rabitq != null,
            .stats = stats.*,
        };
        defer prepared.deinit(alloc);
        var response = try prepared.score(alloc, source, q, opts);
        defer response.deinit(alloc);
        stats.* = response.stats;
        for (response.results) |candidate| try out.append(alloc, .{ .id = candidate.id, .dist = candidate.distance });
    }

    fn prepareBoundedCandidates(self: *const Index, alloc: Allocator, approx: *Approx, start: u32, opts: SearchOptions, stats: *SearchStats) ![]PreparedCandidate {
        const ef: usize = @max(opts.ef, opts.k);
        const scale = @max(opts.bound_scale, 0);

        var pool = std.ArrayListUnmanaged(PreparedCandidate).empty;
        errdefer pool.deinit(alloc);
        if (opts.candidate_ids) |ids| {
            for (ids, 0..) |id, offset| {
                if (offset % 256 == 0) try RecomputeGate.checkCancellation(opts.gate);
                if (id >= self.node_count or self.isDeleted(id) or !try allowedNode(opts.filter, id)) continue;
                const e = try approx.scoreOne(id);
                stats.approx_evaluated += 1;
                try pool.append(alloc, .{ .id = id, .lower = if (self.rabitq == null and !self.upper_vectors.contains(id)) -std.math.inf(f32) else e.dist - scale * e.bound, .est = e.dist });
            }
        } else {
            var visited = try FilterVisited.init(alloc, self.node_count, opts.filter != null and opts.filter_visit_limit != 0);
            defer visited.deinit();
            var candidates = Heap(false){};
            defer candidates.deinit(alloc);
            var beam = Heap(true){};
            defer beam.deinit(alloc);
            var fresh = std.ArrayListUnmanaged(u32).empty;
            defer fresh.deinit(alloc);

            // `beam` holds the best `ef` allowed estimates; it bounds the walk.
            // Rejected nodes are still expanded while they could lead to better
            // allowed ones, but never enter the beam or the recompute pool.
            const first = try approx.scoreOne(start);
            try visited.set(start);
            if (try allowedNode(opts.filter, start)) {
                try pool.append(alloc, .{ .id = start, .lower = if (self.rabitq == null and !self.upper_vectors.contains(start)) -std.math.inf(f32) else first.dist - scale * first.bound, .est = first.dist });
                try beam.push(alloc, .{ .dist = first.dist, .id = start });
            }
            try candidates.push(alloc, .{ .dist = first.dist, .id = start });
            stats.approx_evaluated += 1;
            // Layer-0 edges are directed and only reachability from the entry
            // point is guaranteed, so a filtered walk that runs dry before
            // finding `ef` allowed nodes restarts from the entry point, then
            // scores what is still unvisited (codes only, no embeddings).
            var reseeded = false;
            walk: while (true) {
                if (opts.filter != null and opts.filter_visit_limit != 0 and stats.approx_evaluated >= opts.filter_visit_limit) {
                    stats.filter_truncated = true;
                    break :walk;
                }
                if (stats.expanded % 256 == 0) try RecomputeGate.checkCancellation(opts.gate);
                if (candidates.len() == 0) {
                    if (opts.filter == null or beam.len() >= ef) break :walk;
                    if (!reseeded) {
                        reseeded = true;
                        if (!visited.isSet(self.entry)) {
                            try visited.set(self.entry);
                            const e = try approx.scoreOne(self.entry);
                            stats.approx_evaluated += 1;
                            if (try allowedNode(opts.filter, self.entry)) {
                                try pool.append(alloc, .{ .id = self.entry, .lower = if (self.rabitq == null and !self.upper_vectors.contains(self.entry)) -std.math.inf(f32) else e.dist - scale * e.bound, .est = e.dist });
                                if (beam.len() < ef) try beam.push(alloc, .{ .dist = e.dist, .id = self.entry });
                            }
                            try candidates.push(alloc, .{ .dist = e.dist, .id = self.entry });
                            continue :walk;
                        }
                    }
                    const remaining = if (opts.filter_visit_limit == 0) 0 else opts.filter_visit_limit -| stats.approx_evaluated;
                    if (opts.filter_visit_limit != 0 and remaining == 0) {
                        stats.filter_truncated = true;
                        break :walk;
                    }
                    try self.scoreUnvisitedAllowed(alloc, approx, opts.filter.?, &visited, scale, &pool, stats, opts.gate, remaining);
                    break :walk;
                }
                const c = candidates.pop();
                if (beam.len() >= ef and c.dist > beam.top().dist) break;
                stats.expanded += 1;
                fresh.clearRetainingCapacity();
                for (self.adjacency.items[c.id].items) |nb| {
                    if (opts.filter != null and opts.filter_visit_limit != 0 and
                        @as(usize, stats.approx_evaluated) + fresh.items.len >= opts.filter_visit_limit) break;
                    if (visited.isSet(nb)) continue;
                    try visited.set(nb);
                    try fresh.append(alloc, nb);
                }
                const ests = try approx.score(fresh.items);
                stats.approx_evaluated += @intCast(fresh.items.len);
                for (fresh.items, ests) |nb, e| {
                    const nc = Cand{ .dist = e.dist, .id = nb };
                    const allowed = try allowedNode(opts.filter, nb);
                    // Every allowed estimate joins the pool, as without a filter.
                    if (allowed) try pool.append(alloc, .{ .id = nb, .lower = if (self.rabitq == null and !self.upper_vectors.contains(nb)) -std.math.inf(f32) else e.dist - scale * e.bound, .est = e.dist });
                    if (beam.len() >= ef and nc.dist >= beam.top().dist) continue;
                    if (allowed) {
                        if (beam.len() < ef) {
                            try beam.push(alloc, nc);
                        } else beam.replaceTop(nc);
                    }
                    try candidates.push(alloc, nc);
                }
            }
        }

        var live: usize = 0;
        for (pool.items) |candidate| {
            if (self.isDeleted(candidate.id)) continue;
            pool.items[live] = candidate;
            pool.items[live].retained = self.upper_vectors.contains(candidate.id);
            live += 1;
        }
        pool.items.len = live;
        return pool.toOwnedSlice(alloc);
    }

    /// Algorithm 2 on layer 0, starting at `start`. Fills `out` with up to
    /// `ef` exact candidates in ascending distance order, including deleted
    /// nodes.
    fn twoLevelSearch(
        self: *const Index,
        alloc: Allocator,
        source: EmbeddingSource,
        q: []const f32,
        approx: *Approx,
        start: u32,
        opts: SearchOptions,
        out: *std.ArrayListUnmanaged(Cand),
        stats: *SearchStats,
    ) !void {
        const ef: usize = @max(opts.ef, opts.k);
        const ratio: f32 = std.math.clamp(opts.rerank_ratio, 0, 1);

        var visited = try std.DynamicBitSetUnmanaged.initEmpty(alloc, self.node_count);
        defer visited.deinit(alloc);
        var exact_queue = Heap(false){};
        defer exact_queue.deinit(alloc);
        var approx_queue = Heap(false){};
        defer approx_queue.deinit(alloc);
        var results = Heap(true){};
        defer results.deinit(alloc);
        var pending = std.ArrayListUnmanaged(u32).empty;
        defer pending.deinit(alloc);
        var buf = std.ArrayListUnmanaged(f32).empty;
        defer buf.deinit(alloc);
        var dists = std.ArrayListUnmanaged(f32).empty;
        defer dists.deinit(alloc);
        var fresh = std.ArrayListUnmanaged(u32).empty;
        defer fresh.deinit(alloc);

        const Flush = struct {
            fn run(
                index: *const Index,
                a: Allocator,
                src: EmbeddingSource,
                query: []const f32,
                ids: *std.ArrayListUnmanaged(u32),
                vectors: *std.ArrayListUnmanaged(f32),
                ds: *std.ArrayListUnmanaged(f32),
                eq: *Heap(false),
                res: *Heap(true),
                limit: usize,
                st: *SearchStats,
                filter: ?Filter,
                gate: ?RecomputeGate,
                stopped: *bool,
            ) !void {
                if (ids.items.len == 0 or stopped.*) return;
                if (!try RecomputeGate.open(gate)) {
                    stopped.* = true;
                    st.budget_exhausted = true;
                    ids.clearRetainingCapacity();
                    return;
                }
                try ds.resize(a, ids.items.len);
                try index.recomputeDistances(a, src, query, ids.items, vectors, ds.items, st);
                for (ids.items, ds.items) |id, dist| {
                    if (!std.math.isFinite(dist)) {
                        // Missing nodes still connect the graph; do not return them.
                        try eq.push(a, .{ .dist = std.math.inf(f32), .id = id });
                        continue;
                    }
                    const c = Cand{ .dist = dist, .id = id };
                    const full = res.len() >= limit;
                    if (full and c.dist >= res.top().dist) continue;
                    // Rejected nodes still steer the walk; only allowed ones
                    // enter the results that bound it.
                    if (try allowedNode(filter, id)) {
                        if (full) res.replaceTop(c) else try res.push(a, c);
                    }
                    try eq.push(a, c);
                }
                ids.clearRetainingCapacity();
            }
        };

        var reseeded = false;
        var queued_unvisited = false;
        var stopped = false;
        visited.set(start);
        try pending.append(alloc, start);
        try Flush.run(self, alloc, source, q, &pending, &buf, &dists, &exact_queue, &results, ef, stats, opts.filter, opts.gate, &stopped);

        while (!stopped) {
            if (stats.expanded % 256 == 0) try RecomputeGate.checkCancellation(opts.gate);
            if (exact_queue.len() == 0) {
                if (pending.items.len > 0) {
                    try Flush.run(self, alloc, source, q, &pending, &buf, &dists, &exact_queue, &results, ef, stats, opts.filter, opts.gate, &stopped);
                    continue;
                }
                // The exact queue ran dry. Like the paper, stop once the beam
                // is full; only keep promoting while it still has room.
                if (results.len() >= ef) break;
                if (approx_queue.len() == 0) {
                    // A filtered walk that ran dry restarts from the entry
                    // point (layer-0 reachability is only guaranteed from
                    // there), then queues what is still unvisited.
                    const filter = opts.filter orelse break;
                    if (!reseeded) {
                        reseeded = true;
                        if (!visited.isSet(self.entry)) {
                            visited.set(self.entry);
                            try pending.append(alloc, self.entry);
                            try Flush.run(self, alloc, source, q, &pending, &buf, &dists, &exact_queue, &results, ef, stats, opts.filter, opts.gate, &stopped);
                            continue;
                        }
                    }
                    if (queued_unvisited) break;
                    queued_unvisited = true;
                    try self.queueUnvisitedAllowed(alloc, approx, filter, &visited, &approx_queue, stats, opts.gate);
                    if (approx_queue.len() == 0) break;
                }
                try promote(alloc, &approx_queue, &pending, ratio);
                try Flush.run(self, alloc, source, q, &pending, &buf, &dists, &exact_queue, &results, ef, stats, opts.filter, opts.gate, &stopped);
                continue;
            }

            const c = exact_queue.pop();
            if (results.len() >= ef and c.dist > results.top().dist) {
                if (pending.items.len > 0) {
                    try Flush.run(self, alloc, source, q, &pending, &buf, &dists, &exact_queue, &results, ef, stats, opts.filter, opts.gate, &stopped);
                    continue;
                }
                break;
            }

            stats.expanded += 1;
            fresh.clearRetainingCapacity();
            for (self.adjacency.items[c.id].items) |nb| {
                if (visited.isSet(nb)) continue;
                visited.set(nb);
                try fresh.append(alloc, nb);
            }
            const ests = try approx.score(fresh.items);
            stats.approx_evaluated += @intCast(fresh.items.len);
            for (fresh.items, ests) |nb, e| try approx_queue.push(alloc, .{ .dist = e.dist, .id = nb });

            if (opts.two_level) {
                try promote(alloc, &approx_queue, &pending, ratio);
            } else {
                while (approx_queue.len() > 0) try pending.append(alloc, approx_queue.pop().id);
            }
            if (opts.batch_size == 0 or pending.items.len >= opts.batch_size) {
                try Flush.run(self, alloc, source, q, &pending, &buf, &dists, &exact_queue, &results, ef, stats, opts.filter, opts.gate, &stopped);
            }
        }

        try out.ensureTotalCapacity(alloc, results.len());
        out.clearRetainingCapacity();
        out.appendSliceAssumeCapacity(results.items.items);
        std.mem.sortUnstable(Cand, out.items, {}, candLessThan);
    }

    // ---------------------------------------------------------------------
    // Serialization
    // ---------------------------------------------------------------------

    const magic = "LEANNIDX";
    pub const format_version: u32 = 5;

    /// Serializes the graph layers, quantizer state, codes, and flags. No
    /// embeddings are written. Layout after the header: quantizer section,
    /// flags, levels, layer-0 CSR offsets and neighbors, then for each node
    /// with level > 0 and each of its layers a u32 count and the neighbors.
    pub fn serialize(self: *const Index, alloc: Allocator) ![]u8 {
        var w: std.Io.Writer.Allocating = .init(alloc);
        defer w.deinit();
        try self.writeSerialized(&w.writer);
        return w.toOwnedSlice();
    }

    /// A containing frame needs its length before any graph bytes. Count
    /// the same layout without allocating the graph or computing a CRC.
    pub fn serializedSize(self: *const Index) !u64 {
        var buffer: [4096]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var count = std.Io.Writer.Discarding.init(&buffer);
        try self.writeBody(&count.writer);
        return std.math.add(u64, count.fullCount(), @sizeOf(u32));
    }

    pub fn writeSerialized(self: *const Index, out: *std.Io.Writer) !void {
        var buffer: [4096]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var checked = out.hashed(@import("antfly_hash").Crc32.init(), &buffer);
        try self.writeBody(&checked.writer);
        try checked.writer.flush();
        try out.writeInt(u32, checked.hasher.final(), .little);
    }

    fn writeBody(self: *const Index, wr: *std.Io.Writer) !void {
        if (self.config.store_upper) return error.UnsupportedStoreUpper;
        const cfg = self.config;
        try wr.writeAll(magic);
        try wr.writeInt(u32, format_version, .little);
        try wr.writeInt(u32, cfg.dims, .little);
        try wr.writeByte(@backingInt(cfg.metric));
        try wr.writeByte(@backingInt(cfg.quantizer));
        try wr.writeInt(u32, cfg.max_degree, .little);
        try wr.writeInt(u32, cfg.low_degree, .little);
        try wr.writeInt(u32, cfg.ef_construction, .little);
        try wr.writeInt(u32, @bitCast(cfg.hub_fraction), .little);
        try wr.writeInt(u32, cfg.pq_subspaces, .little);
        try wr.writeInt(u64, cfg.seed, .little);
        try wr.writeByte(cfg.rabitq_bits);
        try wr.writeInt(u32, self.node_count, .little);
        try wr.writeInt(u32, self.entry, .little);
        try wr.writeByte(self.max_level);
        try wr.writeInt(u64, self.version, .little);
        if (self.pq) |*pq| {
            try wr.writeInt(u32, pq.k, .little);
            try writeWords(wr, pq.centroids);
            try wr.writeAll(self.codes.items);
        } else {
            try self.rabitq.?.write(wr);
        }
        try wr.writeAll(self.flags.items);
        for (self.upper.items) |lists| try wr.writeByte(@intCast(lists.len));
        var offset: u32 = 0;
        try wr.writeInt(u32, 0, .little);
        for (self.adjacency.items) |list| {
            offset += @intCast(list.items.len);
            try wr.writeInt(u32, offset, .little);
        }
        for (self.adjacency.items) |list| {
            try writeWords(wr, list.items);
        }
        for (self.upper.items) |lists| {
            for (lists) |list| {
                try wr.writeInt(u32, @intCast(list.items.len), .little);
                try writeWords(wr, list.items);
            }
        }
    }

    pub fn deserialize(alloc: Allocator, bytes: []const u8) !Index {
        if (bytes.len < magic.len + 4) return error.InvalidFormat;
        const body = bytes[0 .. bytes.len - 4];
        const stored_crc = std.mem.readInt(u32, bytes[bytes.len - 4 ..][0..4], .little);
        if (@import("antfly_hash").Crc32.hash(body) != stored_crc) return error.InvalidFormat;

        var input: std.Io.Reader = .fixed(body);
        var frame = Frame{ .input = &input, .remaining = body.len };
        return readBody(alloc, &frame);
    }

    pub fn readSerialized(alloc: Allocator, parent: *Frame, len: usize) !Index {
        // A fully resident record can verify its checksum before allocating.
        if (parent.input.bufferedLen() >= len) {
            try parent.reserve(len);
            return deserialize(alloc, parent.input.take(len) catch unreachable);
        }
        var checked: CheckedFrame = .{};
        try checked.init(parent, len);
        defer checked.deinit();
        var index = try readBody(alloc, &checked.body);
        errdefer index.deinit();
        try checked.finish();
        return index;
    }

    fn readBody(alloc: Allocator, r: *Frame) !Index {
        try r.expectMagic(magic);
        const file_version = try readU32(r);
        if (file_version != format_version and file_version != 4) return error.UnsupportedVersion;
        var cfg = Config{ .dims = try readU32(r) };
        cfg.metric = std.enums.fromInt(Metric, r.takeByte() catch return error.InvalidFormat) orelse return error.InvalidFormat;
        cfg.quantizer = std.enums.fromInt(Quantizer, r.takeByte() catch return error.InvalidFormat) orelse return error.InvalidFormat;
        cfg.max_degree = try readU32(r);
        cfg.low_degree = try readU32(r);
        cfg.ef_construction = try readU32(r);
        cfg.hub_fraction = @bitCast(try readU32(r));
        cfg.pq_subspaces = try readU32(r);
        cfg.seed = r.takeInt(u64, .little) catch return error.InvalidFormat;
        // Version 4 predates multi-bit RaBitQ: its codes are 1-bit.
        cfg.rabitq_bits = if (file_version >= 5) r.takeByte() catch return error.InvalidFormat else 1;
        if (cfg.rabitq_bits == 0) return error.InvalidFormat;
        cfg = cfg.resolved() catch return error.InvalidFormat;
        const n = try readU32(r);
        const entry = try readU32(r);
        const max_level = r.takeByte() catch return error.InvalidFormat;
        const version = r.takeInt(u64, .little) catch return error.InvalidFormat;
        if (n == 0 or entry >= n or max_level > max_level_cap) return error.InvalidFormat;

        var index = Index{ .alloc = alloc, .config = cfg, .node_count = n, .entry = entry, .max_level = max_level, .version = version };
        errdefer index.deinit();

        switch (cfg.quantizer) {
            .pq => {
                const k = try readU32(r);
                if (k == 0 or k > 256) return error.InvalidFormat;
                const sub: usize = cfg.pq_subspaces;
                const centroid_len = @as(usize, k) * cfg.dims;
                if (r.remaining < centroid_len * 4 + @as(usize, n) * sub) return error.InvalidFormat;
                const centroids = try alloc.alloc(f32, centroid_len);
                index.pq = .{ .dims = cfg.dims, .subspaces = cfg.pq_subspaces, .sub_dims = cfg.dims / cfg.pq_subspaces, .k = k, .centroids = centroids };
                for (centroids) |*f| f.* = @bitCast(try readU32(r));
                try index.codes.resize(alloc, @as(usize, n) * sub);
                try r.read(index.codes.items);
                for (index.codes.items) |c| if (c >= k) return error.InvalidFormat;
            },
            .rabitq => {
                index.rabitq = try RaBitQCodes.init(alloc, cfg);
                try index.rabitq.?.read(alloc, r, n);
            },
        }

        // Fixed-size tail before allocating per-node structures.
        if (r.remaining < @as(usize, n) * 2 + (@as(usize, n) + 1) * 4) return error.InvalidFormat;
        try index.flags.resize(alloc, n);
        try r.read(index.flags.items);
        for (index.flags.items) |f| {
            if (f & ~(flag_hub | flag_deleted) != 0) return error.InvalidFormat;
            if (f & flag_deleted != 0) index.deleted_count += 1;
        }
        const levels = try r.readOwned(alloc, n);
        defer alloc.free(levels);
        // A deleted node may sit above max_level: an insert into a graph
        // whose nodes were all deleted becomes the entry at its own level,
        // and deleted nodes' upper lists are never used as entry points.
        for (levels, index.flags.items) |l, f| {
            if (l > max_level_cap) return error.InvalidFormat;
            if (l > max_level and f & flag_deleted == 0) return error.InvalidFormat;
        }
        if (levels[entry] != max_level) return error.InvalidFormat;

        const offsets = try alloc.alloc(u32, @as(usize, n) + 1);
        defer alloc.free(offsets);
        for (offsets) |*o| o.* = try readU32(r);
        if (offsets[0] != 0) return error.InvalidFormat;
        for (offsets[1..], offsets[0..n]) |hi, lo| if (hi < lo) return error.InvalidFormat;
        if (r.remaining < @as(usize, offsets[n]) * 4) return error.InvalidFormat;

        try index.adjacency.ensureTotalCapacity(alloc, n);
        for (0..n) |i| {
            const len = offsets[i + 1] - offsets[i];
            index.adjacency.appendAssumeCapacity(.empty);
            const list = &index.adjacency.items[i];
            try list.ensureTotalCapacity(alloc, len);
            for (0..len) |_| {
                const nb = try readU32(r);
                if (nb >= n) return error.InvalidFormat;
                list.appendAssumeCapacity(nb);
            }
        }

        try index.upper.ensureTotalCapacity(alloc, n);
        for (levels) |level| {
            const lists = try alloc.alloc(NeighborList, level);
            @memset(lists, NeighborList.empty);
            index.upper.appendAssumeCapacity(lists);
            for (lists, 1..) |*list, layer| {
                const len = try readU32(r);
                if (len > cfg.max_degree) return error.InvalidFormat;
                try list.ensureTotalCapacity(alloc, len);
                for (0..len) |_| {
                    const nb = try readU32(r);
                    if (nb >= n or levels[nb] < layer) return error.InvalidFormat;
                    list.appendAssumeCapacity(nb);
                }
            }
        }
        if (r.remaining != 0) return error.InvalidFormat;
        try index.rebuildIndegree();
        return index;
    }
};

/// A replicable change to an index: an insert planned by `planInsert` or a
/// delete planned by `planDelete`. Apply with `Index.applyDelta`. Owned
/// slices are freed by `deinit`.
pub const Delta = struct {
    kind: Kind,
    /// Index version the delta was planned against.
    base_version: u64,
    /// New node id (insert) or deleted node id (delete).
    id: u32,
    level: u8 = 0,
    /// Compressed code bytes for the new node.
    code: []u8 = &.{},
    /// Layer-0 forward edges.
    forward: []u32 = &.{},
    /// Forward edges for layers 1..level.
    upper: [][]u32 = &.{},
    /// Reverse-link edits, applied in order. Each writes the new id into
    /// `owner`'s list on `layer`, at `slot` or appended.
    edits: []Edit = &.{},
    /// `Config.store_upper` only: the new node's vector when it lands on an
    /// upper layer. Not encoded yet.
    upper_vector: []f32 = &.{},

    pub const Kind = enum(u8) { insert = 1, delete = 2 };
    pub const append_slot: u32 = std.math.maxInt(u32);
    /// `old` is the id being replaced (unused for appends). Applying checks
    /// it, which catches a replica whose graph has diverged, and reverting
    /// restores it.
    pub const Edit = struct { layer: u8, owner: u32, slot: u32, old: u32 = 0 };

    pub fn deinit(self: *Delta, alloc: Allocator) void {
        if (self.code.len > 0) alloc.free(self.code);
        if (self.forward.len > 0) alloc.free(self.forward);
        for (self.upper) |ids| if (ids.len > 0) alloc.free(ids);
        if (self.upper.len > 0) alloc.free(self.upper);
        if (self.edits.len > 0) alloc.free(self.edits);
        if (self.upper_vector.len > 0) alloc.free(self.upper_vector);
        self.* = undefined;
    }

    pub fn encode(self: Delta, alloc: Allocator) ![]u8 {
        if (self.upper_vector.len > 0) return error.UnsupportedStoreUpper;
        var w: std.Io.Writer.Allocating = .init(alloc);
        defer w.deinit();
        const wr = &w.writer;
        try wr.writeByte(@backingInt(self.kind));
        try wr.writeInt(u64, self.base_version, .little);
        try wr.writeInt(u32, self.id, .little);
        if (self.kind == .insert) {
            try wr.writeByte(self.level);
            try wr.writeInt(u32, @intCast(self.code.len), .little);
            try wr.writeAll(self.code);
            try writeIds(wr, self.forward);
            for (self.upper) |ids| try writeIds(wr, ids);
            try wr.writeInt(u32, @intCast(self.edits.len), .little);
            for (self.edits) |e| {
                try wr.writeByte(e.layer);
                try wr.writeInt(u32, e.owner, .little);
                try wr.writeInt(u32, e.slot, .little);
                try wr.writeInt(u32, e.old, .little);
            }
        }
        return w.toOwnedSlice();
    }

    fn writeIds(wr: *std.Io.Writer, ids: []const u32) !void {
        try wr.writeInt(u32, @intCast(ids.len), .little);
        for (ids) |id| try wr.writeInt(u32, id, .little);
    }

    /// Decodes a delta. Structural limits keep a corrupt record from
    /// allocating unboundedly; `applyDelta` validates it against the index.
    pub fn decode(alloc: Allocator, bytes: []const u8) !Delta {
        var r: std.Io.Reader = .fixed(bytes);
        const kind = std.enums.fromInt(Kind, r.takeByte() catch return error.InvalidDelta) orelse return error.InvalidDelta;
        var out = Delta{
            .kind = kind,
            .base_version = r.takeInt(u64, .little) catch return error.InvalidDelta,
            .id = r.takeInt(u32, .little) catch return error.InvalidDelta,
        };
        errdefer out.deinit(alloc);
        if (kind == .insert) {
            out.level = r.takeByte() catch return error.InvalidDelta;
            if (out.level > max_level_cap) return error.InvalidDelta;
            const code_len = r.takeInt(u32, .little) catch return error.InvalidDelta;
            if (code_len > 1 << 20) return error.InvalidDelta;
            out.code = try alloc.dupe(u8, r.take(code_len) catch return error.InvalidDelta);
            out.forward = try readIds(alloc, &r);
            out.upper = try alloc.alloc([]u32, out.level);
            @memset(out.upper, &.{});
            for (out.upper) |*ids| ids.* = try readIds(alloc, &r);
            const n_edits = r.takeInt(u32, .little) catch return error.InvalidDelta;
            if (n_edits > 4096) return error.InvalidDelta;
            out.edits = try alloc.alloc(Edit, n_edits);
            for (out.edits) |*e| e.* = .{
                .layer = r.takeByte() catch return error.InvalidDelta,
                .owner = r.takeInt(u32, .little) catch return error.InvalidDelta,
                .slot = r.takeInt(u32, .little) catch return error.InvalidDelta,
                .old = r.takeInt(u32, .little) catch return error.InvalidDelta,
            };
        }
        if (r.bufferedLen() != 0) return error.InvalidDelta;
        return out;
    }

    fn readIds(alloc: Allocator, r: *std.Io.Reader) ![]u32 {
        const n = r.takeInt(u32, .little) catch return error.InvalidDelta;
        if (n > 1024) return error.InvalidDelta;
        const ids = try alloc.alloc(u32, n);
        errdefer alloc.free(ids);
        for (ids) |*id| id.* = r.takeInt(u32, .little) catch return error.InvalidDelta;
        return ids;
    }
};

const Est = struct { dist: f32, bound: f32 };

/// Per-query approximate scorer over PQ codes (ADC table, bound 0) or RaBitQ
/// codes (repo RaBitQ kernel, with error bounds). Not thread-safe; create one
/// per query.
const ThresholdRadius = struct {
    query_norm: f32,
    centroid_norm: f32,
};

const Approx = struct {
    alloc: Allocator,
    index: *const Index,
    table: []f32 = &.{},
    scratch: ?*rq.RaBitQuantizer.EstimateScratch = null,
    prepared: rq.RaBitQuantizer.PreparedEstimate = undefined,
    view: vproto.RaBitQuantizedVectorSet = .{},
    pairs: std.ArrayListUnmanaged(Pair) = .empty,
    ranges: std.ArrayListUnmanaged(rq.ScoreRange) = .empty,
    out: std.ArrayListUnmanaged(Est) = .empty,
    /// Query in the space of `Index.upper_vectors`, when the index has any.
    exact_q: []f32 = &.{},
    query_radius: ?ThresholdRadius = null,
    /// Multi-bit RaBitQ only.
    ex_query: ?rqx.Codec.Query = null,

    const Pair = struct { id: u32, slot: u32 };

    /// `q` must already be normalized for cosine and is in the original
    /// (unrotated) space.
    fn init(alloc: Allocator, index: *const Index, q: []const f32) !Approx {
        return initWithRadius(alloc, index, q, false);
    }

    fn initWithRadius(alloc: Allocator, index: *const Index, q: []const f32, needs_radius: bool) !Approx {
        var self = Approx{ .alloc = alloc, .index = index };
        errdefer self.deinit();
        if (index.config.store_upper) self.exact_q = try index.toDecodeSpace(alloc, q);
        if (index.pq) |*pq| {
            self.table = try alloc.alloc(f32, pq.tableLen());
            pq.buildTable(index.config.metric, q, self.table);
            return self;
        }
        const r = &index.rabitq.?;
        const rotated = try alloc.alloc(f32, q.len);
        defer alloc.free(rotated);
        _ = r.rotation.transform(q, rotated);
        if (needs_radius and index.config.metric == .l2_squared) self.query_radius = .{
            .query_norm = @sqrt(l2Squared(rotated, r.centroid)),
            .centroid_norm = @sqrt(dot(r.centroid, r.centroid)),
        };
        if (r.ex) |ex| {
            self.ex_query = try ex.prepare(alloc, r.centroid, rotated);
            return self;
        }
        const scratch = try alloc.create(rq.RaBitQuantizer.EstimateScratch);
        errdefer alloc.destroy(scratch);
        scratch.* = try rq.RaBitQuantizer.EstimateScratch.init(alloc, q.len);
        self.scratch = scratch;
        self.view = r.view();
        self.prepared = try r.quantizer.prepareEstimate(&self.view, rotated, scratch, null);
        return self;
    }

    fn deinit(self: *Approx) void {
        if (self.table.len > 0) self.alloc.free(self.table);
        if (self.exact_q.len > 0) self.alloc.free(self.exact_q);
        if (self.ex_query) |*eq| eq.deinit(self.alloc);
        if (self.scratch) |s| {
            s.deinit(self.alloc);
            self.alloc.destroy(s);
        }
        self.pairs.deinit(self.alloc);
        self.ranges.deinit(self.alloc);
        self.out.deinit(self.alloc);
    }

    /// Scores `ids` (unique). The returned slice is valid until the next call.
    fn score(self: *Approx, ids: []const u32) ![]const Est {
        const out = try self.scoreCodes(ids);
        if (self.exact_q.len == 0) return out;
        for (ids, out) |id, *o| {
            if (self.index.upper_vectors.get(id)) |v| o.* = .{ .dist = distance(self.index.config.metric, self.exact_q, v), .bound = 0 };
        }
        return out;
    }

    fn scoreCodes(self: *Approx, ids: []const u32) ![]Est {
        try self.out.resize(self.alloc, ids.len);
        const out = self.out.items;
        if (ids.len == 0) return out;
        if (self.index.pq) |*pq| {
            for (ids, out) |id, *o| o.* = .{ .dist = pq.adc(self.table, self.index.code(id)), .bound = 0 };
            return out;
        }
        if (self.ex_query) |*eq| {
            const r = &self.index.rabitq.?;
            const ex = r.ex.?;
            for (ids, out) |id, *o| {
                const e = ex.estimate(eq, r.exRow(id));
                o.* = .{ .dist = e.distance, .bound = e.bound };
            }
            return out;
        }
        // The RaBitQ kernel scores sorted, non-overlapping ranges.
        self.pairs.clearRetainingCapacity();
        try self.pairs.ensureTotalCapacity(self.alloc, ids.len);
        for (ids, 0..) |id, slot| self.pairs.appendAssumeCapacity(.{ .id = id, .slot = @intCast(slot) });
        const ById = struct {
            fn lessThan(_: void, a: Pair, b: Pair) bool {
                return a.id < b.id;
            }
        };
        std.mem.sortUnstable(Pair, self.pairs.items, {}, ById.lessThan);
        self.ranges.clearRetainingCapacity();
        for (self.pairs.items) |p| {
            const id: usize = p.id;
            if (self.ranges.items.len > 0) {
                const last = &self.ranges.items[self.ranges.items.len - 1];
                if (id < last.end) continue; // duplicate id
                if (id == last.end) {
                    last.end += 1;
                    continue;
                }
            }
            try self.ranges.append(self.alloc, .{ .start = id, .end = id + 1 });
        }
        const Sink = struct {
            pairs: []const Pair,
            out: []Est,
            cursor: usize = 0,
            pub fn write(sink: *@This(), i: usize, d: f32, b: f32) void {
                while (sink.pairs[sink.cursor].id != i) sink.cursor += 1;
                while (sink.cursor < sink.pairs.len and sink.pairs[sink.cursor].id == i) : (sink.cursor += 1) {
                    sink.out[sink.pairs[sink.cursor].slot] = .{ .dist = d, .bound = b };
                }
            }
        };
        var sink = Sink{ .pairs = self.pairs.items, .out = out };
        try self.index.rabitq.?.quantizer.estimatePreparedDistancesInRangesTo(&self.view, self.prepared, null, self.ranges.items, &sink);
        return out;
    }

    fn scoreOne(self: *Approx, id: u32) !Est {
        return (try self.score(&.{id}))[0];
    }
};

/// 1-bit RaBitQ codes (Gao & Long, 2024) using the repo's RaBitQ kernel,
/// stored in growable lists so inserts can append. Vectors are rotated with
/// a seeded random orthogonal (Givens) transform and encoded relative to the
/// mean of the build set.
pub const RaBitQCodes = struct {
    quantizer: rq.RaBitQuantizer,
    rotation: vmath.RandomOrthogonalTransformer,
    metric: vmath.DistanceMetric,
    dims: usize,
    width: usize,
    centroid: []f32 = &.{},
    centroid_norm: f32 = 0,
    codes: std.ArrayListUnmanaged(u64) = .empty,
    code_counts: std.ArrayListUnmanaged(u32) = .empty,
    centroid_distances: std.ArrayListUnmanaged(f32) = .empty,
    quantized_dot_products: std.ArrayListUnmanaged(f32) = .empty,
    /// Empty for l2_squared.
    centroid_dot_products: std.ArrayListUnmanaged(f32) = .empty,
    /// Multi-bit codes (`Config.rabitq_bits > 1`): one self-contained row of
    /// `ex.rowBytes()` bytes per node, replacing the 1-bit arrays above.
    ex: ?rqx.Codec = null,
    ex_rows: std.ArrayListUnmanaged(u8) = .empty,

    fn init(alloc: Allocator, cfg: Config) !RaBitQCodes {
        const metric: vmath.DistanceMetric = @fromBackingInt(@intCast(@backingInt(cfg.metric)));
        var quantizer = try rq.RaBitQuantizer.init(alloc, cfg.dims, cfg.seed, metric);
        errdefer quantizer.deinit();
        const rotation = try vmath.RandomOrthogonalTransformer.init(alloc, .givens, cfg.dims, cfg.seed);
        const ex: ?rqx.Codec = if (cfg.rabitq_bits > 1) try rqx.Codec.init(cfg.dims, cfg.rabitq_bits, metric) else null;
        return .{ .quantizer = quantizer, .rotation = rotation, .metric = metric, .dims = cfg.dims, .width = vrabitq.codeWidth(cfg.dims), .ex = ex };
    }

    fn deinit(self: *RaBitQCodes, alloc: Allocator) void {
        self.quantizer.deinit();
        self.rotation.deinit();
        if (self.centroid.len > 0) alloc.free(self.centroid);
        self.codes.deinit(alloc);
        self.code_counts.deinit(alloc);
        self.centroid_distances.deinit(alloc);
        self.quantized_dot_products.deinit(alloc);
        self.centroid_dot_products.deinit(alloc);
        self.ex_rows.deinit(alloc);
    }

    fn count(self: *const RaBitQCodes) usize {
        if (self.ex) |ex| return self.ex_rows.items.len / ex.rowBytes();
        return self.code_counts.items.len;
    }

    fn exRow(self: *const RaBitQCodes, id: u32) []const u8 {
        const len = self.ex.?.rowBytes();
        return self.ex_rows.items[@as(usize, id) * len ..][0..len];
    }

    fn rotateInPlace(self: *const RaBitQCodes, alloc: Allocator, rows: []f32) !void {
        const tmp = try alloc.alloc(f32, self.dims);
        defer alloc.free(tmp);
        var i: usize = 0;
        while (i < rows.len) : (i += self.dims) {
            const row = rows[i..][0..self.dims];
            _ = self.rotation.transform(row, tmp);
            @memcpy(row, tmp);
        }
    }

    /// Sets the centroid to the mean of `rotated` and encodes every row.
    fn encodeAll(self: *RaBitQCodes, alloc: Allocator, rotated: []const f32, n: usize) !void {
        const sum = try alloc.alloc(f64, self.dims);
        defer alloc.free(sum);
        @memset(sum, 0);
        for (0..n) |i| for (rotated[i * self.dims ..][0..self.dims], sum) |x, *s| {
            s.* += x;
        };
        self.centroid = try alloc.alloc(f32, self.dims);
        for (self.centroid, sum) |*c, s| c.* = @floatCast(s / @as(f64, @floatFromInt(n)));
        self.centroid_norm = if (self.metric == .l2_squared) 0 else @sqrt(dot(self.centroid, self.centroid));

        if (self.ex) |ex| {
            const len = ex.rowBytes();
            try self.ex_rows.resize(alloc, n * len);
            for (0..n) |i| try ex.encodeAlloc(alloc, self.centroid, rotated[i * self.dims ..][0..self.dims], self.ex_rows.items[i * len ..][0..len]);
            return;
        }
        var set = try self.quantizer.quantize(self.centroid, rotated, n);
        defer set.deinit(alloc);
        try self.codes.appendSlice(alloc, set.codes.data);
        try self.code_counts.appendSlice(alloc, set.code_counts);
        try self.centroid_distances.appendSlice(alloc, set.centroid_distances);
        try self.quantized_dot_products.appendSlice(alloc, set.quantized_dot_products);
        try self.centroid_dot_products.appendSlice(alloc, set.centroid_dot_products);
    }

    const Row = struct {
        set: vproto.RaBitQuantizedVectorSet,

        fn deinit(self: *Row, alloc: Allocator) void {
            self.set.deinit(alloc);
        }
    };

    /// Encodes one unrotated vector without touching the stored codes.
    fn encodeRow(self: *const RaBitQCodes, alloc: Allocator, v: []const f32) !Row {
        const rotated = try alloc.alloc(f32, self.dims);
        defer alloc.free(rotated);
        _ = self.rotation.transform(v, rotated);
        return .{ .set = try self.quantizer.quantize(self.centroid, rotated, 1) };
    }

    /// Row byte layout: `width` u64 code words, u32 code count, f32 centroid
    /// distance, f32 quantized dot product, then f32 centroid dot product
    /// for inner product and cosine.
    fn rowByteLen(self: *const RaBitQCodes) usize {
        if (self.ex) |ex| return ex.rowBytes();
        return self.width * 8 + 12 + (if (self.metric != .l2_squared) @as(usize, 4) else 0);
    }

    fn encodeRowBytes(self: *const RaBitQCodes, alloc: Allocator, v: []const f32) ![]u8 {
        if (self.ex) |ex| {
            const rotated = try alloc.alloc(f32, self.dims);
            defer alloc.free(rotated);
            _ = self.rotation.transform(v, rotated);
            const out = try alloc.alloc(u8, ex.rowBytes());
            errdefer alloc.free(out);
            try ex.encodeAlloc(alloc, self.centroid, rotated, out);
            return out;
        }
        var row = try self.encodeRow(alloc, v);
        defer row.deinit(alloc);
        const out = try alloc.alloc(u8, self.rowByteLen());
        var pos: usize = 0;
        for (row.set.codes.data) |word| {
            std.mem.writeInt(u64, out[pos..][0..8], word, .little);
            pos += 8;
        }
        std.mem.writeInt(u32, out[pos..][0..4], row.set.code_counts[0], .little);
        std.mem.writeInt(u32, out[pos + 4 ..][0..4], @bitCast(row.set.centroid_distances[0]), .little);
        std.mem.writeInt(u32, out[pos + 8 ..][0..4], @bitCast(row.set.quantized_dot_products[0]), .little);
        if (self.metric != .l2_squared) std.mem.writeInt(u32, out[pos + 12 ..][0..4], @bitCast(row.set.centroid_dot_products[0]), .little);
        return out;
    }

    fn appendRowBytesAssumeCapacity(self: *RaBitQCodes, bytes: []const u8) void {
        if (self.ex != null) return self.ex_rows.appendSliceAssumeCapacity(bytes);
        var pos: usize = 0;
        for (0..self.width) |_| {
            self.codes.appendAssumeCapacity(std.mem.readInt(u64, bytes[pos..][0..8], .little));
            pos += 8;
        }
        self.code_counts.appendAssumeCapacity(std.mem.readInt(u32, bytes[pos..][0..4], .little));
        self.centroid_distances.appendAssumeCapacity(@bitCast(std.mem.readInt(u32, bytes[pos + 4 ..][0..4], .little)));
        self.quantized_dot_products.appendAssumeCapacity(@bitCast(std.mem.readInt(u32, bytes[pos + 8 ..][0..4], .little)));
        if (self.metric != .l2_squared) self.centroid_dot_products.appendAssumeCapacity(@bitCast(std.mem.readInt(u32, bytes[pos + 12 ..][0..4], .little)));
    }

    /// Appends a copy of `other`'s row `id`. Both must share a centroid.
    fn appendRowFromAssumeCapacity(self: *RaBitQCodes, other: *const RaBitQCodes, id: u32) void {
        if (self.ex != null) return self.ex_rows.appendSliceAssumeCapacity(other.exRow(id));
        const i: usize = id;
        self.codes.appendSliceAssumeCapacity(other.codes.items[i * self.width ..][0..self.width]);
        self.code_counts.appendAssumeCapacity(other.code_counts.items[i]);
        self.centroid_distances.appendAssumeCapacity(other.centroid_distances.items[i]);
        self.quantized_dot_products.appendAssumeCapacity(other.quantized_dot_products.items[i]);
        if (self.metric != .l2_squared) self.centroid_dot_products.appendAssumeCapacity(other.centroid_dot_products.items[i]);
    }

    fn popRow(self: *RaBitQCodes) void {
        if (self.ex) |ex| {
            self.ex_rows.items.len -= ex.rowBytes();
            return;
        }
        self.codes.items.len -= self.width;
        self.code_counts.items.len -= 1;
        self.centroid_distances.items.len -= 1;
        self.quantized_dot_products.items.len -= 1;
        if (self.metric != .l2_squared) self.centroid_dot_products.items.len -= 1;
    }

    fn decodeRowBytes(self: *const RaBitQCodes, bytes: []const u8, out: []f32) void {
        if (self.ex) |ex| return ex.decode(self.centroid, bytes, out);
        const cd: f32 = @bitCast(std.mem.readInt(u32, bytes[self.width * 8 + 4 ..][0..4], .little));
        const scale = cd / @sqrt(@as(f32, @floatFromInt(self.dims)));
        for (out, 0..) |*o, j| {
            const word = std.mem.readInt(u64, bytes[(j / 64) * 8 ..][0..8], .little);
            const bit = (word >> @intCast(63 - j % 64)) & 1;
            o.* = self.centroid[j] + (if (bit == 1) scale else -scale);
        }
    }

    fn reserve(self: *RaBitQCodes, alloc: Allocator, extra: usize) !void {
        if (self.ex) |ex| return self.ex_rows.ensureUnusedCapacity(alloc, extra * ex.rowBytes());
        try self.codes.ensureUnusedCapacity(alloc, extra * self.width);
        try self.code_counts.ensureUnusedCapacity(alloc, extra);
        try self.centroid_distances.ensureUnusedCapacity(alloc, extra);
        try self.quantized_dot_products.ensureUnusedCapacity(alloc, extra);
        if (self.metric != .l2_squared) try self.centroid_dot_products.ensureUnusedCapacity(alloc, extra);
    }

    fn appendRowAssumeCapacity(self: *RaBitQCodes, row: *const Row) void {
        self.codes.appendSliceAssumeCapacity(row.set.codes.data);
        self.code_counts.appendSliceAssumeCapacity(row.set.code_counts);
        self.centroid_distances.appendSliceAssumeCapacity(row.set.centroid_distances);
        self.quantized_dot_products.appendSliceAssumeCapacity(row.set.quantized_dot_products);
        if (self.metric != .l2_squared) self.centroid_dot_products.appendSliceAssumeCapacity(row.set.centroid_dot_products);
    }

    /// Borrowed set view for the RaBitQ kernel. Valid until the next append.
    fn view(self: *const RaBitQCodes) vproto.RaBitQuantizedVectorSet {
        return .{
            .metric = self.metric,
            .centroid = self.centroid,
            .codes = .{ .count = @intCast(self.count()), .width = @intCast(self.width), .data = self.codes.items },
            .code_counts = self.code_counts.items,
            .centroid_distances = self.centroid_distances.items,
            .quantized_dot_products = self.quantized_dot_products.items,
            .centroid_dot_products = self.centroid_dot_products.items,
            .centroid_norm = self.centroid_norm,
        };
    }

    /// Reconstruction in rotated space: centroid + |r| * sign(code) / sqrt(D).
    fn decode(self: *const RaBitQCodes, id: u32, out: []f32) void {
        if (self.ex) |ex| return ex.decode(self.centroid, self.exRow(id), out);
        const words = self.codes.items[@as(usize, id) * self.width ..][0..self.width];
        const scale = self.centroid_distances.items[id] / @sqrt(@as(f32, @floatFromInt(self.dims)));
        for (out, 0..) |*o, j| {
            const bit = (words[j / 64] >> @intCast(63 - j % 64)) & 1;
            o.* = self.centroid[j] + (if (bit == 1) scale else -scale);
        }
    }

    fn write(self: *const RaBitQCodes, wr: *std.Io.Writer) !void {
        try writeWords(wr, self.centroid);
        try wr.writeInt(u32, @bitCast(self.centroid_norm), .little);
        if (self.ex != null) return wr.writeAll(self.ex_rows.items);
        try writeWords(wr, self.codes.items);
        try writeWords(wr, self.code_counts.items);
        try writeWords(wr, self.centroid_distances.items);
        try writeWords(wr, self.quantized_dot_products.items);
        try writeWords(wr, self.centroid_dot_products.items);
    }

    fn read(self: *RaBitQCodes, alloc: Allocator, r: *Frame, n: u32) !void {
        if (self.ex) |ex| {
            const total = @as(usize, n) * ex.rowBytes();
            if (r.remaining < self.dims * 4 + 4 + total) return error.InvalidFormat;
            self.centroid = try alloc.alloc(f32, self.dims);
            for (self.centroid) |*f| f.* = @bitCast(try readU32(r));
            self.centroid_norm = @bitCast(try readU32(r));
            try self.ex_rows.resize(alloc, total);
            try r.read(self.ex_rows.items);
            return;
        }
        const per_node: usize = self.width * 8 + 4 * 3 + (if (self.metric != .l2_squared) @as(usize, 4) else 0);
        if (r.remaining < self.dims * 4 + 4 + per_node * n) return error.InvalidFormat;
        self.centroid = try alloc.alloc(f32, self.dims);
        for (self.centroid) |*f| f.* = @bitCast(try readU32(r));
        self.centroid_norm = @bitCast(try readU32(r));
        try self.codes.resize(alloc, @as(usize, n) * self.width);
        for (self.codes.items) |*c| c.* = try r.takeInt(u64, .little);
        try self.code_counts.resize(alloc, n);
        for (self.code_counts.items) |*c| {
            c.* = try readU32(r);
            if (c.* > self.dims) return error.InvalidFormat;
        }
        inline for (.{ &self.centroid_distances, &self.quantized_dot_products }) |list| {
            try list.resize(alloc, n);
            for (list.items) |*f| f.* = @bitCast(try readU32(r));
        }
        if (self.metric != .l2_squared) {
            try self.centroid_dot_products.resize(alloc, n);
            for (self.centroid_dot_products.items) |*f| f.* = @bitCast(try readU32(r));
        }
    }
};

// Preserve the little-endian wire layout while letting the sizing and
// streaming writers process contiguous graph arrays in bulk.
fn writeWords(wr: *std.Io.Writer, words: anytype) !void {
    if (@import("builtin").cpu.arch.endian() == .little) return wr.writeAll(std.mem.sliceAsBytes(words));
    const Word = if (@sizeOf(@TypeOf(words[0])) == 8) u64 else u32;
    for (words) |word| try wr.writeInt(Word, @bitCast(word), .little);
}

fn readU32(r: *Frame) !u32 {
    return r.takeInt(u32, .little) catch error.InvalidFormat;
}

fn promote(alloc: Allocator, approx_queue: *Heap(false), pending: *std.ArrayListUnmanaged(u32), ratio: f32) !void {
    if (approx_queue.len() == 0) return;
    const want_f = @ceil(ratio * @as(f32, @floatFromInt(approx_queue.len())));
    const want: usize = @max(1, @as(usize, @intFromFloat(want_f)));
    var i: usize = 0;
    while (i < want and approx_queue.len() > 0) : (i += 1) try pending.append(alloc, approx_queue.pop().id);
}

// -------------------------------------------------------------------------
// Graph construction
// -------------------------------------------------------------------------

const BuildContext = struct {
    vectors: []const f32,
    dims: usize,
    metric: Metric,

    fn vec(self: *const BuildContext, id: u32) []const f32 {
        return self.vectors[@as(usize, id) * self.dims ..][0..self.dims];
    }

    fn dist(self: *const BuildContext, a: u32, b: u32) f32 {
        return distance(self.metric, self.vec(a), self.vec(b));
    }
};

fn allocLists(alloc: Allocator, n: u32) ![]NeighborList {
    const lists = try alloc.alloc(NeighborList, n);
    @memset(lists, NeighborList.empty);
    return lists;
}

fn freeLists(alloc: Allocator, lists: []NeighborList) void {
    for (lists) |*list| list.deinit(alloc);
    alloc.free(lists);
}

const BeamScratch = struct {
    candidates: Heap(false) = .{},
    results: Heap(true) = .{},

    fn deinit(self: *BeamScratch, alloc: Allocator) void {
        self.candidates.deinit(alloc);
        self.results.deinit(alloc);
    }
};

/// Greedy descent with exact distances from layer `from` down to `to + 1`.
fn greedyDescentExact(ctx: *const BuildContext, layers: Layers, query: []const f32, start: u32, from: u8, to: u8) u32 {
    var cur = start;
    var cur_d = distance(ctx.metric, query, ctx.vec(cur));
    var layer = from;
    while (layer > to) : (layer -= 1) {
        var improved = true;
        while (improved) {
            improved = false;
            for (layers.neighbors(cur, layer)) |nb| {
                const d = distance(ctx.metric, query, ctx.vec(nb));
                if (d < cur_d) {
                    cur_d = d;
                    cur = nb;
                    improved = true;
                }
            }
        }
    }
    return cur;
}

/// Best-first search on one layer with exact distances (Algorithm 1).
fn beamSearchExact(
    alloc: Allocator,
    ctx: *const BuildContext,
    layers: Layers,
    layer: u8,
    query: []const f32,
    entry: u32,
    ef: u32,
    visited: *VisitSet,
    scratch: *BeamScratch,
    out: *std.ArrayListUnmanaged(Cand),
) !void {
    visited.reset();
    scratch.candidates.clear();
    scratch.results.clear();
    const start = Cand{ .dist = distance(ctx.metric, query, ctx.vec(entry)), .id = entry };
    visited.set(entry);
    try scratch.candidates.push(alloc, start);
    try scratch.results.push(alloc, start);
    while (scratch.candidates.len() > 0) {
        const c = scratch.candidates.pop();
        if (scratch.results.len() >= ef and c.dist > scratch.results.top().dist) break;
        for (layers.neighbors(c.id, layer)) |nb| {
            if (!visited.testAndSet(nb)) continue;
            const nc = Cand{ .dist = distance(ctx.metric, query, ctx.vec(nb)), .id = nb };
            if (scratch.results.len() < ef) {
                try scratch.results.push(alloc, nc);
            } else if (nc.dist < scratch.results.top().dist) {
                scratch.results.replaceTop(nc);
            } else continue;
            try scratch.candidates.push(alloc, nc);
        }
    }
    out.clearRetainingCapacity();
    try out.appendSlice(alloc, scratch.results.items.items);
    std.mem.sortUnstable(Cand, out.items, {}, candLessThan);
}

/// HNSW neighbor-selection heuristic: keep a candidate only when it is closer
/// to `base` than to every neighbor already kept. `candidates` must be sorted
/// by distance to `base`.
fn selectHeuristic(
    alloc: Allocator,
    ctx: *const BuildContext,
    candidates: []const Cand,
    base: u32,
    cap: u32,
    out: *NeighborList,
) !void {
    out.clearRetainingCapacity();
    for (candidates) |c| {
        if (out.items.len >= cap) break;
        if (c.id == base) continue;
        var keep = true;
        for (out.items) |s| {
            if (ctx.dist(c.id, s) < c.dist) {
                keep = false;
                break;
            }
        }
        if (keep) try out.append(alloc, c.id);
    }
}

fn shrinkExact(
    alloc: Allocator,
    ctx: *const BuildContext,
    list: *NeighborList,
    base: u32,
    cap: u32,
    scratch: *std.ArrayListUnmanaged(Cand),
) !void {
    scratch.clearRetainingCapacity();
    for (list.items) |nb| try scratch.append(alloc, .{ .dist = ctx.dist(base, nb), .id = nb });
    std.mem.sortUnstable(Cand, scratch.items, {}, candLessThan);
    try selectHeuristic(alloc, ctx, scratch.items, base, cap, list);
}

fn addUnique(alloc: Allocator, list: *NeighborList, id: u32) !bool {
    for (list.items) |x| if (x == id) return false;
    try list.append(alloc, id);
    return true;
}

/// High-degree preserving pruning (Algorithm 3) of layer 0. Upper layers are
/// left alone. Returns the pruned layer-0 lists and marks hubs in `flags`.
fn pruneGraph(
    alloc: Allocator,
    ctx: *const BuildContext,
    cfg: Config,
    layers: Layers,
    entry: u32,
    top: u8,
    flags: []u8,
    visited: *VisitSet,
    scratch: *BeamScratch,
    cands: *std.ArrayListUnmanaged(Cand),
    repaired: *u32,
) ![]NeighborList {
    const n: u32 = @intCast(layers.base.len);
    const indegree = try alloc.alloc(u32, n);
    defer alloc.free(indegree);
    @memset(indegree, 0);
    for (layers.base) |list| for (list.items) |nb| {
        indegree[nb] += 1;
    };
    const order = try alloc.alloc(u32, n);
    defer alloc.free(order);
    for (order, 0..) |*o, i| o.* = @intCast(i);
    const ByDegree = struct {
        deg: []const u32,
        fn lessThan(self: @This(), a: u32, b: u32) bool {
            if (self.deg[a] != self.deg[b]) return self.deg[a] > self.deg[b];
            return a < b;
        }
    };
    std.mem.sortUnstable(u32, order, ByDegree{ .deg = indegree }, ByDegree.lessThan);
    const hub_count: u32 = @intFromFloat(@ceil(cfg.hub_fraction * @as(f32, @floatFromInt(n))));
    for (order[0..@min(hub_count, n)]) |id| flags[id] |= flag_hub;

    const pruned = try allocLists(alloc, n);
    errdefer freeLists(alloc, pruned);
    var selected = NeighborList.empty;
    defer selected.deinit(alloc);
    var shrink_scratch = std.ArrayListUnmanaged(Cand).empty;
    defer shrink_scratch.deinit(alloc);

    for (0..n) |i| {
        const v: u32 = @intCast(i);
        const ep = greedyDescentExact(ctx, layers, ctx.vec(v), entry, top, 0);
        try beamSearchExact(alloc, ctx, layers, 0, ctx.vec(v), ep, cfg.ef_construction, visited, scratch, cands);
        const cap = if (flags[v] & flag_hub != 0) cfg.max_degree else cfg.low_degree;
        try selectHeuristic(alloc, ctx, cands.items, v, cap, &selected);
        for (selected.items) |s| _ = try addUnique(alloc, &pruned[v], s);
        if (pruned[v].items.len > cfg.max_degree) try shrinkExact(alloc, ctx, &pruned[v], v, cfg.max_degree, &shrink_scratch);
        for (selected.items) |u| {
            if (!try addUnique(alloc, &pruned[u], v)) continue;
            if (pruned[u].items.len > cfg.max_degree) try shrinkExact(alloc, ctx, &pruned[u], u, cfg.max_degree, &shrink_scratch);
        }
    }
    repaired.* = try repairConnectivity(alloc, ctx, cfg, .{ .base = pruned, .upper = layers.upper }, entry, visited, scratch, cands);
    return pruned;
}

/// Safety net (as in NSG): links every layer-0 node the traversal cannot
/// reach from `entry` to its nearest reachable node. Returns the number of
/// nodes linked; normally zero or close to it.
fn repairConnectivity(
    alloc: Allocator,
    ctx: *const BuildContext,
    cfg: Config,
    layers: Layers,
    entry: u32,
    visited: *VisitSet,
    scratch: *BeamScratch,
    cands: *std.ArrayListUnmanaged(Cand),
) !u32 {
    const adj = layers.base;
    const n: u32 = @intCast(adj.len);
    var reached = try std.DynamicBitSetUnmanaged.initEmpty(alloc, n);
    defer reached.deinit(alloc);
    var stack = std.ArrayListUnmanaged(u32).empty;
    defer stack.deinit(alloc);
    try markReachable(alloc, adj, entry, &reached, &stack);
    var linked: u32 = 0;
    for (0..n) |i| {
        const u: u32 = @intCast(i);
        if (reached.isSet(u)) continue;
        try beamSearchExact(alloc, ctx, layers, 0, ctx.vec(u), entry, cfg.ef_construction, visited, scratch, cands);
        // Prefer a reachable node with spare capacity; otherwise exceed the
        // cap on the nearest one rather than leave `u` stranded.
        var parent = cands.items[0].id;
        for (cands.items) |c| {
            if (adj[c.id].items.len < cfg.max_degree) {
                parent = c.id;
                break;
            }
        }
        try adj[parent].append(alloc, u);
        try markReachable(alloc, adj, u, &reached, &stack);
        linked += 1;
    }
    return linked;
}

fn markReachable(alloc: Allocator, adj: []const NeighborList, start: u32, reached: *std.DynamicBitSetUnmanaged, stack: *std.ArrayListUnmanaged(u32)) !void {
    if (reached.isSet(start)) return;
    reached.set(start);
    stack.clearRetainingCapacity();
    try stack.append(alloc, start);
    while (stack.pop()) |v| for (adj[v].items) |nb| {
        if (reached.isSet(nb)) continue;
        reached.set(nb);
        try stack.append(alloc, nb);
    };
}

const VisitSet = struct {
    marks: []u32,
    epoch: u32 = 0,

    fn init(alloc: Allocator, n: u32) !VisitSet {
        const marks = try alloc.alloc(u32, n);
        @memset(marks, 0);
        return .{ .marks = marks };
    }

    fn deinit(self: *VisitSet, alloc: Allocator) void {
        alloc.free(self.marks);
    }

    fn reset(self: *VisitSet) void {
        self.epoch +%= 1;
        if (self.epoch == 0) {
            @memset(self.marks, 0);
            self.epoch = 1;
        }
    }

    fn set(self: *VisitSet, id: u32) void {
        self.marks[id] = self.epoch;
    }

    /// Marks `id` and returns true when it was not yet visited.
    fn testAndSet(self: *VisitSet, id: u32) bool {
        if (self.marks[id] == self.epoch) return false;
        self.marks[id] = self.epoch;
        return true;
    }
};

// -------------------------------------------------------------------------
// Product quantization
// -------------------------------------------------------------------------

pub const ProductQuantizer = struct {
    dims: u32,
    subspaces: u32,
    sub_dims: u32,
    /// Centroids per subspace (at most 256, one byte per code).
    k: u32,
    /// subspaces * k * sub_dims floats.
    centroids: []f32,

    pub fn deinit(self: *ProductQuantizer, alloc: Allocator) void {
        alloc.free(self.centroids);
        self.* = undefined;
    }

    fn centroid(self: *const ProductQuantizer, s: usize, c: usize) []const f32 {
        return self.centroids[(s * self.k + c) * self.sub_dims ..][0..self.sub_dims];
    }

    /// Trains one k-means codebook per subspace (L2, random init, Lloyd).
    pub fn train(alloc: Allocator, vectors: []const f32, dims: usize, subspaces: u32, iterations: u32, sample_limit: u32, seed: u64) !ProductQuantizer {
        const n = vectors.len / dims;
        const sub_dims = dims / subspaces;
        var prng = std.Random.DefaultPrng.init(seed);
        const rand = prng.random();

        const perm = try alloc.alloc(u32, n);
        defer alloc.free(perm);
        for (perm, 0..) |*p, i| p.* = @intCast(i);
        const sample_n = @min(n, sample_limit);
        for (0..sample_n) |i| {
            const j = i + rand.uintLessThan(usize, n - i);
            std.mem.swap(u32, &perm[i], &perm[j]);
        }
        const k: u32 = @intCast(@min(256, sample_n));

        const centroids = try alloc.alloc(f32, @as(usize, subspaces) * k * sub_dims);
        errdefer alloc.free(centroids);
        const data = try alloc.alloc(f32, sample_n * sub_dims);
        defer alloc.free(data);
        const assign = try alloc.alloc(u32, sample_n);
        defer alloc.free(assign);
        const sums = try alloc.alloc(f64, @as(usize, k) * sub_dims);
        defer alloc.free(sums);
        const counts = try alloc.alloc(u32, k);
        defer alloc.free(counts);

        for (0..subspaces) |s| {
            for (0..sample_n) |i| {
                @memcpy(data[i * sub_dims ..][0..sub_dims], vectors[@as(usize, perm[i]) * dims + s * sub_dims ..][0..sub_dims]);
            }
            const cs = centroids[s * k * sub_dims ..][0 .. k * sub_dims];
            // The sample is already shuffled, so its first k rows are a
            // random initialization.
            @memcpy(cs, data[0 .. k * sub_dims]);
            for (0..iterations) |_| {
                @memset(sums, 0);
                @memset(counts, 0);
                for (0..sample_n) |i| {
                    const x = data[i * sub_dims ..][0..sub_dims];
                    const best = nearest(cs, sub_dims, x);
                    assign[i] = best;
                    counts[best] += 1;
                    for (x, 0..) |v, j| sums[best * sub_dims + j] += v;
                }
                for (0..k) |c| {
                    const dst = cs[c * sub_dims ..][0..sub_dims];
                    if (counts[c] == 0) {
                        const pick = rand.uintLessThan(usize, sample_n);
                        @memcpy(dst, data[pick * sub_dims ..][0..sub_dims]);
                        continue;
                    }
                    const inv = 1.0 / @as(f64, @floatFromInt(counts[c]));
                    for (dst, 0..) |*v, j| v.* = @floatCast(sums[c * sub_dims + j] * inv);
                }
            }
        }
        return .{ .dims = @intCast(dims), .subspaces = subspaces, .sub_dims = @intCast(sub_dims), .k = k, .centroids = centroids };
    }

    fn nearest(cs: []const f32, sub_dims: usize, x: []const f32) u32 {
        const k = cs.len / sub_dims;
        var best: u32 = 0;
        var best_d: f32 = std.math.inf(f32);
        for (0..k) |c| {
            const d = l2Squared(x, cs[c * sub_dims ..][0..sub_dims]);
            if (d < best_d) {
                best_d = d;
                best = @intCast(c);
            }
        }
        return best;
    }

    pub fn encode(self: *const ProductQuantizer, v: []const f32, out: []u8) void {
        const sd: usize = self.sub_dims;
        for (0..self.subspaces) |s| {
            const cs = self.centroids[s * self.k * sd ..][0 .. self.k * sd];
            out[s] = @intCast(nearest(cs, sd, v[s * sd ..][0..sd]));
        }
    }

    pub fn decode(self: *const ProductQuantizer, c: []const u8, out: []f32) void {
        const sd: usize = self.sub_dims;
        for (0..self.subspaces) |s| @memcpy(out[s * sd ..][0..sd], self.centroid(s, c[s]));
    }

    pub fn tableLen(self: *const ProductQuantizer) usize {
        return @as(usize, self.subspaces) * self.k;
    }

    /// Per-subspace distance lookup table for asymmetric distance (ADC).
    pub fn buildTable(self: *const ProductQuantizer, metric: Metric, q: []const f32, table: []f32) void {
        const sd: usize = self.sub_dims;
        for (0..self.subspaces) |s| {
            const qs = q[s * sd ..][0..sd];
            for (0..self.k) |c| {
                const cv = self.centroid(s, c);
                table[s * self.k + c] = switch (metric) {
                    .l2_squared => l2Squared(qs, cv),
                    .inner_product, .cosine => -dot(qs, cv),
                };
            }
        }
        // Cosine distance is 1 - dot; fold the constant into subspace 0.
        if (metric == .cosine) {
            for (table[0..self.k]) |*t| t.* += 1;
        }
    }

    pub fn adc(self: *const ProductQuantizer, table: []const f32, c: []const u8) f32 {
        var sum: f32 = 0;
        for (c, 0..) |b, s| sum += table[s * self.k + b];
        return sum;
    }
};

// -------------------------------------------------------------------------
// Small helpers
// -------------------------------------------------------------------------

const Cand = struct { dist: f32, id: u32 };

const FilteredCandidate = struct {
    dist: f32,
    id: u32,
    order: u64,

    fn lessThan(_: void, a: FilteredCandidate, b: FilteredCandidate) bool {
        if (a.dist != b.dist) return a.dist < b.dist;
        if (a.order != b.order) return a.order < b.order;
        return a.id < b.id;
    }

    fn worse(a: FilteredCandidate, b: FilteredCandidate) bool {
        return lessThan({}, b, a);
    }
};

const FilteredHeap = CandidateHeap(FilteredCandidate, FilteredCandidate.worse);

fn candLessThan(_: void, a: Cand, b: Cand) bool {
    if (a.dist != b.dist) return a.dist < b.dist;
    return a.id < b.id;
}

/// Binary heap over candidates: a min-heap, or a max-heap when `is_max`.
fn Heap(comptime is_max: bool) type {
    return CandidateHeap(Cand, struct {
        fn before(a: Cand, b: Cand) bool {
            return if (is_max) a.dist > b.dist else a.dist < b.dist;
        }
    }.before);
}

fn CandidateHeap(comptime Item: type, comptime before: fn (Item, Item) bool) type {
    return struct {
        items: std.ArrayListUnmanaged(Item) = .empty,
        const Self = @This();

        fn deinit(self: *Self, alloc: Allocator) void {
            self.items.deinit(alloc);
        }

        fn clear(self: *Self) void {
            self.items.clearRetainingCapacity();
        }

        fn len(self: *const Self) usize {
            return self.items.items.len;
        }

        fn top(self: *const Self) Item {
            return self.items.items[0];
        }

        fn push(self: *Self, alloc: Allocator, c: Item) !void {
            try self.items.append(alloc, c);
            var i = self.items.items.len - 1;
            const xs = self.items.items;
            while (i > 0) {
                const p = (i - 1) / 2;
                if (!before(xs[i], xs[p])) break;
                std.mem.swap(Item, &xs[i], &xs[p]);
                i = p;
            }
        }

        fn pop(self: *Self) Item {
            const xs = self.items.items;
            const out = xs[0];
            const last = self.items.pop().?;
            if (self.items.items.len > 0) {
                self.items.items[0] = last;
                self.siftDown(0);
            }
            return out;
        }

        fn replaceTop(self: *Self, c: Item) void {
            self.items.items[0] = c;
            self.siftDown(0);
        }

        fn siftDown(self: *Self, start: usize) void {
            const xs = self.items.items;
            var i = start;
            while (true) {
                const l = 2 * i + 1;
                if (l >= xs.len) break;
                var best = l;
                if (l + 1 < xs.len and before(xs[l + 1], xs[l])) best = l + 1;
                if (!before(xs[best], xs[i])) break;
                std.mem.swap(Item, &xs[i], &xs[best]);
                i = best;
            }
        }
    };
}

const lanes = 8;
const V = @Vector(lanes, f32);

fn dot(a: []const f32, b: []const f32) f32 {
    var acc: V = @splat(0);
    var i: usize = 0;
    while (i + lanes <= a.len) : (i += lanes) {
        const va: V = a[i..][0..lanes].*;
        const vb: V = b[i..][0..lanes].*;
        acc += va * vb;
    }
    var sum = @reduce(.Add, acc);
    while (i < a.len) : (i += 1) sum += a[i] * b[i];
    return sum;
}

fn l2Squared(a: []const f32, b: []const f32) f32 {
    var acc: V = @splat(0);
    var i: usize = 0;
    while (i + lanes <= a.len) : (i += lanes) {
        const va: V = a[i..][0..lanes].*;
        const vb: V = b[i..][0..lanes].*;
        const d = va - vb;
        acc += d * d;
    }
    var sum = @reduce(.Add, acc);
    while (i < a.len) : (i += 1) {
        const d = a[i] - b[i];
        sum += d * d;
    }
    return sum;
}

pub fn distance(metric: Metric, a: []const f32, b: []const f32) f32 {
    return switch (metric) {
        .l2_squared => l2Squared(a, b),
        .inner_product => -dot(a, b),
        .cosine => 1 - dot(a, b),
    };
}

fn normalize(v: []f32) void {
    const n = @sqrt(dot(v, v));
    if (n == 0) return;
    for (v) |*x| x.* /= n;
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

const Fixture = struct {
    data: []f32,
    queries: []f32,
    dims: usize,

    /// Gaussian clusters, which are closer to real embeddings than uniform
    /// noise and make graph navigation non-trivial.
    fn init(alloc: Allocator, n: usize, nq: usize, dims: usize, clusters: usize, seed: u64) !Fixture {
        var prng = std.Random.DefaultPrng.init(seed);
        const rand = prng.random();
        const centers = try alloc.alloc(f32, clusters * dims);
        defer alloc.free(centers);
        for (centers) |*c| c.* = rand.floatNorm(f32) * 3;
        const data = try alloc.alloc(f32, n * dims);
        errdefer alloc.free(data);
        const queries = try alloc.alloc(f32, nq * dims);
        for ([_][]f32{ data, queries }) |buf| {
            var i: usize = 0;
            while (i < buf.len) : (i += dims) {
                const c = rand.uintLessThan(usize, clusters);
                for (0..dims) |j| buf[i + j] = centers[c * dims + j] + rand.floatNorm(f32);
            }
        }
        return .{ .data = data, .queries = queries, .dims = dims };
    }

    fn deinit(self: *Fixture, alloc: Allocator) void {
        alloc.free(self.data);
        alloc.free(self.queries);
    }

    fn query(self: *const Fixture, i: usize) []const f32 {
        return self.queries[i * self.dims ..][0..self.dims];
    }

    fn truth(self: *const Fixture, alloc: Allocator, metric: Metric, q: []const f32, k: usize, n_limit: usize, skip: ?u32) ![]u32 {
        const n = @min(n_limit, self.data.len / self.dims);
        const all = try alloc.alloc(Cand, n);
        defer alloc.free(all);
        const qn = try alloc.dupe(f32, q);
        defer alloc.free(qn);
        const row = try alloc.alloc(f32, self.dims);
        defer alloc.free(row);
        if (metric == .cosine) normalize(qn);
        for (0..n) |i| {
            @memcpy(row, self.data[i * self.dims ..][0..self.dims]);
            if (metric == .cosine) normalize(row);
            const d = distance(metric, qn, row);
            all[i] = .{ .dist = if (skip != null and skip.? == i) std.math.inf(f32) else d, .id = @intCast(i) };
        }
        std.mem.sortUnstable(Cand, all, {}, candLessThan);
        const out = try alloc.alloc(u32, k);
        for (out, all[0..k]) |*o, c| o.* = c.id;
        return out;
    }
};

fn recallAt(alloc: Allocator, index: *const Index, fx: *const Fixture, src: EmbeddingSource, opts: SearchOptions, nq: usize, n_limit: usize) !struct { recall: f64, recomputed: f64, batches: f64 } {
    var hits: usize = 0;
    var recomputed: u64 = 0;
    var batches: u64 = 0;
    for (0..nq) |qi| {
        const q = fx.query(qi);
        var resp = try index.search(alloc, src, q, opts);
        defer resp.deinit(alloc);
        recomputed += resp.stats.recomputed;
        batches += resp.stats.batches;
        const gt = try fx.truth(alloc, index.config.metric, q, opts.k, n_limit, null);
        defer alloc.free(gt);
        for (resp.results) |r| {
            for (gt) |g| if (g == r.id) {
                hits += 1;
                break;
            };
        }
    }
    const nqf: f64 = @floatFromInt(nq);
    return .{
        .recall = @as(f64, @floatFromInt(hits)) / (nqf * @as(f64, @floatFromInt(opts.k))),
        .recomputed = @as(f64, @floatFromInt(recomputed)) / nqf,
        .batches = @as(f64, @floatFromInt(batches)) / nqf,
    };
}

test "leann: config resolution and validation" {
    const c = try (Config{ .dims = 96 }).resolved();
    try testing.expectEqual(@as(u32, 6), c.low_degree);
    try testing.expectEqual(@as(u32, 12), c.pq_subspaces);
    try testing.expectEqual(@as(u32, 5), (try (Config{ .dims = 25 }).resolved()).pq_subspaces);
    try testing.expectEqual(@as(u32, 96), (try (Config{ .dims = 768 }).resolved()).pq_subspaces);
    try testing.expectError(error.InvalidConfig, (Config{ .dims = 0 }).resolved());
    try testing.expectError(error.InvalidConfig, (Config{ .dims = 16, .pq_subspaces = 5 }).resolved());
    try testing.expectError(error.InvalidConfig, (Config{ .dims = 16, .max_degree = 4, .low_degree = 8 }).resolved());
    try testing.expectError(error.InvalidConfig, (Config{ .dims = 16, .hub_fraction = 1.5 }).resolved());
    // Bits default to 4 for RaBitQ and 1 for PQ; PQ has no wider codes.
    try testing.expectEqual(Config.default_rabitq_bits, (try (Config{ .dims = 16, .quantizer = .rabitq }).resolved()).rabitq_bits);
    try testing.expectEqual(@as(u8, 4), Config.default_rabitq_bits);
    try testing.expectEqual(@as(u8, 1), (try (Config{ .dims = 16, .quantizer = .pq }).resolved()).rabitq_bits);
    try testing.expectEqual(@as(u8, 1), (try (Config{ .dims = 16, .quantizer = .pq, .rabitq_bits = 1 }).resolved()).rabitq_bits);
    try testing.expectError(error.InvalidConfig, (Config{ .dims = 16, .quantizer = .pq, .rabitq_bits = 2 }).resolved());
    try testing.expectError(error.InvalidConfig, (Config{ .dims = 16, .quantizer = .rabitq, .rabitq_bits = 9 }).resolved());
}

test "leann: recall with recomputation across metrics" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 40, 32, 24, 7);
    defer fx.deinit(alloc);
    for ([_]Metric{ .l2_squared, .cosine, .inner_product }) |metric| {
        var index = try Index.build(alloc, .{ .dims = 32, .metric = metric, .max_degree = 24, .ef_construction = 96 }, fx.data);
        defer index.deinit();
        var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 32 };
        const r = try recallAt(alloc, &index, &fx, src.source(), .{ .k = 10, .ef = 64 }, 40, std.math.maxInt(usize));
        testing.expect(r.recall >= 0.9) catch |err| {
            std.debug.print("metric={s} recall={d:.3}\n", .{ @tagName(metric), r.recall });
            return err;
        };
        // Only a small part of the corpus should ever be recomputed.
        try testing.expect(r.recomputed < 2000 / 4);
    }
}

test "leann: pruning keeps hubs and lowers average degree" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 1500, 1, 32, 16, 11);
    defer fx.deinit(alloc);
    var full = try Index.build(alloc, .{ .dims = 32, .max_degree = 30, .prune = false }, fx.data);
    defer full.deinit();
    var pruned = try Index.build(alloc, .{ .dims = 32, .max_degree = 30 }, fx.data);
    defer pruned.deinit();
    const fs = full.graphStats();
    const ps = pruned.graphStats();
    try testing.expectEqual(@as(u32, 0), fs.hubs);
    try testing.expectEqual(@as(u32, 30), ps.hubs); // ceil(0.02 * 1500)
    try testing.expect(ps.avg_degree < fs.avg_degree);
    try testing.expect(ps.max_degree <= 30);
    // Every node must be reachable from the entry point.
    var seen = try std.DynamicBitSetUnmanaged.initEmpty(alloc, ps.nodes);
    defer seen.deinit(alloc);
    var stack = std.ArrayListUnmanaged(u32).empty;
    defer stack.deinit(alloc);
    try stack.append(alloc, pruned.entry);
    seen.set(pruned.entry);
    while (stack.pop()) |v| for (pruned.adjacency.items[v].items) |nb| {
        if (seen.isSet(nb)) continue;
        seen.set(nb);
        try stack.append(alloc, nb);
    };
    try testing.expectEqual(@as(usize, ps.nodes), seen.count());
}

test "leann: level assignment follows the HNSW distribution" {
    var above: usize = 0;
    var max_seen: u8 = 0;
    const n = 100_000;
    for (0..n) |i| {
        const l = levelFor(42, @intCast(i), 30);
        if (l > 0) above += 1;
        max_seen = @max(max_seen, l);
        try testing.expectEqual(l, levelFor(42, @intCast(i), 30));
    }
    // P(level >= 1) = 1 / M.
    const frac = @as(f64, @floatFromInt(above)) / n;
    try testing.expect(frac > 0.8 / 30.0 and frac < 1.2 / 30.0);
    try testing.expect(max_seen >= 2 and max_seen <= max_level_cap);
}

test "leann: upper layers are unpruned and well formed" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 3000, 20, 32, 24, 31);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 32, .max_degree = 16, .ef_construction = 96 }, fx.data);
    defer index.deinit();
    const gs = index.graphStats();
    try testing.expect(gs.max_level >= 1);
    try testing.expect(gs.upper_nodes > 0 and gs.upper_nodes < gs.nodes / 4);
    try testing.expectEqual(@as(usize, gs.max_level), index.upper.items[index.entry].len);
    for (index.upper.items, 0..) |lists, v| {
        for (lists, 1..) |list, layer| {
            try testing.expect(list.items.len <= 16);
            for (list.items) |nb| {
                try testing.expect(nb != v);
                try testing.expect(index.upper.items[nb].len >= layer);
            }
        }
    }
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 32 };
    const approx = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 64 }, 20, std.math.maxInt(usize));
    const exact = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 64, .exact_descent = true }, 20, std.math.maxInt(usize));
    try testing.expect(approx.recall >= 0.85);
    try testing.expect(exact.recall >= 0.85);
}

test "leann: filtered graph and direct scoring preserve upper vector distances" {
    const alloc = testing.allocator;
    const dims = 32;
    var fixture = try Fixture.init(alloc, 256, 1, dims, 8, 213);
    defer fixture.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = dims, .quantizer = .rabitq, .store_upper = true }, fixture.data);
    defer index.deinit();
    const Selection = struct {
        index: *const Index,

        fn allows(raw: *const anyopaque, id: u32) !bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.index.upper_vectors.contains(id);
        }
    };
    const selection = Selection{ .index = &index };
    const filter = ResultFilter{ .ctx = &selection, .allows = Selection.allows };
    var ids: std.ArrayListUnmanaged(u32) = .empty;
    defer ids.deinit(alloc);
    var upper = index.upper_vectors.keyIterator();
    while (upper.next()) |id| try ids.append(alloc, id.*);
    try testing.expect(ids.items.len > 0);

    var source = SliceEmbeddingSource{ .vectors = fixture.data, .dims = dims };
    const query = fixture.query(0);
    const k: u32 = @intCast(ids.items.len);
    for ([_]?[]const u32{ ids.items, ids.items, null }, 0..) |direct, arm| {
        var selected_filter = filter;
        selected_filter.direct_verify_bounds = arm == 1;
        var result = try index.searchFiltered(alloc, source.source(), query, .{ .k = k, .ef = index.node_count }, selected_filter, direct);
        defer result.deinit(alloc);
        try testing.expectEqual(ids.items.len, result.results.len);
        try testing.expectEqual(@as(u32, 0), result.stats.recomputed);
        for (result.results) |hit| {
            const vector = fixture.data[@as(usize, hit.id) * dims ..][0..dims];
            try testing.expectApproxEqRel(distance(.l2_squared, query, vector), hit.distance, 0.0001);
        }
    }
}

test "leann: filtered verification avoids loads beyond the upper threshold" {
    const alloc = testing.allocator;
    const dims = 16;
    var fixture = try Fixture.init(alloc, 128, 1, dims, 8, 315);
    defer fixture.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = dims, .quantizer = .rabitq }, fixture.data);
    defer index.deinit();
    var source = SliceEmbeddingSource{ .vectors = fixture.data, .dims = dims };
    const query: [dims]f32 = @splat(100);
    const ids = [_]u32{ 3, 19, 23, 64 };
    const filter = ResultFilter{
        .ctx = &index,
        .allows = struct {
            fn allows(_: *const anyopaque, _: u32) !bool {
                return true;
            }
        }.allows,
        .direct_verify_bounds = true,
        .distance_under = 1,
    };
    var response = try index.searchFiltered(alloc, source.source(), &query, .{ .k = 2 }, filter, &ids);
    defer response.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), response.results.len);
    try testing.expectEqual(@as(u32, ids.len), response.stats.approx_evaluated);
    try testing.expectEqual(@as(u32, 0), response.stats.recomputed);
}

test "leann: bounded direct verification retains a proven surplus" {
    const alloc = testing.allocator;
    const dims = 8;
    const count = 128;
    const query: [dims]f32 = @splat(0);
    var vectors: [count * dims]f32 = @splat(100);
    @memset(vectors[0 .. 4 * dims], 0);
    var index = try Index.build(alloc, .{ .dims = dims, .metric = .l2_squared, .quantizer = .rabitq }, &vectors);
    defer index.deinit();
    var source = SliceEmbeddingSource{ .vectors = &vectors, .dims = dims };
    var result = try index.searchFiltered(alloc, source.source(), &query, .{ .k = 1, .batch_size = 4, .bound_scale = 0 }, .{
        .ctx = &index,
        .direct_verify_bounds = true,
        .allows = struct {
            fn allows(_: *const anyopaque, _: u32) !bool {
                return true;
            }
        }.allows,
    }, &.{ 0, 1, 2, 3, 4, 5, 6, 7 });
    defer result.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), result.results.len);
    try testing.expect(!result.stats.matches.complete);
    try testing.expectEqual(.more, result.stats.matches.candidateCoverage(result.results.len));
}

test "leann: filtered heap uses the caller's order on equal distances" {
    const alloc = testing.allocator;
    var top: FilteredHeap = .{};
    defer top.deinit(alloc);
    var stats: SearchStats = .{ .matches = .{ .complete = true } };
    const filter = ResultFilter{
        .ctx = &top,
        .allows = struct {
            fn allows(_: *const anyopaque, _: u32) !bool {
                return true;
            }
        }.allows,
        .result_order = struct {
            fn order(_: *const anyopaque, id: u32) u64 {
                return std.math.maxInt(u64) - @as(u64, id);
            }
        }.order,
    };
    try Index.addFilteredResult(alloc, filter, &top, 1, &stats, .{ .id = 1, .dist = 10 });
    try Index.addFilteredResult(alloc, filter, &top, 1, &stats, .{ .id = 2, .dist = 10 });
    try testing.expectEqual(@as(u32, 2), top.top().id);
    try testing.expectEqual(@as(usize, 2), stats.matches.verified);
    stats.matches.complete = false;
    try testing.expectEqual(.more, stats.matches.candidateCoverage(1));
}

test "leann: a distance-selective allowlist verifies before the graph is exhausted" {
    const alloc = testing.allocator;
    const dims = 8;
    const count = 128;
    const query: [dims]f32 = @splat(0);
    var vectors: [count * dims]f32 = @splat(100);
    @memset(vectors[0 .. 10 * dims], 0);
    @memset(vectors[20 * dims ..][0..dims], 0);
    var index = try Index.build(alloc, .{ .dims = dims, .metric = .l2_squared, .quantizer = .rabitq }, &vectors);
    defer index.deinit();
    index.entry = 0;
    index.max_level = 0;
    for (index.adjacency.items, 0..) |*neighbors, id| {
        neighbors.clearRetainingCapacity();
        if (id + 1 < count) try neighbors.append(alloc, @intCast(id + 1));
    }
    var source = SliceEmbeddingSource{ .vectors = &vectors, .dims = dims };
    var result = try index.searchFiltered(alloc, source.source(), &query, .{ .k = 10, .ef = 16 }, .{
        .ctx = &index,
        .eligible_count = 100,
        .distance_under = 1,
        .allows = struct {
            fn allows(_: *const anyopaque, id: u32) !bool {
                return id < 100;
            }
        }.allows,
    }, null);
    defer result.deinit(alloc);
    try testing.expectEqual(@as(usize, 10), result.results.len);
    try testing.expect(result.stats.expanded <= 32);
    @memset(vectors[0 .. 10 * dims], 0.1);
    @memset(vectors[20 * dims ..][0..dims], 100);
    @memset(vectors[40 * dims ..][0..dims], 0);
    var gap_index = try Index.build(alloc, .{ .dims = dims, .metric = .l2_squared, .quantizer = .rabitq }, &vectors);
    defer gap_index.deinit();
    gap_index.entry = 0;
    gap_index.max_level = 0;
    for (gap_index.adjacency.items, 0..) |*neighbors, id| {
        neighbors.clearRetainingCapacity();
        if (id + 1 < count) try neighbors.append(alloc, @intCast(id + 1));
    }
    var after_gap = try gap_index.searchFiltered(alloc, source.source(), &query, .{ .k = 10, .ef = 16 }, .{
        .ctx = &gap_index,
        .eligible_count = 100,
        .distance_under = 1,
        .allows = struct {
            fn allows(_: *const anyopaque, id: u32) !bool {
                return id < 100;
            }
        }.allows,
    }, null);
    defer after_gap.deinit(alloc);
    try testing.expectEqual(@as(usize, 10), after_gap.results.len);
    try testing.expectEqual(@as(u32, 40), after_gap.results[0].id);
    for (after_gap.results[1..], 0..) |hit, i| try testing.expectEqual(@as(u32, @intCast(i)), hit.id);
    try testing.expect(after_gap.stats.expanded <= 48);
}

test "leann: clustered eligibility stops a widened walk before exhausting the graph" {
    const alloc = testing.allocator;
    const dims = 16;
    const count = 128;
    var fixture = try Fixture.init(alloc, count, 1, dims, 8, 107);
    defer fixture.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = dims, .quantizer = .rabitq }, fixture.data);
    defer index.deinit();
    // A chain fixes discovery order independently of the fixture distances.
    index.entry = 0;
    index.max_level = 0;
    for (index.adjacency.items, 0..) |*neighbors, id| {
        neighbors.clearRetainingCapacity();
        if (id + 1 < count) try neighbors.append(alloc, @intCast(id + 1));
    }

    var source = SliceEmbeddingSource{ .vectors = fixture.data, .dims = dims };
    for ([_]?u32{ 65, null }) |known| {
        var result = try index.searchFiltered(alloc, source.source(), fixture.query(0), .{ .k = 10, .ef = 16 }, .{
            .ctx = &known,
            .eligible_count = known,
            .allows = struct {
                fn allows(raw: *const anyopaque, id: u32) !bool {
                    const count_hint: *const ?u32 = @ptrCast(@alignCast(raw));
                    return id < (count_hint.* orelse 17);
                }
            }.allows,
        }, null);
        defer result.deinit(alloc);
        try testing.expectEqual(@as(usize, 10), result.results.len);
        if (known != null) {
            try testing.expect(result.stats.expanded > 16 and result.stats.expanded < count);
        } else {
            try testing.expect(result.stats.expanded <= 48);
            try testing.expect(!result.stats.matches.complete);
        }
        try testing.expectEqual(@as(u32, 1), result.stats.peak_frontier);
    }
}

test "leann: filtered search widens without fetching ineligible vectors" {
    const alloc = testing.allocator;
    const dims = 16;
    const count = 128;
    var fixture = try Fixture.init(alloc, count, 1, dims, 8, 109);
    defer fixture.deinit(alloc);

    const Probe = struct {
        vectors: []const f32,
        checked: [count]bool = @splat(false),
        loaded: [count]bool = @splat(false),
        cancelled: bool = false,

        fn allows(raw: *const anyopaque, id: u32) !bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            try testing.expect(!self.checked[id]);
            self.checked[id] = true;
            return id == 1 or id == count - 2;
        }
        fn recompute(raw: *anyopaque, ids: []const u32, out: []f32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (ids, 0..) |id, i| {
                try testing.expect(id == 1 or id == count - 2);
                try testing.expect(!self.loaded[id]);
                self.loaded[id] = true;
                @memcpy(out[i * dims ..][0..dims], self.vectors[@as(usize, id) * dims ..][0..dims]);
            }
        }
        fn isCancelled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.cancelled;
        }
    };

    for ([_]Quantizer{ .pq, .rabitq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = dims, .max_degree = 12, .prune = false, .quantizer = quantizer }, fixture.data);
        defer index.deinit();
        var probe = Probe{ .vectors = fixture.data };
        const source = EmbeddingSource{ .ctx = &probe, .recompute_fn = Probe.recompute };
        const filter = ResultFilter{ .ctx = &probe, .allows = Probe.allows, .cancelled = Probe.isCancelled };
        const query = fixture.query(0);
        var graph = try index.searchFiltered(alloc, source, query, .{ .k = 2, .ef = 2 }, filter, null);
        defer graph.deinit(alloc);
        try testing.expectEqual(@as(usize, 2), graph.results.len);
        try testing.expect(graph.stats.expanded > 2);
        try testing.expect(graph.stats.recomputed <= 2);

        probe = .{ .vectors = fixture.data };
        var exact = try index.searchFiltered(alloc, source, query, .{ .k = 2 }, filter, &.{ 1, count - 2 });
        defer exact.deinit(alloc);
        try testing.expectEqual(@as(u32, 0), exact.stats.approx_evaluated);
        try testing.expectEqual(graph.results.len, exact.results.len);
        for (graph.results, exact.results) |a, b| {
            try testing.expectEqual(a.id, b.id);
            try testing.expectEqual(a.distance, b.distance);
        }

        probe.cancelled = true;
        try testing.expectError(error.Cancelled, index.searchFiltered(alloc, source, query, .{}, filter, null));
    }
}

test "leann: two-level search recomputes less than plain search" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 30, 32, 24, 3);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 32, .max_degree = 24, .ef_construction = 96, .prune = false }, fx.data);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 32 };
    const plain = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 32, .two_level = false }, 30, std.math.maxInt(usize));
    const two = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 32, .rerank_ratio = 0.1 }, 30, std.math.maxInt(usize));
    testing.expect(two.recomputed < plain.recomputed and two.recall >= plain.recall - 0.05) catch |err| {
        std.debug.print("plain recall={d:.3} recomputed={d:.1} | two-level recall={d:.3} recomputed={d:.1}\n", .{ plain.recall, plain.recomputed, two.recall, two.recomputed });
        return err;
    };
}

test "leann: dynamic batching reduces recompute calls" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 30, 32, 24, 5);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 32, .max_degree = 24, .ef_construction = 96 }, fx.data);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 32 };
    const step = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 64 }, 30, std.math.maxInt(usize));
    const batched = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 64, .batch_size = 32 }, 30, std.math.maxInt(usize));
    try testing.expect(batched.batches < step.batches / 2);
    try testing.expect(batched.recall >= 0.85);
}

test "leann: storage is a fraction of raw embeddings" {
    const alloc = testing.allocator;
    const dims = 128;
    const n = 1500;
    var fx = try Fixture.init(alloc, n, 1, dims, 16, 13);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = dims }, fx.data);
    defer index.deinit();
    const bytes = try index.serialize(alloc);
    defer alloc.free(bytes);
    // The PQ codebook is a fixed cost that does not grow with the corpus.
    const codebook = index.pq.?.centroids.len * @sizeOf(f32);
    const per_vector = (bytes.len - codebook) / n;
    testing.expect(per_vector * 8 < dims * @sizeOf(f32)) catch |err| {
        std.debug.print("per-vector bytes={d} raw={d}\n", .{ per_vector, dims * @sizeOf(f32) });
        return err;
    };
}

test "leann: serialization round-trips and rejects corruption" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 800, 10, 16, 8, 17);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 16, .metric = .cosine, .max_degree = 16 }, fx.data);
    defer index.deinit();
    try index.markDeleted(5);
    const bytes = try index.serialize(alloc);
    defer alloc.free(bytes);
    try testing.expectEqual(bytes.len, try index.serializedSize());
    var scratch: [4096]u8 = undefined;
    var short = std.Io.Writer.fixed(&scratch);
    try testing.expectError(error.WriteFailed, index.writeSerialized(&short));
    // Force fragmented reads at the nested frame boundary. A short body or
    // a damaged checksum must not consume bytes from the following record.
    var pair: std.Io.Writer.Allocating = .init(alloc);
    defer pair.deinit();
    try pair.writer.writeAll(bytes);
    try pair.writer.writeAll("next");
    const joined = pair.written();
    for ([_]bool{ false, true }) |damaged| {
        if (damaged) joined[bytes.len - 1] ^= 1;
        var source: std.Io.Reader = .fixed(joined);
        var chunk: [23]u8 = undefined;
        var fragmented = source.limited(.limited(joined.len), &chunk);
        var frame = Frame{ .input = &fragmented.interface, .remaining = joined.len };
        try testing.expectError(error.InvalidFormat, Index.readSerialized(alloc, &frame, joined.len + 1));
        if (damaged) {
            try testing.expectError(error.InvalidFormat, Index.readSerialized(alloc, &frame, bytes.len));
        } else {
            var loaded = try Index.readSerialized(alloc, &frame, bytes.len);
            defer loaded.deinit();
            try testing.expectEqual(index.node_count, loaded.node_count);
        }
        try frame.expectMagic("next");
        try testing.expectEqual(0, frame.remaining);
    }
    var copy = try Index.deserialize(alloc, bytes);
    defer copy.deinit();
    try testing.expectEqual(index.node_count, copy.node_count);
    try testing.expectEqual(index.entry, copy.entry);
    try testing.expectEqual(@as(u32, 1), copy.deleted_count);
    try testing.expectEqual(index.config.low_degree, copy.config.low_degree);

    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
    for (0..10) |qi| {
        var a = try index.search(alloc, src.source(), fx.query(qi), .{});
        defer a.deinit(alloc);
        var b = try copy.search(alloc, src.source(), fx.query(qi), .{});
        defer b.deinit(alloc);
        try testing.expectEqualSlices(Result, a.results, b.results);
    }

    const bad = try alloc.dupe(u8, bytes);
    defer alloc.free(bad);
    bad[bad.len / 2] ^= 0xff;
    try testing.expectError(error.InvalidFormat, Index.deserialize(alloc, bad));
    try testing.expectError(error.InvalidFormat, Index.deserialize(alloc, bytes[0 .. bytes.len - 9]));
}

test "leann: soft deletes are filtered from results" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 1000, 5, 16, 8, 19);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 16, .max_degree = 16 }, fx.data);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
    for (0..5) |qi| {
        const gt = try fx.truth(alloc, .l2_squared, fx.query(qi), 1, 1000, null);
        defer alloc.free(gt);
        try index.markDeleted(gt[0]);
        var resp = try index.search(alloc, src.source(), fx.query(qi), .{ .k = 10 });
        defer resp.deinit(alloc);
        try testing.expectEqual(@as(usize, 10), resp.results.len);
        for (resp.results) |r| try testing.expect(!index.isDeleted(r.id));
    }
    try testing.expect(index.deletedFraction() > 0);
    try testing.expectError(error.UnknownNode, index.markDeleted(5000));
}

test "leann: an insert after every node was deleted is searchable" {
    const alloc = testing.allocator;
    const n = 256;
    var fx = try Fixture.init(alloc, n + 1, 1, 16, 8, 31);
    defer fx.deinit(alloc);
    for ([_]Quantizer{ .rabitq, .pq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = 16, .max_degree = 30, .quantizer = quantizer }, fx.data[0 .. n * 16]);
        defer index.deinit();
        var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
        for (0..n) |i| try index.markDeleted(@intCast(i));
        const id = try index.insert(src.source(), fx.data[n * 16 ..][0..16]);
        var resp = try index.search(alloc, src.source(), fx.data[n * 16 ..][0..16], .{ .k = 1 });
        defer resp.deinit(alloc);
        try testing.expectEqual(@as(usize, 1), resp.results.len);
        try testing.expectEqual(id, resp.results[0].id);

        // The state survives a save and reopen.
        const bytes = try index.serialize(alloc);
        defer alloc.free(bytes);
        var reopened = try Index.deserialize(alloc, bytes);
        defer reopened.deinit();
        var again = try reopened.search(alloc, src.source(), fx.data[n * 16 ..][0..16], .{ .k = 1 });
        defer again.deinit(alloc);
        try testing.expectEqual(id, again.results[0].id);
    }
}

test "leann: an insert next to a deleted region links to live nodes" {
    const alloc = testing.allocator;
    const dims = 16;
    const n = 400;
    // Two far-apart clusters: [0, n/2) around 0 and [n/2, n) around 100.
    const data = try alloc.alloc(f32, (n + 1) * dims);
    defer alloc.free(data);
    var prng = std.Random.DefaultPrng.init(12);
    for (0..n) |i| {
        const center: f32 = if (i < n / 2) 0 else 100;
        for (data[i * dims ..][0..dims]) |*x| x.* = center + prng.random().floatNorm(f32) * 0.1;
    }
    for ([_]Quantizer{ .rabitq, .pq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = dims, .max_degree = 16, .quantizer = quantizer }, data[0 .. n * dims]);
        defer index.deinit();
        // Delete the cluster without the entry point (so the empty-graph rule
        // does not apply), and insert a vector inside that deleted cluster.
        const entry_in_first = index.entry < n / 2;
        const deleted_from: usize = if (entry_in_first) n / 2 else 0;
        for (deleted_from..deleted_from + n / 2) |i| try index.markDeleted(@intCast(i));
        try testing.expect(!index.isDeleted(index.entry));
        const center: f32 = if (entry_in_first) 100 else 0;
        for (data[n * dims ..][0..dims]) |*x| x.* = center + prng.random().floatNorm(f32) * 0.1;
        var src = SliceEmbeddingSource{ .vectors = data, .dims = dims };
        const id = try index.insert(src.source(), data[n * dims ..][0..dims]);
        // Linked to live nodes, and reachable from them: a search from the
        // live cluster asking for every live node finds it.
        try testing.expect(index.adjacency.items[id].items.len > 0);
        for (index.adjacency.items[id].items) |u| try testing.expect(!index.isDeleted(u));
        const live_query = data[(n - 1 - deleted_from) * dims ..][0..dims];
        var resp = try index.search(alloc, src.source(), live_query, .{ .k = n / 2 + 1, .ef = 1024 });
        defer resp.deinit(alloc);
        var found = false;
        for (resp.results) |r| found = found or r.id == id;
        try testing.expect(found);
    }
}

test "leann: inserts are searchable" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2400, 30, 32, 24, 23);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 32, .max_degree = 24, .ef_construction = 96 }, fx.data[0 .. 1600 * 32]);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 32 };
    for (1600..2400) |i| {
        const id = try index.insert(src.source(), fx.data[i * 32 ..][0..32]);
        try testing.expectEqual(@as(u32, @intCast(i)), id);
    }
    const r = try recallAt(alloc, &index, &fx, src.source(), .{ .k = 10, .ef = 64 }, 30, std.math.maxInt(usize));
    testing.expect(r.recall >= 0.85) catch |err| {
        std.debug.print("insert recall={d:.3}\n", .{r.recall});
        return err;
    };
    // Each inserted vector should find itself.
    for ([_]usize{ 1600, 1999, 2399 }) |i| {
        var resp = try index.search(alloc, src.source(), fx.data[i * 32 ..][0..32], .{ .k = 1 });
        defer resp.deinit(alloc);
        try testing.expectEqual(@as(u32, @intCast(i)), resp.results[0].id);
    }
}

test "leann: consolidating deletes removes them from the graph and keeps recall" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 20, 32, 24, 31);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 32, .max_degree = 24, .quantizer = .rabitq }, fx.data);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 32 };
    var prng = std.Random.DefaultPrng.init(5);
    var deleted: usize = 0;
    while (deleted < 600) {
        const id = prng.random().uintLessThan(u32, 2000);
        if (index.isDeleted(id)) continue;
        try index.markDeleted(id);
        deleted += 1;
    }
    if (index.isDeleted(index.entry) == false) try index.markDeleted(index.entry);
    const st = try index.consolidateDeletes();
    try testing.expect(st.patched_lists > 0);
    try testing.expect(!index.isDeleted(index.entry));
    for (index.adjacency.items, 0..) |list, v| {
        if (index.isDeleted(@intCast(v))) try testing.expectEqual(@as(usize, 0), list.items.len);
        for (list.items) |nb| try testing.expect(!index.isDeleted(nb));
    }
    for (index.upper.items) |lists| for (lists) |list| for (list.items) |nb| try testing.expect(!index.isDeleted(nb));
    // Searches still find live neighbors and inserts still plan and apply.
    var hits: usize = 0;
    for (0..20) |qi| {
        var resp = try index.search(alloc, src.source(), fx.query(qi), .{ .k = 10 });
        defer resp.deinit(alloc);
        for (resp.results) |r| try testing.expect(!index.isDeleted(r.id));
        hits += resp.results.len;
    }
    try testing.expectEqual(@as(usize, 200), hits);
}

test "leann: stored upper vectors avoid recomputing upper nodes" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2400, 20, 32, 24, 37);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 32, .max_degree = 24, .quantizer = .rabitq, .store_upper = true }, fx.data[0 .. 2000 * 32]);
    defer index.deinit();
    try testing.expect(index.upper_vectors.count() > 0);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 32 };
    for (2000..2400) |i| _ = try index.insert(src.source(), fx.data[i * 32 ..][0..32]);
    var upper_nodes: usize = 0;
    for (index.upper.items) |lists| {
        if (lists.len > 0) upper_nodes += 1;
    }
    try testing.expectEqual(upper_nodes, index.upper_vectors.count());
    const r = try recallAt(alloc, &index, &fx, src.source(), .{ .k = 10, .ef = 128 }, 20, std.math.maxInt(usize));
    try testing.expect(r.recall >= 0.85);
    try testing.expectError(error.UnsupportedStoreUpper, index.serialize(alloc));
    // Reverting an insert drops its stored vector.
    var delta = try index.planInsert(alloc, src.source(), fx.query(0));
    defer delta.deinit(alloc);
    const before = index.upper_vectors.count();
    const undo = try index.applyDeltaUndoable(delta);
    index.revertDelta(delta, undo);
    try testing.expectEqual(before, index.upper_vectors.count());
}

test "leann: retained vector validation avoids inference and rejects stale identities" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 400, 1, 16, 12, 43);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 16, .max_degree = 12, .quantizer = .rabitq, .store_upper = true }, fx.data);
    defer index.deinit();
    const Verified = struct {
        index: *const Index,
        vectors: []const f32,
        valid: bool = true,
        validations: usize = 0,
        upper_recomputes: usize = 0,

        fn validate(raw: *anyopaque, _: u32) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.validations += 1;
            return self.valid;
        }
        fn recompute(raw: *anyopaque, ids: []const u32, out: []f32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (ids, 0..) |id, i| {
                if (self.index.upper_vectors.contains(id)) self.upper_recomputes += 1;
                @memcpy(out[i * 16 ..][0..16], self.vectors[id * 16 ..][0..16]);
            }
        }
        fn source(self: *@This()) EmbeddingSource {
            return .{ .ctx = self, .recompute_fn = recompute, .validate_retained_fn = validate };
        }
    };
    var src = Verified{ .index = &index, .vectors = fx.data };
    var first = try index.search(alloc, src.source(), fx.query(0), .{ .k = 400, .ef = 400, .verify_source = true });
    defer first.deinit(alloc);
    try testing.expect(src.validations > 0);
    try testing.expectEqual(@as(usize, 0), src.upper_recomputes);
    src.valid = false;
    var second = try index.search(alloc, src.source(), fx.query(0), .{ .k = 400, .ef = 400, .verify_source = true });
    defer second.deinit(alloc);
    try testing.expect(src.upper_recomputes > 0);
    try testing.expectEqual(first.results.len, second.results.len);
    for (first.results, second.results) |a, b| {
        try testing.expectEqual(a.id, b.id);
        try testing.expectApproxEqRel(a.distance, b.distance, 0.000001);
    }

    // The loader's rounded copy can cross a distance threshold even when
    // the graph still has the original upper-layer vector.
    var upper_ids = index.upper_vectors.keyIterator();
    const upper_id = upper_ids.next().?.*;
    const original = fx.data[@as(usize, upper_id) * 16 ..][0..16];
    const query: [16]f32 = @splat(0);
    const threshold = distance(index.config.metric, &query, original) / 2;
    const rounded = try alloc.dupe(f32, fx.data);
    defer alloc.free(rounded);
    @memset(rounded[@as(usize, upper_id) * 16 ..][0..16], 0);
    src.vectors = rounded;
    src.valid = true; // Even a valid original must not replace a lossy copy.
    const validations = src.validations;
    var quantized = try index.search(alloc, src.source(), &query, .{ .k = 1, .candidate_ids = &.{upper_id}, .verify_source = true, .score_quantized_source = true });
    defer quantized.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), quantized.results.len);
    try testing.expect(quantized.results[0].distance < threshold);
    try testing.expectEqual(validations, src.validations);
    // Invalid retained identities must be checked before original-vector
    // radius bounds can exclude a now-closer current source.
    src.valid = false;
    var changed = try index.search(alloc, src.source(), &query, .{ .k = 1, .candidate_ids = &.{upper_id}, .verify_source = true, .distance_under = threshold });
    defer changed.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), changed.results.len);
    try testing.expect(changed.results[0].distance < threshold);
    try testing.expectEqual(validations + 1, src.validations);
}

test "leann: quantized scoring refills a stale estimated shortlist" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 400, 1, 16, 12, 43);
    defer fx.deinit(alloc);
    const Source = struct {
        backing: SliceEmbeddingSource,
        calls: usize = 0,

        fn recompute(raw: *anyopaque, ids: []const u32, out: []f32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.calls == 1) {
                @memset(out, std.math.nan(f32));
                return;
            }
            try self.backing.source().recompute(ids, out);
        }
    };
    const All = struct {
        fn allows(_: *const anyopaque, _: u32) !bool {
            return true;
        }
    };
    var dummy: u8 = 0;
    const filter: Filter = .{ .ctx = &dummy, .allows_fn = All.allows };
    for ([_]Quantizer{ .rabitq, .pq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = 16, .max_degree = 12, .quantizer = quantizer }, fx.data);
        defer index.deinit();
        var src = Source{ .backing = .{ .vectors = fx.data, .dims = 16 } };
        var response = try index.search(alloc, .{ .ctx = &src, .recompute_fn = Source.recompute }, fx.query(0), .{
            .k = 1,
            .ef = 1,
            .batch_size = 1,
            .filter = filter,
            .verify_source = true,
            .score_quantized_source = quantizer == .rabitq,
        });
        defer response.deinit(alloc);
        try testing.expectEqual(@as(usize, 1), response.results.len);
        try testing.expectEqual(@as(usize, 2), src.calls);
    }

    // An allowlist much larger than the shortlist scores only the shortlist
    // and one replacement, even when the first vector is stale.
    var index = try Index.build(alloc, .{ .dims = 16, .max_degree = 12, .quantizer = .rabitq }, fx.data);
    defer index.deinit();
    var candidates: [400]u32 = undefined;
    for (&candidates, 0..) |*id, offset| id.* = @intCast(offset);
    var src = Source{ .backing = .{ .vectors = fx.data, .dims = 16 } };
    var response = try index.search(alloc, .{ .ctx = &src, .recompute_fn = Source.recompute }, fx.query(0), .{
        .k = 4,
        .ef = 4,
        .batch_size = 1,
        .candidate_ids = &candidates,
        .verify_source = true,
        .score_quantized_source = true,
    });
    defer response.deinit(alloc);
    try testing.expectEqual(@as(usize, 4), response.results.len);
    try testing.expectEqual(@as(usize, 5), src.calls);
}

test "leann: prepared search survives destruction of its graph" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 400, 1, 16, 12, 43);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 16, .max_degree = 12, .quantizer = .rabitq }, fx.data);
    var plan = try index.prepareSearch(alloc, fx.data[0..16], .{ .k = 3, .exhaustive = true });
    defer plan.deinit(alloc);
    index.deinit();
    var source = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
    var results = try plan.score(alloc, source.source(), fx.data[0..16], .{ .k = 3, .exhaustive = true });
    defer results.deinit(alloc);
    try testing.expectEqual(@as(usize, 3), results.results.len);
    try testing.expectEqual(@as(u32, 0), results.results[0].id);
    try testing.expectEqual(@as(f32, 0), results.results[0].distance);
}

test "leann: rebuild from codes keeps codes and live nodes" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 20, 32, 24, 41);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 32, .max_degree = 24, .quantizer = .rabitq }, fx.data);
    defer index.deinit();
    var live = std.ArrayListUnmanaged(u32).empty;
    defer live.deinit(alloc);
    var live_vectors = std.ArrayListUnmanaged(f32).empty;
    defer live_vectors.deinit(alloc);
    for (0..2000) |i| {
        if (i % 4 == 0) {
            try index.markDeleted(@intCast(i));
            continue;
        }
        try live.append(alloc, @intCast(i));
        try live_vectors.appendSlice(alloc, fx.data[i * 32 ..][0..32]);
    }
    for ([_]?[]const f32{ null, live_vectors.items }) |graph_vectors| {
        var rebuilt = try index.rebuildFromCodes(alloc, live.items, graph_vectors);
        defer rebuilt.deinit();
        try testing.expectEqual(@as(u32, @intCast(live.items.len)), rebuilt.node_count);
        try testing.expectEqual(@as(u32, 0), rebuilt.deleted_count);
        const codes = &index.rabitq.?;
        const width = codes.width;
        for (live.items, 0..) |old, new| {
            if (codes.ex != null) {
                try testing.expectEqualSlices(u8, codes.exRow(old), rebuilt.rabitq.?.exRow(@intCast(new)));
            } else {
                try testing.expectEqualSlices(u64, codes.codes.items[old * width ..][0..width], rebuilt.rabitq.?.codes.items[new * width ..][0..width]);
            }
        }
        var src = SliceEmbeddingSource{ .vectors = live_vectors.items, .dims = 32 };
        // Each live vector finds itself through the rebuilt graph.
        for ([_]usize{ 0, 700, 1499 }) |new| {
            var resp = try rebuilt.search(alloc, src.source(), live_vectors.items[new * 32 ..][0..32], .{ .k = 1, .ef = 256 });
            defer resp.deinit(alloc);
            try testing.expectEqual(@as(u32, @intCast(new)), resp.results[0].id);
        }
    }
    try testing.expectError(error.InvalidInput, index.rebuildFromCodes(alloc, &.{}, null));
}

test "leann: recompute failures propagate" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 300, 1, 8, 4, 29);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 8, .max_degree = 8 }, fx.data);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data[0 .. 10 * 8], .dims = 8 };
    try testing.expectError(error.UnknownNode, index.search(alloc, src.source(), fx.query(0), .{}));
    try testing.expectError(error.DimensionMismatch, index.search(alloc, src.source(), fx.data[0..4], .{}));
}

test "leann: rabitq bounds search recall and recompute budget" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 30, 128, 24, 37);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 128, .quantizer = .rabitq, .max_degree = 24, .ef_construction = 96 }, fx.data);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 128 };
    const tight = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 64, .bound_scale = 0.5 }, 30, std.math.maxInt(usize));
    const loose = try recallAt(alloc, &index, &fx, src.source(), .{ .ef = 64, .bound_scale = 2 }, 30, std.math.maxInt(usize));
    testing.expect(loose.recall >= 0.85) catch |err| {
        std.debug.print("rabitq recall tight={d:.3}/{d:.1} loose={d:.3}/{d:.1}\n", .{ tight.recall, tight.recomputed, loose.recall, loose.recomputed });
        return err;
    };
    // Wider bounds can only admit more candidates.
    try testing.expect(loose.recomputed >= tight.recomputed);
    try testing.expect(loose.recall >= tight.recall);
    // Bound-driven verification recomputes a fraction of what it scores.
    try testing.expect(loose.recomputed < 2000 / 4);

    var pq_index = try Index.build(alloc, .{ .dims = 128, .max_degree = 8 }, fx.data[0 .. 300 * 128]);
    defer pq_index.deinit();
    try testing.expectError(error.BoundsRequireRaBitQ, pq_index.search(alloc, src.source(), fx.query(0), .{ .rerank = .bounds }));
}

test "leann: filtered search walks past rejected nodes to fill k allowed results" {
    const alloc = testing.allocator;
    const n = 2000;
    const dims = 64;
    var fx = try Fixture.init(alloc, n, 20, dims, 24, 41);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = dims };

    // 5% of nodes pass: a filter that an over-fetch of 4k would mostly miss.
    const EveryTwentieth = struct {
        fn allows(_: *const anyopaque, id: u32) anyerror!bool {
            return id % 20 == 0;
        }
    };
    const filter = Filter{ .ctx = undefined, .allows_fn = EveryTwentieth.allows };

    for ([_]Quantizer{ .rabitq, .pq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = dims, .quantizer = quantizer, .max_degree = 16, .ef_construction = 64 }, fx.data);
        defer index.deinit();
        var hits: usize = 0;
        const k = 10;
        for (0..20) |qi| {
            const q = fx.query(qi);
            var resp = try index.search(alloc, src.source(), q, .{ .k = k, .ef = 64, .filter = filter });
            defer resp.deinit(alloc);
            if (resp.results.len != k) std.debug.print("filtered short quantizer={s} q={d} got={d} expanded={d} approx={d} recomputed={d}\n", .{ @tagName(quantizer), qi, resp.results.len, resp.stats.expanded, resp.stats.approx_evaluated, resp.stats.recomputed });
            try testing.expectEqual(@as(usize, k), resp.results.len);
            for (resp.results) |r| try testing.expect(r.id % 20 == 0);
            for (resp.results[1..], resp.results[0 .. k - 1]) |r, prev| try testing.expect(prev.distance <= r.distance);

            // Exact top k among allowed nodes.
            var allowed = std.ArrayListUnmanaged(Cand).empty;
            defer allowed.deinit(alloc);
            const qn = try alloc.dupe(f32, q);
            defer alloc.free(qn);
            var id: u32 = 0;
            while (id < n) : (id += 20) try allowed.append(alloc, .{ .id = id, .dist = distance(index.config.metric, qn, fx.data[id * dims ..][0..dims]) });
            std.mem.sortUnstable(Cand, allowed.items, {}, candLessThan);
            for (resp.results) |r| for (allowed.items[0..k]) |g| if (g.id == r.id) {
                hits += 1;
                break;
            };
        }
        const recall = @as(f64, @floatFromInt(hits)) / (20.0 * k);
        testing.expect(recall >= 0.85) catch |err| {
            std.debug.print("filtered recall quantizer={s} recall={d:.3}\n", .{ @tagName(quantizer), recall });
            return err;
        };
    }
}

test "leann: explicit candidates avoid the graph walk" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 1, 16, 16, 49);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
    var index = try Index.build(alloc, .{ .dims = 16, .quantizer = .rabitq, .max_degree = 16 }, fx.data);
    defer index.deinit();
    var result = try index.search(alloc, src.source(), fx.query(0), .{ .k = 3, .candidate_ids = &.{ 10, 123, 500 } });
    defer result.deinit(alloc);
    try testing.expectEqual(@as(usize, 3), result.results.len);
    try testing.expectEqual(@as(u32, 3), result.stats.approx_evaluated);
    try testing.expectEqual(@as(u32, 0), result.stats.expanded);
}

test "leann: exhaustive distance bounds scan every live vector once independent of topology" {
    const alloc = testing.allocator;
    const n = 300;
    const dims = 8;
    const data = try alloc.alloc(f32, n * dims);
    defer alloc.free(data);
    for (0..n) |i| @memset(data[i * dims ..][0..dims], @as(f32, @floatFromInt(i)));
    for ([_]Quantizer{ .pq, .rabitq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = dims, .quantizer = quantizer, .max_degree = 8 }, data);
        defer index.deinit();
        try index.markDeleted(0);
        try index.markDeleted(290);
        // Full coverage must not depend on a route to any live member.
        for (index.adjacency.items) |*neighbors| neighbors.clearRetainingCapacity();
        var source = SliceEmbeddingSource{ .vectors = data, .dims = dims };
        var response = try index.search(alloc, source.source(), &@as([dims]f32, @splat(0)), .{
            .k = 3,
            .exhaustive = true,
            .distance_over = 8 * 289 * 289,
            .distance_under = 8 * 295 * 295,
        });
        defer response.deinit(alloc);
        try testing.expectEqual(@as(usize, 3), response.results.len);
        for (response.results, [_]u32{ 291, 292, 293 }) |hit, expected| try testing.expectEqual(expected, hit.id);
        try testing.expectEqual(@as(u64, n - 2), source.recomputed);
        try testing.expectEqual(@as(u64, 3), source.calls);
        try testing.expectEqual(@as(u32, 0), response.stats.approx_evaluated);
    }
}

test "leann: opaque filter work is bounded unless exhaustive" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 1, 16, 16, 49);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
    var index = try Index.build(alloc, .{ .dims = 16, .quantizer = .rabitq, .max_degree = 16 }, fx.data);
    defer index.deinit();
    const Predicate = struct {
        calls: usize = 0,
        target: u32,
        fn allows(raw: *const anyopaque, id: u32) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            return id == self.target;
        }
    };
    var predicate = Predicate{ .target = 1999 };
    const filter = Filter{ .ctx = &predicate, .allows_fn = Predicate.allows };
    var bounded = try index.search(alloc, src.source(), fx.query(0), .{ .k = 1, .filter = filter, .filter_visit_limit = 32 });
    defer bounded.deinit(alloc);
    try testing.expect(bounded.stats.filter_truncated);
    try testing.expect(predicate.calls <= 32);
    predicate.calls = 0;
    var exhaustive = try index.search(alloc, src.source(), fx.query(0), .{ .k = 1, .ef = 2000, .filter = filter });
    defer exhaustive.deinit(alloc);
    try testing.expect(!exhaustive.stats.filter_truncated);
    try testing.expectEqual(@as(usize, 1), exhaustive.results.len);
    try testing.expectEqual(@as(u32, 1999), exhaustive.results[0].id);
}

test "leann: missing vectors are not returned even for zero queries" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 128, 1, 16, 16, 49);
    defer fx.deinit(alloc);
    const Source = struct {
        vectors: []const f32,
        fn recompute(raw: *anyopaque, ids: []const u32, out: []f32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (ids, 0..) |id, i| {
                if (id == 3) @memset(out[i * 16 ..][0..16], std.math.nan(f32)) else @memcpy(out[i * 16 ..][0..16], self.vectors[@as(usize, id) * 16 ..][0..16]);
            }
        }
    };
    var src = Source{ .vectors = fx.data };
    var index = try Index.build(alloc, .{ .dims = 16, .quantizer = .rabitq, .max_degree = 16 }, fx.data);
    defer index.deinit();
    var result = try index.search(alloc, .{ .ctx = &src, .recompute_fn = Source.recompute }, &@as([16]f32, @splat(0)), .{ .k = 2, .candidate_ids = &.{ 3, 7 }, .exhaustive = true });
    defer result.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), result.results.len);
    try testing.expectEqual(@as(u32, 7), result.results[0].id);
}

test "leann: cancellation interrupts an empty filtered walk" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 1, 16, 16, 49);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
    var index = try Index.build(alloc, .{ .dims = 16, .quantizer = .rabitq, .max_degree = 16 }, fx.data);
    defer index.deinit();
    const State = struct {
        count: usize = 0,
        fn allows(raw: *const anyopaque, _: u32) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.count += 1;
            return false;
        }
        fn open(_: *const anyopaque) anyerror!bool {
            return true;
        }
        fn cancel(raw: *const anyopaque) anyerror!void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            if (self.count >= 256) return error.Cancelled;
        }
    };
    var state = State{};
    try testing.expectError(error.Cancelled, index.search(alloc, src.source(), fx.query(0), .{
        .k = 1,
        .filter = .{ .ctx = &state, .allows_fn = State.allows },
        .gate = .{ .ctx = &state, .check_fn = State.open, .cancel_fn = State.cancel },
    }));
    try testing.expectEqual(@as(u64, 0), src.recomputed);
}

test "leann: pq filtered search reads only allowed vectors" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2000, 1, 16, 16, 50);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };
    var index = try Index.build(alloc, .{ .dims = 16, .quantizer = .pq, .max_degree = 16 }, fx.data);
    defer index.deinit();
    const One = struct {
        fn allows(_: *const anyopaque, id: u32) anyerror!bool {
            return id == 123;
        }
    };
    const dummy: u8 = 0;
    var result = try index.search(alloc, src.source(), fx.query(0), .{ .k = 1, .exact_descent = true, .filter = .{ .ctx = &dummy, .allows_fn = One.allows } });
    defer result.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), result.results.len);
    try testing.expectEqual(@as(u32, 123), result.results[0].id);
    try testing.expect(src.recomputed <= 1);
}

test "leann: sparse filter exhausts the graph without extra recomputes" {
    const alloc = testing.allocator;
    const n = 10000;
    const dims = 16;
    var fx = try Fixture.init(alloc, n, 1, dims, 16, 47);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = dims };
    const One = struct {
        fn allows(_: *const anyopaque, id: u32) anyerror!bool {
            return id == 1;
        }
    };
    var index = try Index.build(alloc, .{ .dims = dims, .quantizer = .rabitq, .max_degree = 16 }, fx.data);
    defer index.deinit();
    const dummy: u8 = 0;
    var resp = try index.search(alloc, src.source(), fx.query(0), .{ .k = 1, .ef = 64, .filter = .{ .ctx = &dummy, .allows_fn = One.allows } });
    defer resp.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), resp.results.len);
    try testing.expectEqual(@as(u32, 1), resp.results[0].id);
    try testing.expect(resp.stats.expanded > n / 2);
    try testing.expect(resp.stats.recomputed <= 1);
    std.debug.print("sparse filter n={d} expanded={d} estimates={d} recomputed={d}\n", .{ n, resp.stats.expanded, resp.stats.approx_evaluated, resp.stats.recomputed });
}

test "leann: a closed recompute gate ranks the rest by estimate, an error cancels" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 1000, 5, 64, 16, 43);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 64 };
    const Budget = struct {
        batches: u32,
        fn check(raw: *const anyopaque) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.batches == 0) return false;
            self.batches -= 1;
            return true;
        }
        fn cancel(_: *const anyopaque) anyerror!bool {
            return error.Cancelled;
        }
    };
    for ([_]Quantizer{ .rabitq, .pq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = 64, .quantizer = quantizer, .max_degree = 16 }, fx.data);
        defer index.deinit();
        var budget = Budget{ .batches = 1 };
        var resp = try index.search(alloc, src.source(), fx.query(0), .{ .k = 10, .batch_size = 4, .gate = .{ .ctx = &budget, .check_fn = Budget.check } });
        defer resp.deinit(alloc);
        try testing.expect(resp.stats.budget_exhausted);
        try testing.expect(resp.stats.batches <= 1);
        // bounds mode still fills k from estimates; ratio mode returns what it has.
        if (quantizer == .rabitq) try testing.expectEqual(@as(usize, 10), resp.results.len);
        for (resp.results, 0..) |result, i| {
            for (resp.results[0..i]) |previous| try testing.expect(result.id != previous.id);
        }
        for (resp.results[1..], resp.results[0 .. resp.results.len - 1]) |r, prev| try testing.expect(prev.distance <= r.distance);

        if (quantizer == .rabitq) {
            var closed = Budget{ .batches = 0 };
            var estimated = try index.search(alloc, src.source(), fx.query(0), .{ .k = 10, .batch_size = 4, .gate = .{ .ctx = &closed, .check_fn = Budget.check } });
            defer estimated.deinit(alloc);
            try testing.expectEqual(@as(usize, 10), estimated.results.len);
            for (estimated.results, 0..) |result, i| {
                for (estimated.results[0..i]) |previous| try testing.expect(result.id != previous.id);
            }
        }

        const dummy: u8 = 0;
        try testing.expectError(error.Cancelled, index.search(alloc, src.source(), fx.query(0), .{ .k = 10, .gate = .{ .ctx = &dummy, .check_fn = Budget.cancel } }));
    }
}

test "leann: rabitq serialization and inserts without recomputation" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 1500, 10, 64, 12, 41);
    defer fx.deinit(alloc);
    for ([_]Metric{ .l2_squared, .cosine }) |metric| {
        var index = try Index.build(alloc, .{ .dims = 64, .metric = metric, .quantizer = .rabitq, .max_degree = 16 }, fx.data[0 .. 1000 * 64]);
        defer index.deinit();
        var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 64 };
        for (1000..1500) |i| _ = try index.insert(src.source(), fx.data[i * 64 ..][0..64]);
        // RaBitQ inserts link with estimates only.
        try testing.expectEqual(@as(u64, 0), src.recomputed);
        for ([_]usize{ 1000, 1499 }) |i| {
            var resp = try index.search(alloc, src.source(), fx.data[i * 64 ..][0..64], .{ .k = 1, .ef = 256 });
            defer resp.deinit(alloc);
            try testing.expectEqual(@as(u32, @intCast(i)), resp.results[0].id);
        }

        const bytes = try index.serialize(alloc);
        defer alloc.free(bytes);
        var copy = try Index.deserialize(alloc, bytes);
        defer copy.deinit();
        try testing.expect(copy.rabitq != null);
        for (0..10) |qi| {
            var a = try index.search(alloc, src.source(), fx.query(qi), .{});
            defer a.deinit(alloc);
            var b = try copy.search(alloc, src.source(), fx.query(qi), .{});
            defer b.deinit(alloc);
            try testing.expectEqualSlices(Result, a.results, b.results);
        }
        const bad = try alloc.dupe(u8, bytes);
        defer alloc.free(bad);
        bad[bad.len / 3] ^= 0x10;
        try testing.expectError(error.InvalidFormat, Index.deserialize(alloc, bad));
    }
}

test "leann: multi-bit rabitq recomputes less and round-trips" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 2400, 20, 64, 16, 47);
    defer fx.deinit(alloc);
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 64 };
    var one_bit = try Index.build(alloc, .{ .dims = 64, .metric = .cosine, .quantizer = .rabitq, .rabitq_bits = 1, .max_degree = 16 }, fx.data[0 .. 2000 * 64]);
    defer one_bit.deinit();
    var four_bit = try Index.build(alloc, .{ .dims = 64, .metric = .cosine, .quantizer = .rabitq, .rabitq_bits = 4, .max_degree = 16 }, fx.data[0 .. 2000 * 64]);
    defer four_bit.deinit();
    try testing.expectError(error.InvalidConfig, Index.build(alloc, .{ .dims = 64, .quantizer = .pq, .rabitq_bits = 4 }, fx.data[0 .. 100 * 64]));

    // A replica fed the leader's encoded deltas ends up byte-identical.
    var replica = try Index.build(alloc, .{ .dims = 64, .metric = .cosine, .quantizer = .rabitq, .rabitq_bits = 4, .max_degree = 16 }, fx.data[0 .. 2000 * 64]);
    defer replica.deinit();
    for (2000..2400) |i| {
        var delta = try four_bit.planInsert(alloc, src.source(), fx.data[i * 64 ..][0..64]);
        defer delta.deinit(alloc);
        const wire = try delta.encode(alloc);
        defer alloc.free(wire);
        var decoded = try Delta.decode(alloc, wire);
        defer decoded.deinit(alloc);
        try four_bit.applyDelta(delta);
        try replica.applyDelta(decoded);
    }
    try testing.expectEqual(@as(u64, 0), src.recomputed);
    const a_bytes = try four_bit.serialize(alloc);
    defer alloc.free(a_bytes);
    const b_bytes = try replica.serialize(alloc);
    defer alloc.free(b_bytes);
    try testing.expectEqualSlices(u8, a_bytes, b_bytes);
    var copy = try Index.deserialize(alloc, a_bytes);
    defer copy.deinit();
    try testing.expectEqual(@as(u8, 4), copy.config.rabitq_bits);

    const opts = SearchOptions{ .k = 10, .ef = 128, .rerank = .bounds };
    const r1 = try recallAt(alloc, &one_bit, &fx, src.source(), opts, 20, 2000);
    const r4 = try recallAt(alloc, &copy, &fx, src.source(), opts, 20, 2400);
    testing.expect(r4.recomputed < r1.recomputed and r4.recall >= r1.recall - 0.03) catch |err| {
        std.debug.print("1-bit recall={d:.3} rec={d:.1} | 4-bit recall={d:.3} rec={d:.1}\n", .{ r1.recall, r1.recomputed, r4.recall, r4.recomputed });
        return err;
    };
}

test "leann: replicas applying the leader's deltas stay byte-identical" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 900, 1, 32, 12, 43);
    defer fx.deinit(alloc);
    for ([_]Quantizer{ .pq, .rabitq }) |quantizer| {
        var leader = try Index.build(alloc, .{ .dims = 32, .metric = .cosine, .quantizer = quantizer, .max_degree = 12 }, fx.data[0 .. 500 * 32]);
        defer leader.deinit();
        const snapshot = try leader.serialize(alloc);
        defer alloc.free(snapshot);
        var follower_a = try Index.deserialize(alloc, snapshot);
        defer follower_a.deinit();
        var follower_b = try Index.deserialize(alloc, snapshot);
        defer follower_b.deinit();

        // Node id -> vector, so recomputation reads the right rows.
        var node_vectors = std.ArrayListUnmanaged(f32).empty;
        defer node_vectors.deinit(alloc);
        try node_vectors.appendSlice(alloc, fx.data[0 .. 500 * 32]);
        var last_insert: u32 = 0;
        for (500..900) |i| {
            var src = SliceEmbeddingSource{ .vectors = node_vectors.items, .dims = 32 };
            var delta = if (i % 7 == 0)
                try leader.planDelete(@intCast(i / 3))
            else
                try leader.planInsert(alloc, src.source(), fx.data[i * 32 ..][0..32]);
            defer delta.deinit(alloc);
            if (delta.kind == .insert) {
                last_insert = delta.id;
                try node_vectors.appendSlice(alloc, fx.data[i * 32 ..][0..32]);
            }
            // Replicate through the wire encoding, as a log entry would.
            const wire = try delta.encode(alloc);
            defer alloc.free(wire);
            for ([_]*Index{ &leader, &follower_a, &follower_b }) |replica| {
                var copy = try Delta.decode(alloc, wire);
                defer copy.deinit(alloc);
                try replica.applyDelta(copy);
            }
        }
        const a = try leader.serialize(alloc);
        defer alloc.free(a);
        const b = try follower_a.serialize(alloc);
        defer alloc.free(b);
        const c = try follower_b.serialize(alloc);
        defer alloc.free(c);
        try testing.expectEqualSlices(u8, a, b);
        try testing.expectEqualSlices(u8, a, c);
        try testing.expectEqual(@as(u64, 400), leader.version);

        // The replicated graph still answers queries: the last inserted
        // vector (i = 899) finds its own node.
        var src = SliceEmbeddingSource{ .vectors = node_vectors.items, .dims = 32 };
        var resp = try follower_b.search(alloc, src.source(), fx.data[899 * 32 ..][0..32], .{ .k = 1, .ef = 256 });
        defer resp.deinit(alloc);
        try testing.expectEqual(last_insert, resp.results[0].id);
    }
}

test "leann: stale and malformed deltas are rejected without changes" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 400, 1, 16, 6, 47);
    defer fx.deinit(alloc);
    var index = try Index.build(alloc, .{ .dims = 16, .quantizer = .rabitq, .max_degree = 8 }, fx.data[0 .. 300 * 16]);
    defer index.deinit();
    var src = SliceEmbeddingSource{ .vectors = fx.data, .dims = 16 };

    var first = try index.planInsert(alloc, src.source(), fx.data[300 * 16 ..][0..16]);
    defer first.deinit(alloc);
    var stale = try index.planInsert(alloc, src.source(), fx.data[301 * 16 ..][0..16]);
    defer stale.deinit(alloc);
    try index.applyDelta(first);

    const before = try index.serialize(alloc);
    defer alloc.free(before);
    try testing.expectError(error.DeltaVersionMismatch, index.applyDelta(stale));
    try testing.expectError(error.DeltaVersionMismatch, index.applyDelta(first));

    var fresh = try index.planInsert(alloc, src.source(), fx.data[301 * 16 ..][0..16]);
    defer fresh.deinit(alloc);
    const wire = try fresh.encode(alloc);
    defer alloc.free(wire);
    // Corrupt one edit slot, one forward id, and the code length.
    {
        var bad = try Delta.decode(alloc, wire);
        defer bad.deinit(alloc);
        if (bad.edits.len > 0) {
            bad.edits[0].slot = 9999;
            try testing.expectError(error.InvalidDelta, index.applyDelta(bad));
        }
    }
    {
        var bad = try Delta.decode(alloc, wire);
        defer bad.deinit(alloc);
        bad.forward[0] = 1_000_000;
        try testing.expectError(error.InvalidDelta, index.applyDelta(bad));
    }
    {
        var bad = try Delta.decode(alloc, wire);
        defer bad.deinit(alloc);
        bad.id += 1;
        try testing.expectError(error.InvalidDelta, index.applyDelta(bad));
    }
    try testing.expectError(error.InvalidDelta, Delta.decode(alloc, wire[0 .. wire.len - 3]));
    try testing.expectError(error.UnknownNode, index.planDelete(5000));

    const after = try index.serialize(alloc);
    defer alloc.free(after);
    try testing.expectEqualSlices(u8, before, after);

    var ok = try Delta.decode(alloc, wire);
    defer ok.deinit(alloc);
    try index.applyDelta(ok);
    try testing.expectEqual(@as(u64, 2), index.version);
}

test "leann: a planned batch reverts exactly, then applies identically" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 600, 1, 32, 8, 53);
    defer fx.deinit(alloc);
    for ([_]Quantizer{ .pq, .rabitq }) |quantizer| {
        var leader = try Index.build(alloc, .{ .dims = 32, .metric = .cosine, .quantizer = quantizer, .max_degree = 12 }, fx.data[0 .. 400 * 32]);
        defer leader.deinit();
        const committed = try leader.serialize(alloc);
        defer alloc.free(committed);
        var follower = try Index.deserialize(alloc, committed);
        defer follower.deinit();

        var node_vectors = std.ArrayListUnmanaged(f32).empty;
        defer node_vectors.deinit(alloc);
        try node_vectors.appendSlice(alloc, fx.data[0 .. 400 * 32]);
        var deltas = std.ArrayListUnmanaged(Delta).empty;
        defer {
            for (deltas.items) |*d| d.deinit(alloc);
            deltas.deinit(alloc);
        }
        var undos = std.ArrayListUnmanaged(Index.Undo).empty;
        defer undos.deinit(alloc);

        // Plan a batch of 200 writes, each seeing the previous ones.
        for (400..600) |i| {
            var src = SliceEmbeddingSource{ .vectors = node_vectors.items, .dims = 32 };
            var delta = if (i % 9 == 0) try leader.planDelete(@intCast(i - 300)) else try leader.planInsert(alloc, src.source(), fx.data[i * 32 ..][0..32]);
            errdefer delta.deinit(alloc);
            const undo = try leader.applyDeltaUndoable(delta);
            if (delta.kind == .insert) try node_vectors.appendSlice(alloc, fx.data[i * 32 ..][0..32]);
            try deltas.append(alloc, delta);
            try undos.append(alloc, undo);
        }
        // Revert the whole batch: the leader is back at its committed state.
        var i = deltas.items.len;
        while (i > 0) {
            i -= 1;
            leader.revertDelta(deltas.items[i], undos.items[i]);
        }
        const reverted = try leader.serialize(alloc);
        defer alloc.free(reverted);
        try testing.expectEqualSlices(u8, committed, reverted);

        // "Commit": both replicas apply the batch.
        for (deltas.items) |d| {
            try leader.applyDelta(d);
            try follower.applyDelta(d);
        }
        const a = try leader.serialize(alloc);
        defer alloc.free(a);
        const b = try follower.serialize(alloc);
        defer alloc.free(b);
        try testing.expectEqualSlices(u8, a, b);
    }
}

test "leann: prepared scoring breaks ties by the source public identity" {
    const alloc = std.testing.allocator;
    var plan = PreparedSearch{ .candidates = try alloc.alloc(PreparedCandidate, 3), .metric = .l2_squared, .dims = 1, .has_bounds = false };
    defer plan.deinit(alloc);
    for (plan.candidates, 0..) |*candidate, id| candidate.* = .{ .id = @intCast(id), .lower = 0, .est = 0 };
    const Source = struct {
        fn recompute(_: *anyopaque, _: []const u32, out: []f32) !void {
            @memset(out, 0);
        }
        fn order(_: *anyopaque, id: u32) u64 {
            return 3 - id;
        }
    };
    var context: u8 = 0;
    var result = try plan.score(alloc, .{ .ctx = &context, .recompute_fn = Source.recompute, .result_order = Source.order }, &.{0}, .{ .k = 1, .ef = 3 });
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 2), result.results[0].id);
}

test "leann: exact buffer scoring is independent of the graph shortlist" {
    const alloc = std.testing.allocator;
    var plan = PreparedSearch{ .candidates = try alloc.alloc(PreparedCandidate, 131), .metric = .l2_squared, .dims = 1, .has_bounds = false };
    defer plan.deinit(alloc);
    for (plan.candidates, 0..) |*candidate, id| candidate.* = .{ .id = @intCast(id), .lower = 0, .est = 0, .exact = id >= 3 };
    const Source = struct {
        scored: usize = 0,
        largest_batch: usize = 0,
        fn recompute(raw: *anyopaque, ids: []const u32, out: []f32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.scored += ids.len;
            self.largest_batch = @max(self.largest_batch, ids.len);
            for (ids, out) |id, *value| value.* = @floatFromInt(130 - id);
        }
    };
    var source = Source{};
    var result = try plan.score(alloc, .{ .ctx = &source, .recompute_fn = Source.recompute }, &.{0}, .{ .k = 2, .ef = 2, .batch_size = 7 });
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 130), result.results[0].id);
    try std.testing.expectEqual(@as(u32, 129), result.results[1].id);
    try std.testing.expectEqual(@as(usize, 130), source.scored);
    try std.testing.expect(source.largest_batch <= 7);
}

test "leann: prepared scoring validates dimensions and consumes zero-k and empty plans without source work" {
    const alloc = std.testing.allocator;
    const Source = struct {
        fn recompute(_: *anyopaque, _: []const u32, _: []f32) !void {
            return error.UnexpectedSourceWork;
        }
    };
    var context: u8 = 0;
    const source = EmbeddingSource{ .ctx = &context, .recompute_fn = Source.recompute };
    var plan = PreparedSearch{ .candidates = try alloc.alloc(PreparedCandidate, 2), .metric = .l2_squared, .dims = 2, .has_bounds = true };
    defer plan.deinit(alloc);
    plan.candidates[0] = .{ .id = 0, .lower = 0, .est = 0 };
    plan.candidates[1] = .{ .id = 1, .lower = 0, .est = 0, .exact = true };
    for ([_][]const f32{ &.{}, &.{0}, &.{ 0, 0, 0 } }) |query| {
        try testing.expectError(error.DimensionMismatch, plan.score(std.testing.failing_allocator, source, query, .{ .k = 1 }));
        try testing.expectError(error.DimensionMismatch, plan.score(std.testing.failing_allocator, source, query, .{ .k = 0 }));
        try testing.expectEqual(@as(usize, 2), plan.candidates.len);
    }
    var zero = try plan.score(alloc, source, &.{ 0, 0 }, .{ .k = 0 });
    defer zero.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), zero.results.len);
    try testing.expectEqual(@as(usize, 0), plan.candidates.len);
    try testing.expectEqual(@as(u32, 0), zero.stats.recomputed);
    var empty = try plan.score(std.testing.failing_allocator, source, &.{ 0, 0 }, .{ .k = 3 });
    defer empty.deinit(std.testing.failing_allocator);
    try testing.expectEqual(@as(usize, 0), empty.results.len);
    try testing.expect(empty.stats.matches.complete);
}

test "leann: estimate fallback preserves distance predicates and finite scores" {
    const Gate = struct {
        remaining: usize = 1,
        fn open(raw: *const anyopaque) !bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.remaining == 0) return false;
            self.remaining -= 1;
            return true;
        }
        fn recompute(_: *anyopaque, ids: []const u32, out: []f32) !void {
            for (ids, out) |id, *value| value.* = @floatFromInt(id);
        }
    };
    const alloc = testing.allocator;
    for ([_]bool{ false, true }) |bounds| {
        const estimates = [_]f32{ 0, 1, 2, 3, 4, std.math.nan(f32), std.math.inf(f32), -1, 5 };
        const candidates = try alloc.alloc(PreparedCandidate, estimates.len);
        for (candidates, estimates, 0..) |*candidate, estimate, id| candidate.* = .{ .id = @intCast(id), .lower = @as(f32, @floatFromInt(id)) - 1000, .est = estimate };
        var plan = PreparedSearch{ .candidates = candidates, .metric = .l2_squared, .dims = 1, .has_bounds = bounds };
        defer plan.deinit(alloc);
        var gate = Gate{};
        var response = try plan.score(alloc, .{ .ctx = &gate, .recompute_fn = Gate.recompute }, &.{0}, .{ .k = 8, .ef = 8, .batch_size = 2, .distance_over = 1, .distance_under = 4, .gate = .{ .ctx = &gate, .check_fn = Gate.open } });
        defer response.deinit(alloc);
        try testing.expect(response.stats.budget_exhausted);
        try testing.expect(response.results.len > 0);
        for (response.results) |result| {
            try testing.expect(std.math.isFinite(result.distance));
            try testing.expect(result.distance > 1 and result.distance < 4);
        }
    }
}

test "leann: exact descent gates every source batch and falls back on budget closure" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 256, 1, 8, 8, 43);
    defer fx.deinit(alloc);
    const Gate = struct {
        remaining: usize,
        cancel: bool,
        fn open(raw: *const anyopaque) !bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.remaining == 0) {
                if (self.cancel) return error.Cancelled;
                return false;
            }
            self.remaining -= 1;
            return true;
        }
    };
    for ([_]Quantizer{ .rabitq, .pq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = 8, .quantizer = quantizer, .max_degree = 8 }, fx.data);
        defer index.deinit();
        try testing.expect(index.max_level > 0);
        for ([_]usize{ 0, 1 }) |allowed| {
            for ([_]bool{ false, true }) |cancel| {
                var source = SliceEmbeddingSource{ .vectors = fx.data, .dims = 8 };
                var gate = Gate{ .remaining = allowed, .cancel = cancel };
                const options = SearchOptions{ .k = 4, .exact_descent = true, .gate = .{ .ctx = &gate, .check_fn = Gate.open } };
                if (cancel) {
                    try testing.expectError(error.Cancelled, index.search(alloc, source.source(), fx.query(0), options));
                } else {
                    var response = try index.search(alloc, source.source(), fx.query(0), options);
                    defer response.deinit(alloc);
                    try testing.expect(response.stats.budget_exhausted);
                    if (quantizer == .rabitq) try testing.expectEqual(@as(usize, 4), response.results.len);
                }
                try testing.expectEqual(@as(u64, @intCast(allowed)), source.recomputed);
            }
        }
    }
}

test "leann: filtered source modes validate before pruning and score current copies" {
    const alloc = testing.allocator;
    var fx = try Fixture.init(alloc, 256, 1, 16, 12, 43);
    defer fx.deinit(alloc);
    for ([_]Quantizer{ .rabitq, .pq }) |quantizer| {
        var index = try Index.build(alloc, .{ .dims = 16, .max_degree = 12, .quantizer = quantizer, .store_upper = true }, fx.data);
        defer index.deinit();
        var upper = index.upper_vectors.keyIterator();
        const upper_id = upper.next().?.*;
        var lower_id: u32 = 0;
        while (index.upper_vectors.contains(lower_id)) lower_id += 1;
        const Source = struct {
            id: u32,
            vector: []const f32,
            valid: bool,
            retained: bool,
            validations: usize = 0,
            loads: usize = 0,
            fn current(raw: *anyopaque, _: u32) bool {
                const self: *@This() = @ptrCast(@alignCast(raw));
                return self.retained or self.valid;
            }
            fn allows(raw: *const anyopaque, id: u32) !bool {
                const self: *const @This() = @ptrCast(@alignCast(raw));
                return id == self.id;
            }
            fn validate(raw: *anyopaque, id: u32) !bool {
                const self: *@This() = @ptrCast(@alignCast(raw));
                try testing.expectEqual(self.id, id);
                self.validations += 1;
                return self.valid;
            }
            fn recompute(raw: *anyopaque, ids: []const u32, out: []f32) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                for (ids, 0..) |id, i| {
                    try testing.expectEqual(self.id, id);
                    self.loads += 1;
                    @memcpy(out[i * 16 ..][0..16], self.vector);
                }
            }
        };
        const query: [16]f32 = @splat(0);
        const missing: [16]f32 = @splat(std.math.nan(f32));
        for ([_]u32{ upper_id, lower_id }) |id| {
            const original = fx.data[@as(usize, id) * 16 ..][0..16];
            const original_distance = distance(index.config.metric, &query, original);
            try testing.expect(original_distance > 0);
            for (0..3) |route| { // graph, direct with bounds, direct without bounds
                for (0..5) |scenario| { // valid, missing, changed, quantized, no validator
                    var source = Source{ .id = id, .vector = switch (scenario) {
                        0 => original,
                        1 => &missing,
                        else => &query,
                    }, .valid = scenario == 0 or scenario == 3, .retained = id == upper_id };
                    const options = SearchOptions{ .k = 1, .ef = 256, .verify_source = true, .score_quantized_source = scenario == 3 };
                    var response = try index.searchFiltered(alloc, .{ .ctx = &source, .recompute_fn = Source.recompute, .bounds_current = Source.current, .validate_retained_fn = if (scenario == 4) null else Source.validate }, &query, options, .{ .ctx = &source, .allows = Source.allows, .eligible_count = 1, .direct_verify_bounds = route == 1, .distance_under = if (scenario >= 2) original_distance / 2 else null }, if (route == 0) null else &.{id});
                    defer response.deinit(alloc);
                    try testing.expectEqual(@as(usize, if (scenario == 1) 0 else 1), response.results.len);
                    const reused = id == upper_id and scenario == 0;
                    try testing.expectEqual(@as(usize, if (reused) 0 else 1), source.loads);
                    try testing.expectEqual(@as(usize, if (id == upper_id and scenario != 3 and scenario != 4) 1 else 0), source.validations);
                    if (scenario != 1) {
                        try testing.expectEqual(id, response.results[0].id);
                        try testing.expectApproxEqAbs(if (scenario == 0) original_distance else 0, response.results[0].distance, 0.0001);
                    }
                }
            }
        }
    }
}
