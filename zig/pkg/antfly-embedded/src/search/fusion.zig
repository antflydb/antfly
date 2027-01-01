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

//! Result fusion for hybrid search across multiple index types.
//!
//! Matches Go antfly's remoteindex.go fusion implementation:
//!   - RRF (Reciprocal Rank Fusion): score = Σ weight * 1/(k + rank)
//!   - RSF (Relative Score Fusion): window-based min/max normalization + weighted sum
//!   - Pruner: 5 strategies (multi-index, min absolute, min ratio, std-dev, gap detection)

const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const Allocator = std.mem.Allocator;

/// The key used by fusion weights, _index_scores and per-index profiles.
pub fn weightName(name: []const u8) []const u8 {
    if (std.mem.eql(u8, name, "$full_text_results")) return "full_text";
    if (std.mem.startsWith(u8, name, "$full_text_results.")) return name["$full_text_results.".len..];
    if (std.mem.startsWith(u8, name, "$aknn_results.")) return name["$aknn_results.".len..];
    return name;
}

// ============================================================================
// Types
// ============================================================================

pub const FusionStrategy = enum { rrf, rsf };

pub const FusionConfig = struct {
    strategy: FusionStrategy = .rrf,
    rank_constant: f64 = 60.0,
    window_size: u32 = 0, // 0 = use result set size
    weights: []const NamedWeight = &.{},
};

pub const NamedWeight = struct {
    name: []const u8,
    weight: f64,
};

pub const RankedHit = struct {
    doc_id: []const u8,
    score: f64,
};

pub const RankedResult = struct {
    index_name: []const u8,
    hits: []const RankedHit,
};

pub const IndexScore = struct {
    index_name: []const u8,
    score: f64,
    // Zero means no local fusion provenance (e.g. a raw shard score).
    rank: u32 = 0,
    contribution: f64 = 0,
};

pub const FusionHit = struct {
    doc_id: []const u8,
    score: f64,
    index_scores: []IndexScore,
    index_count: u32, // number of indexes this hit appeared in
};

// ============================================================================
// Fusion
// ============================================================================

/// Fuse multiple ranked result sets into a single scored list.
/// Caller owns the returned slice and all nested allocations (use freeHits).
pub fn fuse(alloc: Allocator, results: []const RankedResult, config: FusionConfig) ![]FusionHit {
    return switch (config.strategy) {
        .rrf => rrfFuse(alloc, results, config),
        .rsf => rsfFuse(alloc, results, config),
    };
}

/// Free fusion hits returned by fuse().
pub fn freeHits(alloc: Allocator, hits: []FusionHit) void {
    for (hits) |h| {
        alloc.free(h.doc_id);
        for (h.index_scores) |is| {
            alloc.free(is.index_name);
        }
        alloc.free(h.index_scores);
    }
    alloc.free(hits);
}

fn getWeight(config: FusionConfig, index_name: []const u8) f64 {
    for (config.weights) |w| {
        if (std.mem.eql(u8, w.name, index_name)) return w.weight;
    }
    return 1.0;
}

// ============================================================================
// RRF: Reciprocal Rank Fusion
// ============================================================================

fn rrfFuse(alloc: Allocator, results: []const RankedResult, config: FusionConfig) ![]FusionHit {
    const k = config.rank_constant;

    // Accumulate scores by doc_id
    var score_map = std.StringHashMapUnmanaged(AccumEntry).empty;
    defer {
        var it = score_map.iterator();
        while (it.next()) |entry| {
            for (entry.value_ptr.index_scores.items) |is| alloc.free(is.index_name);
            entry.value_ptr.index_scores.deinit(alloc);
        }
        score_map.deinit(alloc);
    }

    for (results) |result| {
        const w = getWeight(config, result.index_name);
        for (result.hits, 0..) |hit, rank| {
            const rrf_score = w * (1.0 / (k + @as(f64, @floatFromInt(rank)) + 1.0));

            const gop = try score_map.getOrPut(alloc, hit.doc_id);
            if (!gop.found_existing) {
                gop.value_ptr.* = .{
                    .score = 0.0,
                    .index_scores = std.ArrayListUnmanaged(IndexScore).empty,
                    .index_count = 0,
                };
                // Most candidates occur on only one list. Allocate one
                // score, then grow only for additional votes.
                try gop.value_ptr.index_scores.ensureTotalCapacityPrecise(alloc, 1);
            }
            gop.value_ptr.score += rrf_score;
            gop.value_ptr.index_count += 1;
            const index_name = try alloc.dupe(u8, result.index_name);
            errdefer alloc.free(index_name);
            try gop.value_ptr.index_scores.append(alloc, .{
                .index_name = index_name,
                .score = hit.score,
                .rank = @intCast(rank + 1),
                .contribution = rrf_score,
            });
        }
    }

    return buildSortedHits(alloc, &score_map);
}

// ============================================================================
// RSF: Relative Score Fusion
// ============================================================================

fn rsfFuse(alloc: Allocator, results: []const RankedResult, config: FusionConfig) ![]FusionHit {
    var score_map = std.StringHashMapUnmanaged(AccumEntry).empty;
    defer {
        var it = score_map.iterator();
        while (it.next()) |entry| {
            for (entry.value_ptr.index_scores.items) |is| alloc.free(is.index_name);
            entry.value_ptr.index_scores.deinit(alloc);
        }
        score_map.deinit(alloc);
    }

    for (results) |result| {
        if (result.hits.len == 0) continue;

        const w = getWeight(config, result.index_name);
        const window: usize = if (config.window_size > 0)
            @min(config.window_size, result.hits.len)
        else
            result.hits.len;

        // Find min/max within window
        var min_score = result.hits[0].score;
        var max_score = result.hits[0].score;
        for (result.hits[1..@min(window, result.hits.len)]) |h| {
            if (h.score < min_score) min_score = h.score;
            if (h.score > max_score) max_score = h.score;
        }

        const score_range = max_score - min_score;

        for (result.hits, 0..) |hit, rank| {
            const normalized = if (score_range > 0)
                (hit.score - min_score) / score_range
            else
                1.0; // all same score

            const rsf_score = w * normalized;

            const gop = try score_map.getOrPut(alloc, hit.doc_id);
            if (!gop.found_existing) {
                gop.value_ptr.* = .{
                    .score = 0.0,
                    .index_scores = std.ArrayListUnmanaged(IndexScore).empty,
                    .index_count = 0,
                };
                // Most candidates occur on only one list. Allocate one
                // score, then grow only for additional votes.
                try gop.value_ptr.index_scores.ensureTotalCapacityPrecise(alloc, 1);
            }
            gop.value_ptr.score += rsf_score;
            gop.value_ptr.index_count += 1;
            const index_name = try alloc.dupe(u8, result.index_name);
            errdefer alloc.free(index_name);
            try gop.value_ptr.index_scores.append(alloc, .{
                .index_name = index_name,
                .score = hit.score,
                .rank = @intCast(rank + 1),
                .contribution = rsf_score,
            });
        }
    }

    return buildSortedHits(alloc, &score_map);
}

// ============================================================================
// Shared helpers
// ============================================================================

const AccumEntry = struct {
    score: f64,
    index_scores: std.ArrayListUnmanaged(IndexScore),
    index_count: u32,
};

fn buildSortedHits(alloc: Allocator, score_map: *std.StringHashMapUnmanaged(AccumEntry)) ![]FusionHit {
    const count = score_map.count();
    if (count == 0) return try alloc.alloc(FusionHit, 0);

    var hits = try alloc.alloc(FusionHit, count);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |*hit| {
            alloc.free(hit.doc_id);
            for (hit.index_scores) |is| alloc.free(is.index_name);
            alloc.free(hit.index_scores);
        }
        alloc.free(hits);
    }

    var i: usize = 0;
    var it = score_map.iterator();
    while (it.next()) |entry| {
        // Map keys borrow the input for the duration of fuse(). Transfer
        // the score buffer, including owned names, to exactly one hit.
        const id = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(id);
        hits[i] = .{
            .doc_id = id,
            .score = entry.value_ptr.score,
            .index_scores = try entry.value_ptr.index_scores.toOwnedSlice(alloc),
            .index_count = entry.value_ptr.index_count,
        };
        i += 1;
        initialized += 1;
    }

    // Descending by score; ties by id, so every node orders them alike
    // (the map's iteration order is not stable across shards or runs).
    stable_sort.sort(FusionHit, hits, {}, struct {
        fn cmp(_: void, a: FusionHit, b: FusionHit) bool {
            if (a.score != b.score) return a.score > b.score;
            return std.mem.lessThan(u8, a.doc_id, b.doc_id);
        }
    }.cmp);

    return hits;
}

// ============================================================================
// Pruner
// ============================================================================

pub const Pruner = struct {
    require_multi_index: bool = false,
    min_absolute_score: f64 = 0.0,
    min_score_ratio: f64 = 0.0,
    std_dev_threshold: f64 = 0.0, // 0 = disabled
    max_score_gap_percent: f64 = 0.0, // 0 = disabled

    /// Prune hits in-place. Returns the pruned slice (subset of input).
    /// Does NOT free removed hits — caller is responsible for the original allocation.
    pub fn prune(self: Pruner, hits: []FusionHit) []FusionHit {
        return self.pruneWith(hits, FusionHitPrunerAdapter);
    }

    /// Apply the same stable pruning policy to another score-bearing hit type.
    /// The adapter must expose `score(hit) f64` and `indexCount(hit) usize`.
    /// Keeping the policy generic lets the query coordinator prune provider-
    /// reranked SearchHits without copying them back into fusion-only values.
    pub fn pruneWith(self: Pruner, hits: anytype, comptime Adapter: type) @TypeOf(hits) {
        const Hit = std.meta.Elem(@TypeOf(hits));
        var result = hits;

        // 1. Require multi-index
        if (self.require_multi_index) {
            var write: usize = 0;
            for (result, 0..) |h, read_idx| {
                if (Adapter.indexCount(h) >= 2) {
                    if (write != read_idx) std.mem.swap(Hit, &result[write], &result[read_idx]);
                    write += 1;
                }
            }
            result = result[0..write];
        }

        if (result.len == 0) return result;

        // 2. Min absolute score
        if (self.min_absolute_score > 0) {
            var write: usize = 0;
            for (result, 0..) |h, read_idx| {
                if (Adapter.score(h) >= self.min_absolute_score) {
                    if (write != read_idx) std.mem.swap(Hit, &result[write], &result[read_idx]);
                    write += 1;
                }
            }
            result = result[0..write];
        }

        if (result.len == 0) return result;

        // 3. Min score ratio
        if (self.min_score_ratio > 0) {
            const max_score = Adapter.score(result[0]); // already sorted desc
            const threshold = max_score * self.min_score_ratio;
            var write: usize = 0;
            for (result, 0..) |h, read_idx| {
                if (Adapter.score(h) >= threshold) {
                    if (write != read_idx) std.mem.swap(Hit, &result[write], &result[read_idx]);
                    write += 1;
                }
            }
            result = result[0..write];
        }

        if (result.len == 0) return result;

        // 4. Std-dev threshold (requires 3+ hits)
        if (self.std_dev_threshold > 0 and result.len >= 3) {
            var sum: f64 = 0;
            for (result) |h| sum += Adapter.score(h);
            const mean = sum / @as(f64, @floatFromInt(result.len));

            var var_sum: f64 = 0;
            for (result) |h| {
                const diff = Adapter.score(h) - mean;
                var_sum += diff * diff;
            }
            const std_dev = @sqrt(var_sum / @as(f64, @floatFromInt(result.len)));
            const cutoff = mean - self.std_dev_threshold * std_dev;

            var write: usize = 0;
            for (result, 0..) |h, read_idx| {
                if (Adapter.score(h) >= cutoff) {
                    if (write != read_idx) std.mem.swap(Hit, &result[write], &result[read_idx]);
                    write += 1;
                }
            }
            result = result[0..write];
        }

        if (result.len == 0) return result;

        // 5. Max score gap percent (elbow detection)
        if (self.max_score_gap_percent > 0 and result.len >= 2) {
            var keep: usize = 1; // always keep first
            for (1..result.len) |j| {
                const prev = Adapter.score(result[j - 1]);
                const curr = Adapter.score(result[j]);
                if (prev > 0) {
                    const drop_pct = (prev - curr) / prev * 100.0;
                    if (drop_pct > self.max_score_gap_percent) break;
                }
                keep += 1;
            }
            result = result[0..keep];
        }

        return result;
    }
};

const FusionHitPrunerAdapter = struct {
    fn score(hit: FusionHit) f64 {
        return hit.score;
    }

    fn indexCount(hit: FusionHit) usize {
        return hit.index_count;
    }
};

// ============================================================================
// Tests
// ============================================================================

test "rrf basic fusion" {
    const alloc = std.testing.allocator;

    const text_hits: []const RankedHit = &.{
        .{ .doc_id = "doc1", .score = 10.0 },
        .{ .doc_id = "doc2", .score = 8.0 },
        .{ .doc_id = "doc3", .score = 5.0 },
    };
    const vec_hits: []const RankedHit = &.{
        .{ .doc_id = "doc2", .score = 0.95 },
        .{ .doc_id = "doc3", .score = 0.90 },
        .{ .doc_id = "doc4", .score = 0.85 },
    };

    const results: []const RankedResult = &.{
        .{ .index_name = "full_text", .hits = text_hits },
        .{ .index_name = "embedding", .hits = vec_hits },
    };

    const hits = try fuse(alloc, results, .{ .strategy = .rrf, .rank_constant = 60.0 });
    defer freeHits(alloc, hits);

    // doc2 appears in both — should have highest score
    try std.testing.expect(hits.len >= 4);
    try std.testing.expectEqualStrings("doc2", hits[0].doc_id);
    try std.testing.expect(hits[0].score > hits[1].score);
}

test "rsf normalization" {
    const alloc = std.testing.allocator;

    const text_hits: []const RankedHit = &.{
        .{ .doc_id = "doc1", .score = 100.0 },
        .{ .doc_id = "doc2", .score = 50.0 },
    };
    const vec_hits: []const RankedHit = &.{
        .{ .doc_id = "doc2", .score = 0.9 },
        .{ .doc_id = "doc1", .score = 0.1 },
    };

    const results: []const RankedResult = &.{
        .{ .index_name = "full_text", .hits = text_hits },
        .{ .index_name = "embedding", .hits = vec_hits },
    };

    const hits = try fuse(alloc, results, .{ .strategy = .rsf });
    defer freeHits(alloc, hits);

    // Both appear in both indexes, scores should be normalized
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    // doc1: text=1.0 (max), vec=0.0 (min) → 1.0
    // doc2: text=0.0 (min), vec=1.0 (max) → 1.0
    // Both should have similar scores
    try std.testing.expect(hits[0].score > 0.5);
    try std.testing.expect(hits[1].score > 0.5);
}

test "weighted fusion" {
    const alloc = std.testing.allocator;

    const text_hits: []const RankedHit = &.{
        .{ .doc_id = "doc1", .score = 10.0 },
    };
    const vec_hits: []const RankedHit = &.{
        .{ .doc_id = "doc2", .score = 0.9 },
    };

    const results: []const RankedResult = &.{
        .{ .index_name = "full_text", .hits = text_hits },
        .{ .index_name = "embedding", .hits = vec_hits },
    };

    const weights: []const NamedWeight = &.{
        .{ .name = "full_text", .weight = 2.0 },
        .{ .name = "embedding", .weight = 0.5 },
    };

    const hits = try fuse(alloc, results, .{
        .strategy = .rrf,
        .rank_constant = 60.0,
        .weights = weights,
    });
    defer freeHits(alloc, hits);

    try std.testing.expectEqual(@as(usize, 2), hits.len);
    // doc1 has weight 2.0 → should score higher
    try std.testing.expectEqualStrings("doc1", hits[0].doc_id);
}

test "pruner min_score_ratio" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(FusionHit, 3);
    defer alloc.free(hits);

    const empty_scores: []IndexScore = &.{};
    hits[0] = .{ .doc_id = "a", .score = 1.0, .index_scores = empty_scores, .index_count = 1 };
    hits[1] = .{ .doc_id = "b", .score = 0.6, .index_scores = empty_scores, .index_count = 1 };
    hits[2] = .{ .doc_id = "c", .score = 0.2, .index_scores = empty_scores, .index_count = 1 };

    const pruner = Pruner{ .min_score_ratio = 0.5 };
    const pruned = pruner.prune(hits);

    // Only a (1.0) and b (0.6 >= 0.5) should remain
    try std.testing.expectEqual(@as(usize, 2), pruned.len);
}

test "pruner std_dev_threshold" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(FusionHit, 4);
    defer alloc.free(hits);

    const empty_scores: []IndexScore = &.{};
    hits[0] = .{ .doc_id = "a", .score = 10.0, .index_scores = empty_scores, .index_count = 1 };
    hits[1] = .{ .doc_id = "b", .score = 9.0, .index_scores = empty_scores, .index_count = 1 };
    hits[2] = .{ .doc_id = "c", .score = 8.5, .index_scores = empty_scores, .index_count = 1 };
    hits[3] = .{ .doc_id = "d", .score = 1.0, .index_scores = empty_scores, .index_count = 1 }; // outlier

    const pruner = Pruner{ .std_dev_threshold = 1.0 };
    const pruned = pruner.prune(hits);

    // d is a significant outlier — should be pruned
    try std.testing.expect(pruned.len < 4);
    try std.testing.expect(pruned.len >= 2);
}

test "pruner max_score_gap_percent" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(FusionHit, 4);
    defer alloc.free(hits);

    const empty_scores: []IndexScore = &.{};
    hits[0] = .{ .doc_id = "a", .score = 1.0, .index_scores = empty_scores, .index_count = 1 };
    hits[1] = .{ .doc_id = "b", .score = 0.95, .index_scores = empty_scores, .index_count = 1 };
    hits[2] = .{ .doc_id = "c", .score = 0.3, .index_scores = empty_scores, .index_count = 1 }; // big gap
    hits[3] = .{ .doc_id = "d", .score = 0.25, .index_scores = empty_scores, .index_count = 1 };

    const pruner = Pruner{ .max_score_gap_percent = 50.0 };
    const pruned = pruner.prune(hits);

    // Gap from 0.95 to 0.3 is ~68% — should stop at c
    try std.testing.expectEqual(@as(usize, 2), pruned.len);
}

test "pruner require_multi_index" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(FusionHit, 3);
    defer alloc.free(hits);

    const empty_scores: []IndexScore = &.{};
    hits[0] = .{ .doc_id = "a", .score = 1.0, .index_scores = empty_scores, .index_count = 2 };
    hits[1] = .{ .doc_id = "b", .score = 0.8, .index_scores = empty_scores, .index_count = 1 };
    hits[2] = .{ .doc_id = "c", .score = 0.6, .index_scores = empty_scores, .index_count = 3 };

    const pruner = Pruner{ .require_multi_index = true };
    const pruned = pruner.prune(hits);

    // Only a (2 indexes) and c (3 indexes) should remain
    try std.testing.expectEqual(@as(usize, 2), pruned.len);
}

test "fusion empty results" {
    const alloc = std.testing.allocator;

    const results: []const RankedResult = &.{};
    const hits = try fuse(alloc, results, .{});
    defer freeHits(alloc, hits);

    try std.testing.expectEqual(@as(usize, 0), hits.len);
}

test "fusion transfers ranks and weighted contributions across allocation failures" {
    const Fixture = struct {
        fn run(alloc: Allocator, strategy: FusionStrategy) !void {
            const results = [_]RankedResult{
                .{ .index_name = "body", .hits = &.{ .{ .doc_id = "a", .score = 1 }, .{ .doc_id = "b", .score = 0.5 } } },
                .{ .index_name = "frames", .hits = &.{.{ .doc_id = "b", .score = 0.9 }} },
            };
            const hits = try fuse(alloc, &results, .{ .strategy = strategy, .rank_constant = 2, .weights = &.{.{ .name = "frames", .weight = 0.5 }} });
            defer freeHits(alloc, hits);
            try std.testing.expectEqual(2, hits.len);
            const b = if (std.mem.eql(u8, hits[0].doc_id, "b")) hits[0] else hits[1];
            try std.testing.expectEqual(2, b.index_scores.len);
            try std.testing.expectEqual(2, b.index_scores[0].rank);
            try std.testing.expectEqual(1, b.index_scores[1].rank);
            try std.testing.expectEqualStrings("frames", b.index_scores[1].index_name);
            try std.testing.expectApproxEqAbs(@as(f64, if (strategy == .rrf) 0.5 / 3.0 else 0.5), b.index_scores[1].contribution, 0.00001);
            try std.testing.expectApproxEqAbs(b.score, b.index_scores[0].contribution + b.index_scores[1].contribution, 0.00001);
        }
    };
    for ([_]FusionStrategy{ .rrf, .rsf }) |strategy|
        try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{strategy});
}
