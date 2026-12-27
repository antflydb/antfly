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
const search_types = @import("search_types.zig");

pub const BeamSearchState = struct {
    leaves_explored: u32 = 0,
    dynamic_pruning_min: f32 = std.math.inf(f32),
};

pub fn rerankFactor(epsilon: f32) usize {
    return @max(1, @as(usize, @intFromFloat(@ceil(epsilon + 1.0))));
}

pub fn candidateCapacity(search_width: u32, branching_factor: u32) usize {
    return @max(
        @as(usize, 1),
        @min(
            @as(usize, 1024),
            @max(
                @as(usize, @intCast(search_width * 4)),
                @as(usize, @intCast(branching_factor * 2)),
            ),
        ),
    );
}

pub fn shouldStopBeamSearch(state: *const BeamSearchState, search_width: u32) bool {
    return state.leaves_explored >= search_width;
}

pub fn shouldBreakOnInternalCandidate(
    candidate: types.PriorityItem,
    approx_results: *const search_results.ApproxSearchResults,
) bool {
    _ = candidate;
    _ = approx_results;
    return false;
}

pub fn shouldSkipInternalCandidate(
    candidate: types.PriorityItem,
    approx_results: *const search_results.ApproxSearchResults,
    state: *const BeamSearchState,
    epsilon: f32,
) bool {
    if (!approx_results.isFull()) return false;
    if (state.dynamic_pruning_min >= std.math.inf(f32)) return false;
    return candidate.distance > state.dynamic_pruning_min * (epsilon + 1.0);
}

pub fn shouldSkipLeafCandidate(
    candidate: types.PriorityItem,
    approx_results: *const search_results.ApproxSearchResults,
    state: *BeamSearchState,
    epsilon: f32,
) bool {
    if (!approx_results.isFull()) return false;
    // Once a leaf has a durable covering-radius bound, centroid distance is
    // no longer a safe pruning score: a far centroid can still contain the
    // nearest member. The ordered frontier performs sound lower-bound stops
    // at batch boundaries; do not let the legacy per-leaf heuristic bypass
    // that path. Old/fallback nodes retain the heuristic below.
    if (candidate.bound_resolved and std.math.isFinite(candidate.lower_bound)) {
        return false;
    }
    if (candidate.distance < state.dynamic_pruning_min) {
        state.dynamic_pruning_min = candidate.distance;
        return false;
    }
    return @abs(candidate.distance) > @abs(state.dynamic_pruning_min * (epsilon + 1.0));
}

pub fn noteLeafExplored(state: *BeamSearchState) void {
    state.leaves_explored += 1;
}

pub fn collectCompetitiveCandidatesAlloc(
    alloc: Allocator,
    child_ids: []const u64,
    distances: []const f32,
    error_bounds: []const f32,
) ![]types.PriorityItem {
    var competitive = std.ArrayListUnmanaged(types.PriorityItem).empty;
    errdefer competitive.deinit(alloc);
    try competitive.ensureTotalCapacity(alloc, child_ids.len);

    outer: for (child_ids, 0..) |child_id, i| {
        const candidate = types.PriorityItem{
            .id = child_id,
            .distance = distances[i],
            .error_bound = error_bounds[i],
        };
        if (competitive.items.len == 0) {
            competitive.appendAssumeCapacity(candidate);
            continue;
        }

        while (true) {
            const worst_idx = worstCompetitiveIndex(competitive.items);
            const worst = competitive.items[worst_idx];
            if (!candidate.definitelyCloser(worst)) break;
            _ = competitive.swapRemove(worst_idx);
            if (competitive.items.len == 0) {
                competitive.appendAssumeCapacity(candidate);
                continue :outer;
            }
        }

        const worst_idx = worstCompetitiveIndex(competitive.items);
        if (candidate.maybeCloser(competitive.items[worst_idx])) {
            competitive.appendAssumeCapacity(candidate);
        }
    }

    return competitive.toOwnedSlice(alloc);
}

fn worstCompetitiveIndex(items: []const types.PriorityItem) usize {
    var worst_idx: usize = 0;
    for (items[1..], 1..) |item, idx| {
        if (item.distance > items[worst_idx].distance) worst_idx = idx;
    }
    return worst_idx;
}

pub fn sortApproxResultsByVectorId(items: []search_results.ApproxSearchResult) void {
    std.mem.sort(search_results.ApproxSearchResult, items, {}, struct {
        fn lessThan(_: void, a: search_results.ApproxSearchResult, b: search_results.ApproxSearchResult) bool {
            return a.vector_id < b.vector_id;
        }
    }.lessThan);
}

pub fn sortApproxResultsByDistance(items: []search_results.ApproxSearchResult) void {
    std.mem.sort(search_results.ApproxSearchResult, items, {}, struct {
        fn lessThan(_: void, a: search_results.ApproxSearchResult, b: search_results.ApproxSearchResult) bool {
            if (a.distance != b.distance) return a.distance < b.distance;
            return a.vector_id < b.vector_id;
        }
    }.lessThan);
}

/// Reuse the ID and position buffers between vector batches. Sorting full
/// candidates repeatedly also moves their optional projection descriptors.
/// Keep original positions in the low bits through four stable byte passes,
/// then apply the permutation once. Neither scratch slice is live on entry.
pub fn sortRerankCandidates(items: []search_results.ApproxSearchResult, ids: []u64, positions: []usize, compact: bool) void {
    if (!compact or @bitSizeOf(usize) != 64 or items.len < 128 or items.len > std.math.maxInt(u32) or ids.len < items.len or positions.len < items.len)
        return sortApproxResultsByDistance(items);
    var src = ids[0..items.len];
    var dst: []u64 = positions[0..items.len];
    var diff: u32 = 0;
    var previous: u32 = 0;
    var ordered = true;
    for (items, 0..) |item, i| {
        // Keep the comparison sort's NaN behavior. +/-0 are equal and
        // therefore share a key before the vector ID tie break.
        if (std.math.isNan(item.distance)) return sortApproxResultsByDistance(items);
        const bits: u32 = if (item.distance == 0) 0 else @bitCast(item.distance);
        const key = bits ^ (if (bits >> 31 != 0) @as(u32, 0xffffffff) else @as(u32, 0x80000000));
        if (i != 0) {
            diff |= previous ^ key;
            if (key < previous or (key == previous and item.vector_id < items[i - 1].vector_id)) ordered = false;
        }
        src[i] = (@as(u64, key) << 32) | i;
        previous = key;
    }
    if (ordered) return;
    inline for (0..4) |pass| {
        const shift = 32 + 8 * pass;
        if ((diff >> (8 * pass)) & 255 != 0) {
            var cursor: [256]usize = @splat(0);
            for (src) |v| cursor[(v >> shift) & 255] += 1;
            var offset: usize = 0;
            for (&cursor) |*slot| {
                const count = slot.*;
                slot.* = offset;
                offset += count;
            }
            for (src) |v| {
                const slot = &cursor[(v >> shift) & 255];
                dst[slot.*] = v;
                slot.* += 1;
            }
            std.mem.swap([]u64, &src, &dst);
        }
    }
    var start: usize = 0;
    while (start < src.len) {
        var end = start + 1;
        while (end < src.len and src[start] >> 32 == src[end] >> 32) : (end += 1) {}
        if (end > start + 1) std.mem.sort(u64, src[start..end], items, struct {
            fn less(rows: []const search_results.ApproxSearchResult, a: u64, b: u64) bool {
                return rows[@as(u32, @truncate(a))].vector_id < rows[@as(u32, @truncate(b))].vector_id;
            }
        }.less);
        start = end;
    }
    for (src, 0..) |v, i| {
        if (@as(u32, @truncate(v)) == i) continue;
        const saved = items[i];
        var j = i;
        while (true) {
            const from: u32 = @truncate(src[j]);
            src[j] = j;
            if (from == i) break;
            items[j] = items[from];
            j = from;
        }
        items[j] = saved;
    }
}

test "compact rerank preserves complete candidate order" {
    var prng = std.Random.DefaultPrng.init(32891);
    const rnd = prng.random();
    var original: [1025]search_results.ApproxSearchResult = undefined;
    var ids: [original.len]u64 = undefined;
    var positions: [original.len]usize = undefined;
    for ([_]usize{ 0, 1, 127, 128, 129, 900, 1025 }) |n| {
        for (0..6) |kind| {
            for (original[0..n], 0..) |*item, i| {
                item.* = .{
                    .distance = switch (kind) {
                        0 => rnd.float(f32) * 20 - 10,
                        1 => if (i % 2 == 0) -0.0 else 0.0,
                        2 => if (i % 4 == 0) std.math.inf(f32) else if (i % 5 == 0) -std.math.inf(f32) else @floatFromInt(i % 9),
                        3 => @floatFromInt(n - i),
                        4 => @floatFromInt(i),
                        else => @bitCast(@as(u32, 0x3f800000) + rnd.uintLessThan(u32, 128)),
                    },
                    .vector_id = rnd.uintLessThan(u64, 47),
                    .error_bound = @floatFromInt(i),
                    .source_scored = i % 3 == 0,
                    .projection = if (i % 2 == 0) .{ .values = &.{ 1, 2 }, .scale = 1, .error_norm = 1, .decoded_norm_lower_bound = 0, .checksum = @intCast(i) } else null,
                };
            }
            var candidate = original;
            sortApproxResultsByDistance(original[0..n]);
            sortRerankCandidates(candidate[0..n], &ids, &positions, true);
            try std.testing.expectEqualDeep(original[0..n], candidate[0..n]);
        }
    }
}

test "compact rerank respects the comparison fallback and scratch boundaries" {
    var original: [256]search_results.ApproxSearchResult = undefined;
    var ids: [original.len]u64 = undefined;
    var positions: [original.len]usize = undefined;
    for (0..4) |mode| {
        for (&original, 0..) |*item, i| {
            item.* = .{
                .vector_id = std.math.maxInt(u64) - i,
                .distance = if (mode == 0 and i == 127) std.math.nan(f32) else @floatFromInt(i % 17),
            };
        }
        var candidate = original;
        @memset(&ids, 55);
        @memset(&positions, 11);
        sortApproxResultsByDistance(&original);
        sortRerankCandidates(&candidate, if (mode == 1) ids[0..255] else &ids, if (mode == 2) positions[0..255] else &positions, mode != 3);
        for (&candidate, &original) |actual, expected| {
            try std.testing.expectEqual(expected.vector_id, actual.vector_id);
            try std.testing.expectEqual(@as(u32, @bitCast(expected.distance)), @as(u32, @bitCast(actual.distance)));
        }
        // A NaN can be discovered after writing a prefix of keys.
        if (mode != 0) for (ids) |id| try std.testing.expectEqual(55, id);
        for (positions) |v| try std.testing.expectEqual(11, v);
    }
}

pub fn sortSearchResultsByDistance(items: []search_results.SearchResult) void {
    std.mem.sort(search_results.SearchResult, items, {}, struct {
        fn lessThan(_: void, a: search_results.SearchResult, b: search_results.SearchResult) bool {
            if (a.distance != b.distance) return a.distance < b.distance;
            return a.vector_id < b.vector_id;
        }
    }.lessThan);
}

pub fn sortDebugLeafScores(items: []search_types.DebugLeafScore) void {
    std.mem.sort(search_types.DebugLeafScore, items, {}, struct {
        fn lessThan(_: void, a: search_types.DebugLeafScore, b: search_types.DebugLeafScore) bool {
            if (a.approx_distance != b.approx_distance) return a.approx_distance < b.approx_distance;
            return a.vector_id < b.vector_id;
        }
    }.lessThan);
}

test "internal candidate pruning matches Go inner-product semantics" {
    var approx_results = try search_results.ApproxSearchResults.initCapacity(std.testing.allocator, 1, 1, 1);
    defer approx_results.deinit();
    approx_results.addResult(1, -10.0, 0);

    const state = BeamSearchState{
        .leaves_explored = 1,
        .dynamic_pruning_min = -10.0,
    };

    try std.testing.expect(!shouldBreakOnInternalCandidate(.{
        .id = 2,
        .distance = -8.0,
        .error_bound = 0.5,
    }, &approx_results));

    try std.testing.expect(shouldSkipInternalCandidate(.{
        .id = 2,
        .distance = -8.0,
        .error_bound = 0,
    }, &approx_results, &state, 0.1));

    try std.testing.expect(!shouldSkipInternalCandidate(.{
        .id = 3,
        .distance = -11.5,
        .error_bound = 0,
    }, &approx_results, &state, 0.1));
}

test "resolved leaf pruning defers to the ordered bound frontier" {
    var approx_results = try search_results.ApproxSearchResults.initCapacity(std.testing.allocator, 1, 1, 1);
    defer approx_results.deinit();
    approx_results.addResult(1, 0.625, 0);

    var state = BeamSearchState{ .dynamic_pruning_min = 0.5 };
    try std.testing.expect(!shouldSkipLeafCandidate(.{
        .id = 2,
        .distance = 16,
        .lower_bound = 0,
        .bound_resolved = true,
        .is_leaf = true,
    }, &approx_results, &state, 0.1));
    try std.testing.expect(!shouldSkipLeafCandidate(.{
        .id = 3,
        .distance = 1,
        .lower_bound = 0.75,
        .bound_resolved = true,
        .is_leaf = true,
    }, &approx_results, &state, 0.1));
    try std.testing.expectEqual(@as(f32, 0.5), state.dynamic_pruning_min);
}
