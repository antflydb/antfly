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

pub const SearchResult = struct {
    vector_id: u64,
    distance: f32,
    error_bound: f32 = 0,
    metadata: ?[]u8 = null,

    pub fn maybeCloser(self: SearchResult, other: SearchResult) bool {
        return self.distance - self.error_bound <= other.distance + other.error_bound;
    }

    pub fn definitelyCloser(self: SearchResult, other: SearchResult) bool {
        return self.distance + self.error_bound < other.distance - other.error_bound;
    }
};

/// One immutable candidate projection borrowed under the query's native
/// posting-generation lease. Exact completion may reuse it only after the
/// exact-vector generation validates the payload and quantization metadata
/// against the located authoritative record.
pub const BoundedProjection = struct {
    values: []const f16,
    scale: f32,
    error_norm: f32,
    decoded_norm_lower_bound: f32,
    checksum: u32,
    verify_payload: bool = false,
    verification: ?*std.atomic.Value(u8) = null,
    residual_location: ?types.NativeResidualLocation = null,
};

pub const ApproxSearchResult = struct {
    vector_id: u64,
    distance: f32,
    error_bound: f32 = 0,
    /// RaBitQ can clamp an estimated interval to zero at a metric endpoint.
    /// Only an authoritative scorer can complete a public result.
    source_scored: bool = false,
    /// The score interval comes from the deterministic float16 projection
    /// plane, so rerank need not fetch that same projection again.
    bounded_projection: bool = false,
    projection: ?BoundedProjection = null,

    pub fn maybeCloser(self: ApproxSearchResult, other: ApproxSearchResult) bool {
        return self.distance - self.error_bound <= other.distance + other.error_bound;
    }

    pub fn definitelyCloser(self: ApproxSearchResult, other: ApproxSearchResult) bool {
        return self.distance + self.error_bound < other.distance - other.error_bound;
    }
};

/// Whether the engine proved that the returned candidate window consumed the
/// eligible search stream. Query-layer adaptive collection uses this signal to
/// distinguish real post-processing loss from a legitimately short result set.
pub const CandidateCoverage = enum {
    unknown,
    exhausted,
    more,
};

fn resultWorseThan(_: void, a: SearchResult, b: SearchResult) std.math.Order {
    const a_nan = std.math.isNan(a.distance);
    const b_nan = std.math.isNan(b.distance);
    if (a_nan or b_nan) {
        if (a_nan != b_nan) return if (a_nan) .lt else .gt;
        return std.math.order(b.vector_id, a.vector_id);
    }
    const primary = std.math.order(b.distance, a.distance);
    if (primary != .eq) return primary;
    return std.math.order(b.vector_id, a.vector_id);
}

fn approxResultWorseThan(_: void, a: ApproxSearchResult, b: ApproxSearchResult) std.math.Order {
    return std.math.order(b.distance, a.distance);
}

fn candidateWorseThan(authoritative: bool, a: ApproxSearchResult, b: ApproxSearchResult) std.math.Order {
    if (!authoritative) return approxResultWorseThan({}, a, b);
    return resultWorseThan({}, .{ .vector_id = a.vector_id, .distance = a.distance }, .{ .vector_id = b.vector_id, .distance = b.distance });
}

pub const SearchResults = struct {
    alloc: Allocator,
    items: std.PriorityQueue(SearchResult, void, resultWorseThan),
    k: usize,
    max_items: usize,
    candidate_coverage: CandidateCoverage = .unknown,

    pub fn init(alloc: Allocator, k: usize) SearchResults {
        return .{ .alloc = alloc, .items = .initContext({}), .k = k, .max_items = k };
    }

    pub fn initCapacity(alloc: Allocator, k: usize, max_items: usize, capacity: usize) !SearchResults {
        var out = SearchResults.init(alloc, k);
        out.max_items = max_items;
        try out.items.ensureTotalCapacity(alloc, capacity);
        return out;
    }

    pub fn deinit(self: *SearchResults) void {
        for (self.items.items) |item| {
            if (item.metadata) |metadata| self.alloc.free(metadata);
        }
        self.items.deinit(self.alloc);
    }

    pub fn addResult(self: *SearchResults, vector_id: u64, dist: f32, error_bound: f32) void {
        self.addResultWithOwnedMetadata(vector_id, dist, error_bound, null);
    }

    pub fn addResultWithOwnedMetadata(self: *SearchResults, vector_id: u64, dist: f32, error_bound: f32, metadata: ?[]u8) void {
        if (self.k == 0) {
            if (metadata) |owned| self.alloc.free(owned);
            return;
        }
        const candidate = SearchResult{
            .vector_id = vector_id,
            .distance = dist,
            .error_bound = error_bound,
            .metadata = metadata,
        };
        if (self.items.items.len < self.k) {
            self.items.push(self.alloc, candidate) catch {
                if (metadata) |owned| self.alloc.free(owned);
                return;
            };
        } else {
            const worst = self.items.peek() orelse return;
            if (resultWorseThan({}, candidate, worst) == .gt) {
                if (self.items.pop()) |removed| {
                    if (removed.metadata) |owned| self.alloc.free(owned);
                }
                self.items.push(self.alloc, candidate) catch {
                    if (metadata) |owned| self.alloc.free(owned);
                    return;
                };
            } else if (metadata) |owned| {
                self.alloc.free(owned);
            }
        }
    }

    pub fn addApproxResult(self: *SearchResults, vector_id: u64, dist: f32, error_bound: f32) void {
        const candidate = SearchResult{
            .vector_id = vector_id,
            .distance = dist,
            .error_bound = error_bound,
        };
        if (self.items.items.len < self.k) {
            self.items.push(self.alloc, candidate) catch return;
            return;
        }

        const worst = self.items.peek() orelse return;
        if (self.items.items.len >= self.max_items and !candidate.maybeCloser(worst)) {
            return;
        }

        if (candidate.distance < worst.distance) {
            if (candidate.definitelyCloser(worst)) {
                _ = self.items.pop();
            }
            self.items.push(self.alloc, candidate) catch return;
        } else if (candidate.maybeCloser(worst)) {
            self.items.push(self.alloc, candidate) catch return;
        }

        if (self.items.items.len > self.max_items) {
            _ = self.items.pop();
        }
    }

    pub fn isFull(self: *const SearchResults) bool {
        return self.items.items.len >= self.k;
    }

    pub fn worstDistance(self: *const SearchResults) f32 {
        return if (self.items.items.len > 0) self.items.items[0].distance else -std.math.inf(f32);
    }

    pub fn sort(self: *SearchResults) void {
        std.mem.sort(SearchResult, self.items.items, {}, struct {
            fn lessThan(_: void, a: SearchResult, b: SearchResult) bool {
                return resultWorseThan({}, a, b) == .gt;
            }
        }.lessThan);
    }

    pub fn getHits(self: *const SearchResults) []const SearchResult {
        return self.items.items;
    }

    pub fn takeMetadata(self: *SearchResults, index: usize) ?[]u8 {
        if (index >= self.items.items.len) return null;
        const metadata = self.items.items[index].metadata;
        self.items.items[index].metadata = null;
        return metadata;
    }

    pub fn fromSortedSlice(alloc: Allocator, k: usize, items: []const SearchResult) !SearchResults {
        const keep = @min(k, items.len);
        var out = try SearchResults.initCapacity(alloc, k, k, keep);
        errdefer out.deinit();
        out.items.items.len = keep;
        @memcpy(out.items.items[0..keep], items[0..keep]);
        return out;
    }

    pub fn fromSortedApproxSlice(alloc: Allocator, k: usize, items: []const ApproxSearchResult) !SearchResults {
        const keep = @min(k, items.len);
        var out = try SearchResults.initCapacity(alloc, k, k, keep);
        errdefer out.deinit();
        out.items.items.len = keep;
        for (items[0..keep], 0..) |item, i| {
            out.items.items[i] = .{
                .vector_id = item.vector_id,
                .distance = item.distance,
                .error_bound = item.error_bound,
            };
        }
        return out;
    }
};

pub const ApproxSearchResults = struct {
    alloc: Allocator,
    items: std.PriorityQueue(ApproxSearchResult, bool, candidateWorseThan),
    k: usize,
    max_items: usize,

    skip_stable_overflow: bool = false,

    /// A strictly worse insertion bubbles to the root. Popping it moves the
    /// former last parent down the same path, provided every shifted parent
    /// beats both original children strictly. Equal distances can reorder
    /// identities and their bounds, so fall back on any tie or unordered
    /// comparison along that path. No assumption about tie-breaking is needed.
    fn stableOverflow(items: []const ApproxSearchResult) bool {
        var slot = items.len;
        while (slot != 0) {
            const parent = (slot - 1) / 2;
            const left = parent * 2 + 1;
            const d = items[parent].distance;
            if (left < items.len and !(d > items[left].distance)) return false;
            if (left + 1 < items.len and !(d > items[left + 1].distance)) return false;
            slot = parent;
        }
        return true;
    }

    pub fn init(alloc: Allocator, k: usize) ApproxSearchResults {
        return .{ .alloc = alloc, .items = .initContext(false), .k = k, .max_items = k };
    }

    pub fn initCapacity(alloc: Allocator, k: usize, max_items: usize, capacity: usize) !ApproxSearchResults {
        var out = ApproxSearchResults.init(alloc, k);
        out.max_items = max_items;
        try out.items.ensureTotalCapacity(alloc, capacity);
        return out;
    }

    /// Complete-snapshot search must use the public exact ordering even when
    /// source cache/WAL hits are admitted before deferred vector completions.
    /// Ordinary ANN retains its established distance-only heap policy.
    pub fn initExactCapacity(alloc: Allocator, k: usize, capacity: usize) !ApproxSearchResults {
        var out = try initCapacity(alloc, k, k, capacity);
        out.items.context = true;
        return out;
    }

    pub fn deinit(self: *ApproxSearchResults) void {
        self.items.deinit(self.alloc);
    }

    pub fn addResult(self: *ApproxSearchResults, vector_id: u64, dist: f32, error_bound: f32) void {
        const candidate = ApproxSearchResult{
            .source_scored = error_bound == 0,
            .vector_id = vector_id,
            .distance = dist,
            .error_bound = error_bound,
        };
        if (self.items.items.len < self.k) {
            self.items.push(self.alloc, candidate) catch return;
        } else {
            const worst = self.items.peek() orelse return;
            if (candidateWorseThan(self.items.context, candidate, worst) == .gt) {
                _ = self.items.pop();
                self.items.push(self.alloc, candidate) catch return;
            }
        }
    }

    pub fn addApproxResult(self: *ApproxSearchResults, vector_id: u64, dist: f32, error_bound: f32) void {
        self.addApproxResultWithProjection(vector_id, dist, error_bound, false);
    }

    pub fn addApproxResultWithProjection(
        self: *ApproxSearchResults,
        vector_id: u64,
        dist: f32,
        error_bound: f32,
        bounded_projection: bool,
    ) void {
        self.addApproxResultWithProjectionValue(vector_id, dist, error_bound, bounded_projection, null);
    }

    pub fn addApproxResultWithProjectionValue(
        self: *ApproxSearchResults,
        vector_id: u64,
        dist: f32,
        error_bound: f32,
        bounded_projection: bool,
        projection: ?BoundedProjection,
    ) void {
        if (self.items.items.len < self.k) {
            self.items.push(self.alloc, .{
                .vector_id = vector_id,
                .distance = dist,
                .error_bound = error_bound,
                .bounded_projection = bounded_projection,
                .projection = projection,
            }) catch return;
            return;
        }

        const worst = self.items.peek() orelse return;
        const candidate_maybe_closer = dist - error_bound <= worst.distance + worst.error_bound;
        if (self.items.items.len >= self.max_items and !candidate_maybe_closer) return;

        if (dist < worst.distance) {
            if (dist + error_bound < worst.distance - worst.error_bound) {
                _ = self.items.pop();
            }
            self.items.push(self.alloc, .{
                .vector_id = vector_id,
                .distance = dist,
                .error_bound = error_bound,
                .bounded_projection = bounded_projection,
                .projection = projection,
            }) catch return;
        } else if (candidate_maybe_closer) {
            if (self.skip_stable_overflow and self.items.items.len == self.max_items and
                dist > worst.distance and stableOverflow(self.items.items)) return;
            self.items.push(self.alloc, .{
                .vector_id = vector_id,
                .distance = dist,
                .error_bound = error_bound,
                .bounded_projection = bounded_projection,
                .projection = projection,
            }) catch return;
        }

        if (self.items.items.len > self.max_items) {
            _ = self.items.pop();
        }
    }

    /// Admit an ordered block of approximate results with the same semantics
    /// as repeated addApproxResult calls. Once the heap is at its hard limit,
    /// groups whose lower bounds all exceed the current worst upper bound
    /// cannot mutate the heap and can be rejected with one SIMD comparison.
    /// A group containing even one possible admission is replayed in original
    /// order so error-bound overlap and tie behavior remain unchanged.
    pub fn addApproxResults(
        self: *ApproxSearchResults,
        vector_ids: []const u64,
        distances: []const f32,
        error_bounds: []const f32,
    ) void {
        self.addApproxResultsWithProjection(vector_ids, distances, error_bounds, false);
    }

    pub fn addApproxResultsWithProjection(
        self: *ApproxSearchResults,
        vector_ids: []const u64,
        distances: []const f32,
        error_bounds: []const f32,
        bounded_projection: bool,
    ) void {
        std.debug.assert(vector_ids.len == distances.len);
        std.debug.assert(vector_ids.len == error_bounds.len);

        const F32x8 = @Vector(8, f32);
        var i: usize = 0;
        while (i < vector_ids.len) {
            if (i + 8 <= vector_ids.len and self.items.items.len >= self.max_items) {
                const worst = self.items.peek() orelse break;
                const worst_upper: F32x8 = @splat(worst.distance + worst.error_bound);
                const dist: F32x8 = distances[i..][0..8].*;
                const error_bound: F32x8 = error_bounds[i..][0..8].*;
                const maybe_closer = dist - error_bound <= worst_upper;
                if (!@reduce(.Or, maybe_closer)) {
                    i += 8;
                    continue;
                }
            }

            self.addApproxResultWithProjection(vector_ids[i], distances[i], error_bounds[i], bounded_projection);
            i += 1;
        }
    }

    /// SIMD-admits one posting-local projection block while retaining a
    /// zero-copy reference only for candidates that enter the bounded heap.
    pub fn addApproxResultsWithProjectionPlane(
        self: *ApproxSearchResults,
        vector_ids: []const u64,
        distances: []const f32,
        error_bounds: []const f32,
        plane_values: []const f16,
        scales: []const f32,
        projection_error_norms: []const f32,
        decoded_norm_lower_bounds: []const f32,
        checksums: []const u32,
        verification: ?[]std.atomic.Value(u8),
        residual_locations: ?types.NativeResidualLocationPlane,
        original_positions: []const usize,
        dims: usize,
    ) void {
        self.addApproxResultsWithProjectionPlaneMode(
            vector_ids,
            distances,
            error_bounds,
            plane_values,
            scales,
            projection_error_norms,
            decoded_norm_lower_bounds,
            checksums,
            verification,
            residual_locations,
            original_positions,
            dims,
            true,
            0,
        );
    }

    /// Retain the posting-local projection for candidates admitted by an
    /// earlier, cheaper score plane. The caller must complete those retained
    /// scores from the projection before sorting/reranking; the false
    /// `bounded_projection` marker makes that obligation explicit.
    pub fn addApproxResultsWithDeferredProjectionPlane(
        self: *ApproxSearchResults,
        vector_ids: []const u64,
        distances: []const f32,
        error_bounds: []const f32,
        plane_values: []const f16,
        scales: []const f32,
        projection_error_norms: []const f32,
        decoded_norm_lower_bounds: []const f32,
        checksums: []const u32,
        verification: ?[]std.atomic.Value(u8),
        residual_locations: ?types.NativeResidualLocationPlane,
        original_positions: ?[]const usize,
        dims: usize,
    ) void {
        self.addApproxResultsWithProjectionPlaneMode(
            vector_ids,
            distances,
            error_bounds,
            plane_values,
            scales,
            projection_error_norms,
            decoded_norm_lower_bounds,
            checksums,
            verification,
            residual_locations,
            original_positions,
            dims,
            false,
            0,
        );
    }

    /// Contiguous subrange of one leased leaf; physical plane indexes remain
    /// absolute. Fused scorers need no temporary identity-position array.
    pub fn addDeferredProjectionRange(
        self: *ApproxSearchResults,
        vector_ids: []const u64,
        distances: []const f32,
        error_bounds: []const f32,
        plane: anytype,
        first_row: usize,
        dims: usize,
    ) void {
        self.addApproxResultsWithProjectionPlaneMode(vector_ids, distances, error_bounds, plane.values, plane.scales, plane.error_norms, plane.decoded_norm_lower_bounds, plane.checksums, plane.verification, plane.residual_locations, null, dims, false, first_row);
    }

    fn addApproxResultsWithProjectionPlaneMode(
        self: *ApproxSearchResults,
        vector_ids: []const u64,
        distances: []const f32,
        error_bounds: []const f32,
        plane_values: []const f16,
        scales: []const f32,
        projection_error_norms: []const f32,
        decoded_norm_lower_bounds: []const f32,
        checksums: []const u32,
        verification: ?[]std.atomic.Value(u8),
        residual_locations: ?types.NativeResidualLocationPlane,
        original_positions: ?[]const usize,
        dims: usize,
        bounded_projection: bool,
        first_row: usize,
    ) void {
        std.debug.assert(vector_ids.len == distances.len);
        std.debug.assert(vector_ids.len == error_bounds.len);
        // Null denotes the complete contiguous leaf in its natural row order.
        // Filtered callers supply an explicit mapping into the original plane.
        if (original_positions) |positions| std.debug.assert(vector_ids.len == positions.len);

        const F32x8 = @Vector(8, f32);
        var i: usize = 0;
        while (i < vector_ids.len) {
            if (i + 8 <= vector_ids.len and self.items.items.len >= self.max_items) {
                const worst = self.items.peek() orelse break;
                const worst_upper: F32x8 = @splat(worst.distance + worst.error_bound);
                const dist: F32x8 = distances[i..][0..8].*;
                const error_bound: F32x8 = error_bounds[i..][0..8].*;
                if (!@reduce(.Or, dist - error_bound <= worst_upper)) {
                    i += 8;
                    continue;
                }
            }

            const original_position = if (original_positions) |positions| positions[i] else first_row + i;
            const value_offset = std.math.mul(usize, original_position, dims) catch return;
            if (original_position >= scales.len or
                original_position >= projection_error_norms.len or
                original_position >= decoded_norm_lower_bounds.len or
                original_position >= checksums.len or
                value_offset > plane_values.len or dims > plane_values.len - value_offset)
            {
                return;
            }
            self.addApproxResultWithProjectionValue(
                vector_ids[i],
                distances[i],
                error_bounds[i],
                bounded_projection,
                .{
                    .values = plane_values[value_offset..][0..dims],
                    .scale = scales[original_position],
                    .error_norm = projection_error_norms[original_position],
                    .decoded_norm_lower_bound = decoded_norm_lower_bounds[original_position],
                    .checksum = checksums[original_position],
                    .verify_payload = true,
                    .verification = if (verification) |states| &states[original_position] else null,
                    .residual_location = if (residual_locations) |locations| locations.at(original_position) else null,
                },
            );
            i += 1;
        }
    }

    pub fn sort(self: *ApproxSearchResults) void {
        std.mem.sort(ApproxSearchResult, self.items.items, {}, struct {
            fn lessThan(_: void, a: ApproxSearchResult, b: ApproxSearchResult) bool {
                if (a.distance != b.distance) return a.distance < b.distance;
                return a.vector_id < b.vector_id;
            }
        }.lessThan);
    }

    /// Largest lower bound (distance - error bound) a new candidate can have
    /// and still change the heap: infinite until it holds `k` items, then the
    /// worst member's upper bound.
    pub fn admissionCutoff(self: *const ApproxSearchResults) f32 {
        if (self.items.items.len < self.k) return std.math.inf(f32);
        const worst = self.items.items[0];
        return worst.distance + worst.error_bound;
    }

    pub fn isFull(self: *const ApproxSearchResults) bool {
        return self.items.items.len >= self.k;
    }

    pub fn worstDistance(self: *const ApproxSearchResults) f32 {
        return if (self.items.items.len > 0) self.items.items[0].distance else -std.math.inf(f32);
    }

    pub fn toFinalResults(self: *ApproxSearchResults) !SearchResults {
        var out = try SearchResults.initCapacity(self.alloc, self.k, self.max_items, self.items.items.len);
        errdefer out.deinit();
        out.items.items.len = self.items.items.len;
        for (self.items.items, 0..) |item, i| {
            out.items.items[i] = .{
                .vector_id = item.vector_id,
                .distance = item.distance,
                .error_bound = item.error_bound,
            };
        }
        return out;
    }
};

test "approx result heap comparator ignores vector id ties to match Go" {
    try std.testing.expectEqual(
        std.math.Order.eq,
        approxResultWorseThan(
            {},
            .{ .vector_id = 1, .distance = 1, .error_bound = 0 },
            .{ .vector_id = 2, .distance = 1, .error_bound = 0 },
        ),
    );
}

test "stable overflow preserves every heap position across ties and changing cutoffs" {
    const alloc = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(54);
    const random = prng.random();
    var fast: usize = 0;
    var fallback: usize = 0;
    for ([_]usize{ 1, 2, 3, 4, 7, 8, 9, 31, 32, 77, 900 }) |limit| {
        for ([_]bool{ false, true }) |ties| {
            const k = @max(1, limit / 3);
            var control = try ApproxSearchResults.initCapacity(alloc, k, limit, limit + 1);
            defer control.deinit();
            var candidate = try ApproxSearchResults.initCapacity(alloc, k, limit, limit);
            defer candidate.deinit();
            candidate.skip_stable_overflow = true;
            for (0..limit + 512) |i| {
                const dist: f32 = if (ties) @floatFromInt(random.uintLessThan(u32, 4)) else random.float(f32);
                const bound: f32 = if (i % 5 == 0) 0 else 8;
                if (control.items.items.len == limit and dist > control.items.items[0].distance and bound == 8) {
                    if (ApproxSearchResults.stableOverflow(control.items.items)) fast += 1 else fallback += 1;
                }
                control.addApproxResultWithProjection(i, dist, bound, i % 3 == 0);
                candidate.addApproxResultWithProjection(i, dist, bound, i % 3 == 0);
                try std.testing.expectEqualDeep(control.items.items, candidate.items.items);
            }
        }
    }
    try std.testing.expect(fast > 0 and fallback > 0);
}

test "stable overflow avoids growing a full heap for a provably discarded result" {
    var results = try ApproxSearchResults.initCapacity(std.testing.allocator, 1, 1, 1);
    defer results.deinit();
    results.max_items = results.items.cap;
    results.k = results.max_items;
    for (0..results.max_items) |i| results.addApproxResult(i, @floatFromInt(i), 10);
    try std.testing.expect(ApproxSearchResults.stableOverflow(results.items.items));
    results.skip_stable_overflow = true;
    results.addApproxResult(1234, @floatFromInt(results.max_items), 10);
    try std.testing.expectEqual(results.max_items, results.items.cap);
}

test "batched approximate admission is identical to scalar admission" {
    const vector_ids = [_]u64{
        11, 12, 13, 14, 15, 16, 17, 18,
        21, 22, 23, 24, 25, 26, 27, 28,
        31, 32, 33, 34, 35, 36, 37, 38,
    };
    const distances = [_]f32{
        4.0,  1.0,  8.0,  2.0,  7.0,  3.0,  6.0,  5.0,
        20.0, 21.0, 22.0, 23.0, 24.0, 25.0, 26.0, 27.0,
        2.5,  9.0,  1.5,  30.0, 0.5,  4.5,  2.25, 12.0,
    };
    const error_bounds = [_]f32{
        0.1, 0.2, 0.1, 0.3, 0.2, 0.1, 0.2, 0.1,
        0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1,
        0.4, 0.1, 0.2, 0.1, 0.1, 0.3, 0.2, 0.1,
    };

    var scalar = try ApproxSearchResults.initCapacity(std.testing.allocator, 4, 8, 8);
    defer scalar.deinit();
    for (vector_ids, 0..) |vector_id, i| {
        scalar.addApproxResult(vector_id, distances[i], error_bounds[i]);
    }

    var batched = try ApproxSearchResults.initCapacity(std.testing.allocator, 4, 8, 8);
    defer batched.deinit();
    batched.addApproxResults(&vector_ids, &distances, &error_bounds);

    scalar.sort();
    batched.sort();
    try std.testing.expectEqualSlices(ApproxSearchResult, scalar.items.items, batched.items.items);
}

test "deferred projection admission retains the plane without claiming it scored the candidate" {
    var results = try ApproxSearchResults.initCapacity(std.testing.allocator, 2, 2, 2);
    defer results.deinit();

    const ids = [_]u64{ 11, 22 };
    const distances = [_]f32{ 1, 2 };
    const error_bounds = [_]f32{ 0.1, 0.2 };
    const values = [_]f16{ 1, 2, 3, 4 };
    const scales = [_]f32{ 1, 1 };
    const projection_errors = [_]f32{ 0.01, 0.02 };
    const norm_lowers = [_]f32{ 2, 4 };
    const checksums = [_]u32{ 0x1111, 0x2222 };
    const positions = [_]usize{ 0, 1 };
    results.addApproxResultsWithDeferredProjectionPlane(
        &ids,
        &distances,
        &error_bounds,
        &values,
        &scales,
        &projection_errors,
        &norm_lowers,
        &checksums,
        null,
        null,
        &positions,
        2,
    );
    results.sort();

    try std.testing.expectEqual(@as(usize, 2), results.items.items.len);
    try std.testing.expect(!results.items.items[0].bounded_projection);
    const first = results.items.items[0].projection orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 0x1111), first.checksum);
    try std.testing.expectEqualSlices(f16, values[0..2], first.values);
    var contiguous = try ApproxSearchResults.initCapacity(std.testing.allocator, 2, 2, 2);
    defer contiguous.deinit();
    contiguous.addApproxResultsWithDeferredProjectionPlane(&ids, &distances, &error_bounds, &values, &scales, &projection_errors, &norm_lowers, &checksums, null, null, null, 2);
    contiguous.sort();
    try std.testing.expectEqualDeep(results.items.items, contiguous.items.items);
}

test "batched approximate admission preserves scalar thresholds across random blocks" {
    const count = 513;
    var vector_ids: [count]u64 = undefined;
    var distances: [count]f32 = undefined;
    var error_bounds: [count]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(0x4150_5052_4f58);
    const random = prng.random();
    for (0..count) |i| {
        vector_ids[i] = @intCast(i + 1);
        distances[i] = random.float(f32) * 100.0;
        error_bounds[i] = random.float(f32) * 3.0;
    }

    for ([_]struct { k: usize, max_items: usize }{
        .{ .k = 1, .max_items = 1 },
        .{ .k = 10, .max_items = 80 },
        .{ .k = 100, .max_items = 800 },
    }) |config| {
        var scalar = try ApproxSearchResults.initCapacity(std.testing.allocator, config.k, config.max_items, config.max_items);
        defer scalar.deinit();
        for (vector_ids, 0..) |vector_id, i| {
            scalar.addApproxResult(vector_id, distances[i], error_bounds[i]);
        }

        var batched = try ApproxSearchResults.initCapacity(std.testing.allocator, config.k, config.max_items, config.max_items);
        defer batched.deinit();
        batched.addApproxResults(&vector_ids, &distances, &error_bounds);

        scalar.sort();
        batched.sort();
        try std.testing.expectEqualSlices(ApproxSearchResult, scalar.items.items, batched.items.items);
    }
}

test "fromSortedApproxSlice preserves sorted order without heap pushes" {
    const items = [_]ApproxSearchResult{
        .{ .vector_id = 10, .distance = 1.0, .error_bound = 0.1 },
        .{ .vector_id = 20, .distance = 2.0, .error_bound = 0.2 },
        .{ .vector_id = 30, .distance = 3.0, .error_bound = 0.3 },
    };

    var results = try SearchResults.fromSortedApproxSlice(std.testing.allocator, 2, items[0..]);
    defer results.deinit();

    const hits = results.getHits();
    try std.testing.expectEqual(@as(usize, 2), hits.len);
    try std.testing.expectEqual(@as(u64, 10), hits[0].vector_id);
    try std.testing.expectEqual(@as(u64, 20), hits[1].vector_id);
    try std.testing.expectEqual(@as(f32, 1.0), hits[0].distance);
    try std.testing.expectEqual(@as(f32, 2.0), hits[1].distance);
}

test "owned metadata is released when result is not retained" {
    var zero = SearchResults.init(std.testing.allocator, 0);
    zero.addResultWithOwnedMetadata(1, 1.0, 0, try std.testing.allocator.dupe(u8, "doc:a"));
    try std.testing.expectEqual(@as(usize, 0), zero.getHits().len);
    zero.deinit();

    var top_one = SearchResults.init(std.testing.allocator, 1);
    defer top_one.deinit();
    top_one.addResultWithOwnedMetadata(1, 1.0, 0, try std.testing.allocator.dupe(u8, "doc:a"));
    top_one.addResultWithOwnedMetadata(2, 2.0, 0, try std.testing.allocator.dupe(u8, "doc:b"));
    try std.testing.expectEqual(@as(usize, 1), top_one.getHits().len);
    try std.testing.expectEqual(@as(u64, 1), top_one.getHits()[0].vector_id);
}

test "exact result admission and sorting agree on equal distances" {
    var results = SearchResults.init(std.testing.allocator, 2);
    defer results.deinit();
    results.addResult(3, 10, 0);
    results.addResult(2, 10, 0);
    results.addResult(1, 10, 0);
    results.sort();
    try std.testing.expectEqual(@as(u64, 1), results.getHits()[0].vector_id);
    try std.testing.expectEqual(@as(u64, 2), results.getHits()[1].vector_id);
}

test "authoritative candidate heap preserves public tie order across admission order" {
    var results = try ApproxSearchResults.initExactCapacity(std.testing.allocator, 2, 2);
    defer results.deinit();
    results.addResult(100, 1, 0);
    results.addResult(200, 1, 0);
    // Already-exact rows can arrive before smaller-ID deferred completions.
    results.addResult(20, 0, 0);
    results.addResult(30, 0, 0);
    try std.testing.expectEqual(@as(u64, 30), results.items.peek().?.vector_id);
    results.addResult(10, 0, 0);
    try std.testing.expectEqual(@as(u64, 20), results.items.peek().?.vector_id);
    var final = try results.toFinalResults();
    defer final.deinit();
    final.sort();
    try std.testing.expectEqual(@as(u64, 10), final.getHits()[0].vector_id);
    try std.testing.expectEqual(@as(u64, 20), final.getHits()[1].vector_id);
}
