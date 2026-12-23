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
const vec = @import("antfly_vector").vector;
const quantizer = @import("antfly_vector").quantizer;
const rabitq = @import("antfly_vector").rabitq;
const types = @import("types.zig");
const search_results = @import("search_results.zig");
const search_types = @import("search_types.zig");

pub const RerankLookup = struct {
    item_index: usize,
    vector_id: u64,
    key: [10]u8,
    // Captured before the authoritative read. Adapters with generation-safe
    // vector caching use it to reject a fill that crossed a write boundary.
    vector_cache_fill_epoch: ?u64 = null,
};

pub const CoverageMember = struct {
    vector_id: u64,
    leaf_id: u64,
};

pub const SearchScratch = struct {
    // Bound only while a request owns this scratch; never retained in the pool.
    admission: ?struct { context: *anyopaque, reserve: *const fn (*anyopaque, u64) anyerror!void } = null,

    global_subgroups: @import("global_subgroup_plan.zig").Plan = .{},
    dims: usize,
    certified_query_norm_upper: f32 = 0,
    estimate: quantizer.RaBitQuantizer.EstimateScratch,
    transformed_query: []f32,
    centroid: []f32,
    vector: []f32,
    vector_batch: []f32,
    member_ids: []u64,
    vector_ids: []u64,
    metadata: []?[]const u8,
    flags: []bool,
    positions: []usize,
    lookups: []RerankLookup,
    key_views: [][]const u8,
    values: []?[]const u8,
    vector_views: [][]const f32,
    bounded_projections: []?search_results.BoundedProjection,
    distances: []f32,
    error_bounds: []f32,
    score_bounds: []f32,
    flat_probes: []search_types.FlatCentroidProbe,
    flat_probe_merge: []search_types.FlatCentroidProbe,
    coverage_members: []CoverageMember,
    coverage_visited_words: []usize,

    fn grow(self: *SearchScratch, alloc: Allocator, comptime T: type, values: *[]T, needed: usize) !void {
        if (values.len >= needed) return;
        const target = try addSliceGrowthBytes(T, self.bytes(), values.len, needed);
        if (self.admission) |admission| try admission.reserve(admission.context, target);
        values.* = try alloc.realloc(values.*, needed);
    }

    /// Exact logical payload allocated by `init`. Resource-governed adapters
    /// use this before touching the allocator, so a concurrent fanout cannot
    /// transiently exceed its hard search-workspace budget and only discover
    /// that after allocation.
    pub fn initialBytes(dims: usize, max_branching: usize, max_leaf: usize) !u64 {
        const max_candidates = @max(max_branching, max_leaf);
        const vector_value_count = std.math.mul(usize, dims, max_candidates) catch
            return error.OutOfMemory;
        const score_bound_count = std.math.mul(usize, max_candidates, 2) catch
            return error.OutOfMemory;
        var total: u64 = 0;
        total = try addSliceGrowthBytes(f32, total, 0, dims); // estimate query_diff
        const code_width = rabitq.codeWidth(dims);
        inline for (0..4) |_| total = try addSliceGrowthBytes(u64, total, 0, code_width);
        inline for (0..3) |_| total = try addSliceGrowthBytes(f32, total, 0, dims);
        total = try addSliceGrowthBytes(f32, total, 0, vector_value_count);
        total = try addSliceGrowthBytes(u64, total, 0, max_leaf);
        total = try addSliceGrowthBytes(u64, total, 0, max_candidates);
        total = try addSliceGrowthBytes(?[]const u8, total, 0, max_candidates);
        total = try addSliceGrowthBytes(bool, total, 0, max_candidates);
        total = try addSliceGrowthBytes(usize, total, 0, max_candidates);
        total = try addSliceGrowthBytes(RerankLookup, total, 0, max_candidates);
        total = try addSliceGrowthBytes([]const u8, total, 0, max_candidates);
        total = try addSliceGrowthBytes(?[]const u8, total, 0, max_candidates);
        total = try addSliceGrowthBytes([]const f32, total, 0, max_candidates);
        total = try addSliceGrowthBytes(?search_results.BoundedProjection, total, 0, max_candidates);
        inline for (0..2) |_| total = try addSliceGrowthBytes(f32, total, 0, max_candidates);
        total = try addSliceGrowthBytes(f32, total, 0, score_bound_count);
        return total;
    }

    pub fn init(alloc: Allocator, dims: usize, max_branching: usize, max_leaf: usize) !SearchScratch {
        const max_candidates = @max(max_branching, max_leaf);
        const vector_value_count = std.math.mul(usize, dims, max_candidates) catch return error.OutOfMemory;
        const estimate = try quantizer.RaBitQuantizer.EstimateScratch.init(alloc, dims);
        errdefer {
            var tmp = estimate;
            tmp.deinit(alloc);
        }
        const transformed_query = try alloc.alloc(f32, dims);
        errdefer alloc.free(transformed_query);
        const centroid = try alloc.alloc(f32, dims);
        errdefer alloc.free(centroid);
        const vector = try alloc.alloc(f32, dims);
        errdefer alloc.free(vector);
        const vector_batch = try alloc.alloc(f32, vector_value_count);
        errdefer alloc.free(vector_batch);
        const member_ids = try alloc.alloc(u64, max_leaf);
        errdefer alloc.free(member_ids);
        const vector_ids = try alloc.alloc(u64, max_candidates);
        errdefer alloc.free(vector_ids);
        const metadata = try alloc.alloc(?[]const u8, max_candidates);
        errdefer alloc.free(metadata);
        const flags = try alloc.alloc(bool, max_candidates);
        errdefer alloc.free(flags);
        const positions = try alloc.alloc(usize, max_candidates);
        errdefer alloc.free(positions);
        const lookups = try alloc.alloc(RerankLookup, max_candidates);
        errdefer alloc.free(lookups);
        const key_views = try alloc.alloc([]const u8, max_candidates);
        errdefer alloc.free(key_views);
        const values = try alloc.alloc(?[]const u8, max_candidates);
        errdefer alloc.free(values);
        const vector_views = try alloc.alloc([]const f32, max_candidates);
        errdefer alloc.free(vector_views);
        const bounded_projections = try alloc.alloc(?search_results.BoundedProjection, max_candidates);
        errdefer alloc.free(bounded_projections);
        const distances = try alloc.alloc(f32, max_candidates);
        errdefer alloc.free(distances);
        const error_bounds = try alloc.alloc(f32, max_candidates);
        errdefer alloc.free(error_bounds);
        const score_bounds = try alloc.alloc(f32, max_candidates * 2);
        errdefer alloc.free(score_bounds);
        const flat_probes = try alloc.alloc(search_types.FlatCentroidProbe, 0);
        errdefer alloc.free(flat_probes);
        const flat_probe_merge = try alloc.alloc(search_types.FlatCentroidProbe, 0);
        errdefer alloc.free(flat_probe_merge);
        const coverage_members = try alloc.alloc(CoverageMember, 0);
        errdefer alloc.free(coverage_members);
        const coverage_visited_words = try alloc.alloc(usize, 0);
        return .{
            .dims = dims,
            .estimate = estimate,
            .transformed_query = transformed_query,
            .centroid = centroid,
            .vector = vector,
            .vector_batch = vector_batch,
            .member_ids = member_ids,
            .vector_ids = vector_ids,
            .metadata = metadata,
            .flags = flags,
            .positions = positions,
            .lookups = lookups,
            .key_views = key_views,
            .values = values,
            .vector_views = vector_views,
            .bounded_projections = bounded_projections,
            .distances = distances,
            .error_bounds = error_bounds,
            .score_bounds = score_bounds,
            .flat_probes = flat_probes,
            .flat_probe_merge = flat_probe_merge,
            .coverage_members = coverage_members,
            .coverage_visited_words = coverage_visited_words,
        };
    }

    pub fn ensureLookupCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.lookups)), &self.lookups, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.key_views)), &self.key_views, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.values)), &self.values, needed);
    }

    pub fn ensureVectorFetchCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        // Preserve the preflight contract: impossible dimensions must not
        // grow any of the metadata arrays before reporting overflow.
        _ = std.math.mul(usize, self.dims, needed) catch return error.OutOfMemory;
        try self.ensureVectorFetchMetadataCapacity(alloc, needed);
        try self.ensureVectorDecodeCapacity(alloc, needed);
    }

    /// Selection may span the complete candidate shell without decoding it.
    /// Keep its scalar/identity storage independent of the wide float32 plane.
    fn ensureVectorFetchMetadataCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.positions)), &self.positions, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.vector_ids)), &self.vector_ids, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.metadata)), &self.metadata, needed);
        try self.ensureLookupCapacity(alloc, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.vector_views)), &self.vector_views, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.bounded_projections)), &self.bounded_projections, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.distances)), &self.distances, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.error_bounds)), &self.error_bounds, needed);
        const score_scratch_needed = std.math.mul(usize, needed, 2) catch return error.OutOfMemory;
        try self.grow(alloc, std.meta.Child(@TypeOf(self.score_bounds)), &self.score_bounds, score_scratch_needed);
    }

    pub fn ensureVectorDecodeCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        const vector_value_count = std.math.mul(usize, self.dims, needed) catch return error.OutOfMemory;
        try self.grow(alloc, std.meta.Child(@TypeOf(self.vector_batch)), &self.vector_batch, vector_value_count);
    }

    /// Flat-directory routing scores one centroid block at a time. It needs
    /// only the two scalar output planes; growing the complete vector-fetch
    /// workspace here would allocate `dims * block_size` float32 values even
    /// though no source vectors are decoded. At 768d/1M that accidental
    /// coupling added roughly 2.8 MiB to every concurrent query.
    pub fn ensureFlatCentroidScoreCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.ensureScoreCapacity(alloc, needed);
    }

    /// Scanning a native candidate plane needs scalar outputs, not a decoded
    /// float32 matrix or metadata fetch workspace proportional to leaf size.
    pub fn ensureScoreCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.distances)), &self.distances, needed);
        try self.grow(alloc, std.meta.Child(@TypeOf(self.error_bounds)), &self.error_bounds, needed);
    }

    pub fn ensureRerankCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.flags)), &self.flags, needed);
        try self.ensureVectorFetchMetadataCapacity(alloc, needed);
    }

    pub fn ensureMemberIdCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.member_ids)), &self.member_ids, needed);
    }

    /// Selection can operate directly on a native posting. Only the selected
    /// IDs and positions are needed until a predicate requests key lookups.
    pub fn ensureLeafSelectionCapacity(self: *SearchScratch, alloc: Allocator, needed: usize, needs_keys: bool) !void {
        try self.ensureMemberIdCapacity(alloc, needed);
        try self.grow(alloc, usize, &self.positions, needed);
        if (needs_keys) {
            try self.grow(alloc, ?[]const u8, &self.metadata, needed);
            try self.ensureLookupCapacity(alloc, needed);
        }
    }

    pub fn ensureVectorIdCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.vector_ids)), &self.vector_ids, needed);
    }

    pub fn ensureCoverageMemberCapacity(self: *SearchScratch, alloc: Allocator, needed: usize) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.coverage_members)), &self.coverage_members, needed);
    }

    pub fn ensureFlatProbeCapacity(self: *SearchScratch, alloc: Allocator, needed: usize, needs_merge: bool) !void {
        try self.grow(alloc, std.meta.Child(@TypeOf(self.flat_probes)), &self.flat_probes, needed);
        if (needs_merge and self.flat_probe_merge.len < needed) {
            try self.grow(alloc, std.meta.Child(@TypeOf(self.flat_probe_merge)), &self.flat_probe_merge, needed);
        }
    }

    pub fn projectedBytesWithFlatProbeCapacity(
        self: *const SearchScratch,
        needed: usize,
        needs_merge: bool,
        centroid_score_needed: usize,
    ) !u64 {
        var projected = self.bytes();
        projected = try addSliceGrowthBytes(search_types.FlatCentroidProbe, projected, self.flat_probes.len, needed);
        if (needs_merge) {
            projected = try addSliceGrowthBytes(search_types.FlatCentroidProbe, projected, self.flat_probe_merge.len, needed);
        }
        projected = try addSliceGrowthBytes(f32, projected, self.distances.len, centroid_score_needed);
        projected = try addSliceGrowthBytes(f32, projected, self.error_bounds.len, centroid_score_needed);
        return projected;
    }

    /// Release index-sized buffers retained by a completed search. The normal
    /// bounded scratch stays hot; buffers that grew beyond the configured tree
    /// fanout are disposable and can be rebuilt on the next flat scan.
    pub fn reclaimRetainedWorkspace(
        self: *SearchScratch,
        alloc: Allocator,
        target_bytes: u64,
        max_candidates: usize,
    ) u64 {
        var retired: SearchScratch = undefined;
        const bytes_released = self.detachRetainedWorkspace(&retired, target_bytes, max_candidates);
        if (bytes_released != 0) retired.deinit(alloc);
        return bytes_released;
    }

    /// Move whole allocations under the pool lock. The caller owns a
    /// deinit-only scratch when this returns a nonzero byte count.
    pub fn detachRetainedWorkspace(
        self: *SearchScratch,
        retired: *SearchScratch,
        target_bytes: u64,
        max_candidates: usize,
    ) u64 {
        if (target_bytes == 0) return 0;
        std.debug.assert(!self.global_subgroups.active);
        retired.* = std.mem.zeroes(SearchScratch);
        var released = self.global_subgroups.bytes();
        retired.global_subgroups = self.global_subgroups;
        self.global_subgroups = .{};
        const retained = .{
            .flat_probes = 0,
            .flat_probe_merge = 0,
            .coverage_members = 0,
            .coverage_visited_words = 0,
            .vector_batch = self.dims *| max_candidates,
            .member_ids = max_candidates,
            .flags = max_candidates,
            .positions = max_candidates,
            .vector_ids = max_candidates,
            .metadata = max_candidates,
            .lookups = max_candidates,
            .key_views = max_candidates,
            .values = max_candidates,
            .vector_views = max_candidates,
            .bounded_projections = max_candidates,
            .distances = max_candidates,
            .error_bounds = max_candidates,
            .score_bounds = max_candidates *| 2,
        };
        inline for (@typeInfo(@TypeOf(retained)).@"struct".field_names) |name| {
            if (released >= target_bytes) break;
            const values = &@field(self, name);
            if (values.len > @field(retained, name)) {
                released += byteLen(values.*);
                @field(retired, name) = values.*;
                values.* = &.{};
            }
        }
        return released;
    }

    pub fn projectedBytesForExhaustiveCoverage(
        self: *const SearchScratch,
        node_count: u64,
        assignment_capacity: usize,
    ) !u64 {
        var projected = self.bytes();
        if (assignment_capacity != 0) {
            projected = try addSliceGrowthBytes(CoverageMember, projected, self.coverage_members.len, assignment_capacity);
            projected = try addSliceGrowthBytes(RerankLookup, projected, self.lookups.len, assignment_capacity);
            projected = try addSliceGrowthBytes([]const u8, projected, self.key_views.len, assignment_capacity);
            projected = try addSliceGrowthBytes(?[]const u8, projected, self.values.len, assignment_capacity);
        }
        const word_bits = @bitSizeOf(usize);
        const words_u64 = std.math.divCeil(u64, node_count, word_bits) catch return error.OutOfMemory;
        const words = std.math.cast(usize, words_u64) orelse return error.OutOfMemory;
        return try addSliceGrowthBytes(usize, projected, self.coverage_visited_words.len, words);
    }

    /// Exhaustive coverage scales with the published index, unlike the normal
    /// bounded request workspace. Do not pin those buffers in the per-index
    /// scratch cache after the request has released its resource reservation.
    pub fn clearExhaustiveWorkspace(self: *SearchScratch, alloc: Allocator) void {
        alloc.free(self.flat_probes);
        alloc.free(self.flat_probe_merge);
        alloc.free(self.coverage_members);
        alloc.free(self.coverage_visited_words);
        alloc.free(self.lookups);
        alloc.free(self.key_views);
        alloc.free(self.values);
        self.flat_probes = &.{};
        self.flat_probe_merge = &.{};
        self.coverage_members = &.{};
        self.coverage_visited_words = &.{};
        self.lookups = &.{};
        self.key_views = &.{};
        self.values = &.{};
    }

    pub fn resetCoverageVisited(self: *SearchScratch, alloc: Allocator, node_count: u64) !void {
        const word_bits = @bitSizeOf(usize);
        const words_u64 = std.math.divCeil(u64, node_count, word_bits) catch return error.OutOfMemory;
        const words = std.math.cast(usize, words_u64) orelse return error.OutOfMemory;
        if (self.coverage_visited_words.len < words) {
            try self.grow(alloc, std.meta.Child(@TypeOf(self.coverage_visited_words)), &self.coverage_visited_words, words);
        }
        @memset(self.coverage_visited_words[0..words], 0);
    }

    pub fn markCoverageNodeVisited(self: *SearchScratch, node_id: u64, node_count: u64) bool {
        if (node_id == 0 or node_id > node_count) return false;
        const zero_based = node_id - 1;
        const word_bits = @bitSizeOf(usize);
        const word_index: usize = @intCast(zero_based / word_bits);
        const bit_index: std.math.Log2Int(usize) = @intCast(zero_based % word_bits);
        const mask = @as(usize, 1) << bit_index;
        if (self.coverage_visited_words[word_index] & mask != 0) return false;
        self.coverage_visited_words[word_index] |= mask;
        return true;
    }

    pub fn bytes(self: *const SearchScratch) u64 {
        return self.global_subgroups.bytes() + estimateScratchBytes(&self.estimate) +
            byteLen(self.transformed_query) +
            byteLen(self.centroid) +
            byteLen(self.vector) +
            byteLen(self.vector_batch) +
            byteLen(self.member_ids) +
            byteLen(self.vector_ids) +
            byteLen(self.metadata) +
            byteLen(self.flags) +
            byteLen(self.positions) +
            byteLen(self.lookups) +
            byteLen(self.key_views) +
            byteLen(self.values) +
            byteLen(self.vector_views) +
            byteLen(self.bounded_projections) +
            byteLen(self.distances) +
            byteLen(self.error_bounds) +
            byteLen(self.score_bounds) +
            byteLen(self.flat_probes) +
            byteLen(self.flat_probe_merge) +
            byteLen(self.coverage_members) +
            byteLen(self.coverage_visited_words);
    }

    pub fn deinit(self: *SearchScratch, alloc: Allocator) void {
        self.global_subgroups.deinit(alloc);
        self.estimate.deinit(alloc);
        alloc.free(self.transformed_query);
        alloc.free(self.centroid);
        alloc.free(self.vector);
        alloc.free(self.vector_batch);
        alloc.free(self.member_ids);
        alloc.free(self.vector_ids);
        alloc.free(self.metadata);
        alloc.free(self.flags);
        alloc.free(self.positions);
        alloc.free(self.lookups);
        alloc.free(self.key_views);
        alloc.free(self.values);
        alloc.free(self.vector_views);
        alloc.free(self.bounded_projections);
        alloc.free(self.distances);
        alloc.free(self.error_bounds);
        alloc.free(self.score_bounds);
        alloc.free(self.flat_probes);
        alloc.free(self.flat_probe_merge);
        alloc.free(self.coverage_members);
        alloc.free(self.coverage_visited_words);
        self.* = undefined;
    }
};

fn byteLen(values: anytype) u64 {
    return @as(u64, @intCast(values.len * @sizeOf(std.meta.Child(@TypeOf(values)))));
}

fn addSliceGrowthBytes(comptime T: type, current_bytes: u64, current_len: usize, needed: usize) !u64 {
    if (needed <= current_len) return current_bytes;
    const growth_len = needed - current_len;
    const growth_bytes = std.math.mul(u64, @intCast(growth_len), @sizeOf(T)) catch return error.OutOfMemory;
    return std.math.add(u64, current_bytes, growth_bytes) catch return error.OutOfMemory;
}

test "SearchScratch grows error bounds with vector fetch capacity" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 4, 2, 2);
    defer scratch.deinit(alloc);

    try scratch.ensureVectorFetchCapacity(alloc, 5);

    try std.testing.expect(scratch.distances.len >= 5);
    try std.testing.expect(scratch.error_bounds.len >= 5);
    try std.testing.expect(scratch.vector_batch.len >= 4 * 5);
}

test "SearchScratch rerank shell does not allocate a full decode matrix" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 1536, 0, 0);
    defer scratch.deinit(alloc);
    try scratch.ensureRerankCapacity(alloc, 900);
    try std.testing.expectEqual(@as(usize, 0), scratch.vector_batch.len);
    try std.testing.expect(scratch.flags.len >= 900);
    try std.testing.expect(scratch.vector_views.len >= 900);
    try std.testing.expect(scratch.score_bounds.len >= 1800);
    const positions = scratch.positions.ptr;
    const distances = scratch.distances.ptr;
    try scratch.ensureVectorDecodeCapacity(alloc, 128);
    try std.testing.expectEqual(@as(usize, 128 * 1536), scratch.vector_batch.len);
    // Growing a decode batch cannot invalidate the already sliced selection
    // and scalar-result planes, including during authoritative fallback.
    try std.testing.expectEqual(positions, scratch.positions.ptr);
    try std.testing.expectEqual(distances, scratch.distances.ptr);
    try scratch.ensureVectorDecodeCapacity(alloc, 0);
    try std.testing.expectEqual(@as(usize, 128 * 1536), scratch.vector_batch.len);
    try scratch.ensureVectorDecodeCapacity(alloc, 900);
    try std.testing.expectEqual(@as(usize, 900 * 1536), scratch.vector_batch.len);
    try std.testing.expectEqual(positions, scratch.positions.ptr);
    try std.testing.expectEqual(distances, scratch.distances.ptr);
}

test "SearchScratch initial byte projection matches its initialized payload" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 1_536, 16, 64);
    defer scratch.deinit(alloc);
    try std.testing.expectEqual(
        try SearchScratch.initialBytes(1_536, 16, 64),
        scratch.bytes(),
    );
}

test "SearchScratch accounts coverage buffers and detects repeated nodes" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 4, 2, 2);
    defer scratch.deinit(alloc);

    const bytes_before = scratch.bytes();
    try scratch.ensureCoverageMemberCapacity(alloc, 8);
    try scratch.resetCoverageVisited(alloc, 130);

    try std.testing.expect(scratch.bytes() >= bytes_before +
        8 * @sizeOf(CoverageMember) +
        3 * @sizeOf(usize));
    try std.testing.expect(scratch.markCoverageNodeVisited(130, 130));
    try std.testing.expect(!scratch.markCoverageNodeVisited(130, 130));
    try std.testing.expect(!scratch.markCoverageNodeVisited(131, 130));

    scratch.clearExhaustiveWorkspace(alloc);
    try std.testing.expectEqual(@as(usize, 0), scratch.coverage_members.len);
    try std.testing.expectEqual(@as(usize, 0), scratch.lookups.len);
    try scratch.ensureVectorFetchCapacity(alloc, 5);
    try std.testing.expect(scratch.lookups.len >= 5);
}

test "SearchScratch accounts reusable flat frontier workspace" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 4, 2, 2);
    defer scratch.deinit(alloc);

    const bytes_before = scratch.bytes();
    try scratch.ensureFlatProbeCapacity(alloc, 4_097, true);

    try std.testing.expect(scratch.bytes() >= bytes_before +
        2 * 4_097 * @sizeOf(search_types.FlatCentroidProbe));
}

test "SearchScratch flat projection includes only centroid score planes" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 1_536, 16, 64);
    defer scratch.deinit(alloc);

    const frontier_only = try scratch.projectedBytesWithFlatProbeCapacity(10_000, false, 0);
    const with_block_scoring = try scratch.projectedBytesWithFlatProbeCapacity(10_000, false, 8_192);
    try std.testing.expectEqual(
        frontier_only + 2 * (8_192 - 64) * @sizeOf(f32),
        with_block_scoring,
    );

    try scratch.ensureFlatProbeCapacity(alloc, 10_000, false);
    try scratch.ensureFlatCentroidScoreCapacity(alloc, 8_192);
    try std.testing.expectEqual(with_block_scoring, scratch.bytes());
    try std.testing.expectEqual(@as(usize, 1_536 * 64), scratch.vector_batch.len);
}

test "SearchScratch vector fetch rejects dimension overflow before growth" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 2, 2, 2);
    defer scratch.deinit(alloc);
    const before = scratch.bytes();
    scratch.dims = std.math.maxInt(usize);

    try std.testing.expectError(error.OutOfMemory, scratch.ensureVectorFetchCapacity(alloc, 2));
    try std.testing.expectEqual(before, scratch.bytes());
}

test "SearchScratch pressure reclaim preserves bounded hot workspace" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 8, 4, 4);
    defer scratch.deinit(alloc);
    try scratch.ensureFlatProbeCapacity(alloc, 1_024, true);
    try scratch.ensureVectorFetchCapacity(alloc, 128);

    const reclaimed = scratch.reclaimRetainedWorkspace(alloc, std.math.maxInt(u64), 4);
    try std.testing.expect(reclaimed > 0);
    try std.testing.expectEqual(@as(usize, 0), scratch.flat_probes.len);
    try std.testing.expectEqual(@as(usize, 0), scratch.flat_probe_merge.len);
    try std.testing.expectEqual(@as(usize, 8), scratch.transformed_query.len);
    try std.testing.expectEqual(@as(usize, 4), scratch.member_ids.len);
    try std.testing.expectEqual(@as(usize, 4), scratch.flags.len);
}

test "SearchScratch trims oversized member and rerank buffers one allocation at a time" {
    const alloc = std.testing.allocator;
    var scratch = try SearchScratch.init(alloc, 8, 4, 4);
    defer scratch.deinit(alloc);
    try scratch.ensureMemberIdCapacity(alloc, 128);
    try scratch.ensureRerankCapacity(alloc, 128);
    const before = scratch.bytes();
    var released: u64 = 0;
    while (true) {
        const had_error_bounds = scratch.error_bounds.len != 0;
        const bytes = scratch.reclaimRetainedWorkspace(alloc, 1, 4);
        if (bytes == 0) break;
        if (had_error_bounds and scratch.error_bounds.len == 0)
            try std.testing.expectEqual(128 * @sizeOf(f32), bytes);
        released += bytes;
    }
    try std.testing.expectEqual(before - scratch.bytes(), released);
    try std.testing.expectEqual(0, scratch.member_ids.len);
    try std.testing.expectEqual(0, scratch.flags.len);
    try scratch.ensureMemberIdCapacity(alloc, 128);
    try scratch.ensureRerankCapacity(alloc, 128);
    try std.testing.expectEqual(before, scratch.bytes());
}

fn estimateScratchBytes(scratch: *const quantizer.RaBitQuantizer.EstimateScratch) u64 {
    return byteLen(scratch.query_diff) +
        byteLen(scratch.q1) +
        byteLen(scratch.q2) +
        byteLen(scratch.q3) +
        byteLen(scratch.q4);
}

pub fn requestHasExtraFilters(
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
) bool {
    return req.key_predicate != null or req.filter_prefix.len > 0 or
        req.distance_over != null or
        req.distance_under != null or
        !filter_state.isTrivial();
}

pub fn exactDistanceToStoredVector(
    metric: types.HBCConfig,
    query: []const f32,
    query_measure: f32,
    candidate: []const f32,
) f32 {
    return vec.distanceToQuery(query, query_measure, candidate, metric.metric);
}

pub fn exactDistancesToStoredVectors(
    metric: types.HBCConfig,
    query: []const f32,
    query_measure: f32,
    candidates: []const []const f32,
    distances: []f32,
) void {
    std.debug.assert(candidates.len <= distances.len);
    switch (metric.metric) {
        .l2_squared => vec.batchL2SquaredDistance(query, candidates, distances),
        .inner_product => {
            vec.batchDot(query, candidates, distances);
            for (distances[0..candidates.len]) |*distance| distance.* = -distance.*;
        },
        .cosine => {
            if (query_measure == 0) {
                @memset(distances[0..candidates.len], 1.0);
                return;
            }
            vec.batchDot(query, candidates, distances);
            for (distances[0..candidates.len], candidates[0..candidates.len]) |*distance, candidate| {
                const candidate_norm = vec.norm(candidate);
                distance.* = if (candidate_norm == 0.0) 1.0 else 1.0 - (distance.* / (query_measure * candidate_norm));
            }
        },
    }
}

/// Request-path variant. Keep cancellation latency bounded even when a leaf
/// or rerank window is large; maintenance/debug callers retain the vectorized
/// helper above.
pub fn exactDistancesToStoredVectorsCancellable(
    metric: types.HBCConfig,
    query: []const f32,
    query_measure: f32,
    candidates: []const []const f32,
    distances: []f32,
    cancellation: ?@import("search_types.zig").CancellationToken,
) !void {
    return exactDistancesToStoredVectorsWithCancellationCheck(
        metric,
        query,
        query_measure,
        candidates,
        distances,
        CancellationCheck{ .token = cancellation },
    );
}

const exact_distance_cancellation_stride = 64;

const CancellationCheck = struct {
    token: ?@import("search_types.zig").CancellationToken,

    inline fn check(self: @This()) !void {
        if (self.token) |token| {
            if (token.isCancelled()) return error.Cancelled;
        }
    }
};

fn exactDistancesToStoredVectorsWithCancellationCheck(
    metric: types.HBCConfig,
    query: []const f32,
    query_measure: f32,
    candidates: []const []const f32,
    distances: []f32,
    cancellation_check: anytype,
) !void {
    std.debug.assert(candidates.len <= distances.len);
    for (candidates, 0..) |candidate, i| {
        if (i % exact_distance_cancellation_stride == 0) try cancellation_check.check();
        distances[i] = exactDistanceToStoredVector(metric, query, query_measure, candidate);
    }
}

test "exact cosine distance includes candidate norm" {
    const metric = types.HBCConfig{ .dims = 2, .metric = .cosine };
    const query = [_]f32{ 1.0, 0.0 };
    const same_direction_large = [_]f32{ 10.0, 0.0 };
    const orthogonal = [_]f32{ 0.0, 2.0 };
    const query_measure = vec.norm(&query);

    try std.testing.expectApproxEqAbs(
        @as(f32, 0.0),
        exactDistanceToStoredVector(metric, &query, query_measure, &same_direction_large),
        1e-6,
    );
    try std.testing.expectApproxEqAbs(
        @as(f32, 1.0),
        exactDistanceToStoredVector(metric, &query, query_measure, &orthogonal),
        1e-6,
    );

    var distances: [2]f32 = undefined;
    exactDistancesToStoredVectors(metric, &query, query_measure, &.{ &same_direction_large, &orthogonal }, &distances);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), distances[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), distances[1], 1e-6);
}

test "cancellable exact distances honor preexisting cancellation" {
    const metric = types.HBCConfig{ .dims = 2, .metric = .l2_squared };
    const query = [_]f32{ 0.0, 0.0 };
    const candidate = [_]f32{ 1.0, 1.0 };
    var candidates: [128][]const f32 = undefined;
    for (&candidates) |*slot| slot.* = &candidate;
    var distances: [128]f32 = undefined;
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(
        error.Cancelled,
        exactDistancesToStoredVectorsCancellable(metric, &query, 0, &candidates, &distances, .fromAtomic(&cancelled)),
    );
}

test "cancellable exact distances stop at a mid-batch checkpoint" {
    const CancelAtSecondCheckpoint = struct {
        calls: usize = 0,

        fn check(self: *@This()) !void {
            self.calls += 1;
            if (self.calls == 2) return error.Cancelled;
        }
    };

    const metric = types.HBCConfig{ .dims = 2, .metric = .l2_squared };
    const query = [_]f32{ 0.0, 0.0 };
    const candidate = [_]f32{ 1.0, 1.0 };
    var candidates: [exact_distance_cancellation_stride * 2][]const f32 = undefined;
    for (&candidates) |*slot| slot.* = &candidate;
    var distances: [candidates.len]f32 = undefined;
    @memset(&distances, std.math.nan(f32));
    var cancellation_check = CancelAtSecondCheckpoint{};

    try std.testing.expectError(
        error.Cancelled,
        exactDistancesToStoredVectorsWithCancellationCheck(
            metric,
            &query,
            0,
            &candidates,
            &distances,
            &cancellation_check,
        ),
    );
    try std.testing.expectEqual(@as(usize, 2), cancellation_check.calls);
    for (distances[0..exact_distance_cancellation_stride]) |distance| {
        try std.testing.expectEqual(@as(f32, 2.0), distance);
    }
    for (distances[exact_distance_cancellation_stride..]) |distance| {
        try std.testing.expect(std.math.isNan(distance));
    }
}

test "SearchScratch ordinary growth is rejected before allocating or retaining a decode matrix" {
    const Gate = struct {
        limit: u64,
        admitted: u64 = 0,
        fn reserve(ctx: *anyopaque, bytes: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (bytes > self.limit) return error.ResourceBudgetExceeded;
            self.admitted = bytes;
        }
    };
    const a = std.testing.allocator;
    var scratch = try SearchScratch.init(a, 1536, 16, 64);
    defer scratch.deinit(a);
    const before = scratch.bytes();
    var gate = Gate{ .limit = before + 1024 };
    scratch.admission = .{ .context = &gate, .reserve = Gate.reserve };
    const original = scratch.vector_batch.ptr;
    try std.testing.expectError(error.ResourceBudgetExceeded, scratch.ensureVectorDecodeCapacity(a, 1000));
    try std.testing.expectEqual(before, scratch.bytes());
    try std.testing.expectEqual(original, scratch.vector_batch.ptr);
    try scratch.ensureScoreCapacity(a, 100);
    try std.testing.expectEqual(gate.admitted, scratch.bytes());
    gate.limit += 1536 * 128 * 4;
    try scratch.ensureVectorDecodeCapacity(a, 128);
    try std.testing.expectEqual(gate.admitted, scratch.bytes());
}
