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

//! RaBitQ Quantizer - quantizes vectors into 1 bit per dimension.
//!
//! Port of antfly/lib/vector/quantize/rabitquantizer.go.
//!
//! Reference: "RaBitQ: Quantizing High-Dimensional Vectors with a Theoretical Error Bound
//! for Approximate Nearest Neighbor Search" by Jianyang Gao & Cheng Long.

const std = @import("std");
const math = std.math;
const Allocator = std.mem.Allocator;
const rabitq = @import("rabitq.zig");
const vec = @import("vector.zig");
const proto = @import("proto.zig");
const rqx = @import("rabitq_ex.zig");
const go_rand = @import("go_rand.zig");

/// Borrowed request-lifecycle signal for long quantizer scans. Keeping the
/// callback transport-neutral lets storage and serverless runtimes share the
/// kernel without exposing either runtime's token representation.
pub const CancellationToken = struct {
    ptr: *const anyopaque,
    is_cancelled_fn: *const fn (*const anyopaque) bool,

    pub fn check(self: CancellationToken) !void {
        if (self.is_cancelled_fn(self.ptr)) return error.Canceled;
    }
};

const estimate_cancellation_stride = 64;
/// Ascending, disjoint half-open physical row ranges. A range scan retains the
/// full leaf centroid and prepares the query only once, without visiting gaps.
pub const ScoreRange = struct { start: usize, end: usize };

/// Bit products for up to one cancellation stride of accepted rows. Acceptance
/// is evaluated for the whole batch, in row order, before its first score is
/// written, so `accepts` must not depend on earlier `write` calls.
const BitProductBatch = struct {
    rows: [estimate_cancellation_stride]usize = undefined,
    products: [estimate_cancellation_stride]u32 = undefined,
    len: usize = 0,

    fn load(self: *BitProductBatch, qs: *const proto.RaBitQuantizedVectorSet, planes: [4][]const u64, output: anytype, start: usize, end: usize) void {
        std.debug.assert(end - start <= estimate_cancellation_stride);
        self.len = 0;
        for (start..end) |row| {
            if (!acceptsScore(output, row)) continue;
            self.rows[self.len] = row;
            self.len += 1;
        }
        rabitq.bitProducts(qs.codes.data, planes[0].len, self.rows[0..self.len], planes, self.products[0..self.len]);
    }
};

fn acceptsScore(output: anytype, index: usize) bool {
    const T = switch (@typeInfo(@TypeOf(output))) {
        .pointer => |p| p.child,
        else => @TypeOf(output),
    };
    if (comptime @hasDecl(T, "accepts")) return output.accepts(index);
    return true;
}
const query_quantization_simd_width = 8;
const QueryQuantizationSimdF32 = @Vector(query_quantization_simd_width, f32);
const QueryQuantizationSimdU32 = @Vector(query_quantization_simd_width, u32);

pub const QueryPacking = enum { lanes, reduce, mask };

fn packedQueryByte(values: QueryQuantizationSimdU32, comptime bit: u5, mode: QueryPacking) u8 {
    const bits = (values >> @as(@Vector(8, u5), @splat(bit))) & @as(QueryQuantizationSimdU32, @splat(1));
    return switch (mode) {
        .reduce => @intCast(@reduce(.Or, bits << @as(@Vector(8, u5), .{ 7, 6, 5, 4, 3, 2, 1, 0 }))),
        .mask => @bitReverse(@as(u8, @bitCast(@as(@Vector(8, u1), @truncate(bits))))),
        .lanes => unreachable,
    };
}

fn quantizeQueryPlanes(
    query_diff: []const f32,
    unbias: []const f32,
    min_val: f32,
    delta: f32,
    q1: []u64,
    q2: []u64,
    q3: []u64,
    q4: []u64,
    cancellation: ?CancellationToken,
    packing: QueryPacking,
) !u64 {
    std.debug.assert(query_diff.len == unbias.len);
    const width = rabitq.codeWidth(query_diff.len);
    std.debug.assert(q1.len == width);
    std.debug.assert(q2.len == width);
    std.debug.assert(q3.len == width);
    std.debug.assert(q4.len == width);

    const min_vec: QueryQuantizationSimdF32 = @splat(min_val);
    const delta_vec: QueryQuantizationSimdF32 = @splat(delta);
    const max_vec: QueryQuantizationSimdF32 = @splat(15.0);
    var quantized_sum: u64 = 0;

    for (0..width) |word_index| {
        if (cancellation) |token| try token.check();

        const start = word_index * 64;
        const end = @min(start + 64, query_diff.len);
        var quantized1: u64 = 0;
        var quantized2: u64 = 0;
        var quantized3: u64 = 0;
        var quantized4: u64 = 0;
        var d = start;

        if (delta != 0) {
            while (d + query_quantization_simd_width <= end) : (d += query_quantization_simd_width) {
                const diff_vec: QueryQuantizationSimdF32 = query_diff[d..][0..query_quantization_simd_width].*;
                const unbias_vec: QueryQuantizationSimdF32 = unbias[d..][0..query_quantization_simd_width].*;
                const quantized_float = @min(@floor((diff_vec - min_vec) / delta_vec + unbias_vec), max_vec);
                const quantized: QueryQuantizationSimdU32 = @intFromFloat(quantized_float);

                if (packing == .lanes) {
                    inline for (0..query_quantization_simd_width) |lane| {
                        const q_val: u64 = quantized[lane];
                        quantized_sum += q_val;
                        quantized1 = (quantized1 << 1) | (q_val & 1);
                        quantized2 = (quantized2 << 1) | ((q_val & 2) >> 1);
                        quantized3 = (quantized3 << 1) | ((q_val & 4) >> 2);
                        quantized4 = (quantized4 << 1) | ((q_val & 8) >> 3);
                    }
                } else {
                    // Preserve the exact float arithmetic above and MSB-first
                    // representation. Pack eight lanes without scalar extracts.
                    quantized_sum += @reduce(.Add, quantized);
                    quantized1 = (quantized1 << 8) | packedQueryByte(quantized, 0, packing);
                    quantized2 = (quantized2 << 8) | packedQueryByte(quantized, 1, packing);
                    quantized3 = (quantized3 << 8) | packedQueryByte(quantized, 2, packing);
                    quantized4 = (quantized4 << 8) | packedQueryByte(quantized, 3, packing);
                }
            }

            while (d < end) : (d += 1) {
                var q_val: u64 = @intFromFloat(@floor((query_diff[d] - min_val) / delta + unbias[d]));
                q_val = @min(q_val, 15);
                quantized_sum += q_val;
                quantized1 = (quantized1 << 1) | (q_val & 1);
                quantized2 = (quantized2 << 1) | ((q_val & 2) >> 1);
                quantized3 = (quantized3 << 1) | ((q_val & 4) >> 2);
                quantized4 = (quantized4 << 1) | ((q_val & 8) >> 3);
            }
        }

        const word_dims = end - start;
        if (word_dims < 64) {
            const shift: u6 = @intCast(64 - word_dims);
            quantized1 <<= shift;
            quantized2 <<= shift;
            quantized3 <<= shift;
            quantized4 <<= shift;
        }
        q1[word_index] = quantized1;
        q2[word_index] = quantized2;
        q3[word_index] = quantized3;
        q4[word_index] = quantized4;
    }

    return quantized_sum;
}

/// RaBitQuantizer quantizes vectors into 1 bit per dimension.
///
/// Thread-safe: can be cached and reused across threads.
pub const RaBitQuantizer = struct {
    dims: usize,
    query_packing: QueryPacking = .lanes,
    sqrt_dims: f32,
    sqrt_dims_inv: f32,
    /// Random offsets in [0, 1) to remove bias when quantizing query vectors.
    unbias: []f32,
    distance_metric: vec.DistanceMetric,
    alloc: Allocator,
    /// When nonzero, quantize* also writes extended RaBitQ codes with this
    /// many bits per dimension into the set's `ex_*` columns (see
    /// `ExEstimator`). Callers should rotate vectors first, as the extended
    /// codes assume a random rotation.
    ex_bits: u8 = 0,

    /// Creates a new RaBitQ quantizer.
    ///
    /// The seed is used to generate pseudo-random values for the algorithm.
    /// Quantizers must be recreated with the same seed to search existing quantized sets.
    pub fn init(alloc: Allocator, dims: usize, seed: u64, distance_metric: vec.DistanceMetric) !RaBitQuantizer {
        std.debug.assert(dims > 0);

        // Match Go's math/rand/v2 rand.New(rand.NewPCG(seed, 1048)).
        var rng = go_rand.GoPcg.init(seed, 1048);

        const unbias = try alloc.alloc(f32, dims);
        for (unbias) |*u| {
            u.* = rng.float32();
        }

        const sqrt_dims: f32 = @sqrt(@as(f32, @floatFromInt(dims)));
        return .{
            .dims = dims,
            .sqrt_dims = sqrt_dims,
            .sqrt_dims_inv = 1.0 / sqrt_dims,
            .unbias = unbias,
            .distance_metric = distance_metric,
            .alloc = alloc,
        };
    }

    pub fn deinit(self: *RaBitQuantizer) void {
        self.alloc.free(self.unbias);
        self.* = undefined;
    }

    pub const EstimateScratch = struct {
        prepare_epoch: u64 = 0,
        query_diff: []f32,
        q1: []u64,
        q2: []u64,
        q3: []u64,
        q4: []u64,

        pub fn init(alloc: Allocator, dims: usize) !EstimateScratch {
            const width = rabitq.codeWidth(dims);
            const query_diff = try alloc.alloc(f32, dims);
            errdefer alloc.free(query_diff);
            const q1 = try alloc.alloc(u64, width);
            errdefer alloc.free(q1);
            const q2 = try alloc.alloc(u64, width);
            errdefer alloc.free(q2);
            const q3 = try alloc.alloc(u64, width);
            errdefer alloc.free(q3);
            const q4 = try alloc.alloc(u64, width);
            errdefer alloc.free(q4);
            return .{
                .query_diff = query_diff,
                .q1 = q1,
                .q2 = q2,
                .q3 = q3,
                .q4 = q4,
            };
        }

        pub fn deinit(self: *EstimateScratch, alloc: Allocator) void {
            alloc.free(self.query_diff);
            alloc.free(self.q1);
            alloc.free(self.q2);
            alloc.free(self.q3);
            alloc.free(self.q4);
            self.* = undefined;
        }
    };

    /// Quantizes a set of vectors relative to a centroid.
    /// Returns a new RaBitQuantizedVectorSet.
    pub fn quantize(
        self: *const RaBitQuantizer,
        centroid: []const f32,
        vectors: []const f32,
        count: usize,
    ) !proto.RaBitQuantizedVectorSet {
        const width = rabitq.codeWidth(self.dims);

        // Allocate output buffers.
        const codes = try self.alloc.alloc(u64, count * width);
        errdefer self.alloc.free(codes);
        const code_counts = try self.alloc.alloc(u32, count);
        errdefer self.alloc.free(code_counts);
        const centroid_distances = try self.alloc.alloc(f32, count);
        errdefer self.alloc.free(centroid_distances);
        const quantized_dot_products = try self.alloc.alloc(f32, count);
        errdefer self.alloc.free(quantized_dot_products);

        // Allocate temp space for normalized vectors.
        const temp_diffs = try self.alloc.alloc(f32, count * self.dims);
        defer self.alloc.free(temp_diffs);

        // Step 1: Compute differences from centroid and normalize.
        for (0..count) |i| {
            const v = vectors[i * self.dims ..][0..self.dims];
            const diff = temp_diffs[i * self.dims ..][0..self.dims];

            // diff = v - centroid
            vec.subTo(diff, v, centroid);

            // Compute ||v - centroid||
            const dist = vec.norm(diff);
            centroid_distances[i] = dist;

            // Normalize to unit vector: diff /= ||diff||
            if (dist != 0) {
                vec.scale(1.0 / dist, diff);
            }
        }

        // Step 3 & 4: Quantize unit vectors into codes and compute dot products.
        rabitq.quantizeVectors(
            temp_diffs,
            codes,
            quantized_dot_products,
            code_counts,
            self.sqrt_dims_inv,
            count,
            self.dims,
            width,
        );

        // Compute centroid dot products (for InnerProduct/Cosine).
        var centroid_dot_products: []f32 = &.{};
        errdefer self.alloc.free(centroid_dot_products);
        var centroid_norm: f32 = 0;
        if (self.distance_metric != .l2_squared) {
            centroid_dot_products = try self.alloc.alloc(f32, count);
            for (0..count) |i| {
                const v = vectors[i * self.dims ..][0..self.dims];
                centroid_dot_products[i] = vec.dot(v, centroid);
            }
            centroid_norm = vec.norm(centroid);
        }

        const centroid_copy = try self.alloc.dupe(f32, centroid);
        errdefer self.alloc.free(centroid_copy);

        var result: proto.RaBitQuantizedVectorSet = .{
            .metric = self.distance_metric,
            .centroid = centroid_copy,
            .codes = .{
                .count = @intCast(count),
                .width = @intCast(width),
                .data = codes,
            },
            .code_counts = code_counts,
            .centroid_distances = centroid_distances,
            .quantized_dot_products = quantized_dot_products,
            .centroid_dot_products = centroid_dot_products,
            .centroid_norm = centroid_norm,
        };
        if (self.ex_bits > 0) {
            // The errdefers above own every other buffer; free only the
            // extended columns here.
            errdefer self.clearEx(&result);
            try self.fillEx(&result, temp_diffs, 0, count);
        }
        return result;
    }

    /// Writes extended codes for rows `start..start + count` from their unit
    /// residuals, growing the `ex_*` columns to `start + count` rows.
    fn fillEx(self: *const RaBitQuantizer, qs: *proto.RaBitQuantizedVectorSet, units: []const f32, start: usize, count: usize) !void {
        const codec = try rqx.Codec.init(self.dims, self.ex_bits, self.distance_metric);
        const w = proto.RaBitQuantizedVectorSet.exWordsPerRow(self.dims, self.ex_bits);
        const total = start + count;
        qs.ex_codes = try resizeSlice(u64, self.alloc, qs.ex_codes, total * w);
        qs.ex_factors = try resizeSlice(f32, self.alloc, qs.ex_factors, total * 2);
        qs.ex_bits = self.ex_bits;
        _ = try self.encodeExtendedRows(qs, units, start, count, codec, w, self.ex_bits == 4 and count >= 16 and self.dims >= 128);
    }

    // A single invocation has one origin and one codec. Only encodeUnit's
    // outputs are interchangeable. Distances and document rows stay separate.
    fn encodeExtendedRows(self: *const RaBitQuantizer, qs: *proto.RaBitQuantizedVectorSet, units: []const f32, start: usize, count: usize, codec: rqx.Codec, w: usize, reuse: bool) !usize {
        // Two ways keep interleaved duplicates from evicting each other
        // on the first collision, with 1 KiB of batch-local scratch.
        var slots: [128][2]u32 = undefined;
        if (reuse) @memset(&slots, .{ 0, 0 });
        var hits: usize = 0;
        rows: for (0..count) |i| {
            const row = start + i;
            const words = qs.ex_codes[row * w ..][0..w];
            const unit = units[i * self.dims ..][0..self.dims];
            if (reuse and i < std.math.maxInt(u32)) {
                const bytes = std.mem.sliceAsBytes(unit);
                const slot = &slots[@as(u7, @truncate(std.hash.Wyhash.hash(0, bytes[0..16])))];
                for (slot.*) |stored| {
                    if (stored == 0) break;
                    const prev: usize = stored - 1;
                    const other = units[prev * self.dims ..][0..self.dims];
                    if (std.mem.eql(u8, bytes, std.mem.sliceAsBytes(other))) {
                        const src = start + prev;
                        @memcpy(words, qs.ex_codes[src * w ..][0..w]);
                        @memcpy(qs.ex_factors[row * 2 ..][0..2], qs.ex_factors[src * 2 ..][0..2]);
                        hits += 1;
                        continue :rows;
                    }
                }
                slot[1] = slot[0];
                slot[0] = @intCast(i + 1);
            }
            @memset(words, 0);
            const code = std.mem.sliceAsBytes(words)[0..codec.codeBytes()];
            const f = try codec.encodeUnit(self.alloc, unit, code);
            qs.ex_factors[row * 2] = f.inv;
            qs.ex_factors[row * 2 + 1] = f.cos;
        }
        return hits;
    }

    fn clearEx(self: *const RaBitQuantizer, qs: *proto.RaBitQuantizedVectorSet) void {
        if (qs.ex_codes.len > 0) self.alloc.free(qs.ex_codes);
        if (qs.ex_factors.len > 0) self.alloc.free(qs.ex_factors);
        qs.ex_codes = &.{};
        qs.ex_factors = &.{};
        qs.ex_bits = 0;
    }

    pub fn quantizeInto(
        self: *const RaBitQuantizer,
        qs: *proto.RaBitQuantizedVectorSet,
        centroid: []const f32,
        vectors: []const f32,
        count: usize,
    ) !void {
        const width = rabitq.codeWidth(self.dims);
        qs.metric = self.distance_metric;
        qs.centroid = try resizeSlice(f32, self.alloc, qs.centroid, centroid.len);
        @memcpy(qs.centroid, centroid);

        qs.codes.data = try resizeSlice(u64, self.alloc, qs.codes.data, count * width);
        qs.codes.count = @intCast(count);
        qs.codes.width = @intCast(width);
        qs.code_counts = try resizeSlice(u32, self.alloc, qs.code_counts, count);
        qs.centroid_distances = try resizeSlice(f32, self.alloc, qs.centroid_distances, count);
        qs.quantized_dot_products = try resizeSlice(f32, self.alloc, qs.quantized_dot_products, count);

        const temp_diffs = try self.alloc.alloc(f32, count * self.dims);
        defer self.alloc.free(temp_diffs);

        for (0..count) |i| {
            const v = vectors[i * self.dims ..][0..self.dims];
            const diff = temp_diffs[i * self.dims ..][0..self.dims];
            vec.subTo(diff, v, centroid);
            const dist = vec.norm(diff);
            qs.centroid_distances[i] = dist;
            if (dist != 0) vec.scale(1.0 / dist, diff);
        }

        rabitq.quantizeVectors(
            temp_diffs,
            qs.codes.data,
            qs.quantized_dot_products,
            qs.code_counts,
            self.sqrt_dims_inv,
            count,
            self.dims,
            width,
        );
        if (self.ex_bits > 0) try self.fillEx(qs, temp_diffs, 0, count) else self.clearEx(qs);

        if (self.distance_metric != .l2_squared) {
            qs.centroid_dot_products = try resizeSlice(f32, self.alloc, qs.centroid_dot_products, count);
            for (0..count) |i| {
                const v = vectors[i * self.dims ..][0..self.dims];
                qs.centroid_dot_products[i] = vec.dot(v, centroid);
            }
            qs.centroid_norm = vec.norm(centroid);
        } else {
            if (qs.centroid_dot_products.len > 0) {
                self.alloc.free(qs.centroid_dot_products);
                qs.centroid_dot_products = &.{};
            }
            qs.centroid_norm = 0;
        }
    }

    pub fn quantizeWithSet(
        self: *const RaBitQuantizer,
        qs: *proto.RaBitQuantizedVectorSet,
        vectors: []const f32,
        count: usize,
    ) !void {
        const width = rabitq.codeWidth(self.dims);
        const old_count = qs.getCount();
        const new_count = old_count + count;
        // Extend multi-bit codes only when every existing row has them;
        // otherwise drop them so the set stays consistent (a refresh
        // re-quantizes the whole set).
        const extend_ex = self.ex_bits > 0 and (old_count == 0 or (qs.hasEx() and qs.ex_bits == self.ex_bits));

        qs.codes.data = try resizeSlice(u64, self.alloc, qs.codes.data, new_count * width);
        qs.codes.count = @intCast(new_count);
        qs.codes.width = @intCast(width);
        qs.code_counts = try resizeSlice(u32, self.alloc, qs.code_counts, new_count);
        qs.centroid_distances = try resizeSlice(f32, self.alloc, qs.centroid_distances, new_count);
        qs.quantized_dot_products = try resizeSlice(f32, self.alloc, qs.quantized_dot_products, new_count);

        if (self.distance_metric != .l2_squared) {
            qs.centroid_dot_products = try resizeSlice(f32, self.alloc, qs.centroid_dot_products, new_count);
            for (0..count) |i| {
                const v = vectors[i * self.dims ..][0..self.dims];
                qs.centroid_dot_products[old_count + i] = vec.dot(v, qs.centroid);
            }
        } else {
            // A borrowed/persisted L2 directory can materialize legacy zero
            // centroid dots. Appending only extends the arrays L2 actually
            // uses; retaining this old-length optional array makes the next
            // checkpoint invalid even though all distance data is current.
            if (qs.centroid_dot_products.len != 0) {
                self.alloc.free(qs.centroid_dot_products);
                qs.centroid_dot_products = &.{};
            }
            qs.centroid_norm = 0;
        }

        const temp_diffs = try self.alloc.alloc(f32, count * self.dims);
        defer self.alloc.free(temp_diffs);

        for (0..count) |i| {
            const v = vectors[i * self.dims ..][0..self.dims];
            const diff = temp_diffs[i * self.dims ..][0..self.dims];
            vec.subTo(diff, v, qs.centroid);
            const dist = vec.norm(diff);
            qs.centroid_distances[old_count + i] = dist;
            if (dist != 0) vec.scale(1.0 / dist, diff);
        }

        rabitq.quantizeVectors(
            temp_diffs,
            qs.codes.data[old_count * width ..],
            qs.quantized_dot_products[old_count..],
            qs.code_counts[old_count..],
            self.sqrt_dims_inv,
            count,
            self.dims,
            width,
        );
        if (extend_ex) try self.fillEx(qs, temp_diffs, old_count, count) else self.clearEx(qs);
    }

    /// Estimates distances from a query vector to all vectors in the quantized set.
    ///
    /// Fills `distances` and `error_bounds` slices (caller-allocated, length = set.getCount()).
    pub fn estimateDistances(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        distances: []f32,
        error_bounds: []f32,
    ) !void {
        return self.estimateDistancesCancellable(qs, query_vector, distances, error_bounds, null);
    }

    pub fn estimateDistancesCancellable(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        distances: []f32,
        error_bounds: []f32,
        cancellation: ?CancellationToken,
    ) !void {
        var scratch = try EstimateScratch.init(self.alloc, self.dims);
        defer scratch.deinit(self.alloc);
        try self.estimateDistancesWithScratchCancellable(qs, query_vector, distances, error_bounds, &scratch, cancellation);
    }

    pub fn estimateDistancesWithScratch(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        distances: []f32,
        error_bounds: []f32,
        scratch: *EstimateScratch,
    ) !void {
        return self.estimateDistancesWithScratchCancellable(qs, query_vector, distances, error_bounds, scratch, null);
    }

    pub fn estimateDistancesWithScratchCancellable(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        distances: []f32,
        error_bounds: []f32,
        scratch: *EstimateScratch,
        cancellation: ?CancellationToken,
    ) !void {
        const Output = struct {
            distances: []f32,
            errors: []f32,
            pub fn write(out: @This(), i: usize, distance: f32, bound: f32) void {
                out.distances[i] = distance;
                out.errors[i] = bound;
            }
        };
        return self.estimateDistancesTo(qs, query_vector, scratch, cancellation, Output{ .distances = distances, .errors = error_bounds });
    }

    /// Statically dispatched score consumer. Native scans can admit a small
    /// register/cache-local batch directly, without materializing a leaf-sized
    /// pair of scalar arrays. Arithmetic and cancellation match the array API.
    pub fn estimateDistancesTo(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        scratch: *EstimateScratch,
        cancellation: ?CancellationToken,
        output: anytype,
    ) !void {
        return self.estimateSelectedDistancesTo(qs, query_vector, scratch, cancellation, false, &.{}, output);
    }

    /// Validate the entire plan before emitting scores. Empty plans do no query
    /// preparation; cancellation is still observed. Output indices remain the
    /// original physical positions, so callers can preserve ID and tie order.
    pub fn estimateDistancesInRangesTo(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        scratch: *EstimateScratch,
        cancellation: ?CancellationToken,
        ranges: []const ScoreRange,
        output: anytype,
    ) !void {
        try validateScoreRanges(qs, cancellation, ranges);
        if (ranges.len == 0) return;
        return self.estimateSelectedDistancesTo(qs, query_vector, scratch, cancellation, true, ranges, output);
    }

    fn validateScoreRanges(qs: *const proto.RaBitQuantizedVectorSet, cancellation: ?CancellationToken, ranges: []const ScoreRange) !void {
        if (cancellation) |token| try token.check();
        var previous_end: usize = 0;
        for (ranges, 0..) |range, ordinal| {
            if (ordinal % estimate_cancellation_stride == 0) if (cancellation) |token| try token.check();
            if (range.start < previous_end or range.start >= range.end or range.end > qs.getCount())
                return error.InvalidScoreRanges;
            previous_end = range.end;
        }
    }

    /// Borrows both the immutable scoring origin and scratch planes. The caller
    /// must retain them until the last chunk is scored. Preparing another query
    /// in the same scratch invalidates this value, including a zero-diff query.
    pub const PreparedEstimate = struct {
        quantizer: *const RaBitQuantizer,
        scratch: *const EstimateScratch,
        epoch: u64,
        centroid: []const f32,
        centroid_norm: f32,
        query_centroid_distance: f32,
        squared_centroid_norm: f32 = 0,
        query_centroid_dot_product: f32 = 0,
        term1_scale: f32 = 0,
        term2_scale: f32 = 0,
        term34: f32 = 0,
    };

    pub fn estimatePreparedDistancesInRangesTo(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        prepared: PreparedEstimate,
        cancellation: ?CancellationToken,
        ranges: []const ScoreRange,
        output: anytype,
    ) !void {
        if (cancellation) |token| try token.check();
        if (prepared.scratch.prepare_epoch != prepared.epoch) return error.StalePreparedEstimate;
        if (prepared.quantizer != self or qs.metric != self.distance_metric or
            qs.codes.width != rabitq.codeWidth(self.dims) or
            @as(u32, @bitCast(qs.centroid_norm)) != @as(u32, @bitCast(prepared.centroid_norm)) or
            !std.mem.eql(u8, std.mem.sliceAsBytes(qs.centroid), std.mem.sliceAsBytes(prepared.centroid)))
            return error.IncompatiblePreparedEstimate;
        try validateScoreRanges(qs, cancellation, ranges);
        if (ranges.len == 0) return;
        return self.scorePreparedRanges(qs, prepared, cancellation, ranges, output);
    }

    fn estimateSelectedDistancesTo(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        scratch: *EstimateScratch,
        cancellation: ?CancellationToken,
        comptime selected: bool,
        ranges: []const ScoreRange,
        output: anytype,
    ) !void {
        if (cancellation) |token| try token.check();
        const count = qs.getCount();
        const all = [_]ScoreRange{.{ .start = 0, .end = count }};
        const score_ranges = if (selected) ranges else &all;
        const prepared = try self.prepareEstimate(qs, query_vector, scratch, cancellation);
        return self.scorePreparedRanges(qs, prepared, cancellation, score_ranges, output);
    }

    pub fn prepareEstimate(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        query_vector: []const f32,
        scratch: *EstimateScratch,
        cancellation: ?CancellationToken,
    ) !PreparedEstimate {
        if (cancellation) |token| try token.check();
        const width = rabitq.codeWidth(self.dims);
        if (qs.metric != self.distance_metric or qs.codes.width != width or
            qs.centroid.len != self.dims or query_vector.len != self.dims or
            scratch.query_diff.len < self.dims or scratch.q1.len < width or
            scratch.q2.len < width or scratch.q3.len < width or scratch.q4.len < width)
            return error.IncompatiblePreparedEstimate;
        scratch.prepare_epoch = std.math.add(u64, scratch.prepare_epoch, 1) catch return error.EstimateScratchExhausted;
        const temp_query_diff = scratch.query_diff[0..self.dims];
        const temp_q1 = scratch.q1[0..width];
        const temp_q2 = scratch.q2[0..width];
        const temp_q3 = scratch.q3[0..width];
        const temp_q4 = scratch.q4[0..width];

        // Normalize query vector relative to centroid.
        vec.subTo(temp_query_diff, query_vector, qs.centroid);
        const query_centroid_distance = vec.norm(temp_query_diff);
        var prepared = PreparedEstimate{
            .quantizer = self,
            .scratch = scratch,
            .epoch = scratch.prepare_epoch,
            .centroid = qs.centroid,
            .centroid_norm = qs.centroid_norm,
            .query_centroid_distance = query_centroid_distance,
        };
        if (query_centroid_distance == 0) return prepared;

        var squared_centroid_norm: f32 = 0;
        var query_centroid_dot_product: f32 = 0;
        if (self.distance_metric != .l2_squared) {
            query_centroid_dot_product = vec.dot(query_vector, qs.centroid);
            squared_centroid_norm = qs.centroid_norm * qs.centroid_norm;
        }

        // Normalize query diff to unit vector.
        vec.scale(1.0 / query_centroid_distance, temp_query_diff);

        // Find min/max for 4-bit quantization.
        const mm = vec.minMax(temp_query_diff);
        const min_val = mm.min;
        const max_val = mm.max;

        const quantized_range: f32 = 15.0;
        const delta = (max_val - min_val) / quantized_range;

        // Quantize query to 4-bit sub-codes once per scoring origin, including
        // leaves spread over multiple chunks. Keep the work SIMD even though the
        // four bit planes retain the existing MSB-first wire representation.
        const quantized_sum = try quantizeQueryPlanes(
            temp_query_diff,
            self.unbias,
            min_val,
            delta,
            temp_q1,
            temp_q2,
            temp_q3,
            temp_q4,
            cancellation,
            self.query_packing,
        );

        const delta_scale = delta * self.sqrt_dims_inv;
        const term1_scale = 2.0 * delta_scale;
        const term2_scale = 2.0 * min_val * self.sqrt_dims_inv;
        const term34 = delta_scale * @as(f32, @floatFromInt(quantized_sum)) + self.sqrt_dims * min_val;

        prepared.squared_centroid_norm = squared_centroid_norm;
        prepared.query_centroid_dot_product = query_centroid_dot_product;
        prepared.term1_scale = term1_scale;
        prepared.term2_scale = term2_scale;
        prepared.term34 = term34;
        return prepared;
    }

    fn scorePreparedRanges(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        prepared: PreparedEstimate,
        cancellation: ?CancellationToken,
        score_ranges: []const ScoreRange,
        output: anytype,
    ) !void {
        if (cancellation) |token| try token.check();
        const query_centroid_distance = prepared.query_centroid_distance;
        if (query_centroid_distance == 0) return self.calcCentroidDistances(qs, output, cancellation, score_ranges);
        const width = rabitq.codeWidth(self.dims);
        const planes = [4][]const u64{
            prepared.scratch.q1[0..width],
            prepared.scratch.q2[0..width],
            prepared.scratch.q3[0..width],
            prepared.scratch.q4[0..width],
        };
        var batch: BitProductBatch = .{};
        const squared_centroid_norm = prepared.squared_centroid_norm;
        const query_centroid_dot_product = prepared.query_centroid_dot_product;
        const term1_scale = prepared.term1_scale;
        const term2_scale = prepared.term2_scale;
        const term34 = prepared.term34;

        switch (self.distance_metric) {
            .l2_squared => {
                const query_centroid_distance_sq = query_centroid_distance * query_centroid_distance;
                for (score_ranges) |range| {
                    var start: usize = range.start;
                    while (start < range.end) : (start += estimate_cancellation_stride) {
                        if (cancellation) |token| try token.check();
                        batch.load(qs, planes, output, start, @min(start + estimate_cancellation_stride, range.end));
                        for (batch.rows[0..batch.len], batch.products[0..batch.len]) |i, product| {
                            const bit_product: f32 = @floatFromInt(product);
                            const estimator = (term1_scale * bit_product +
                                term2_scale * @as(f32, @floatFromInt(qs.code_counts[i])) -
                                term34) * qs.quantized_dot_products[i];
                            const data_centroid_distance = qs.centroid_distances[i];
                            const multiplier = 2.0 * data_centroid_distance * query_centroid_distance;
                            var distance = data_centroid_distance * data_centroid_distance +
                                query_centroid_distance_sq -
                                multiplier * estimator;
                            var error_bound = multiplier / self.sqrt_dims;

                            if (distance < 0) {
                                error_bound = @max(error_bound + distance, 0);
                                distance = 0;
                            }

                            output.write(i, distance, error_bound);
                        }
                    }
                }
            },
            .inner_product => {
                for (score_ranges) |range| {
                    var start: usize = range.start;
                    while (start < range.end) : (start += estimate_cancellation_stride) {
                        if (cancellation) |token| try token.check();
                        batch.load(qs, planes, output, start, @min(start + estimate_cancellation_stride, range.end));
                        for (batch.rows[0..batch.len], batch.products[0..batch.len]) |i, product| {
                            const bit_product: f32 = @floatFromInt(product);
                            const estimator = (term1_scale * bit_product +
                                term2_scale * @as(f32, @floatFromInt(qs.code_counts[i])) -
                                term34) * qs.quantized_dot_products[i];
                            const data_centroid_distance = qs.centroid_distances[i];
                            const multiplier = data_centroid_distance * query_centroid_distance;
                            const inner_product = multiplier * estimator +
                                qs.centroid_dot_products[i] + query_centroid_dot_product - squared_centroid_norm;
                            output.write(i, -inner_product, multiplier / self.sqrt_dims);
                        }
                    }
                }
            },
            .cosine => {
                for (score_ranges) |range| {
                    var start: usize = range.start;
                    while (start < range.end) : (start += estimate_cancellation_stride) {
                        if (cancellation) |token| try token.check();
                        batch.load(qs, planes, output, start, @min(start + estimate_cancellation_stride, range.end));
                        for (batch.rows[0..batch.len], batch.products[0..batch.len]) |i, product| {
                            const bit_product: f32 = @floatFromInt(product);
                            const estimator = (term1_scale * bit_product +
                                term2_scale * @as(f32, @floatFromInt(qs.code_counts[i])) -
                                term34) * qs.quantized_dot_products[i];
                            const data_centroid_distance = qs.centroid_distances[i];
                            const multiplier = data_centroid_distance * query_centroid_distance;
                            const inner_product = multiplier * estimator +
                                qs.centroid_dot_products[i] + query_centroid_dot_product - squared_centroid_norm;
                            var distance = 1.0 - inner_product;
                            var eb = multiplier / self.sqrt_dims;
                            if (distance < 0) {
                                eb = @max(eb + distance, 0);
                                distance = 0;
                            } else if (distance > 2) {
                                eb = @max(@min(eb - (distance - 2), 2), 0);
                                distance = 2;
                            }
                            output.write(i, distance, eb);
                        }
                    }
                }
            },
        }
    }

    fn calcCentroidDistances(
        self: *const RaBitQuantizer,
        qs: *const proto.RaBitQuantizedVectorSet,
        output: anytype,
        cancellation: ?CancellationToken,
        ranges: []const ScoreRange,
    ) !void {
        switch (self.distance_metric) {
            .l2_squared => {
                for (ranges) |range| {
                    for (range.start..range.end) |i| {
                        if ((i - range.start) % estimate_cancellation_stride == 0) if (cancellation) |token| try token.check();
                        if (!acceptsScore(output, i)) continue;
                        const cd = qs.centroid_distances[i];
                        output.write(i, cd * cd, 0);
                    }
                }
            },
            .inner_product => {
                for (ranges) |range| {
                    for (range.start..range.end) |i| {
                        if ((i - range.start) % estimate_cancellation_stride == 0) if (cancellation) |token| try token.check();
                        if (!acceptsScore(output, i)) continue;
                        const cdp = qs.centroid_dot_products[i];
                        output.write(i, -cdp, 0);
                    }
                }
            },
            .cosine => {
                const inv_centroid_norm: f32 = if (qs.centroid_norm != 0) 1.0 / qs.centroid_norm else 0.0;
                for (ranges) |range| {
                    for (range.start..range.end) |i| {
                        if ((i - range.start) % estimate_cancellation_stride == 0) if (cancellation) |token| try token.check();
                        if (!acceptsScore(output, i)) continue;
                        const cdp = qs.centroid_dot_products[i];
                        output.write(i, 1.0 - cdp * inv_centroid_norm, 0);
                    }
                }
            },
        }
    }
};

/// Scores rows of a set's extended (multi-bit) codes against one query,
/// relative to the set's centroid. The query must be in the same (rotated)
/// space the set was quantized in. Distances follow the set's metric and
/// the 1-bit kernel's conventions; bounds are sized like the 1-bit ones.
pub const ExEstimator = struct {
    codec: rqx.Codec,
    query: rqx.Codec.Query,

    pub fn init(alloc: Allocator, qs: *const proto.RaBitQuantizedVectorSet, query_vector: []const f32) !ExEstimator {
        if (!qs.hasEx()) return error.MissingExtendedCodes;
        const codec = try rqx.Codec.init(qs.centroid.len, @intCast(qs.ex_bits), qs.metric);
        return .{ .codec = codec, .query = try codec.prepare(alloc, qs.centroid, query_vector) };
    }

    pub fn deinit(self: *ExEstimator, alloc: Allocator) void {
        self.query.deinit(alloc);
        self.* = undefined;
    }

    pub fn estimate(self: *const ExEstimator, qs: *const proto.RaBitQuantizedVectorSet, i: usize) rqx.Estimate {
        const x_dot_c: f32 = if (qs.metric != .l2_squared) qs.centroid_dot_products[i] else 0;
        return self.codec.estimateParts(&self.query, qs.exCode(i), qs.centroid_distances[i], .{ .inv = qs.ex_factors[i * 2], .cos = qs.ex_factors[i * 2 + 1] }, x_dot_c);
    }
};

fn resizeSlice(comptime T: type, alloc: Allocator, slice: []T, new_len: usize) ![]T {
    if (slice.len == 0) return try alloc.alloc(T, new_len);
    return try alloc.realloc(slice, new_len);
}

// --- Tests ---

test "RaBitQuantizer prepared origin spans chunks with parity and rejects stale reuse" {
    const alloc = std.testing.allocator;
    const Output = struct {
        distances: []f32,
        bounds: []f32,
        writes: usize = 0,
        pub fn write(out: *@This(), i: usize, distance: f32, bound: f32) void {
            out.distances[i] = distance;
            out.bounds[i] = bound;
            out.writes += 1;
        }
        fn cancelled(ptr: *const anyopaque) bool {
            const out: *const @This() = @ptrCast(@alignCast(ptr));
            return out.writes != 0;
        }
    };
    for ([_]vec.DistanceMetric{ .l2_squared, .cosine, .inner_product }) |metric| {
        var quantizer = try RaBitQuantizer.init(alloc, 3, 42, metric);
        defer quantizer.deinit();
        var first = try quantizer.quantize(&.{ 0.1, 0.2, 0.3 }, &.{ 0.3, 0.1, 0.2, -0.3, 0.4, 0.5 }, 2);
        defer first.deinit(alloc);
        var second = try quantizer.quantize(&.{ 0.1, 0.2, 0.3 }, &.{ 0.6, -0.2, 0.1, 0.5, 0.2, -0.4 }, 2);
        defer second.deinit(alloc);
        var scratch = try RaBitQuantizer.EstimateScratch.init(alloc, 3);
        defer scratch.deinit(alloc);
        for ([_][]const f32{ &.{ 0.2, 0.3, 0.4 }, first.centroid }) |query| {
            var expected: [4]f32 = undefined;
            var expected_bounds: [4]f32 = undefined;
            try quantizer.estimateDistancesWithScratch(&first, query, expected[0..2], expected_bounds[0..2], &scratch);
            try quantizer.estimateDistancesWithScratch(&second, query, expected[2..4], expected_bounds[2..4], &scratch);
            const prepared = try quantizer.prepareEstimate(&first, query, &scratch, null);
            var actual: [4]f32 = undefined;
            var bounds: [4]f32 = undefined;
            var a = Output{ .distances = actual[0..2], .bounds = bounds[0..2] };
            var b = Output{ .distances = actual[2..4], .bounds = bounds[2..4] };
            try quantizer.estimatePreparedDistancesInRangesTo(&first, prepared, null, &.{.{ .start = 0, .end = 2 }}, &a);
            try quantizer.estimatePreparedDistancesInRangesTo(&second, prepared, null, &.{.{ .start = 0, .end = 2 }}, &b);
            try std.testing.expectEqual(prepared.epoch, scratch.prepare_epoch);
            try std.testing.expectEqualSlices(f32, &expected, &actual);
            try std.testing.expectEqualSlices(f32, &expected_bounds, &bounds);
            b.writes = 0;
            try quantizer.estimatePreparedDistancesInRangesTo(&second, prepared, null, &.{}, &b);
            try std.testing.expectEqual(@as(usize, 0), b.writes);
            try std.testing.expectError(error.InvalidScoreRanges, quantizer.estimatePreparedDistancesInRangesTo(&second, prepared, null, &.{ .{ .start = 0, .end = 1 }, .{ .start = 0, .end = 2 } }, &b));
            try std.testing.expectEqual(@as(usize, 0), b.writes);
            const old_origin = second.centroid[0];
            second.centroid[0] = 0.9;
            try std.testing.expectError(error.IncompatiblePreparedEstimate, quantizer.estimatePreparedDistancesInRangesTo(&second, prepared, null, &.{.{ .start = 0, .end = 2 }}, &b));
            second.centroid[0] = old_origin;
            var other = try RaBitQuantizer.init(alloc, 3, 42, metric);
            defer other.deinit();
            try std.testing.expectError(error.IncompatiblePreparedEstimate, other.estimatePreparedDistancesInRangesTo(&second, prepared, null, &.{.{ .start = 0, .end = 2 }}, &b));
            const token = CancellationToken{ .ptr = &a, .is_cancelled_fn = Output.cancelled };
            try std.testing.expectError(error.Canceled, quantizer.estimatePreparedDistancesInRangesTo(&second, prepared, token, &.{.{ .start = 0, .end = 2 }}, &b));
            try std.testing.expectEqual(@as(usize, 0), b.writes);
            _ = try quantizer.prepareEstimate(&second, second.centroid, &scratch, null);
            try std.testing.expectError(error.StalePreparedEstimate, quantizer.estimatePreparedDistancesInRangesTo(&second, prepared, null, &.{.{ .start = 0, .end = 2 }}, &b));
            try std.testing.expectEqual(@as(usize, 0), b.writes);
        }
        scratch.prepare_epoch = std.math.maxInt(u64);
        try std.testing.expectError(error.EstimateScratchExhausted, quantizer.prepareEstimate(&first, first.centroid, &scratch, null));
    }
}

test "RaBitQuantizer range scans preserve scores bounds gaps and empty plans" {
    const alloc = std.testing.allocator;
    const count = 137;
    const Output = struct {
        distances: []f32,
        errors: []f32,
        seen: []bool,
        pub fn write(self: @This(), i: usize, distance: f32, bound: f32) void {
            std.debug.assert(!self.seen[i]);
            self.seen[i] = true;
            self.distances[i] = distance;
            self.errors[i] = bound;
        }
    };
    for ([_]usize{ 3, 64, 65 }) |dims| {
        var centroid: [65]f32 = undefined;
        var query: [65]f32 = undefined;
        var data: [65 * count]f32 = undefined;
        for (0..dims) |d| {
            centroid[d] = @as(f32, @floatFromInt(d % 7)) / 10;
            query[d] = @as(f32, @floatFromInt(d % 5)) / 9;
        }
        for (data[0 .. dims * count], 0..) |*value, i| value.* = @as(f32, @floatFromInt(i % 31)) / 31;
        for ([_]vec.DistanceMetric{ .l2_squared, .inner_product, .cosine }) |metric| {
            var quantizer = try RaBitQuantizer.init(alloc, dims, 42, metric);
            defer quantizer.deinit();
            var set = try quantizer.quantize(centroid[0..dims], data[0 .. dims * count], count);
            defer set.deinit(alloc);
            var scratch = try RaBitQuantizer.EstimateScratch.init(alloc, dims);
            defer scratch.deinit(alloc);
            for ([_][]const f32{ query[0..dims], centroid[0..dims] }) |q| {
                var distances: [count]f32 = undefined;
                var bounds: [count]f32 = undefined;
                try quantizer.estimateDistancesWithScratch(&set, q, &distances, &bounds, &scratch);
                var actual: [count]f32 = undefined;
                var errors: [count]f32 = undefined;
                var seen = @as([count]bool, @splat(false));
                const output = Output{ .distances = &actual, .errors = &errors, .seen = &seen };
                const ranges = [_]ScoreRange{ .{ .start = 2, .end = 7 }, .{ .start = 11, .end = 13 }, .{ .start = 13, .end = count } };
                try quantizer.estimateDistancesInRangesTo(&set, q, &scratch, null, &ranges, output);
                for (seen, 0..) |visited, i| {
                    try std.testing.expectEqual((i >= 2 and i < 7) or i >= 11, visited);
                    if (visited) {
                        try std.testing.expectEqual(distances[i], actual[i]);
                        try std.testing.expectEqual(bounds[i], errors[i]);
                    }
                }
                @memset(&seen, false);
                try quantizer.estimateDistancesInRangesTo(&set, q, &scratch, null, &.{}, output);
                try std.testing.expect(std.mem.indexOfScalar(bool, &seen, true) == null);
                try std.testing.expectError(error.InvalidScoreRanges, quantizer.estimateDistancesInRangesTo(&set, q, &scratch, null, &.{ .{ .start = 0, .end = 7 }, .{ .start = 6, .end = 8 } }, output));
                try std.testing.expect(std.mem.indexOfScalar(bool, &seen, true) == null);
                try std.testing.expectError(error.InvalidScoreRanges, quantizer.estimateDistancesInRangesTo(&set, q, &scratch, null, &.{.{ .start = 1, .end = count + 1 }}, output));
                try std.testing.expectError(error.InvalidScoreRanges, quantizer.estimateDistancesInRangesTo(&set, q, &scratch, null, &.{.{ .start = 2, .end = 2 }}, output));
            }
        }
    }
}

test "RaBitQuantizer range scans observe cancellation after sparse gaps" {
    const State = struct {
        writes: usize = 0,
        fn cancelled(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            return self.writes >= 1;
        }
        pub fn write(self: *@This(), _: usize, _: f32, _: f32) void {
            self.writes += 1;
        }
    };
    var quantizer = try RaBitQuantizer.init(std.testing.allocator, 2, 42, .l2_squared);
    defer quantizer.deinit();
    var set = try quantizer.quantize(&.{ 0, 0 }, &(z17RepeatArray([_]f32{ 1, 1 }, 137)), 137);
    defer set.deinit(std.testing.allocator);
    var scratch = try RaBitQuantizer.EstimateScratch.init(std.testing.allocator, 2);
    defer scratch.deinit(std.testing.allocator);
    var state = State{};
    const token = CancellationToken{ .ptr = &state, .is_cancelled_fn = State.cancelled };
    // Neither selected row is an absolute multiple of 64. Polling by absolute
    // row index would incorrectly miss cancellation at the second range.
    try std.testing.expectError(error.Canceled, quantizer.estimateDistancesInRangesTo(&set, &.{ 0, 0 }, &scratch, token, &.{ .{ .start = 1, .end = 2 }, .{ .start = 65, .end = 66 } }, &state));
    try std.testing.expectEqual(@as(usize, 1), state.writes);
    try std.testing.expectError(error.Canceled, quantizer.estimateDistancesInRangesTo(&set, &.{ 0, 0 }, &scratch, token, &.{}, &state));
}

fn quantizeQueryPlanesScalarForTest(
    query_diff: []const f32,
    unbias: []const f32,
    min_val: f32,
    delta: f32,
    q1: []u64,
    q2: []u64,
    q3: []u64,
    q4: []u64,
) u64 {
    @memset(q1, 0);
    @memset(q2, 0);
    @memset(q3, 0);
    @memset(q4, 0);
    var quantized_sum: u64 = 0;
    var quantized1: u64 = 0;
    var quantized2: u64 = 0;
    var quantized3: u64 = 0;
    var quantized4: u64 = 0;

    for (query_diff, 0..) |value, d| {
        if (delta != 0) {
            var q_val: u64 = @intFromFloat(@floor((value - min_val) / delta + unbias[d]));
            q_val = @min(q_val, 15);
            quantized_sum += q_val;
            quantized1 = (quantized1 << 1) | (q_val & 1);
            quantized2 = (quantized2 << 1) | ((q_val & 2) >> 1);
            quantized3 = (quantized3 << 1) | ((q_val & 4) >> 2);
            quantized4 = (quantized4 << 1) | ((q_val & 8) >> 3);
        } else {
            quantized1 <<= 1;
            quantized2 <<= 1;
            quantized3 <<= 1;
            quantized4 <<= 1;
        }

        if ((d + 1) % 64 == 0) {
            const offset = d / 64;
            q1[offset] = quantized1;
            q2[offset] = quantized2;
            q3[offset] = quantized3;
            q4[offset] = quantized4;
        }
    }

    if (query_diff.len % 64 != 0) {
        const offset = query_diff.len / 64;
        const shift: u6 = @intCast(64 - (query_diff.len % 64));
        q1[offset] = quantized1 << shift;
        q2[offset] = quantized2 << shift;
        q3[offset] = quantized3 << shift;
        q4[offset] = quantized4 << shift;
    }
    return quantized_sum;
}

test "RaBitQuantizer SIMD query packing is bit-identical to scalar packing" {
    const alloc = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x5241_4249_5451);
    const random = prng.random();
    const dimensions = [_]usize{ 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 127, 128, 768, 1536, 3073 };

    for (dimensions) |dims| {
        const query_diff = try alloc.alloc(f32, dims);
        defer alloc.free(query_diff);
        const unbias = try alloc.alloc(f32, dims);
        defer alloc.free(unbias);
        for (query_diff) |*value| value.* = random.float(f32) * 2.0 - 1.0;
        for (unbias) |*value| value.* = random.float(f32);

        const mm = vec.minMax(query_diff);
        const delta = (mm.max - mm.min) / 15.0;
        const width = rabitq.codeWidth(dims);
        const expected = try alloc.alloc(u64, width * 4);
        defer alloc.free(expected);
        const actual = try alloc.alloc(u64, width * 4);
        defer alloc.free(actual);

        const expected_sum = quantizeQueryPlanesScalarForTest(
            query_diff,
            unbias,
            mm.min,
            delta,
            expected[0 * width .. 1 * width],
            expected[1 * width .. 2 * width],
            expected[2 * width .. 3 * width],
            expected[3 * width .. 4 * width],
        );
        for (std.enums.values(QueryPacking)) |packing| {
            const actual_sum = try quantizeQueryPlanes(
                query_diff,
                unbias,
                mm.min,
                delta,
                actual[0 * width .. 1 * width],
                actual[1 * width .. 2 * width],
                actual[2 * width .. 3 * width],
                actual[3 * width .. 4 * width],
                null,
                packing,
            );
            try std.testing.expectEqual(expected_sum, actual_sum);
            try std.testing.expectEqualSlices(u64, expected, actual);
        }
    }

    var zero_q1: [1]u64 = undefined;
    var zero_q2: [1]u64 = undefined;
    var zero_q3: [1]u64 = undefined;
    var zero_q4: [1]u64 = undefined;
    const zero_sum = try quantizeQueryPlanes(
        &.{ 0.25, 0.25, 0.25 },
        &.{ 0.1, 0.2, 0.3 },
        0.25,
        0,
        &zero_q1,
        &zero_q2,
        &zero_q3,
        &zero_q4,
        null,
        .reduce,
    );
    try std.testing.expectEqual(@as(u64, 0), zero_sum);
    try std.testing.expectEqual(@as(u64, 0), zero_q1[0]);
    try std.testing.expectEqual(@as(u64, 0), zero_q2[0]);
    try std.testing.expectEqual(@as(u64, 0), zero_q3[0]);
    try std.testing.expectEqual(@as(u64, 0), zero_q4[0]);
}

test "RaBitQuantizer checks cancellation inside distance scans" {
    var quantizer = try RaBitQuantizer.init(std.testing.allocator, 2, 42, .l2_squared);
    defer quantizer.deinit();

    const State = struct {
        checks: usize = 0,

        fn cancelled(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            return self.checks >= 3;
        }
    };
    var state = State{};
    // Reach a second periodic scan poll. A one-row centroid-equality fixture
    // has only entry + row-zero polls and cannot trigger a third check.
    const count = 129;
    var quantized = try quantizer.quantize(&.{ 0, 0 }, &(z17RepeatArray([_]f32{ 1, 1 }, count)), count);
    defer quantized.deinit(std.testing.allocator);
    var distances: [count]f32 = undefined;
    var error_bounds: [count]f32 = undefined;
    try std.testing.expectError(
        error.Canceled,
        quantizer.estimateDistancesCancellable(
            &quantized,
            &.{ 0, 0 },
            &distances,
            &error_bounds,
            .{ .ptr = &state, .is_cancelled_fn = State.cancelled },
        ),
    );
    try std.testing.expectEqual(@as(usize, 3), state.checks);
}

test "RaBitQuantizer basic L2Squared" {
    const alloc = std.testing.allocator;

    var q = try RaBitQuantizer.init(alloc, 64, 42, .l2_squared);
    defer q.deinit();

    // Create a simple centroid and a set of vectors.
    var centroid: [64]f32 = undefined;
    @memset(&centroid, 0.0);

    // Single vector: all positive, magnitude 1.
    var vector_data: [64]f32 = undefined;
    const val: f32 = 1.0 / @sqrt(@as(f32, 64.0));
    @memset(&vector_data, val);

    var qs = try q.quantize(&centroid, &vector_data, 1);
    defer qs.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), qs.getCount());

    // Estimate distance from the vector to itself (should be ~0).
    var distances: [1]f32 = undefined;
    var error_bounds: [1]f32 = undefined;
    try q.estimateDistances(&qs, &vector_data, &distances, &error_bounds);

    // Distance should be very small (it's an approximation).
    try std.testing.expect(distances[0] < 0.1);
}

test "RaBitQuantizer distinct vectors" {
    const alloc = std.testing.allocator;

    var q = try RaBitQuantizer.init(alloc, 64, 42, .l2_squared);
    defer q.deinit();

    var centroid: [64]f32 = undefined;
    @memset(&centroid, 0.0);

    // Two vectors: one positive, one negative.
    var vectors: [128]f32 = undefined;
    const mag: f32 = 1.0 / @sqrt(@as(f32, 64.0));
    for (0..64) |j| {
        vectors[j] = mag; // vector 0: all positive
        vectors[64 + j] = -mag; // vector 1: all negative
    }

    var qs = try q.quantize(&centroid, &vectors, 2);
    defer qs.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), qs.getCount());

    // Query with the first vector: should be closer to vector 0 than vector 1.
    var distances: [2]f32 = undefined;
    var error_bounds: [2]f32 = undefined;
    try q.estimateDistances(&qs, vectors[0..64], &distances, &error_bounds);

    try std.testing.expect(distances[0] < distances[1]);
}

test "RaBitQuantizer centroid query matches inner product centroid distances" {
    const alloc = std.testing.allocator;

    var q = try RaBitQuantizer.init(alloc, 2, 42, .inner_product);
    defer q.deinit();

    const centroid = [_]f32{ 4.0, 3.0 };
    const vectors = [_]f32{
        5.0, 2.0,
        1.0, 2.0,
        6.0, 5.0,
    };

    var qs = try q.quantize(&centroid, &vectors, 3);
    defer qs.deinit(alloc);

    var distances: [3]f32 = undefined;
    var error_bounds: [3]f32 = undefined;
    try q.estimateDistances(&qs, &centroid, &distances, &error_bounds);

    try std.testing.expectApproxEqAbs(@as(f32, -26.0), distances[0], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, -10.0), distances[1], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, -39.0), distances[2], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), error_bounds[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), error_bounds[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), error_bounds[2], 1e-6);
}

test "RaBitQuantizer centroid query matches cosine centroid distances" {
    const alloc = std.testing.allocator;

    var q = try RaBitQuantizer.init(alloc, 2, 42, .cosine);
    defer q.deinit();

    var centroid = [_]f32{ 1.0, 1.0 };
    _ = vec.normalize(&centroid);

    const vectors = [_]f32{
        1.0,        0.0,
        0.0,        1.0,
        0.70710677, 0.70710677,
    };

    var qs = try q.quantize(&centroid, &vectors, 3);
    defer qs.deinit(alloc);

    var distances: [3]f32 = undefined;
    var error_bounds: [3]f32 = undefined;
    try q.estimateDistances(&qs, &centroid, &distances, &error_bounds);

    try std.testing.expectApproxEqAbs(@as(f32, 0.29289323), distances[0], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 0.29289323), distances[1], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), distances[2], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), error_bounds[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), error_bounds[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), error_bounds[2], 1e-6);
}

test "SIMD packing exhausts every eight-lane bit mask" {
    for (0..256) |mask| {
        inline for (0..4) |bit| {
            var values: @Vector(8, u32) = undefined;
            var expected: u8 = 0;
            inline for (0..8) |lane| {
                const selected: u32 = @intCast((mask >> @as(u3, @intCast(lane))) & 1);
                values[lane] = (selected << bit) | (@as(u32, 15) & ~(@as(u32, 1) << bit));
                expected = (expected << 1) | @as(u8, @intCast(selected));
            }
            try std.testing.expectEqual(expected, packedQueryByte(values, bit, .reduce));
            try std.testing.expectEqual(expected, packedQueryByte(values, bit, .mask));
        }
    }
}

fn z17RepeatArray(comptime array: anytype, comptime repetitions: usize) [array.len * repetitions]@TypeOf(array[0]) {
    var result: [array.len * repetitions]@TypeOf(array[0]) = undefined;
    for (0..repetitions) |i| @memcpy(result[i * array.len ..][0..array.len], &array);
    return result;
}

test "RaBitQuantizer multi-bit quantize frees each buffer once on allocation failure" {
    const d = 32;
    const n = 8;
    var vectors: [n * d]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(3);
    for (&vectors) |*v| v.* = prng.random().floatNorm(f32);
    const centroid: [d]f32 = @splat(0.1);
    for ([_]vec.DistanceMetric{ .l2_squared, .cosine }) |metric| {
        var fail_index: usize = 0;
        while (true) : (fail_index += 1) {
            var q = try RaBitQuantizer.init(std.testing.allocator, d, 42, metric);
            defer q.deinit();
            q.ex_bits = 4;
            var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
            q.alloc = failing.allocator();
            if (q.quantize(&centroid, &vectors, n)) |set_value| {
                var set = set_value;
                set.deinit(q.alloc);
                if (!failing.has_induced_failure) break;
            } else |err| try std.testing.expectEqual(error.OutOfMemory, err);
        }
    }
}

test "four-bit duplicate residuals preserve extended codes and append offsets" {
    const fast = @import("builtin").mode == .fast;
    const alloc = if (fast) std.heap.smp_allocator else std.testing.allocator;
    const d = if (fast) 768 else 131;
    const n = if (fast) 512 else 64;
    var q = try RaBitQuantizer.init(alloc, d, 42, .cosine);
    defer q.deinit();
    q.ex_bits = 4;
    var prng = std.Random.DefaultPrng.init(42);
    const rand = prng.random();
    const data = try alloc.alloc(f32, n * d);
    defer alloc.free(data);
    const centroid: [d]f32 = @splat(0);
    const codec = try rqx.Codec.init(d, 4, .cosine);
    const w = proto.RaBitQuantizedVectorSet.exWordsPerRow(d, 4);
    // Zero denotes distinct rows with forced fingerprint collisions.
    // Two alternates between two different rows using the same slot.
    for ([_]usize{ n, n / 7, 1, 0, 2 }) |unique| {
        for (0..n) |i| {
            const row = data[i * d ..][0..d];
            if (unique != 0 and i >= unique) {
                @memcpy(row, data[(i % unique) * d ..][0..d]);
            } else {
                for (row) |*x| x.* = rand.floatNorm(f32);
                if (unique == 0 or unique == 2) @memset(row[0..4], 0);
                _ = vec.normalize(row);
            }
        }
        var set = try q.quantize(&centroid, data[0..d], 1);
        defer set.deinit(alloc);
        const prefix = try alloc.dupe(u64, set.ex_codes);
        defer alloc.free(prefix);
        try q.quantizeWithSet(&set, data, n);
        if (!fast) {
            // One-row calls bypass reuse. Check all encoded columns before
            // benchmarking the extended encoder in isolation.
            var scalar = try q.quantize(&centroid, data[0..d], 1);
            defer scalar.deinit(alloc);
            for (0..n) |i| try q.quantizeWithSet(&scalar, data[i * d ..][0..d], 1);
            const want = try scalar.encode(alloc);
            defer alloc.free(want);
            const got = try set.encode(alloc);
            defer alloc.free(got);
            try std.testing.expectEqualSlices(u8, want, got);
        }
        const reference = try alloc.alloc(u64, (n + 1) * w);
        defer alloc.free(reference);
        const factors = try alloc.alloc(f32, (n + 1) * 2);
        defer alloc.free(factors);
        var control = proto.RaBitQuantizedVectorSet{ .ex_codes = reference, .ex_factors = factors };
        var hits: usize = 0;
        var elapsed = [_]i128{ 0, 0 };
        for (0..if (fast) 12 else 1) |run| {
            for (0..2) |j| {
                const mode = (run + j) % 2;
                const begin = std.Io.Clock.awake.now(std.testing.io);
                const saved = try q.encodeExtendedRows(if (mode == 1) &set else &control, data, 1, n, codec, w, mode == 1);
                elapsed[mode] += std.Io.Clock.awake.now(std.testing.io).nanoseconds - begin.nanoseconds;
                if (mode == 1) hits = saved;
            }
            try std.testing.expectEqualSlices(u64, prefix, set.ex_codes[0..w]);
            try std.testing.expectEqualSlices(u64, reference[w..], set.ex_codes[w..]);
            try std.testing.expectEqualSlices(f32, factors[2..], set.ex_factors[2..]);
        }
        if (unique == 1) try std.testing.expectEqual(n - 1, hits);
        if (unique == 2) try std.testing.expectEqual(n - 2, hits);
        if (unique == 0 or unique == n) try std.testing.expectEqual(0, hits);
        if (fast) std.debug.print("extended unique={} reused={} control_ns={} adaptive_ns={}\n", .{ unique, hits, elapsed[0], elapsed[1] });
    }
}

test "RaBitQuantizer writes extended codes that survive append, refresh and encoding" {
    const alloc = std.testing.allocator;
    const d = 64;
    var prng = std.Random.DefaultPrng.init(17);
    const rand = prng.random();
    const n = 120;
    const vectors = try alloc.alloc(f32, n * d);
    defer alloc.free(vectors);
    for (vectors) |*v| v.* = rand.floatNorm(f32);
    const centroid = try alloc.alloc(f32, d);
    defer alloc.free(centroid);
    @memset(centroid, 0.05);
    const query = try alloc.alloc(f32, d);
    defer alloc.free(query);
    for (query) |*v| v.* = rand.floatNorm(f32);

    var q = try RaBitQuantizer.init(alloc, d, 42, .l2_squared);
    defer q.deinit();
    q.ex_bits = 4;
    // Quantize the first half, append the rest.
    var set = try q.quantize(centroid, vectors[0 .. 60 * d], 60);
    defer set.deinit(alloc);
    try q.quantizeWithSet(&set, vectors[60 * d ..], 60);
    try std.testing.expect(set.hasEx());

    const bytes = try set.encode(alloc);
    defer alloc.free(bytes);
    var decoded = try proto.RaBitQuantizedVectorSet.decode(alloc, bytes);
    defer decoded.deinit(alloc);
    try std.testing.expect(decoded.hasEx());
    try std.testing.expectEqualSlices(u64, set.ex_codes, decoded.ex_codes);

    // Extended estimates are far closer to exact distances than 1-bit ones.
    const dist = try alloc.alloc(f32, n);
    defer alloc.free(dist);
    const bnd = try alloc.alloc(f32, n);
    defer alloc.free(bnd);
    try q.estimateDistances(&decoded, query, dist, bnd);
    var ex = try ExEstimator.init(alloc, &decoded, query);
    defer ex.deinit(alloc);
    var err1: f32 = 0;
    var err4: f32 = 0;
    var bound1: f32 = 0;
    var bound4: f32 = 0;
    for (0..n) |i| {
        var exact: f32 = 0;
        for (vectors[i * d ..][0..d], query) |a, b| exact += (a - b) * (a - b);
        const e = ex.estimate(&decoded, i);
        err1 += @abs(dist[i] - exact);
        err4 += @abs(e.distance - exact);
        bound1 += bnd[i];
        bound4 += e.bound;
    }
    try std.testing.expect(err4 * 3 < err1);
    try std.testing.expect(bound4 * 3 < bound1);

    // A refresh with a 1-bit quantizer drops the columns; appending to a
    // set without them never produces partial columns.
    q.ex_bits = 0;
    try q.quantizeInto(&set, centroid, vectors, n);
    try std.testing.expect(!set.hasEx() and set.ex_codes.len == 0);
    q.ex_bits = 4;
    try q.quantizeWithSet(&set, vectors[0..d], 1);
    try std.testing.expect(!set.hasEx() and set.ex_codes.len == 0);
    try q.quantizeInto(&set, centroid, vectors, n);
    try std.testing.expect(set.hasEx());
}
